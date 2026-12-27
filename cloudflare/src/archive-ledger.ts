import type { Archive, Access, RequestData } from "./archive";
import {
  allow,
  valid,
  actor,
  at,
  hash,
  scope,
  same,
  sameFormat,
  sameLibrary,
  count,
  covers,
  vector,
  protectedObject,
  fieldObject,
  archiveObject,
  oldObject,
  readPeer,
  type Report,
  type Ledger,
  type Peer,
  type Task,
  type Vector,
} from "./archive-format";
import {
  checkEvent,
  readEvent,
  checkFieldLinks,
  verifyField,
  type EventInfo,
  type FieldProof,
} from "./archive-content";
import { record } from "./protocol";
import { existingRevision, knownFormat, prepareRevision, readyFormat } from "./archive-revisions";
import type { StoredObject } from "./metadata";

export function prepareLedger(sql: SqlStorage) {
  sql.exec(`
    CREATE TABLE IF NOT EXISTS archive_tail(target TEXT NOT NULL,actor TEXT NOT NULL,sequence TEXT NOT NULL,clock TEXT NOT NULL,digest TEXT NOT NULL,
      PRIMARY KEY(target,actor,sequence));
    CREATE TABLE IF NOT EXISTS archive_holds(target TEXT NOT NULL,actor TEXT NOT NULL,object TEXT NOT NULL,PRIMARY KEY(target,actor,object));
  `);
}

export function insert(a: Archive, e: EventInfo) {
  const added = a.sql.exec(
    "INSERT OR IGNORE INTO archive_tail VALUES (?,?,?,?,?)",
    a.target,
    e.actor,
    e.sequence,
    e.clock,
    e.hash
  );
  valid(added.rowsWritten > 0);
}
export function confirm(a: Archive, l: Ledger, p: Report) {
  valid(covers(p.applied, l.head.covered));
  let high = BigInt(p.clock) > BigInt(l.clock) ? p.clock : l.clock;
  for (const [id, n] of Object.entries(p.applied)) {
    if (BigInt(n) <= at(l.head.covered, id)) continue;
    const entry = a.sql
      .exec<{ clock: string }>(
        "SELECT clock FROM archive_tail WHERE target=? AND actor=? AND sequence=?",
        a.target,
        id,
        n
      )
      .toArray()[0];
    valid(entry);
    if (BigInt(entry.clock) > BigInt(high)) high = entry.clock;
  }
  p.clock = high;
}
export function member(l: Ledger, access: Access) {
  const issuer = l.credentials[access.device];
  allow(access.automatic && issuer && l.head.members.includes(issuer));
  return issuer;
}
function invalidateTask(l: Ledger) {
  const h = l.head;
  h.revision++;
  if (h.task) h.reclaimed = false;
  delete h.task;
}
function changeMembers(l: Ledger, members: string[]) {
  l.head.members = members.sort();
  invalidateTask(l);
}
export const archiveJoinLeaseMs = 15 * 60_000;

// Called inside the index transaction. A pre-upgrade join gets a full lease
// starting at first observation, never inferred from the age of the archive.
export function refreshJoins(a: Archive, l: Ledger) {
  const now = Date.now();
  let changed = !l.joinExpires;
  if (!l.joinExpires) {
    const holds = a.sql
      .exec<{ actor: string }>(
        "SELECT actor FROM archive_holds WHERE target=? AND object='join'",
        a.target
      )
      .toArray();
    l.joinExpires = Object.fromEntries(holds.map(row => [row.actor, now + archiveJoinLeaseMs]));
  }
  for (const [actor, expires] of Object.entries(l.joinExpires)) {
    if (expires > now) continue;
    delete l.joinExpires[actor];
    changed = true;
    if (
      Object.hasOwn(l.reports, actor) ||
      at(l.head.covered, actor) > 0n ||
      !l.head.members.includes(actor)
    )
      continue;
    const removed = a.sql.exec(
      `DELETE FROM archive_holds WHERE target=? AND actor=? AND object='join'
       AND NOT EXISTS(SELECT 1 FROM archive_tail WHERE target=? AND actor=?)
       AND NOT EXISTS(SELECT 1 FROM archive_holds WHERE target=? AND actor=? AND object<>'join')`,
      a.target,
      actor,
      a.target,
      actor,
      a.target,
      actor
    );
    if (removed.rowsWritten) {
      valid(l.head.members.length > 1);
      changeMembers(
        l,
        l.head.members.filter(id => id !== actor)
      );
    }
  }
  if (changed) a.save(l);
}

function report(a: Archive, l: Ledger, issuer: string, o: StoredObject, p: Peer) {
  allow(p.issuer === issuer);
  const known = Object.hasOwn(l.reports, issuer);
  const last: Report = known
    ? l.reports[issuer]
    : { sequence: "0", clock: "0", applied: {}, settled: false };
  valid(count(p.sequence) > BigInt(last.sequence));
  last.sequence = p.sequence;
  if (p.kind === "retirement") {
    allow(known && l.head.members.includes(p.actor));
    a.sql.exec("DELETE FROM archive_holds WHERE target=? AND actor=?", a.target, p.actor);
    changeMembers(
      l,
      l.head.members.filter(i => i !== p.actor)
    );
    if (l.joinExpires) delete l.joinExpires[p.actor];
    l.retired.push(p.actor);
  } else {
    valid(knownFormat(a, l, p) && covers(p.applied, last.applied));
    if (
      known &&
      ((last.profile ?? l.head.profile) !== p.profile ||
        (last.schemaRevision ?? l.head.schemaRevision) !== p.schemaRevision)
    )
      invalidateTask(l);
    last.profile = p.profile;
    last.schemaRevision = p.schemaRevision;
    last.applied = p.applied;
    last.settled = p.settled;
    last.watermark = o.hash;
    if (p.settled) {
      confirm(a, l, last);
      a.sql.exec(
        "DELETE FROM archive_holds WHERE target=? AND actor=? AND object='join'",
        a.target,
        issuer
      );
    }
  }
  if (l.joinExpires) delete l.joinExpires[issuer];
  l.reports = { ...l.reports, [issuer]: last };
  a.save(l);
}
function admissible(l: Ledger, issuer: string, n: bigint) {
  const report = Object.hasOwn(l.reports, issuer) ? l.reports[issuer] : undefined;
  return (
    n > at(l.head.task?.candidate ?? l.head.covered, issuer) &&
    (!report?.settled || n > at(report.applied, issuer))
  );
}

export async function prepareWrite(a: Archive, o: StoredObject, access: Access) {
  const before = a.load();
  const path = o.key.slice(a.root.length),
    data = o.key.slice(a.data.length);
  let peer: Peer | undefined, event: EventInfo | undefined;
  const fields = new Map<string, FieldProof>();
  let register: ((l: Ledger) => void) | undefined;
  if (before) {
    member(before, access);
    if (path.startsWith("schema/epoch-1/")) register = await prepareRevision(a, o);
    if (path.startsWith("peers/")) {
      peer = readPeer(await a.bytes(o, 1 << 20), path, before.head);
      if (peer.kind === "watermark" && !knownFormat(a, before, peer))
        register = await existingRevision(a, peer.profile, peer.schemaRevision);
    }
    if (o.key.startsWith(a.data + "events/")) {
      event = readEvent(await a.bytes(o, 16 << 20));
      if (!before.profiles[event.profile]) register = await existingRevision(a, event.profile);
      for (const id of new Set(event.fields)) fields.set(id, await verifyField(a, id, false));
    }
  }
  // The upload may have started before activation or before its issuer was removed.
  return (old: StoredObject | undefined, identical: boolean) => {
    const l = a.load();
    if (!l) return;
    refreshJoins(a, l);
    const issuer = member(l, access);
    if (identical) return;
    allow(before);
    if (old && protectedObject(path)) return true;
    register?.(l);
    if (path.startsWith("archive-v1/")) {
      allow(
        l.head.task?.owner === issuer &&
          archiveObject.test(path) &&
          path.endsWith("/" + o.hash + ".bin")
      );
      return "archive-staged" as const;
    } else if (path.startsWith("peers/")) {
      valid(peer);
      report(a, l, issuer, o, peer);
    } else if (o.key.startsWith(a.data + "events/")) {
      valid(event && data === "events/" + o.hash + ".bin");
      checkEvent(event, l.head, l.profiles, l.head.task?.candidate ?? l.head.covered);
      const clock = count(event.clock);
      allow(
        event.actor === issuer &&
          admissible(l, issuer, count(event.sequence)) &&
          clock > BigInt(l.clock) &&
          clock > BigInt(l.reports[issuer]?.clock ?? 0)
      );
      for (const proof of fields.values()) checkFieldLinks(a, proof);
      insert(a, event);
      a.sql.exec(
        "DELETE FROM archive_holds WHERE target=? AND actor=? AND object=?",
        a.target,
        issuer,
        o.hash
      );
    } else if (o.key.startsWith(a.data + "fields/")) {
      valid(fieldObject.test(data) && data.endsWith("/" + o.hash + ".bin"));
      if (l.head.committed)
        allow(
          a.sql
            .exec(
              "SELECT 1 FROM archive_holds WHERE target=? AND actor=? AND object<>'join' LIMIT 1",
              a.target,
              issuer
            )
            .toArray().length
        );
    } else if (path.startsWith("data/"))
      allow(!l.head.committed && oldObject.test(data) && o.key.startsWith(a.data));
    return protectedObject(path);
  };
}

export function blocked(a: Archive, l: Ledger, candidate: Vector = {}) {
  return (
    l.head.members.some(
      id =>
        !Object.hasOwn(l.reports, id) ||
        !l.reports[id].settled ||
        !covers(l.reports[id].applied, candidate)
    ) ||
    !!a.sql
      .exec("SELECT 1 FROM archive_holds WHERE target=? AND object='join' LIMIT 1", a.target)
      .toArray().length
  );
}
export type Tail = { actor: string; sequence: string; clock: string; digest: string };
export function tail(a: Archive) {
  return a.sql.exec<Tail>(
    "SELECT actor,sequence,clock,digest FROM archive_tail WHERE target=?",
    a.target
  );
}
export function boundary(a: Archive, l: Ledger, candidate: Vector) {
  let clock = BigInt(l.clock),
    low: bigint | undefined;
  const seen = new Map<string, bigint>();
  for (const row of tail(a)) {
    const stamp = BigInt(row.clock);
    if (BigInt(row.sequence) > at(candidate, row.actor)) {
      if (!low || stamp < low) low = stamp;
    } else {
      seen.set(row.actor, (seen.get(row.actor) ?? 0n) + 1n);
      if (stamp > clock) clock = stamp;
    }
  }
  for (const id of Object.keys(candidate))
    valid(at(candidate, id) - at(l.head.covered, id) === (seen.get(id) ?? 0n));
  valid(clock > BigInt(l.clock) && (!low || low > clock));
  return String(clock);
}

export function command(a: Archive, l: Ledger, r: RequestData, access: Access) {
  const h = l.head;
  const requested = scope(r.scope);
  valid(same(requested, r.scope) && sameLibrary(h, requested));
  if (r.command === "register") {
    const issuer = l.credentials[access.device];
    allow(hash(access.device) && actor(r.actor) && !l.retired.includes(r.actor));
    if (h.committed || r.pin)
      valid(h.committed && record(r.pin) && r.pin.target === h.target && r.pin.root === h.parent);
    if (issuer) allow(issuer === r.actor);
    else {
      allow(!h.members.includes(r.actor) && !Object.values(l.credentials).includes(r.actor));
      l.credentials[access.device] = r.actor;
    }
    const joining = !h.members.includes(r.actor);
    if (joining) changeMembers(l, [...h.members, r.actor]);
    if (joining || (l.joinExpires && Object.hasOwn(l.joinExpires, r.actor))) {
      l.joinExpires = { ...l.joinExpires, [r.actor]: Date.now() + archiveJoinLeaseMs };
      a.sql.exec("INSERT OR IGNORE INTO archive_holds VALUES(?,?,'join')", a.target, r.actor);
      a.save(l);
    }
  }
  if (r.command === "read" || r.command === "register") {
    const { task, ...base } = h;
    const conflict = task && !sameFormat(task, requested);
    return {
      ...base,
      ...requested,
      objects: true,
      blocked: !!conflict || blocked(a, l),
      ...(task && !conflict ? { task } : {}),
    };
  }
  const issuer = member(l, access);
  if (r.command === "stage") {
    const n = count(r.sequence);
    valid(
      r.target === a.target && r.parent === h.parent && r.revision === h.revision && hash(r.frame)
    );
    if (!a.db.get(a.ns, a.data + "events/" + r.frame + ".bin")) {
      allow(r.actor === issuer && admissible(l, issuer, n));
      a.sql.exec("INSERT OR IGNORE INTO archive_holds VALUES(?,?,?)", a.target, issuer, r.frame);
    }
    return {};
  }
  valid(!blocked(a, l) && r.command === "claim" && readyFormat(a, l, requested));
  if (h.task) return {};
  const t = r.task;
  valid(record(t));
  const { owner, round, candidate, compact, objects, ...base } = t;
  valid(
    objects === true ||
      (objects === undefined && !h.committed?.task.objects && sameFormat(h, requested))
  );
  valid(
    same(base, {
      ...requested,
      target: h.target,
      parent: h.parent,
      members: h.members,
      revision: h.revision,
      covered: h.covered,
    }) &&
      owner === issuer &&
      typeof round === "string" &&
      /^[a-f0-9]{8}-[a-f0-9]{4}-4[a-f0-9]{3}-[89ab][a-f0-9]{3}-[a-f0-9]{12}$/.test(round) &&
      (compact === undefined || (compact === true && h.reclaimed))
  );
  vector(candidate);
  valid(covers(candidate, h.covered) && !covers(h.covered, candidate) && !blocked(a, l, candidate));
  boundary(a, l, candidate);
  h.task = t as unknown as Task;
  a.save(l);
  return {};
}
