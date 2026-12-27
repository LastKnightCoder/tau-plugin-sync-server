import { insert, confirm } from "./archive-ledger";
import type { Archive, RequestData } from "./archive";
import {
  actor,
  at,
  canonical,
  count,
  covers,
  digest,
  fieldObject,
  hash,
  integer,
  oldObject,
  same,
  valid,
  vector,
  type Ledger,
  type Peer,
  type Report,
  type Scope,
  type Vector,
} from "./archive-format";
import { checkEvent, type EventInfo } from "./archive-content";
import { checkDescriptor, knownFormat } from "./archive-revisions";
import { Scan } from "./archive-scan";
import { record } from "./protocol";

type Rule = { profile: string; schemaRevision: number };
type Checkpoint = {
  format: string;
  header: unknown;
  rowCount: number;
  fieldRoots?: string[];
  parts: { hash: string; rows: number; bytes: number; rawBytes: number }[];
};
type Rollup = {
  format: string;
  version: number;
  source: string;
  epoch: string;
  protocolEpoch: number;
  schemaRevision: number;
  original: Scope & { id: string; protocol: number };
  current: Scope & { id: string; protocol: number };
  covered: Vector;
  parts: { hash: string; items: number; rawBytes: number; bytes: number }[];
};

function rules(scan: Scan, r: RequestData) {
  const { s, a } = scan;
  const input = r.dataScope ?? { profile: s.profile, schemaRevision: s.schemaRevision };
  valid(
    record(input) &&
      Object.keys(input).length === 2 &&
      hash(input.profile) &&
      integer(input.schemaRevision, 1) &&
      input.schemaRevision <= s.schemaRevision
  );
  const origin = { profile: input.profile, schemaRevision: input.schemaRevision };
  const profiles: Record<string, number> = { [origin.profile]: origin.schemaRevision },
    witnesses: Record<string, string> = {};
  if (r.schemaHistory) {
    valid(hash(r.schemaHistory));
    const key = a.root + "schema-history/" + r.schemaHistory + ".json";
    const h = scan.get<{ source: string; epoch: string; steps: Rule[] }>(key, r.schemaHistory);
    valid(
      h.source === s.source &&
        h.epoch === s.epoch &&
        h.steps.length &&
        same(h.steps[0], origin) &&
        same(h.steps.at(-1), { profile: s.profile, schemaRevision: s.schemaRevision })
    );
    let last = 0;
    const seen = new Set<string>();
    for (const step of h.steps) {
      valid(
        hash(step.profile) && !seen.has(step.profile) && integer(step.schemaRevision, last + 1)
      );
      last = step.schemaRevision;
      seen.add(step.profile);
      profiles[step.profile] = last;
    }
    witnesses[key] = r.schemaHistory;
  } else valid(r.schemaHistory === undefined && origin.profile === s.profile);
  // A revision without a new fingerprint is not a step in the client's history.
  // Both endpoints of that path must still have independent immutable evidence.
  const required = new Set<number>();
  if (!r.schemaHistory && origin.schemaRevision !== s.schemaRevision) {
    required.add(origin.schemaRevision);
    required.add(s.schemaRevision);
  }
  const revisions = new Map(Object.entries(profiles).map(([id, n]) => [n, id]));
  const prefix = a.root + "schema/epoch-1/";
  for (const file of scan.files(prefix)) {
    const match = /^([1-9][0-9]*)\/([0-9a-f]{64})\.json$/.exec(file.key.slice(prefix.length));
    valid(match);
    const rev = Number(match[1]),
      profile = match[2];
    if (profiles[profile] === rev && !required.has(rev)) continue;
    valid(
      (r.schemaHistory || profile === s.profile) &&
        rev <= s.schemaRevision &&
        (!revisions.has(rev) || revisions.get(rev) === profile)
    );
    checkDescriptor(scan.summary(file), profile, rev, origin);
    const material = a.db.get(a.ns, a.root + "profiles/" + profile + ".bin");
    valid(material && scan.summary<string>(material) === profile);
    witnesses[file.key] = file.hash;
    witnesses[material.key] = material.hash;
    profiles[profile] ??= rev;
    revisions.set(rev, profile);
    required.delete(rev);
  }
  valid(!required.size);
  return { profiles, witnesses, origin };
}

function roster(scan: Scan, declared: ReturnType<typeof rules>) {
  const { s, a } = scan,
    enrolled = a.enrollments();
  const reports = new Map<string, Report>(),
    retired = new Set<string>(),
    outgoing = new Map<string, string[]>(),
    authors = new Set(enrolled.keys());
  const latest = new Map<string, Peer>(),
    witnessed = new Map<string, Peer>();
  // Keep one watermark per issuer in memory, even for a long-lived old library.
  const statements = a.sql.exec<{ summary: string | null; hash: string }>(
    `
    SELECT c.summary,o.hash FROM objects o LEFT JOIN archive_checks c
      ON c.target=? AND c.blob=o.blob_key
    WHERE o.namespace=? AND o.key>? AND o.key<?
    ORDER BY json_extract(c.summary,'$.issuer'),length(json_extract(c.summary,'$.sequence')),
             json_extract(c.summary,'$.sequence')`,
    a.target,
    a.ns,
    a.root + "peers/",
    a.root + "peers0"
  );
  for (const o of statements) {
    valid(o.summary && o.summary !== "null");
    const p: Peer = JSON.parse(o.summary);
    authors.add(p.issuer);
    const report: Report = reports.get(p.issuer) ?? {
      sequence: "0",
      clock: "0",
      applied: {},
      settled: false,
    };
    valid(count(p.sequence) > BigInt(report.sequence));
    report.sequence = p.sequence;
    reports.set(p.issuer, report);
    if (p.kind === "retirement") {
      retired.add(p.actor);
      outgoing.set(p.issuer, [...(outgoing.get(p.issuer) ?? []), p.actor]);
    } else {
      valid(knownFormat(a, declared, p));
      for (const k of Object.keys(p.applied)) authors.add(k);
      valid(covers(p.applied, report.applied));
      report.applied = p.applied;
      report.watermark = o.hash;
      report.profile = p.profile;
      report.schemaRevision = p.schemaRevision;
      report.settled = p.settled;
      latest.set(p.issuer, p);
      if (p.rollup && p.settled) witnessed.set(p.rollup, p);
    }
  }
  const members = [...authors].filter(id => !retired.has(id)).sort();
  const credentials: Record<string, string> = {},
    queue = [...members],
    confirmed = new Set<string>();
  valid(members.length);
  for (const id of members) {
    const e = enrolled.get(id),
      report = reports.get(id),
      watermark = latest.get(id);
    if (e && report?.watermark && e.digest !== report.watermark) {
      if (a.trace) a.trace.stage = "stale-registration";
      scan.retryEnrollment();
    }
    valid(
      watermark?.profile === s.profile &&
        watermark.schemaRevision === s.schemaRevision &&
        e &&
        !e.fork &&
        report?.settled &&
        e.digest === report.watermark &&
        hash(e.credential) &&
        !credentials[e.credential]
    );
    credentials[e.credential] = id;
  }
  // Retirement cycles cannot establish their own authority.
  for (const issuer of queue)
    for (const id of outgoing.get(issuer) ?? []) {
      if (confirmed.has(id)) continue;
      confirmed.add(id);
      if (latest.has(id)) queue.push(id);
    }
  valid(confirmed.size === retired.size);
  return {
    members,
    retired: [...retired],
    reports: Object.fromEntries(reports),
    credentials,
    witnessed,
  };
}
type Roster = ReturnType<typeof roster>;

function approvedRollup(scan: Scan, roster: Roster, origin: Rule) {
  const { a, s } = scan;
  let chosen: { id: string; doc: Rollup } | undefined;
  for (const o of scan.files(a.data + "rollups/manifests/")) {
    const id = o.key.slice(-69, -5);
    const witness =
      roster.witnessed.get(id) ?? roster.witnessed.get(digest("tau-rollup-coverage-v1\n" + id));
    if (!witness) continue;
    const m = scan.summary<Rollup>(o);
    valid(
      id === o.hash &&
        m.format === "tau-replica-rollup" &&
        m.version === 1 &&
        m.source === s.source &&
        m.epoch === s.epoch &&
        m.protocolEpoch === 1 &&
        [m.original, m.current].every(
          h =>
            h.protocol === 1 &&
            h.id === s.checkpoint &&
            h.source === s.source &&
            h.epoch === s.epoch
        ) &&
        m.original.profile === origin.profile &&
        m.current.profile === witness.profile &&
        integer(m.schemaRevision, 1) &&
        m.schemaRevision <= witness.schemaRevision
    );
    vector(m.covered);
    valid(covers(witness.applied, m.covered));
    if (!roster.members.every(actor => covers(roster.reports[actor].applied, m.covered))) continue;
    if (!chosen || covers(m.covered, chosen.doc.covered)) chosen = { id, doc: m };
    else valid(covers(chosen.doc.covered, m.covered));
  }
  return chosen;
}

function checkpoint(scan: Scan, file: string, origin: Rule) {
  const { s, a } = scan;
  const c = scan.get<Checkpoint>(file + "checkpoint.json");
  valid(
    c.format === "checkpoint-pages-zlib-v1" &&
      same(c.header, {
        protocol: 1,
        source: s.source,
        epoch: s.epoch,
        profile: origin.profile,
        id: s.checkpoint,
        rows: [],
      }) &&
      Array.isArray(c.parts) &&
      integer(c.rowCount)
  );
  const seen = new Set<string>(),
    fields = new Set<string>();
  let rows = 0;
  for (const part of c.parts) {
    valid(
      hash(part.hash) &&
        !seen.has(part.hash) &&
        integer(part.rows, 1) &&
        part.rows <= 1000 &&
        integer(part.bytes, 1) &&
        integer(part.rawBytes, part.bytes) &&
        part.rawBytes <= 16 << 20
    );
    seen.add(part.hash);
    const o = a.db.get(a.ns, file + "checkpoint-parts/" + part.hash + ".bin");
    if (!o) return false;
    valid(o.hash === part.hash && o.size === part.bytes);
    const page = scan.summary<{ rows: number; rawBytes: number; fields: string[] }>(o);
    valid(page.rows === part.rows && page.rawBytes === part.rawBytes);
    rows += page.rows;
    for (const id of page.fields) fields.add(id);
  }
  valid(rows === c.rowCount && same([...fields].sort(), c.fieldRoots ?? []));
  for (const id of fields) {
    if (scan.missingField(id)) return false;
    scan.field(id, false);
  }
  return true;
}

function activate(scan: Scan, r: RequestData, device: string) {
  const { a, s } = scan;
  valid(!a.joining() && !a.load() && actor(r.actor));
  if (a.trace) a.trace.stage = "format";
  const declared = rules(scan, r);
  const { profiles, witnesses, origin } = declared;
  if (a.trace) a.trace.stage = "roster";
  const group = roster(scan, declared);
  const { members, retired, reports, credentials } = group;
  valid(credentials[device] === r.actor);
  const prefix = a.data + "checkpoints/" + origin.schemaRevision + "/" + origin.profile + "/";
  if (a.trace) a.trace.stage = "checkpoint";
  const initial = a.db.get(a.ns, prefix + "checkpoint.json");
  valid(initial);
  let repair = !checkpoint(scan, prefix, origin);
  if (a.trace) a.trace.stage = "rollup";
  const prior = approvedRollup(scan, group, origin);
  const missing = new Set<string>();
  if (prior) {
    const seen = new Set<string>(),
      counts = new Map<string, bigint>();
    for (const part of prior.doc.parts) {
      valid(hash(part.hash) && integer(part.items, 1) && part.items <= 1000);
      const o = a.db.get(a.ns, a.data + "rollups/parts/" + part.hash + ".bin");
      valid(o && o.hash === part.hash && o.size === part.bytes);
      const entries = scan.summary<EventInfo[]>(o);
      valid(entries.length === part.items);
      for (const e of entries) {
        checkEvent(e, s, profiles);
        const key = e.actor + "#" + e.sequence;
        valid(!seen.has(key) && count(e.sequence) <= at(prior.doc.covered, e.actor));
        seen.add(key);
        counts.set(e.actor, (counts.get(e.actor) ?? 0n) + 1n);
        if (!a.db.get(a.ns, a.data + "events/" + e.hash + ".bin")) missing.add(key);
        for (const id of e.fields) if (scan.missingField(id)) repair = true;
      }
    }
    for (const id of Object.keys(prior.doc.covered))
      valid((counts.get(id) ?? 0n) === at(prior.doc.covered, id));
  }
  if (a.trace) a.trace.stage = "events";
  const highest: Vector = Object.create(null),
    counts = new Map<string, bigint>();
  for (const o of scan.files(a.root)) {
    const path = o.key.slice(a.root.length),
      data = o.key.slice(a.data.length);
    valid(!path.startsWith("archive-v1/"));
    if (!path.startsWith("data/")) continue;
    valid(o.key.startsWith(a.data));
    if (!data.startsWith("events/")) {
      valid(
        (oldObject.test(data) || fieldObject.test(data)) &&
          (!data.endsWith("/checkpoint.json") || o.key === initial.key)
      );
      continue;
    }
    const e = scan.summary<EventInfo>(o);
    valid(data === "events/" + e.hash + ".bin" && !missing.has(e.actor + "#" + e.sequence));
    checkEvent(e, s, profiles);
    valid(members.includes(e.actor) || retired.includes(e.actor));
    if (repair || missing.size) continue;
    for (const id of e.fields) scan.field(id, false);
    counts.set(e.actor, (counts.get(e.actor) ?? 0n) + 1n);
    if (count(e.sequence) > at(highest, e.actor)) highest[e.actor] = e.sequence;
  }
  if (repair || missing.size) {
    scan.retryEnrollment();
    if (a.trace) {
      a.trace.repairEvents = missing.size;
      a.trace.repairInputs = repair;
    }
    return { accepted: true, active: false, repair: true, rollup: prior?.id };
  }
  for (const [id, n] of counts) valid(n === at(highest, id));
  for (const o of scan.files(a.data + "events/")) insert(a, scan.summary<EventInfo>(o));
  const state: Ledger = {
    head: {
      ...s,
      target: a.target,
      parent: s.checkpoint,
      revision: 1,
      members,
      covered: {},
      since: Math.min(Date.now(), initial.updated),
      reclaimed: false,
    },
    clock: "0",
    credentials,
    reports,
    retired,
    profiles,
    witnesses,
  };
  if (a.trace) a.trace.stage = "reports";
  for (const report of Object.values(reports)) {
    valid(covers(highest, report.applied));
    if (report.settled) confirm(a, state, report);
  }
  a.save(state);
  a.sql.exec("DELETE FROM archive_enrollment WHERE target=?", a.target);
  a.sql.exec("DELETE FROM archive_joining WHERE target=?", a.target);
  return { accepted: true, active: true };
}

export async function tryActivate(a: Archive, s: Scope, r: RequestData, device: string) {
  const scan = new Scan(a, "enroll/" + digest(canonical(s)), s);
  return scan.run(() => activate(scan, r, device));
}
