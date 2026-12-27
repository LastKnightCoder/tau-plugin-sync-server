import { closure } from "./archive-commit";
import { checkEvent, type EventInfo } from "./archive-content";
import {
  archiveObject,
  at,
  count,
  covers,
  fieldObject,
  oldObject,
  same,
  sameLibrary,
  scope,
  valid,
  type Peer,
} from "./archive-format";
import { blocked, member } from "./archive-ledger";
import { knownFormat } from "./archive-revisions";
import { pending, Scan } from "./archive-scan";
import type { Access, Archive, RequestData } from "./archive";

// Reconstruct liveness on the service. No command supplies a deletion list.
export async function collect(a: Archive, r: RequestData, access: Access) {
  const s = scope(r.scope);
  function current() {
    const l = a.load();
    valid(l);
    member(l, access);
    const h = l.head;
    valid(
      sameLibrary(h, s) &&
        h.committed &&
        !h.task &&
        h.target === r.target &&
        h.revision === r.revision &&
        h.parent === r.root &&
        h.parent === h.committed.root &&
        !blocked(a, l)
    );
    valid(
      !a.sql.exec("SELECT 1 FROM archive_holds WHERE target=? LIMIT 1", a.target).toArray().length
    );
    return { l, h, committed: h.committed };
  }
  const { h: initial, committed } = current();
  const empty = { deleted: 0, bytes: 0 };
  if (initial.reclaimed) return empty;
  const scan = new Scan(a, "collect/" + initial.parent, s, committed.task.objects);
  if (!(await scan.advance())) return pending;
  return scan.finish(() => {
    const { l, h, committed } = current();
    if (h.reclaimed) return empty;
    const { live, frames, clock } = closure(scan, committed.task, h.parent);
    valid(clock === l.clock && same(h.covered, committed.task.candidate));
    for (const [name, hash] of Object.entries(l.witnesses)) scan.get(name, hash, live);
    const reports = new Map<string, bigint>(),
      highest = new Map<string, bigint>(),
      seen = new Set<string>();
    let retained = 0;
    for (const o of scan.files(a.data + "events/")) {
      const event = scan.summary<EventInfo>(o);
      valid(o.key === a.data + "events/" + event.hash + ".bin");
      checkEvent(event, s, l.profiles);
      if (count(event.sequence) <= at(h.covered, event.actor)) {
        valid(frames.has(o.hash));
        continue;
      }
      const known = a.sql
        .exec(
          "SELECT 1 FROM archive_tail WHERE target=? AND actor=? AND sequence=? AND clock=? AND digest=?",
          a.target,
          event.actor,
          event.sequence,
          event.clock,
          o.hash
        )
        .toArray();
      valid(known.length === 1);
      for (const id of event.fields) scan.field(id, false, live);
      live.add(o.key);
      retained++;
    }
    valid(
      retained ===
        a.sql
          .exec<{ n: number }>("SELECT count(*) n FROM archive_tail WHERE target=?", a.target)
          .one().n
    );
    for (const o of scan.files(a.root + "peers/")) {
      const p = scan.summary<Peer>(o);
      const identity = p.issuer + "#" + p.sequence;
      valid(!seen.has(identity));
      seen.add(identity);
      if (p.kind === "retirement") {
        live.add(o.key);
        continue;
      }
      const last = l.reports[p.issuer];
      const sequence = count(p.sequence);
      valid(
        last &&
          sequence <= count(last.sequence) &&
          sameLibrary(h, p) &&
          knownFormat(a, l, p) &&
          covers(last.applied, p.applied)
      );
      if (sequence > (highest.get(p.issuer) ?? 0n)) highest.set(p.issuer, sequence);
      if (last.watermark === o.hash) {
        valid(last.settled === p.settled && same(last.applied, p.applied));
        reports.set(p.issuer, sequence);
      }
      // A retired device cannot replace an unsettled watermark after removal.
      if (last.watermark === o.hash || !last.settled) live.add(o.key);
    }
    for (const [id, sequence] of highest) valid(reports.get(id) === sequence);
    valid(h.members.every(id => reports.has(id)));
    let bytes = 0,
      deleted = 0;
    // These index changes and the durable garbage queue roll back together.
    // The alarm checks R2 leases before it physically removes a version.
    for (const o of scan.files(a.root)) {
      if (live.has(o.key)) continue;
      const path = o.key.slice(a.root.length),
        data = o.key.slice(a.data.length);
      if (
        !archiveObject.test(path) &&
        !path.startsWith("peers/") &&
        !(
          o.key.startsWith(a.data) &&
          (oldObject.test(data) || fieldObject.test(data) || data.startsWith("events/"))
        )
      )
        continue;
      a.db.unlink(o);
      bytes += o.size;
      deleted++;
    }
    h.reclaimed = true;
    a.save(l);
    return { bytes, deleted };
  });
}
