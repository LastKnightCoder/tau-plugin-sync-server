import type { Access, Archive, RequestData } from "./archive";
import {
  at,
  count,
  covers,
  hash,
  integer,
  parse,
  same,
  sameLibrary,
  scope,
  valid,
  vector,
  type Task,
} from "./archive-format";
import { blocked, boundary, member, tail } from "./archive-ledger";
import { readyFormat } from "./archive-revisions";
import { pending, Scan } from "./archive-scan";
import type { PageInfo } from "./archive-content";
import { record } from "./protocol";

const sections = ["anchor", "profiles", "current", "origins", "metadata", "frames"];

function directory(
  scan: Scan,
  live: Set<string>,
  kind: string,
  node: unknown,
  visit: (entry: string) => void,
  offset = 0,
  level?: number
): number {
  valid(
    record(node) &&
      Object.keys(node).length === 3 &&
      integer(node.height) &&
      node.height <= 8 &&
      integer(node.count) &&
      hash(node.hash) &&
      (level === undefined || (node.height === level && node.count > 0)) &&
      (!node.height || node.count > 0)
  );
  const key = scan.a.root + "archive-v1/directories/" + node.hash + ".bin";
  const page = scan.get<Record<string, unknown>>(key, node.hash, live);
  valid(
    Object.keys(page).length === 4 &&
      page.kind === kind &&
      page.height === node.height &&
      page.offset === offset &&
      Array.isArray(page.items) &&
      page.items.length <= 2048
  );
  let seen = 0;
  for (const item of page.items) {
    if (node.height)
      seen += directory(scan, live, kind, item, visit, offset + seen, node.height - 1);
    else {
      valid(
        typeof item === "string" &&
          item &&
          item.length <= 4096 &&
          (kind === "parts" || kind === "files" || hash(item))
      );
      visit(item);
      seen++;
    }
    valid(seen <= node.count);
  }
  valid(seen === node.count);
  return seen;
}
// The payload is opaque. Only immutable file addresses and frame receipts are
// interpreted here, with precisely the same verification at commit and collection.
function objectClosure(
  scan: Scan,
  task: Task,
  doc: Record<string, unknown>,
  prefix: string,
  live: Set<string>
) {
  valid(
    Object.keys(doc).length === 8 &&
      doc.format === "tau-replica-archive" &&
      doc.version === 2 &&
      same(doc.task, task) &&
      hash(doc.payload) &&
      typeof doc.clock === "string"
  );
  count(doc.clock);
  vector(doc.covered);
  valid(covers(doc.covered, task.candidate));
  const frames = new Set<string>(),
    required = new Set<string>([prefix + "pages/" + doc.payload + ".bin"]),
    listed = new Set<string>();
  valid(directory(scan, required, "frames", doc.frames, id => frames.add(id)) > 0);
  let previous = "";
  directory(scan, live, "files", doc.files, path => {
    const match = /^(?:pages|directories)\/([a-f0-9]{64})\.bin$/.exec(path);
    valid(match && path > previous);
    previous = path;
    const key = prefix + path;
    scan.get(key, match[1], listed);
    required.delete(key);
  });
  valid(!required.size);
  for (const key of listed) {
    valid(!live.has(key));
    live.add(key);
  }
  return { live, frames, clock: doc.clock, covered: doc.covered };
}

export function closure(scan: Scan, task: Task, id: string) {
  const prefix = scan.a.root + "archive-v1/",
    live = new Set<string>();
  const doc = scan.get<Record<string, unknown>>(prefix + "roots/" + id + ".bin", id, live);
  if (task.objects) return objectClosure(scan, task, doc, prefix, live);
  const { header: h, pages } = doc;
  valid(
    Object.keys(doc).length === 7 &&
      doc.format === "tau-replica-archive" &&
      doc.version === 1 &&
      hash(doc.basis) &&
      same(doc.task, task) &&
      record(h) &&
      record(pages) &&
      record(pages.sections)
  );
  const cp = {
    protocol: 1,
    epoch: task.epoch,
    id: task.checkpoint,
    profile: task.profile,
    source: task.source,
    rows: [],
  };
  valid(
    Object.keys(h).length === 13 &&
      Object.keys(pages).length === 3 &&
      h.format === "tau-replica-rollup" &&
      h.version === 1 &&
      h.source === task.source &&
      h.epoch === task.epoch &&
      h.protocolEpoch === task.protocolEpoch &&
      h.schemaRevision === task.schemaRevision &&
      same(h.original, cp) &&
      same(h.current, cp) &&
      integer(h.baselineRowCount) &&
      integer(h.currentRowCount, h.baselineRowCount) &&
      Array.isArray(h.profiles) &&
      h.profiles.length <= 1024 &&
      h.profiles.at(-1) === task.profile &&
      h.profiles.every(hash) &&
      new Set(h.profiles).size === h.profiles.length &&
      count(h.clock, true) >= count(doc.clock) &&
      Object.keys(pages.sections).length === sections.length
  );
  vector(h.covered);
  valid(covers(h.covered, task.candidate));
  const fields = new Set<string>(),
    frames = new Set<string>();
  directory(scan, live, "fields", pages.fields, id => {
    scan.field(id, true, live);
    fields.add(id);
  });
  valid(directory(scan, live, "frames", pages.frames, id => frames.add(id)) > 0);
  const addresses = new Set<string>(),
    profiles: string[] = [];
  let rows = 0,
    created = 0;
  for (const section of sections) {
    const n = directory(scan, live, "parts", pages.sections[section], text => {
      const part = parse(text);
      valid(
        Object.keys(part).length === 5 &&
          part.kind === section &&
          hash(part.hash) &&
          integer(part.bytes, 1) &&
          integer(part.items, 1) &&
          integer(part.rawBytes, 1)
      );
      const key = prefix + "pages/" + part.hash + ".bin";
      const page = scan.get<PageInfo>(key, part.hash, live);
      valid(
        scan.a.db.get(scan.a.ns, key)?.size === part.bytes &&
          page.kind === section &&
          page.items === part.items &&
          page.rawBytes === part.rawBytes
      );
      valid(page.fields.every(id => fields.has(id)));
      if (section === "anchor") valid(same(page.anchor, cp));
      if (section === "profiles") profiles.push(...page.profiles);
      if (section === "current") {
        for (const address of page.addresses) {
          valid(!addresses.has(address));
          addresses.add(address);
          rows++;
        }
      }
      if (section === "origins") {
        for (const address of page.addresses) valid(addresses.delete(address));
        created += page.created;
      }
    });
    if (section === "anchor") valid(n === 1);
    if (section === "frames") valid(!n);
  }
  valid(
    same(profiles, h.profiles) &&
      rows === h.currentRowCount &&
      rows - created === h.baselineRowCount
  );
  return { live, frames, clock: doc.clock, covered: h.covered };
}

export async function commit(a: Archive, r: RequestData, access: Access) {
  const s = scope(r.scope),
    id = r.root;
  valid(hash(id));
  function current() {
    const l = a.load();
    valid(l && sameLibrary(l.head, s) && l.head.task && l.head.parent !== id);
    const task = l.head.task;
    valid(same(scope(task), s) && readyFormat(a, l, task));
    valid(task.owner === member(l, access) && same(r.task, task) && !blocked(a, l, task.candidate));
    return { l, task };
  }
  const { task } = current();
  const scan = new Scan(a, "commit/" + id, s, task.objects);
  if (!(await scan.advance())) return pending;
  return scan.finish(() => {
    const { l, task } = current();
    const clock = boundary(a, l, task.candidate);
    const verified = closure(scan, task, id);
    valid(clock === verified.clock);
    for (const row of tail(a)) {
      const retired = l.retired.includes(row.actor);
      if (retired) valid(at(verified.covered, row.actor) >= BigInt(row.sequence));
      if (retired || BigInt(row.clock) <= BigInt(clock)) valid(verified.frames.has(row.digest));
    }
    a.sql.exec(
      "DELETE FROM archive_tail WHERE target=? AND CAST(clock AS INTEGER)<=CAST(? AS INTEGER)",
      a.target,
      clock
    );
    const h = l.head;
    h.committed = { task, root: id };
    h.parent = id;
    h.covered = task.candidate;
    h.reclaimed = false;
    h.since = Date.now();
    delete h.task;
    l.clock = clock;
    a.save(l);
    return {};
  });
}
