import { inflateSync } from "node:zlib";
import { createHash } from "node:crypto";
import {
  actor,
  at,
  canonical,
  count,
  decode,
  digest,
  hash,
  integer,
  same,
  valid,
  type Scope,
  type Vector,
} from "./archive-format";
import { record } from "./protocol";
import type { Archive } from "./archive";

const MiB = 1024 * 1024;
export interface EventInfo {
  actor: string;
  sequence: string;
  clock: string;
  profile: string;
  source: string;
  epoch: string;
  hash: string;
  first: string;
  fields: string[];
}
function references(value: unknown, row: boolean) {
  const result: string[] = [];
  valid(record(value));
  const mutations = row ? [value] : value.mutations;
  valid(Array.isArray(mutations));
  for (const mutation of mutations) {
    if (!mutation.fields) continue;
    valid(record(mutation.fields));
    for (const slot of Object.values(mutation.fields)) {
      const v = row && record(slot) ? slot.value : slot;
      if (record(v) && Object.hasOwn(v, "$tauField")) {
        valid(Object.keys(v).length === 1 && hash(v.$tauField));
        result.push(v.$tauField);
      }
    }
  }
  return result;
}

export function readEvent(bytes: Uint8Array): EventInfo {
  valid(bytes.length > 0 && bytes.length <= 16 * MiB);
  const frame = JSON.parse(decode(bytes));
  const event = frame.kind ? frame.event : frame;
  const { actor: id, id: key, sequence, clock, profile, source, epoch } = event;
  valid(actor(id) && hash(profile) && key === id + "#" + sequence);
  count(clock);
  let first = count(sequence);
  if (frame.kind) {
    valid(
      frame.kind === "publication" &&
        frame.protocol === 2 &&
        frame.group.id &&
        Array.isArray(frame.group.events) &&
        frame.group.events.includes(key) &&
        new Set(frame.group.events).size === frame.group.events.length
    );
    for (const member of frame.group.events) {
      valid(typeof member === "string" && member.startsWith(id + "#"));
      const n = count(member.slice(id.length + 1));
      if (n < first) first = n;
    }
  }
  return {
    actor: id,
    sequence,
    clock,
    profile,
    source,
    epoch,
    hash: digest(bytes),
    first: String(first),
    fields: references(event, false),
  };
}
export function checkEvent(
  e: EventInfo,
  s: Scope,
  profiles: Record<string, number>,
  floor: Vector = {}
) {
  valid(
    e.source === s.source &&
      e.epoch === s.epoch &&
      profiles[e.profile] &&
      BigInt(e.first) > at(floor, e.actor)
  );
}

export function profileProof(value: unknown) {
  valid(
    record(value) &&
      value.version === 1 &&
      Array.isArray(value.schemaNames) &&
      Array.isArray(value.tables)
  );
  const { fingerprint, tables } = value;
  valid(
    record(fingerprint) &&
      fingerprint.version === 1 &&
      Array.isArray(fingerprint.tables) &&
      fingerprint.tables.length === tables.length
  );
  for (const [i, table] of tables.entries()) {
    const expected = fingerprint.tables[i];
    valid(table.name && table.name === expected.name && Array.isArray(table.columns));
    for (const name of ["fields", "groups", "primaryKey"])
      valid(Array.isArray(table[name]) && same(table[name], expected[name]));
  }
  return digest(canonical(fingerprint));
}

class Bytes {
  pos = 0;
  constructor(readonly data: Uint8Array) {}
  take(n: number) {
    valid(integer(n) && this.pos + n <= this.data.length);
    const bytes = this.data.subarray(this.pos, this.pos + n);
    this.pos += n;
    return bytes;
  }
  uint() {
    let n = 0;
    for (let shift = 0; shift < 56; shift += 7) {
      const b = this.take(1)[0];
      n += (b & 127) * 2 ** shift;
      if (b < 128) {
        valid(integer(n));
        return n;
      }
    }
    throw new Error("invalid_integer");
  }
  item() {
    return this.take(this.uint());
  }
  end() {
    valid(this.pos === this.data.length);
  }
}
function unpack(raw: Uint8Array) {
  const split = raw.indexOf(124);
  valid(split > 4 && split < 16 && raw[0] === 84 && raw[1] === 82 && raw[2] === 1 && raw[3] === 0);
  const input = new Bytes(raw.subarray(split + 1)),
    n = input.uint();
  valid(n > 0 && n <= 65 * MiB && String(n) === decode(raw.subarray(4, split)));
  const out = inflateSync(input.data.subarray(input.pos), { maxOutputLength: n });
  valid(out.length === n);
  return out;
}
function address(row: unknown) {
  valid(record(row) && record(row.ref));
  const { table, key, birth } = row.ref;
  const tuple = [table, key, birth];
  valid(tuple.every(v => typeof v === "string" && v && v.length <= 4096 && !v.includes("\0")));
  return digest(tuple.join("\0"));
}
function metadata(item: Uint8Array) {
  const input = new Bytes(item);
  valid(same([...input.take(4)], [161, 1, 2, 3]));
  const table = decode(input.item());
  const index = table === "replica_events" ? 4 : table === "replica_inbox" ? 1 : -1;
  valid(
    index >= 0 ||
      [
        "replica_applications",
        "replica_publications",
        "replica_publication_members",
        "replica_publication_links",
        "replica_schema_versions",
      ].includes(table)
  );
  valid(input.uint() === 4);
  const payload = new Bytes(input.item());
  input.end();
  valid(same([...payload.take(2)], [161, 1]));
  const length = payload.uint();
  valid(length > 0 && length > index && length <= item.length);
  let fields: string[] = [];
  for (let i = 0; i < length; i++) {
    const tag = payload.uint();
    valid(i !== index || tag === 4);
    if (tag === 1) {
      const wide = payload.uint();
      valid(wide <= 1);
      if (wide) payload.take(8);
      else {
        let j = 0;
        while (payload.take(1)[0] & 128) valid(++j < 8);
      }
    } else if (tag === 2) {
      const bytes = payload.take(8);
      valid(Number.isFinite(new DataView(bytes.buffer, bytes.byteOffset, 8).getFloat64(0)));
    } else if (tag === 3 || tag === 4) {
      const bytes = payload.item();
      if (tag === 3) decode(bytes);
      if (i === index) fields = readEvent(bytes).fields;
    } else valid(tag === 0);
  }
  payload.end();
  return fields;
}

export interface PageInfo {
  kind: string;
  rawBytes: number;
  items: number;
  fields: string[];
  addresses: string[];
  created: number;
  profiles: string[];
  anchor?: unknown;
  events: EventInfo[];
}
export function inspectPage(raw: Uint8Array, rollup = false) {
  const input = new Bytes(unpack(raw)),
    n = input.uint();
  valid(integer(n, 1) && n <= 1000);
  const info: PageInfo = {
    kind: "",
    rawBytes: input.data.length,
    items: n,
    fields: [],
    addresses: [],
    created: 0,
    profiles: [],
    events: [],
  };
  const fields = new Set<string>();
  const section = (name: string) => {
    valid(!info.kind || name === info.kind);
    info.kind = name;
  };
  for (let i = 0; i < n; i++) {
    const item = input.item();
    if (rollup) {
      section("frames");
      info.events.push(readEvent(item));
    } else if (item[0] === 161) {
      section("metadata");
      for (const id of metadata(item)) fields.add(id);
    } else {
      const row = JSON.parse(decode(item));
      if (row.fingerprint) {
        section("profiles");
        info.profiles.push(profileProof(row));
      } else if (row.ref) {
        info.addresses.push(address(row));
        if (Object.hasOwn(row, "baseline")) {
          section("origins");
          valid(Object.keys(row).length === 2);
          if (row.baseline === null) {
            info.created++;
            continue;
          }
          valid(address(row.baseline) === address(row));
        } else section("current");
        for (const id of references(row.baseline ?? row, true)) fields.add(id);
      } else {
        section("anchor");
        valid(n === 1);
        info.anchor = row;
      }
    }
  }
  input.end();
  info.fields = [...fields];
  return info;
}
export function checkpointPage(raw: Uint8Array) {
  const bytes = raw[0] === 84 ? unpack(raw) : raw;
  valid(bytes.length <= 16 * MiB);
  const rows = JSON.parse(decode(bytes)),
    fields = new Set<string>();
  valid(Array.isArray(rows) && rows.length <= 1000);
  for (const row of rows) {
    address(row);
    for (const id of references(row, true)) fields.add(id);
  }
  return { rows: rows.length, rawBytes: bytes.length, fields: [...fields] };
}

export class MissingField extends Error {}
export interface FieldProof {
  length: number;
  links: [string, string][];
}
export async function verifyField(a: Archive, id: string, archived: boolean): Promise<FieldProof> {
  const links: [string, string][] = [];
  const read = async (kind: string, h: string) => {
    valid(hash(h));
    const key =
      (archived ? a.root + "archive-v1/pages/" : a.data + "fields/" + kind + "/") + h + ".bin";
    const o = a.db.get(a.ns, key);
    if (!o) throw new MissingField();
    valid(o.hash === h);
    links.push([key, o.blob_key]);
    return a.bytes(o, MiB);
  };
  const root = decode(await read("roots", id));
  const m = JSON.parse(root);
  valid(
    root.length <= 1024 &&
      Array.isArray(m) &&
      m.length === 5 &&
      canonical(m) === root &&
      m[0] === "tau.field@1" &&
      m[1] === "canonical-field-json@1" &&
      hash(m[3])
  );
  const length = Number(m[2]),
    n = Math.ceil(length / MiB);
  valid(
    integer(length, MiB + 1) &&
      length <= 256 * MiB &&
      String(length) === m[2] &&
      Array.isArray(m[4]) &&
      m[4].length === 1 &&
      m[4][0].length === 2 &&
      m[4][0][0] === String(n)
  );
  const page = decode(await read("pages", m[4][0][1]));
  const parts = JSON.parse(page);
  valid(
    page.length <= 1024 + n * 128 &&
      canonical(parts) === page &&
      Array.isArray(parts) &&
      parts.length === 2 &&
      parts[0] === "tau.field-parts@1" &&
      Array.isArray(parts[1]) &&
      parts[1].length === n
  );
  const whole = createHash("sha256");
  for (const [i, pair] of parts[1].entries()) {
    const expected = Math.min(MiB, length - i * MiB);
    valid(Array.isArray(pair) && pair.length === 2 && pair[0] === String(expected));
    const bytes = await read("chunks", pair[1]);
    valid(bytes.length === expected);
    whole.update(bytes);
  }
  valid(whole.digest("hex") === m[3]);
  return { length, links };
}
export function checkFieldLinks(a: Archive, proof: FieldProof, live?: Set<string>) {
  valid(proof.links?.length);
  for (const [key, blob] of proof.links) {
    valid(a.db.get(a.ns, key)?.blob_key === blob);
    live?.add(key);
  }
}
