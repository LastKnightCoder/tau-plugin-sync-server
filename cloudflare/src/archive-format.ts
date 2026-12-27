import { createHash } from "node:crypto";
import { ProtocolError, record } from "./protocol";

export type Vector = Record<string, string>;
export interface Scope {
  source: string;
  epoch: string;
  profile: string;
  protocolEpoch: number;
  schemaRevision: number;
  checkpoint: string;
}
export interface Parent extends Scope {
  target: string;
  parent: string;
  revision: number;
  members: string[];
  covered: Vector;
}
export interface Task extends Parent {
  owner: string;
  round: string;
  candidate: Vector;
  compact?: boolean;
  objects?: true;
}
export interface Head extends Parent {
  since: number;
  reclaimed: boolean;
  task?: Task;
  committed?: { task: Task; root: string };
}
export interface Report {
  sequence: string;
  clock: string;
  watermark?: string;
  profile?: string;
  schemaRevision?: number;
  settled: boolean;
  applied: Vector;
}
export interface Ledger {
  joinExpires?: Record<string, number>;
  head: Head;
  clock: string;
  credentials: Record<string, string>;
  reports: Record<string, Report>;
  retired: string[];
  profiles: Record<string, number>;
  witnesses: Record<string, string>;
}
export interface Peer extends Scope {
  issuer: string;
  actor: string;
  sequence: string;
  applied: Vector;
  settled: boolean;
  kind: "watermark" | "retirement";
  rollup?: string;
}
export const digest = (input: string | Uint8Array) =>
  createHash("sha256").update(input).digest("hex");
export const hash = (s: unknown): s is string => typeof s === "string" && /^[0-9a-f]{64}$/.test(s);
export const actor = (s: unknown): s is string =>
  typeof s === "string" && /^[a-zA-Z0-9_.:-]{1,256}$/.test(s);
export const integer = (n: unknown, min = 0): n is number =>
  typeof n === "number" && Number.isSafeInteger(n) && n >= min;
export function valid(test: unknown): asserts test {
  if (!test) throw new ProtocolError(409, "archive_invalid");
}
export function allow(test: unknown): asserts test {
  if (!test) throw new ProtocolError(403, "archive_forbidden");
}
export function canonical(value: unknown): string {
  if (Array.isArray(value)) return "[" + value.map(canonical).join(",") + "]";
  if (record(value))
    return (
      "{" +
      Object.keys(value)
        .sort()
        .map(key => JSON.stringify(key) + ":" + canonical(value[key]))
        .join(",") +
      "}"
    );
  return JSON.stringify(value);
}
export const same = (a: unknown, b: unknown) => canonical(a) === canonical(b);
export function decode(bytes: Uint8Array): string {
  return new TextDecoder("utf8", { fatal: true, ignoreBOM: true }).decode(bytes);
}
export function parse(text: string): Record<string, unknown> {
  const value: unknown = JSON.parse(text);
  valid(record(value) && canonical(value) === text);
  return value;
}
export function count(value: unknown, zero = false): bigint {
  valid(typeof value === "string" && /^(0|[1-9][0-9]{0,18})$/.test(value));
  const n = BigInt(value);
  valid(n <= 9223372036854775807n && (zero || n > 0n));
  return n;
}
export function vector(v: unknown): asserts v is Vector {
  valid(record(v));
  for (const [key, value] of Object.entries(v)) {
    valid(actor(key));
    count(value, true);
  }
}
export const at = (v: Vector, key: string) => BigInt(Object.hasOwn(v, key) ? v[key] : "0");
export const covers = (v: Vector, needed: Vector) =>
  Object.keys(needed).every(k => at(v, k) >= at(needed, k));
export function scope(value: unknown): Scope {
  valid(record(value));
  const { source, epoch, profile, checkpoint, protocolEpoch, schemaRevision } = value;
  valid(
    typeof source === "string" &&
      source &&
      typeof epoch === "string" &&
      epoch &&
      typeof checkpoint === "string" &&
      checkpoint &&
      hash(profile) &&
      protocolEpoch === 1 &&
      integer(schemaRevision, 1)
  );
  return { source, epoch, profile, checkpoint, protocolEpoch, schemaRevision };
}
export function sameLibrary(a: Scope, b: Scope) {
  return (
    a.source === b.source &&
    a.epoch === b.epoch &&
    a.checkpoint === b.checkpoint &&
    a.protocolEpoch === b.protocolEpoch
  );
}
export function sameFormat(a: Scope, b: Scope) {
  return a.profile === b.profile && a.schemaRevision === b.schemaRevision;
}
export const rootFor = (s: Scope) =>
  "tau-replica-v1/" + digest(canonical([s.source, s.epoch])) + "/";
export const library = (key: string) => /^tau-replica-v1\/[0-9a-f]{64}\//.exec(key)?.[0];
export const oldObject =
  /^(rollups\/(manifests\/[a-f0-9]{64}\.json|(parts|frame-index|indexes)\/[a-f0-9]{64}\.bin)|checkpoints\/[1-9][0-9]*\/[a-f0-9]{64}\/(checkpoint\.json|checkpoint-parts\/[a-f0-9]{64}\.bin))$/;
export const archiveObject = /^archive-v1\/(pages|directories|roots)\/[a-f0-9]{64}\.bin$/;
export const fieldObject = /^fields\/(chunks|pages|roots)\/[a-f0-9]{64}\.bin$/;
export const protectedObject = (path: string) =>
  /^(archive-v1|data|profiles|schema|schema-history|peers)\//.test(path);

export function readPeer(raw: Uint8Array, path: string, s: Scope): Peer {
  valid(raw.length <= 1 << 20);
  const p = parse(decode(raw));
  const {
    actor: id,
    issuer,
    sequence,
    updatedAt,
    source,
    epoch,
    kind,
    format,
    version,
    ...extra
  } = p;
  valid(
    actor(id) &&
      actor(issuer) &&
      source === s.source &&
      epoch === s.epoch &&
      format === "tau-replica-peer" &&
      version === 1 &&
      integer(updatedAt) &&
      path === "peers/" + digest(id) + "/" + digest(raw) + ".json"
  );
  count(sequence);
  if (kind === "retirement") valid(id !== issuer && !Object.keys(extra).length);
  else {
    valid(
      kind === "watermark" &&
        issuer === id &&
        typeof p.settled === "boolean" &&
        typeof p.name === "string" &&
        p.name &&
        Buffer.byteLength(p.name) <= 256 &&
        (p.rollup === undefined || hash(p.rollup)) &&
        p.checkpoint === s.checkpoint &&
        p.protocolEpoch === s.protocolEpoch &&
        hash(p.profile) &&
        integer(p.schemaRevision, 1) &&
        Object.keys(extra).every(k =>
          [
            "settled",
            "name",
            "rollup",
            "applied",
            "profile",
            "schemaRevision",
            "protocolEpoch",
            "checkpoint",
          ].includes(k)
        )
    );
    vector(p.applied);
  }
  return p as unknown as Peer;
}
