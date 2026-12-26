import type { Archive } from "./archive";
import type { StoredObject } from "./metadata";
import {
  canonical,
  decode,
  digest,
  hash,
  integer,
  parse,
  same,
  sameFormat,
  valid,
  type Ledger,
  type Scope,
} from "./archive-format";
import { record } from "./protocol";

const prefix = "schema/epoch-1/";

export function knownFormat(a: Archive, l: Pick<Ledger, "profiles" | "witnesses">, s: Scope) {
  return (
    l.profiles[s.profile] === s.schemaRevision ||
    Object.hasOwn(l.witnesses, a.root + prefix + s.schemaRevision + "/" + s.profile + ".json")
  );
}

export function readyFormat(a: Archive, l: Ledger, s: Scope) {
  const prior = l.head.committed?.task ?? l.head;
  return (
    knownFormat(a, l, s) &&
    s.schemaRevision >= prior.schemaRevision &&
    (s.schemaRevision > prior.schemaRevision || sameFormat(s, prior)) &&
    l.head.members.every(actor => {
      const report = l.reports[actor];
      return (
        report &&
        (report.profile ?? l.head.profile) === s.profile &&
        (report.schemaRevision ?? l.head.schemaRevision) === s.schemaRevision
      );
    })
  );
}

export function profileDigest(bytes: Uint8Array) {
  const body = parse(decode(bytes));
  valid(record(body.fingerprint));
  return digest(canonical(body.fingerprint));
}

export function checkDescriptor(
  descriptor: unknown,
  profile: string,
  schemaRevision: number,
  origin: Pick<Scope, "profile" | "schemaRevision">
) {
  const initial = schemaRevision === origin.schemaRevision && profile === origin.profile;
  valid(
    integer(schemaRevision, origin.schemaRevision) &&
      same(descriptor, {
        protocol: 1,
        protocolEpoch: 1,
        schemaRevision,
        profile,
        ...(!initial && { dataScope: origin }),
      })
  );
}

// The client interprets the format. The service binds its immutable declaration
// to the original namespace, version and opaque fingerprint.
export async function prepareRevision(a: Archive, file: StoredObject) {
  const path = file.key.slice(a.root.length);
  const match = /^schema\/epoch-1\/([1-9][0-9]*)\/([a-f0-9]{64})\.json$/.exec(path);
  valid(match);
  const schemaRevision = Number(match[1]),
    profile = match[2],
    descriptor = parse(decode(await a.bytes(file, 64 * 1024)));
  valid(integer(schemaRevision, 1));
  const material = a.db.get(a.ns, a.root + "profiles/" + profile + ".bin");
  valid(material);
  valid(profileDigest(await a.bytes(material, 64 << 20)) === profile);
  return (l: Ledger) => {
    valid(a.db.get(a.ns, material.key)?.blob_key === material.blob_key);
    const [first, revision] = Object.entries(l.profiles).reduce((x, y) => (x[1] <= y[1] ? x : y));
    checkDescriptor(descriptor, profile, schemaRevision, {
      profile: first,
      schemaRevision: revision,
    });
    const version = a.root + prefix + schemaRevision + "/";
    valid(
      !Object.entries(l.profiles).some(([id, n]) => n === schemaRevision && id !== profile) &&
        !Object.keys(l.witnesses).some(key => key.startsWith(version) && key !== file.key)
    );
    l.profiles[profile] ??= schemaRevision;
    l.witnesses[file.key] = file.hash;
    l.witnesses[material.key] = material.hash;
    a.save(l);
  };
}

// A previous server may have stored a declaration but not enrolled its format.
// Only a registered writer can trigger this repair, inside the upload transaction.
export async function existingRevision(a: Archive, profile: string, revision?: number) {
  valid(hash(profile));
  const name = a.root + prefix;
  const file = revision
    ? a.db.get(a.ns, name + revision + "/" + profile + ".json")
    : a.sql
        .exec<StoredObject>(
          "SELECT * FROM objects WHERE namespace=? AND key>? AND key<? AND substr(key,-70)=? ORDER BY key LIMIT 1",
          a.ns,
          name,
          name.slice(0, -1) + "0",
          "/" + profile + ".json"
        )
        .toArray()[0];
  valid(file);
  const register = await prepareRevision(a, file);
  return (l: Ledger) => {
    valid(a.db.get(a.ns, file.key)?.blob_key === file.blob_key);
    register(l);
  };
}
