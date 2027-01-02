import { createHash } from "node:crypto";
import { archiveDiagnostics } from "./archive-diagnostics";
import { collect } from "./archive-collect";
import {
  actor,
  allow,
  digest,
  hash,
  library,
  readPeer,
  rootFor,
  sameFormat,
  scope,
  valid,
  type Ledger,
} from "./archive-format";
import { commit } from "./archive-commit";
import { tryActivate } from "./archive-activation";
import { archiveJoinLeaseMs, command, prepareLedger, refreshJoins } from "./archive-ledger";
import { prepareScans, pending } from "./archive-scan";
import type { Metadata, StoredObject } from "./metadata";
import { ProtocolError, record } from "./protocol";

export type Access = { automatic: boolean; device: string };
export type RequestData = Record<string, unknown>;
export type Enrollment = { actor: string; credential: string; digest: string; fork: number };

export function prepareArchive(sql: SqlStorage) {
  prepareLedger(sql);
  prepareScans(sql);
  sql.exec(`
    CREATE TABLE IF NOT EXISTS archive_enrollment(
      target TEXT NOT NULL,actor TEXT NOT NULL,credential TEXT NOT NULL,digest TEXT NOT NULL,
      fork INTEGER NOT NULL DEFAULT 0, PRIMARY KEY(target,actor));
    CREATE TABLE IF NOT EXISTS archive_joining(target TEXT PRIMARY KEY,expires INTEGER NOT NULL);
    CREATE TABLE IF NOT EXISTS archive_head(target TEXT PRIMARY KEY,ledger TEXT NOT NULL);
  `);
}

export class Archive {
  readonly target: string;
  readonly data: string;
  readonly sql: SqlStorage;
  constructor(
    readonly db: Metadata,
    readonly bucket: R2Bucket,
    readonly ns: string,
    readonly root: string
  ) {
    valid(library(root) === root);
    this.target = digest(db.generation + "/" + ns + "/" + root);
    this.data = root + "data/epoch-1/";
    this.sql = db.sql;
  }
  load(): Ledger | undefined {
    const row = this.sql
      .exec<{ ledger: string }>("SELECT ledger FROM archive_head WHERE target=?", this.target)
      .toArray()[0];
    if (!row) return;
    const state: Ledger = JSON.parse(row.ledger);
    valid(state.head.target === this.target && rootFor(scope(state.head)) === this.root);
    return state;
  }
  current() {
    return this.db.atomic(() => {
      const state = this.load();
      if (state) refreshJoins(this, state);
      return state;
    });
  }
  save(state: Ledger) {
    this.sql.exec(
      "INSERT OR REPLACE INTO archive_head VALUES(?,?)",
      this.target,
      JSON.stringify(state)
    );
  }
  trace?: ReturnType<typeof archiveDiagnostics>;
  reads = 0;
  readBytes = 0;
  private async content(object: StoredObject, limit: number) {
    valid(object.size > 0 && object.size <= limit);
    // Charge failed field reads as well as successful top-level objects.
    this.reads++;
    this.readBytes += object.size;
    this.trace?.startRead();
    try {
      const result = await this.bucket.get(object.blob_key);
      valid(result && result.size === object.size);
      return result;
    } finally {
      this.trace?.endRead();
    }
  }
  async verify(object: StoredObject, limit: number) {
    const result = await this.content(object, limit);
    const checksum = createHash("sha256");
    let length = 0;
    await result.body.pipeTo(
      new WritableStream<Uint8Array>({
        write(chunk) {
          length += chunk.byteLength;
          valid(length <= object.size);
          checksum.update(chunk);
        },
      })
    );
    valid(length === object.size && checksum.digest("hex") === object.hash);
  }
  async bytes(object: StoredObject, limit: number) {
    const result = await this.content(object, limit);
    const raw = new Uint8Array(await result.arrayBuffer());
    valid(digest(raw) === object.hash);
    return raw;
  }
  enrollments() {
    return new Map(
      this.sql
        .exec<Enrollment>("SELECT * FROM archive_enrollment WHERE target=?", this.target)
        .toArray()
        .map(row => [row.actor, row])
    );
  }
  joining() {
    return (
      this.sql
        .exec("SELECT 1 FROM archive_joining WHERE target=? AND expires>?", this.target, Date.now())
        .toArray().length > 0
    );
  }
  async enroll(r: RequestData, device: string) {
    const s = scope(r.scope);
    const { actor: id, digest: proof, members } = r;
    valid(
      actor(id) &&
        hash(proof) &&
        Array.isArray(members) &&
        members.includes(id) &&
        members.every(actor) &&
        new Set(members).size === members.length
    );
    const file = this.db.get(this.ns, this.root + "peers/" + digest(id) + "/" + proof + ".json");
    if (!file) return { accepted: false, active: false };
    const previous = this.enrollments().get(id);
    if (previous?.credential === device && previous.digest === proof) {
      if (previous.fork) return { accepted: false, active: false };
      return this.inspect(r, device, members);
    }
    const p = readPeer(await this.bytes(file, 1 << 20), file.key.slice(this.root.length), s);
    valid(p.actor === id && p.kind === "watermark" && sameFormat(s, p) && p.settled);
    const accepted = this.db.atomic(() => {
      if (this.load() || this.db.get(this.ns, file.key)?.blob_key !== file.blob_key) return false;
      this.sql.exec(
        `INSERT INTO archive_enrollment(target,actor,credential,digest) VALUES(?,?,?,?)
        ON CONFLICT(target,actor) DO UPDATE SET digest=excluded.digest,
        fork=archive_enrollment.fork OR archive_enrollment.credential<>excluded.credential`,
        this.target,
        id,
        device,
        proof
      );
      return !this.enrollments().get(id)?.fork;
    });
    if (!accepted) return { accepted: false, active: false };
    return this.inspect(r, device, members);
  }
  private inspect(r: RequestData, device: string, members: string[]) {
    const s = scope(r.scope);
    if (this.joining()) return { accepted: true, active: false };
    const entries = this.enrollments();
    if (members.some(id => !entries.has(id) || entries.get(id)?.fork))
      return { accepted: true, active: false };
    return tryActivate(this, s, r, device);
  }
  async command(r: RequestData, access: Access) {
    const state = this.current();
    if (this.trace) this.trace.head = state?.head;
    if (r.command === "capability")
      return access.automatic
        ? { archive: state ? 1 : 0, automatic: true, target: this.target, syncCheck: 1 }
        : { archive: 0 };
    allow(access.automatic);
    if (["joining", "enroll", "status", "check"].includes(String(r.command)))
      allow(r.target === this.target);
    if (r.command === "joining") {
      this.sql.exec("DELETE FROM archive_joining WHERE expires<=?", Date.now());
      if (!state)
        this.sql.exec(
          "INSERT OR REPLACE INTO archive_joining VALUES(?,?)",
          this.target,
          Date.now() + archiveJoinLeaseMs
        );
      return { accepted: !state };
    }
    if (r.command === "status" || r.command === "enroll" || r.command === "check") {
      allow(hash(access.device) && actor(r.actor));
      if (state) {
        const issuer = state.credentials[access.device];
        if (
          r.command !== "enroll" &&
          state.retired.includes(r.actor) &&
          (!issuer || issuer === r.actor)
        )
          return { active: true, retired: true };
        if (
          r.command !== "enroll" &&
          issuer === r.actor &&
          !state.retired.includes(r.actor) &&
          !state.head.members.includes(issuer)
        )
          throw new ProtocolError(403, "archive_join_expired");
        allow(issuer === r.actor && state.head.members.includes(issuer));
        if (r.command === "check") {
          // No await between membership, head and cursor reads in this Durable Object.
          if (typeof r.cursor !== "string" || !r.cursor)
            throw new ProtocolError(400, "invalid_cursor");
          const head = command(this, state, { ...r, command: "read" }, access);
          const batch = this.db.changes(this.ns, r.cursor, 256);
          if ("error" in batch) throw new ProtocolError(400, batch.error);
          return { active: true, head, batch };
        }
        const id = r.actor,
          expires = state.joinExpires;
        if (r.command === "status" && expires && Object.hasOwn(expires, id))
          return this.db.atomic(() => {
            expires[id] = Date.now() + archiveJoinLeaseMs;
            this.save(state);
            return { active: true, accepted: true, joining: true };
          });
        return { active: true, accepted: true };
      }
      if (r.command === "status") return { active: false };
      allow(r.command === "enroll");
      try {
        return await this.enroll(r, access.device);
      } catch (error) {
        if (error instanceof ProtocolError || error instanceof SyntaxError)
          return { active: false, accepted: false };
        throw error;
      }
    }
    allow(state);
    if (r.command === "collect") return collect(this, r, access);
    if (r.command === "commit") return commit(this, r, access);
    return this.db.atomic(() => command(this, state, r, access));
  }
}

export async function archiveRequest(
  db: Metadata,
  bucket: R2Bucket,
  ns: string,
  body: unknown,
  access: Access
) {
  try {
    valid(record(body) && typeof body.command === "string");
    const root = ["capability", "status", "joining"].includes(body.command)
      ? body.root
      : rootFor(scope(body.scope));
    valid(typeof root === "string");
    const archive = new Archive(db, bucket, ns, root);
    archive.trace = archiveDiagnostics(body.command);
    let result;
    try {
      result = await archive.command(body, access);
      return { status: result === pending ? 202 : 200, value: result };
    } finally {
      archive.trace?.report(archive, body, result);
    }
  } catch (error) {
    if (error instanceof ProtocolError)
      return { status: error.status, value: { error: error.code } };
    if (error instanceof SyntaxError) return { status: 409, value: { error: "archive_invalid" } };
    throw error;
  }
}
