import { expiredScan } from "./archive-diagnostics";
import type { Archive } from "./archive";
import type { StoredObject } from "./metadata";
import {
  MissingField,
  checkpointPage,
  inspectPage,
  profileProof,
  readEvent,
  checkFieldLinks,
  verifyField,
  type FieldProof,
} from "./archive-content";
import { decode, hash, parse, readPeer, valid, type Scope } from "./archive-format";
import { profileDigest } from "./archive-revisions";
import { ProtocolError } from "./protocol";

// Only the completion signal is shared. Each caller must recheck its own authority.
const running = new Map<string, Promise<void>>();
export const pending = { pending: true, accepted: true, active: false };
export function prepareScans(sql: SqlStorage) {
  sql.exec(`
    CREATE TABLE IF NOT EXISTS archive_checks(target TEXT NOT NULL,blob TEXT NOT NULL,summary TEXT NOT NULL,PRIMARY KEY(target,blob));
    CREATE TABLE IF NOT EXISTS archive_scan(target TEXT PRIMARY KEY,job TEXT NOT NULL,cursor TEXT NOT NULL,expires INTEGER NOT NULL);
  `);
}
export function discardScan(sql: SqlStorage, target: string) {
  sql.exec("DELETE FROM archive_checks WHERE target=?", target);
  sql.exec("DELETE FROM archive_scan WHERE target=?", target);
}
export function expireScans(sql: SqlStorage, now: number) {
  for (const { target, job } of sql
    .exec<{ target: string; job: string }>(
      "SELECT target,job FROM archive_scan WHERE expires<=?",
      now
    )
    .toArray()) {
    discardScan(sql, target);
    expiredScan(target, job);
  }
}
const MiB = 1 << 20;
function schemaHistory(raw: Uint8Array) {
  const doc = JSON.parse(decode(raw));
  valid(
    doc.format === "tau-replica-schema-history" && doc.version === 1 && Array.isArray(doc.steps)
  );
  return {
    source: doc.source,
    epoch: doc.epoch,
    steps: doc.steps.map((step: Record<string, unknown>) => {
      valid(profileProof(step.material) === step.profile);
      return { schemaRevision: step.schemaRevision, profile: step.profile };
    }),
  };
}

// Cache only checked descriptions, never row bodies. Every lookup is bound to the
// immutable blob selected by the current index inside the final transaction.
export class Scan {
  private retry = false;
  constructor(
    readonly a: Archive,
    readonly job: string,
    readonly s: Scope,
    private readonly objects = false
  ) {}
  async inspect(o: StoredObject) {
    const a = this.a,
      path = o.key.slice(a.root.length),
      data = o.key.slice(a.data.length);
    const read = (limit: number) => a.bytes(o, limit);
    if (path.startsWith("peers/")) return readPeer(await read(MiB), path, this.s);
    if (this.objects && /^(schema|schema-history|profiles)\//.test(path)) {
      await a.verify(o, 64 * MiB);
      return true;
    }
    if (path.startsWith("schema-history/")) return schemaHistory(await read(48 * MiB));
    if (path.startsWith("schema/")) return parse(decode(await read(64 * 1024)));
    if (path.startsWith("profiles/")) return profileDigest(await read(64 * MiB));
    if (path.startsWith("archive-v1/")) {
      if (!path.endsWith("/" + o.hash + ".bin")) return null;
      if (this.objects) {
        if (path.startsWith("archive-v1/pages/")) {
          await a.verify(o, 128 * MiB);
          return true;
        }
        const raw = await read(256 * 1024);
        if (path.startsWith("archive-v1/roots/")) return parse(decode(raw));
        // Only the two storage directories have a service-defined format.
        try {
          const page = parse(decode(raw));
          if (page.kind === "frames" || page.kind === "files") return page;
        } catch {
          // Opaque files are still bound to their checked content digest.
        }
        return true;
      }
      if (!path.startsWith("archive-v1/pages/")) return parse(decode(await read(256 * 1024)));
      const bytes = await read(66 * MiB);
      if (bytes[0] === 84 && bytes[1] === 82) return inspectPage(bytes);
      if (bytes.length <= 1024 && bytes[0] === 91 && decode(bytes).startsWith('["tau.field@1",'))
        return verifyField(a, o.hash, true);
      return false;
    }
    if (data.startsWith("events/")) return readEvent(await read(16 * MiB));
    if (data.startsWith("fields/roots/")) return verifyField(a, o.hash, false);
    if (data.endsWith("/checkpoint.json")) return JSON.parse(decode(await read(4 * MiB)));
    if (data.includes("/checkpoint-parts/")) return checkpointPage(await read(16 * MiB));
    if (data.startsWith("rollups/manifests/")) {
      const m = JSON.parse(decode(await read(4 * MiB)));
      valid(Array.isArray(m.parts));
      return { ...m, parts: m.parts.filter((p: Record<string, unknown>) => p.kind === "frames") };
    }
    if (data.startsWith("rollups/parts/")) return inspectPage(await read(66 * MiB), true).events;
    return null;
  }
  private relevant(path: string) {
    if (this.job.startsWith("commit/")) return path.startsWith("archive-v1/");
    if (/^(peers|schema|profiles|schema-history)\//.test(path)) return true;
    if (/^data\/epoch-1\/(events|fields\/roots)\//.test(path)) return true;
    if (this.job.startsWith("collect/")) return path.startsWith("archive-v1/");
    return /^data\/epoch-1\/(checkpoints|rollups\/(manifests|parts))\//.test(path);
  }
  private current() {
    return this.a.sql
      .exec<{ job: string; cursor: string }>(
        "SELECT job,cursor FROM archive_scan WHERE target=?",
        this.a.target
      )
      .toArray()[0];
  }
  private async inspectFile(file: StoredObject) {
    this.a.trace?.inspected(file.key.slice(this.a.root.length));
    let summary: unknown;
    try {
      summary = await this.inspect(file);
    } catch (error) {
      // A damaged orphan must not obstruct a healthy root. A referenced
      // object without a valid summary will fail the closure check.
      if (error instanceof MissingField) summary = { missing: true };
      else if (
        error instanceof ProtocolError ||
        error instanceof SyntaxError ||
        error instanceof TypeError ||
        (error instanceof Error && "code" in error && String(error.code).startsWith("Z_"))
      )
        summary = null;
      else throw error;
    }
    const encoded = JSON.stringify(summary);
    valid(encoded && encoded.length <= 6 * MiB);
    return encoded;
  }
  async run<T>(finish: () => T) {
    const { target, trace } = this.a;
    const current = running.get(target);
    if (current) {
      if (trace) {
        trace.job = this.job;
        trace.transition = "overlap";
      }
      await current;
      return pending;
    }
    let release!: () => void;
    running.set(
      target,
      new Promise<void>(resolve => {
        release = resolve;
      })
    );
    try {
      if (!(await this.advance())) return pending;
      return this.finish(finish);
    } finally {
      running.delete(target);
      release();
    }
  }
  private async advance() {
    const { sql, ns, root, target } = this.a;
    const prior = this.current();
    const trace = this.a.trace;
    if (trace) {
      trace.job = this.job;
      trace.transition = !prior ? "start" : prior.job === this.job ? "resume" : "replace";
    }
    if (prior && prior.job !== this.job) discardScan(sql, target);
    let after = prior?.job === this.job ? prior.cursor : root;
    sql.exec(
      "INSERT OR REPLACE INTO archive_scan VALUES(?,?,?,?)",
      target,
      this.job,
      after,
      Date.now() + 3600000
    );
    const start = after;
    let more = false;
    pages: for (;;) {
      const files = sql
        .exec<StoredObject>(
          `SELECT * FROM objects o WHERE namespace=? AND key>? AND key<?
          AND NOT EXISTS(SELECT 1 FROM archive_checks WHERE target=? AND blob=o.blob_key)
          ORDER BY key LIMIT 128`,
          ns,
          after,
          root.slice(0, -1) + "0",
          target
        )
        .toArray();
      let index = 0;
      while (index < files.length) {
        const group: StoredObject[] = [];
        let bytes = this.a.readBytes;
        while (index < files.length && group.length < 4) {
          const file = files[index];
          const path = file.key.slice(root.length);
          if (this.relevant(path)) {
            // Only these independent inputs need a single bounded read without decompression.
            const small =
              file.size <= 256 * 1024 &&
              (path.startsWith("peers/") || path.startsWith("data/epoch-1/events/"));
            if (group.length && !small) break;
            if (
              this.a.reads + group.length >= 32 ||
              ((this.a.reads || group.length) && bytes + file.size > 8 * MiB)
            ) {
              if (group.length) break;
              more = true;
              break pages;
            }
            group.push(file);
            bytes += file.size;
            after = file.key;
            index++;
            if (!small) break;
          } else {
            after = file.key;
            index++;
          }
        }
        if (!group.length) continue;
        // Drain siblings even on transient failure before another batch can take over.
        const results = await Promise.allSettled(group.map(file => this.inspectFile(file)));
        if (this.current()?.job !== this.job) {
          if (trace) trace.transition = "superseded";
          return false;
        }
        for (const [n, result] of results.entries()) {
          if (result.status === "rejected") throw result.reason;
          sql.exec(
            "INSERT OR REPLACE INTO archive_checks VALUES(?,?,?)",
            target,
            group[n].blob_key,
            result.value
          );
        }
        if (this.a.reads >= 32 || this.a.readBytes >= 8 * MiB) {
          more = true;
          break pages;
        }
      }
      if (files.length < 128) break;
    }
    if (this.current()?.cursor !== start) {
      if (trace) trace.transition = "overlap";
      return false;
    }
    sql.exec("UPDATE archive_scan SET cursor=? WHERE target=?", after, target);
    trace?.sample(this.a, path => this.relevant(path));
    return !more;
  }
  retryEnrollment() {
    this.retry = true;
  }
  private rewind() {
    const { sql, target, ns, root } = this.a;
    // Repeated replacements before the cursor must not accumulate detached versions.
    sql.exec(
      `DELETE FROM archive_checks WHERE target=? AND NOT EXISTS(
        SELECT 1 FROM objects o WHERE o.blob_key=archive_checks.blob AND o.namespace=?
      )`,
      target,
      ns
    );
    sql.exec("UPDATE archive_scan SET cursor=? WHERE target=?", root, target);
  }
  private close() {
    const { sql, target, ns, data } = this.a;
    if (!this.retry || !this.job.startsWith("enroll/")) {
      discardScan(sql, target);
      return;
    }
    // A field root also depends on its page and chunks. Rebuild these proofs after repairs.
    const fields = data + "fields/roots/";
    sql.exec(
      `DELETE FROM archive_checks WHERE target=? AND (
        summary='null' OR summary='{"missing":true}' OR blob IN (
          SELECT blob_key FROM objects WHERE namespace=? AND key>=? AND key<?
        )
      )`,
      target,
      ns,
      fields,
      fields.slice(0, -1) + "0"
    );
    this.rewind();
  }
  private finish<T>(fn: () => T) {
    const { db, sql, target, root, ns } = this.a;
    try {
      return db.atomic(() => {
        if (this.current()?.job !== this.job) return pending;
        // A new upload may sort before the saved cursor. Sweep the gaps again.
        for (const row of sql.exec<{ key: string }>(
          `SELECT key FROM objects o WHERE namespace=? AND key>? AND key<?
          AND NOT EXISTS(SELECT 1 FROM archive_checks WHERE target=? AND blob=o.blob_key)`,
          ns,
          root,
          root.slice(0, -1) + "0",
          target
        )) {
          if (this.relevant(row.key.slice(root.length))) {
            if (this.a.trace) this.a.trace.transition = "gap";
            this.rewind();
            return pending;
          }
        }
        const result = fn();
        this.close();
        return result;
      });
    } catch (error) {
      this.close();
      throw error;
    }
  }
  *files(prefix: string) {
    let after = prefix;
    for (;;) {
      const list = this.a.sql
        .exec<StoredObject>(
          "SELECT * FROM objects WHERE namespace=? AND key>? AND key<? ORDER BY key LIMIT 256",
          this.a.ns,
          after,
          prefix.slice(0, -1) + "0"
        )
        .toArray();
      for (const row of list) {
        after = row.key;
        yield row;
      }
      if (list.length < 256) return;
    }
  }
  summary<T>(o: StoredObject): T {
    const data = this.a.sql
      .exec<{ summary: string }>(
        "SELECT summary FROM archive_checks WHERE target=? AND blob=?",
        this.a.target,
        o.blob_key
      )
      .toArray()[0];
    valid(data && data.summary !== "null");
    return JSON.parse(data.summary) as T;
  }
  get<T>(key: string, expected?: string, live?: Set<string>): T {
    const o = this.a.db.get(this.a.ns, key);
    valid(o && (!expected || expected === o.hash));
    live?.add(key);
    return this.summary<T>(o);
  }
  missingField(id: string) {
    const o = this.a.db.get(this.a.ns, this.a.data + "fields/roots/" + id + ".bin");
    return !o || this.summary<{ missing?: boolean }>(o).missing === true;
  }
  field(id: string, archived: boolean, live?: Set<string>) {
    valid(hash(id));
    const key =
      (archived ? this.a.root + "archive-v1/pages/" : this.a.data + "fields/roots/") + id + ".bin";
    const proof = this.get<FieldProof>(key, id, live);
    checkFieldLinks(this.a, proof, live);
    return proof.length;
  }
}
