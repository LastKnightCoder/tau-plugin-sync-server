import { record } from "./protocol";

export type StoredObject = {
  namespace: string;
  key: string;
  blob_key: string;
  size: number;
  hash: string;
  updated: number;
};
export interface ChangeBatch {
  changes: { path: string; type: "put" | "delete" }[];
  cursor: string;
  hasMore?: boolean;
  resetRequired?: boolean;
}
export const leaseMs = 10 * 60_000;

export class Metadata {
  constructor(private readonly storage: DurableObjectStorage) {
    this.sql.exec(`
      CREATE TABLE IF NOT EXISTS meta(key TEXT PRIMARY KEY,value TEXT NOT NULL);
      CREATE TABLE IF NOT EXISTS objects(namespace TEXT NOT NULL,key TEXT NOT NULL,blob_key TEXT NOT NULL UNIQUE,size INTEGER NOT NULL,hash TEXT NOT NULL,updated INTEGER NOT NULL,PRIMARY KEY(namespace,key));
      CREATE TABLE IF NOT EXISTS changes(seq INTEGER PRIMARY KEY AUTOINCREMENT,namespace TEXT NOT NULL,key TEXT NOT NULL,type TEXT NOT NULL,created INTEGER NOT NULL);
      CREATE INDEX IF NOT EXISTS changes_namespace ON changes(namespace,seq);
      CREATE INDEX IF NOT EXISTS changes_created ON changes(created);
      CREATE TABLE IF NOT EXISTS floors(namespace TEXT PRIMARY KEY,pruned_through INTEGER NOT NULL);
      CREATE TABLE IF NOT EXISTS gc_blobs(blob_key TEXT PRIMARY KEY);
      CREATE TABLE IF NOT EXISTS uploads(blob_key TEXT PRIMARY KEY,namespace TEXT NOT NULL,expires INTEGER NOT NULL);
      CREATE TABLE IF NOT EXISTS reads(id TEXT PRIMARY KEY,blob_key TEXT NOT NULL,expires INTEGER NOT NULL);
      CREATE INDEX IF NOT EXISTS reads_blob ON reads(blob_key,expires);
      CREATE TABLE IF NOT EXISTS metrics(id INTEGER PRIMARY KEY,requests INTEGER NOT NULL DEFAULT 0,errors INTEGER NOT NULL DEFAULT 0,uploadedBytes INTEGER NOT NULL DEFAULT 0,downloadedBytes INTEGER NOT NULL DEFAULT 0);
      INSERT OR IGNORE INTO metrics(id) VALUES(1);
    `);
    this.sql.exec("INSERT OR IGNORE INTO meta VALUES('generation',?)", crypto.randomUUID());
  }
  atomic<T>(body: () => T): T {
    return this.storage.transactionSync(body);
  }
  get sql(): SqlStorage {
    return this.storage.sql;
  }
  get generation(): string {
    return this.sql.exec<{ value: string }>("SELECT value FROM meta WHERE key='generation'").one()
      .value;
  }
  get(namespace: string, key: string): StoredObject | undefined {
    return this.sql
      .exec<StoredObject>("SELECT * FROM objects WHERE namespace=? AND key=?", namespace, key)
      .toArray()[0];
  }
  beginUpload(namespace: string): string {
    const blobKey = `blobs/${namespace}/${crypto.randomUUID()}`;
    this.sql.exec("INSERT INTO uploads VALUES(?,?,?)", blobKey, namespace, Date.now() + leaseMs);
    return blobKey;
  }
  abandon(blobKey: string): void {
    this.storage.transactionSync(() => {
      this.sql.exec("DELETE FROM uploads WHERE blob_key=?", blobKey);
      this.garbage(blobKey);
    });
  }
  private garbage(blobKey: string): void {
    this.sql.exec("INSERT OR IGNORE INTO gc_blobs VALUES(?)", blobKey);
  }
  put(
    namespace: string,
    key: string,
    blobKey: string,
    size: number,
    hash: string,
    immutable: boolean,
    authorize?: (old: StoredObject | undefined, identical: boolean) => boolean | "archive-staged" | undefined
  ): { changed: boolean; conflict: boolean; archiveStaged?: boolean } {
    return this.storage.transactionSync(() => {
      const pending = this.sql
        .exec<{ namespace: string; expires: number }>(
          "SELECT namespace,expires FROM uploads WHERE blob_key=?",
          blobKey
        )
        .toArray()[0];
      if (!pending || pending.namespace !== namespace || pending.expires <= Date.now())
        throw new Error("upload_expired");
      const old = this.get(namespace, key);
      const identical = old?.hash === hash && old.size === size;
      const protectedKey = authorize?.(old, identical);
      this.sql.exec("DELETE FROM uploads WHERE blob_key=?", blobKey);
      if (identical || (old && (immutable || protectedKey))) {
        this.garbage(blobKey);
        return { changed: false, conflict: !identical };
      }
      const now = Date.now();
      this.sql.exec(
        "INSERT INTO objects VALUES(?,?,?,?,?,?) ON CONFLICT(namespace,key) DO UPDATE SET blob_key=excluded.blob_key,size=excluded.size,hash=excluded.hash,updated=excluded.updated",
        namespace,
        key,
        blobKey,
        size,
        hash,
        now
      );
      this.sql.exec(
        "INSERT INTO changes(namespace,key,type,created) VALUES(?,?,'put',?)",
        namespace,
        key,
        now
      );
      if (old) this.garbage(old.blob_key);
      return { changed: true, conflict: false, archiveStaged: protectedKey === "archive-staged" };
    });
  }
  unlink({ namespace, key, blob_key }: StoredObject) {
    this.sql.exec("DELETE FROM objects WHERE namespace=? AND key=?", namespace, key);
    this.sql.exec(
      "INSERT INTO changes(namespace,key,type,created) VALUES(?,?,'delete',?)",
      namespace,
      key,
      Date.now()
    );
    this.garbage(blob_key);
  }
  delete(namespace: string, names: string[]): boolean {
    return this.storage.transactionSync(() => {
      let changed = false;
      for (const key of names) {
        const old = this.get(namespace, key);
        if (!old) continue;
        this.unlink(old);
        changed = true;
      }
      return changed;
    });
  }
  list(namespace: string, prefix: string, after: string, limit: number) {
    const rows = this.sql
      .exec<StoredObject>(
        "SELECT * FROM objects WHERE namespace=? AND substr(key,1,length(?))=? AND key>? ORDER BY key LIMIT ?",
        namespace,
        prefix,
        prefix,
        after,
        limit + 1
      )
      .toArray();
    const files = rows
      .slice(0, limit)
      .map(row => ({ path: row.key, size: row.size, hash: row.hash, lastModified: row.updated }));
    return { files, next: rows.length > limit ? files[files.length - 1].path : "" };
  }
  private encode(namespace: string, seq: string): string {
    return btoa(JSON.stringify({ generation: this.generation, namespace, after: seq }))
      .replace(/\+/g, "-")
      .replace(/\//g, "_")
      .replace(/=+$/, "");
  }
  changes(
    namespace: string,
    cursor: string,
    limit: number
  ): ChangeBatch | { error: "invalid_cursor" } {
    const high = this.sql
      .exec<{ seq: string }>(
        "SELECT CAST(COALESCE((SELECT seq FROM sqlite_sequence WHERE name='changes'),0) AS TEXT) AS seq"
      )
      .one().seq;
    const batch: ChangeBatch = { changes: [], cursor: this.encode(namespace, high) };
    if (!cursor) return batch;
    let previous: unknown;
    try {
      if (cursor.length > 4096 || !/^[A-Za-z0-9_-]+$/.test(cursor)) throw new Error();
      previous = JSON.parse(atob(cursor.replace(/-/g, "+").replace(/_/g, "/")));
    } catch {
      return { error: "invalid_cursor" };
    }
    if (
      !record(previous) ||
      previous.namespace !== namespace ||
      typeof previous.generation !== "string" ||
      typeof previous.after !== "string" ||
      !/^\d+$/.test(previous.after)
    )
      return { error: "invalid_cursor" };
    const after = BigInt(previous.after);
    if (after > 9223372036854775807n) return { error: "invalid_cursor" };
    const floor =
      this.sql
        .exec<{ pruned_through: string }>(
          "SELECT CAST(pruned_through AS TEXT) AS pruned_through FROM floors WHERE namespace=?",
          namespace
        )
        .toArray()[0]?.pruned_through ?? "0";
    if (previous.generation !== this.generation || after < BigInt(floor) || after > BigInt(high))
      return { ...batch, resetRequired: true };
    const rows = this.sql
      .exec<{ seq: string; key: string; type: "put" | "delete" }>(
        "SELECT CAST(seq AS TEXT) AS seq,key,type FROM changes WHERE namespace=? AND seq>? AND seq<=? ORDER BY changes.seq LIMIT ?",
        namespace,
        previous.after,
        high,
        limit + 1
      )
      .toArray();
    batch.changes = rows.slice(0, limit).map(row => ({ path: row.key, type: row.type }));
    if (rows.length > limit) {
      batch.hasMore = true;
      batch.cursor = this.encode(namespace, rows[limit - 1].seq);
    }
    return batch;
  }
  prune(before: number): void {
    this.storage.transactionSync(() => {
      this.sql.exec(
        "INSERT INTO floors SELECT namespace,max(seq) FROM changes WHERE created<? GROUP BY namespace ON CONFLICT(namespace) DO UPDATE SET pruned_through=max(floors.pruned_through,excluded.pruned_through)",
        before
      );
      this.sql.exec("DELETE FROM changes WHERE created<?", before);
    });
  }
  acquire(namespace: string, key: string) {
    const object = this.get(namespace, key);
    if (!object) return null;
    const lease = crypto.randomUUID();
    this.sql.exec("INSERT INTO reads VALUES(?,?,?)", lease, object.blob_key, Date.now() + leaseMs);
    return { ...object, lease };
  }
  release(lease: string): void {
    this.sql.exec("DELETE FROM reads WHERE id=?", lease);
  }
  expire(now: number): void {
    this.storage.transactionSync(() => {
      this.sql.exec(
        "INSERT OR IGNORE INTO gc_blobs SELECT blob_key FROM uploads WHERE expires<=?",
        now
      );
      this.sql.exec("DELETE FROM uploads WHERE expires<=?", now);
      this.sql.exec("DELETE FROM reads WHERE expires<=?", now);
      this.sql.exec("DELETE FROM gc_blobs WHERE blob_key IN (SELECT blob_key FROM objects)");
    });
  }
  garbageBatch(): string[] {
    return this.sql
      .exec<{ blob_key: string }>(
        "SELECT blob_key FROM gc_blobs WHERE NOT EXISTS(SELECT 1 FROM objects WHERE objects.blob_key=gc_blobs.blob_key) AND NOT EXISTS(SELECT 1 FROM reads WHERE reads.blob_key=gc_blobs.blob_key) AND NOT EXISTS(SELECT 1 FROM uploads WHERE uploads.blob_key=gc_blobs.blob_key) LIMIT 128"
      )
      .toArray()
      .map(row => row.blob_key);
  }
  forget(blobs: string[]): void {
    this.storage.transactionSync(() => {
      for (const blob of blobs) this.sql.exec("DELETE FROM gc_blobs WHERE blob_key=?", blob);
    });
  }
  nextMaintenance(retentionMs: number): number | null {
    return this.sql
      .exec<{ due: number | null }>(
        `SELECT min(due) AS due FROM (
      SELECT min(created)+?+1 AS due FROM changes
      UNION ALL SELECT min(expires) FROM uploads
      UNION ALL SELECT min(expires) FROM reads
      UNION ALL SELECT min(expires) FROM archive_scan
      UNION ALL SELECT CASE WHEN count(*)>0 THEN ? ELSE NULL END FROM gc_blobs
    )`,
        retentionMs,
        Date.now() + 1000
      )
      .one().due;
  }
  record(delta: {
    requests?: number;
    errors?: number;
    uploadedBytes?: number;
    downloadedBytes?: number;
  }): void {
    this.sql.exec(
      "UPDATE metrics SET requests=requests+?,errors=errors+?,uploadedBytes=uploadedBytes+?,downloadedBytes=downloadedBytes+? WHERE id=1",
      delta.requests ?? 0,
      delta.errors ?? 0,
      delta.uploadedBytes ?? 0,
      delta.downloadedBytes ?? 0
    );
  }
  metrics() {
    return this.sql
      .exec<{ requests: number; errors: number; uploadedBytes: number; downloadedBytes: number }>(
        "SELECT requests,errors,uploadedBytes,downloadedBytes FROM metrics WHERE id=1"
      )
      .one();
  }
}
