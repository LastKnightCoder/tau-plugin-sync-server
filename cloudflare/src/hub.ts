import { DurableObject } from "cloudflare:workers";
import { Authenticator, bearer } from "./auth";
import { loadConfig, type Config, type Env } from "./config";
import { allow, library, protectedObject } from "./archive-format";
import { prepareWrite, member } from "./archive-ledger";
import { expireScans } from "./archive-scan";
import { Archive, prepareArchive, archiveRequest, type Access } from "./archive";
import { Metadata } from "./metadata";
import { ProtocolError, failure, log, record } from "./protocol";

const changeIntervalMs = 200;
// Rollup readers discover completed snapshots through the manifest.
const rollupStagingObject =
  /^tau-replica-v1\/[a-f0-9]{64}\/data\/epoch-1\/rollups\/(parts|frame-index)\/[a-f0-9]{64}\.bin$/;

// A repairer rechecks the completed checkpoint itself. Pushing each missing part aborts older repairers.
const checkpointPart =
  /^tau-replica-v1\/[a-f0-9]{64}\/data\/epoch-1\/checkpoints\/[1-9][0-9]*\/[a-f0-9]{64}\/checkpoint-parts\/[a-f0-9]{64}\.bin$/;

interface Attachment {
  authenticated: boolean;
  namespace?: string;
  credentialDigest?: string;
  lastActivityAt: number;
  nextPingAt: number;
  authDeadline: number;
  nextChangeAt?: number;
  changeQueued?: boolean;
  closed: boolean;
}

export class SyncHub extends DurableObject<Env> {
  private readonly metadata: Metadata;
  private readonly config: Config;
  private readonly auth: Authenticator;
  private readonly rates = new Map<string, { at: number; count: number }>();
  private scheduling: Promise<void> = Promise.resolve();

  constructor(ctx: DurableObjectState, env: Env) {
    super(ctx, env);
    this.config = loadConfig(env);
    this.auth = new Authenticator(this.config);
    this.metadata = new Metadata(ctx.storage);
    prepareArchive(this.metadata.sql);
  }
  private sockets(): WebSocket[] {
    return this.ctx.getWebSockets().filter(socket => !this.attachment(socket).closed);
  }
  private attachment(socket: WebSocket): Attachment {
    return socket.deserializeAttachment() as Attachment;
  }
  private close(socket: WebSocket, code: number, reason: string): void {
    const attachment = this.attachment(socket);
    if (attachment.closed) return;
    attachment.closed = true;
    socket.serializeAttachment(attachment);
    try {
      socket.close(code, reason);
      log("socket_closed", reason, code);
    } catch {
      log("socket_closed", "send_unavailable", code);
    }
  }
  private send(socket: WebSocket, message: object): boolean {
    try {
      socket.send(JSON.stringify(message));
      return true;
    } catch {
      this.close(socket, 1013, "resubscribe_required");
      return false;
    }
  }
  private notify(socket: WebSocket, attachment: Attachment, now: number): void {
    attachment.nextChangeAt = now + changeIntervalMs;
    attachment.changeQueued = false;
    socket.serializeAttachment(attachment);
    this.send(socket, { type: "change" });
  }
  private broadcast(namespace: string): void {
    const now = Date.now();
    for (const socket of this.sockets()) {
      const attachment = this.attachment(socket);
      if (!attachment.authenticated || attachment.namespace !== namespace) continue;
      if (now >= (attachment.nextChangeAt ?? 0)) this.notify(socket, attachment, now);
      else if (!attachment.changeQueued) {
        // 休眠后由 alarm 补发最后一次唤醒，后续写入不延后期限。
        attachment.changeQueued = true;
        socket.serializeAttachment(attachment);
      }
    }
  }
  private schedule(): Promise<void> {
    this.scheduling = this.scheduling.catch(() => undefined).then(() => this.scheduleNext());
    return this.scheduling;
  }
  private async scheduleNext(): Promise<void> {
    let next = this.metadata.nextMaintenance(this.config.retentionMs);
    for (const socket of this.sockets()) {
      const attachment = this.attachment(socket);
      const due = attachment.authenticated
        ? Math.min(
            attachment.nextPingAt,
            attachment.lastActivityAt + this.config.idleTimeoutMs,
            attachment.changeQueued ? (attachment.nextChangeAt ?? 0) : Infinity
          )
        : attachment.authDeadline;
      next = next === null ? due : Math.min(next, due);
    }
    if (next === null) await this.ctx.storage.deleteAlarm();
    else {
      const existing = await this.ctx.storage.getAlarm();
      if (existing === null || existing > next)
        await this.ctx.storage.setAlarm(Math.max(Date.now() + 1, next));
    }
  }
  admit(ip: string, exempt: boolean): boolean {
    this.metadata.record({ requests: 1 });
    if (exempt) return true;
    const now = Date.now();
    if (this.rates.size >= 10_000) {
      for (const [key, value] of this.rates) if (now - value.at >= 1000) this.rates.delete(key);
      if (this.rates.size >= 10_000 && !this.rates.has(ip)) return false;
    }
    let entry = this.rates.get(ip);
    if (!entry || now - entry.at >= 1000) {
      entry = { at: now, count: 0 };
      this.rates.set(ip, entry);
    }
    return ++entry.count <= this.config.rateLimit;
  }
  record(delta: { errors?: number; uploadedBytes?: number; downloadedBytes?: number }): void {
    this.metadata.record(delta);
  }
  metrics() {
    return { ...this.metadata.metrics(), connections: this.sockets().length };
  }
  ready(): boolean {
    return this.ctx.storage.sql.exec("SELECT 1 AS ready").one().ready === 1;
  }
  async archive(namespace: string, body: unknown, access: Access) {
    const check = record(body) && body.command === "check";
    if (check) this.metadata.prune(Date.now() - this.config.retentionMs);
    try {
      const reply = await archiveRequest(this.metadata, this.env.BLOBS, namespace, body, access);
      // A root upload is provisional until the final commit transaction succeeds.
      const committed = record(body) && body.command === "commit" && reply.status === 200;
      const collected = record(reply.value) && "deleted" in reply.value && reply.value.deleted;
      if (committed || collected) this.broadcast(namespace);
      return reply;
    } finally {
      // Even a single-batch repair response or a failed R2 read can leave a resumable scan.
      if (check || (record(body) && (body.command === "collect" || body.command === "enroll" || body.command === "commit")))
        await this.schedule();
    }
  }
  async beginUpload(namespace: string): Promise<string> {
    const blob = this.metadata.beginUpload(namespace);
    await this.schedule();
    return blob;
  }
  async abandon(blobKey: string): Promise<void> {
    this.metadata.abandon(blobKey);
    await this.schedule();
  }
  async put(
    namespace: string,
    key: string,
    blobKey: string,
    size: number,
    hash: string,
    immutable: boolean,
    access: Access
  ) {
    let result;
    try {
      const root = library(key);
      const guard = root
        ? await prepareWrite(
            new Archive(this.metadata, this.env.BLOBS, namespace, root),
            { namespace, key, blob_key: blobKey, size, hash, updated: Date.now() },
            access
          )
        : undefined;
      result = this.metadata.put(namespace, key, blobKey, size, hash, immutable, guard);
    } catch (error) {
      if (error instanceof ProtocolError) return { conflict: false, status: error.status };
      if (error instanceof SyntaxError || error instanceof TypeError)
        return { conflict: false, status: 409 };
      throw error;
    }
    if (
      result.changed &&
      !result.archiveStaged &&
      !rollupStagingObject.test(key) &&
      !(immutable && checkpointPart.test(key))
    )
      this.broadcast(namespace);
    await this.schedule();
    return result;
  }
  async delete(namespace: string, names: string[], access: Access) {
    try {
      const checked = new Map<string, boolean>();
      for (const key of names) {
        const root = library(key);
        if (!root) continue;
        if (!checked.has(root)) {
          const state = new Archive(this.metadata, this.env.BLOBS, namespace, root).current();
          if (state) member(state, access);
          checked.set(root, !!state);
        }
        if (checked.get(root)) allow(!protectedObject(key.slice(root.length)));
      }
      if (this.metadata.delete(namespace, names)) this.broadcast(namespace);
      await this.schedule();
      return true;
    } catch (error) {
      if (error instanceof ProtocolError) return false;
      throw error;
    }
  }
  list(namespace: string, prefix: string, after: string, limit: number) {
    return this.metadata.list(namespace, prefix, after, limit);
  }
  async changes(namespace: string, cursor: string, limit: number) {
    this.metadata.prune(Date.now() - this.config.retentionMs);
    const result = this.metadata.changes(namespace, cursor, limit);
    await this.schedule();
    return result;
  }
  async acquire(namespace: string, key: string) {
    const object = this.metadata.acquire(namespace, key);
    await this.schedule();
    return object;
  }
  async release(lease: string): Promise<void> {
    this.metadata.release(lease);
    await this.schedule();
  }

  async fetch(request: Request): Promise<Response> {
    if (new URL(request.url).search) return failure(400, "invalid_socket_query");
    if (request.headers.get("Upgrade")?.toLowerCase() !== "websocket")
      return failure(400, "invalid_socket_upgrade");
    if (this.sockets().length >= this.config.maxConnections)
      return failure(503, "connection_limit");
    const pair = new WebSocketPair();
    const now = Date.now(),
      token = bearer(request.headers);
    const attachment: Attachment = {
      authenticated: false,
      lastActivityAt: now,
      nextPingAt: now + this.config.heartbeatMs,
      authDeadline: now + this.config.authTimeoutMs,
      closed: false,
      ...(token === undefined ? {} : { credentialDigest: this.auth.digest(token) }),
    };
    this.ctx.acceptWebSocket(pair[1]);
    pair[1].serializeAttachment(attachment);
    await this.schedule();
    return new Response(null, { status: 101, webSocket: pair[0] });
  }
  async webSocketMessage(socket: WebSocket, message: string | ArrayBuffer): Promise<void> {
    const attachment = this.attachment(socket);
    if (attachment.closed) return;
    let frame: unknown;
    try {
      if (typeof message !== "string" || new TextEncoder().encode(message).length > 4096)
        throw new Error();
      frame = JSON.parse(message);
      if (!record(frame)) throw new Error();
      if (!attachment.authenticated) {
        if (
          Date.now() >= attachment.authDeadline ||
          frame.type !== "auth" ||
          typeof frame.namespace !== "string"
        )
          throw new Error();
        const allowed =
          attachment.credentialDigest !== undefined
            ? this.auth.authorizeDigest(attachment.credentialDigest, frame.namespace)
            : typeof frame.token === "string" && this.auth.authorize(frame.token, frame.namespace);
        if (!allowed) {
          log("socket_rejected", "unauthorized", 1008);
          this.close(socket, 1008, "unauthorized");
          await this.schedule();
          return;
        }
        attachment.authenticated = true;
        attachment.namespace = frame.namespace;
        delete attachment.credentialDigest;
        attachment.lastActivityAt = Date.now();
        attachment.nextPingAt = Date.now() + this.config.heartbeatMs;
        socket.serializeAttachment(attachment);
        this.send(socket, { type: "authenticated", heartbeatMs: this.config.heartbeatMs });
      } else {
        if (frame.type !== "pong") throw new Error();
        attachment.lastActivityAt = Date.now();
        socket.serializeAttachment(attachment);
      }
    } catch {
      log("socket_rejected", "invalid_frame", 1008);
      this.close(socket, 1008, "invalid_frame");
    }
    await this.schedule();
  }
  async webSocketClose(socket: WebSocket, code: number): Promise<void> {
    this.close(socket, [1000, 1001, 1008, 1013].includes(code) ? code : 1000, "closed");
    await this.schedule();
  }
  async webSocketError(socket: WebSocket): Promise<void> {
    this.close(socket, 1013, "resubscribe_required");
    await this.schedule();
  }

  async alarm(): Promise<void> {
    const now = Date.now();
    for (const socket of this.sockets()) {
      const attachment = this.attachment(socket);
      if (!attachment.authenticated && now >= attachment.authDeadline)
        this.close(socket, 1008, "authentication_required");
      else if (attachment.authenticated) {
        if (now - attachment.lastActivityAt >= this.config.idleTimeoutMs)
          this.close(socket, 1008, "idle_timeout");
        else {
          if (now >= attachment.nextPingAt) {
            attachment.nextPingAt = now + this.config.heartbeatMs;
            socket.serializeAttachment(attachment);
            if (!this.send(socket, { type: "ping" })) continue;
          }
          if (attachment.changeQueued && now >= (attachment.nextChangeAt ?? 0))
            this.notify(socket, attachment, now);
        }
      }
    }
    this.metadata.prune(now - this.config.retentionMs);
    this.metadata.expire(now);
    expireScans(this.metadata.sql, now);
    try {
      const blobs = this.metadata.garbageBatch();
      if (blobs.length) {
        await this.env.BLOBS.delete(blobs);
        this.metadata.forget(blobs);
      }
    } catch {
      log("gc_retry", "storage_unavailable", 500);
    }
    await this.schedule();
  }
}
