import worker from "../src/index";
import { hubName } from "../src/protocol";
import { SyncHub } from "../src/hub";
import type { Env } from "../src/config";

const applicationLogs: string[] = [];
const now = Date.now.bind(Date);
console.warn = (...values: unknown[]) => {
  applicationLogs.push(values.map(String).join(" "));
};

// Test-only transport faults and clock controls; this entrypoint is never deployed.
export class TestHub extends SyncHub {
  private readonly reads = new Map<string, number>();
  private readonly held = new Map<string, () => void>();
  private paused = new Set<string>();
  private failRead?: string;
  private failGarbage = false;
  private loseCommit = false;
  constructor(ctx: DurableObjectState, env: Env) {
    const bucket = env.BLOBS;
    let unavailable = () => false;
    let onRead: (key: string) => Promise<void>;
    super(ctx, {
      ...env,
      BLOBS: new Proxy(bucket, {
        get(target, property) {
          if (property === "get")
            return async (key: string, options?: R2GetOptions) => {
              await onRead(key);
              return target.get(key, options);
            };
          if (property === "delete")
            return async (keys: string | string[]) => {
              if (unavailable()) throw new Error("injected_transport_failure");
              return target.delete(keys);
            };
          const value = Reflect.get(target, property);
          return typeof value === "function" ? value.bind(target) : value;
        },
      }),
    });
    unavailable = () => this.failGarbage;
    onRead = async key => {
      if (!this.paused.has(key)) return;
      this.reads.set(key, (this.reads.get(key) ?? 0) + 1);
      if (!this.held.has(key)) await new Promise<void>(resolve => this.held.set(key, resolve));
      if (this.failRead === key) throw new Error("injected_transport_failure");
    };
  }
  override async put(...args: Parameters<SyncHub["put"]>) {
    const result = await super.put(...args);
    if (this.loseCommit) {
      this.loseCommit = false;
      throw new Error("injected_lost_commit_response");
    }
    return result;
  }
  override async fetch(request: Request): Promise<Response> {
    if (new URL(request.url).pathname !== "/__control") return super.fetch(request);
    const command = await request.json<{
      action: string;
      blobs?: string[];
      sql?: string;
      params?: (string | number)[];
      advanceMs?: number;
      namespace?: string;
      key?: string;
      lease?: string;
      enabled?: boolean;
    }>();
    switch (command.action) {
      case "holdReads":
        this.reads.clear();
        this.paused = new Set(command.blobs);
        this.failRead = undefined;
        break;
      case "readAttempts":
        return Response.json(Object.fromEntries(this.reads));
      case "releaseReads":
        this.failRead = command.key;
        this.paused.clear();
        for (const release of [...this.held.values()].reverse()) release();
        this.held.clear();
        break;
      case "advanceClock":
        Date.now = () => now() + (command.advanceMs ?? 0);
        break;
      case "logs":
        return Response.json(applicationLogs);
      case "sql":
        return Response.json(
          this.ctx.storage.sql.exec(command.sql ?? "SELECT 1", ...(command.params ?? [])).toArray()
        );
      case "acquire":
        return Response.json(await this.acquire(command.namespace ?? "default", command.key ?? ""));
      case "release":
        await this.release(command.lease ?? "");
        break;
      case "loseCommit":
        this.loseCommit = true;
        break;
      case "failGarbage":
        this.failGarbage = command.enabled ?? false;
        break;
      case "burst": {
        // Commit in the same turn so the burst fits one window regardless of HTTP latency.
        const uploads = await Promise.all(
          Array.from({ length: 66 }, () => this.beginUpload("default"))
        );
        await Promise.all(
          uploads.map((blob, index) =>
            this.put("default", `burst-${index}`, blob, 0, "", true, {
              automatic: false,
              device: "",
            })
          )
        );
        break;
      }
      case "alarm":
        for (const socket of this.ctx.getWebSockets()) {
          const data = socket.deserializeAttachment();
          if (command.namespace && data.namespace !== command.namespace) continue;
          data.lastActivityAt -= command.advanceMs ?? 0;
          data.authDeadline -= command.advanceMs ?? 0;
          data.nextPingAt = 0;
          socket.serializeAttachment(data);
        }
        await this.ctx.storage.deleteAlarm();
        await this.alarm();
        break;
      case "alarmAt":
        return Response.json(await this.ctx.storage.getAlarm());
      case "attachments":
        return Response.json(
          this.ctx.getWebSockets().map(socket => socket.deserializeAttachment())
        );
    }
    return Response.json({ ok: true });
  }
}

export default {
  fetch(request: Request, env: Env, ctx: ExecutionContext) {
    if (new URL(request.url).pathname === "/__logs") return Response.json(applicationLogs);
    if (new URL(request.url).pathname === "/__control")
      return env.HUB.get(env.HUB.idFromName(hubName)).fetch(request);
    return worker.fetch(request, env, ctx);
  },
};
