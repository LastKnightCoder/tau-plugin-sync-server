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
  private failGarbage = false;
  private loseCommit = false;
  constructor(ctx: DurableObjectState, env: Env) {
    const bucket = env.BLOBS;
    let unavailable = () => false;
    super(ctx, {
      ...env,
      BLOBS: new Proxy(bucket, {
        get(target, property) {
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
      sql?: string;
      params?: (string | number)[];
      advanceMs?: number;
      namespace?: string;
      key?: string;
      lease?: string;
      enabled?: boolean;
    }>();
    switch (command.action) {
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
