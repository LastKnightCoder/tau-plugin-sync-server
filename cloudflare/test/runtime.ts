import { build } from "esbuild";
import { fileURLToPath } from "node:url";
import { Miniflare, Log, LogLevel, convertV4MiniflareOptions } from "miniflare";
import type { Variables } from "../src/config";

export const token = "test-only-default-token-" + "x".repeat(32);
export const otherToken = "test-only-isolated-token-" + "y".repeat(32);
let bundle: string | undefined;

export async function runtime(variables: Variables = {}) {
  bundle ??= (
    await build({
      entryPoints: [fileURLToPath(new URL("worker.ts", import.meta.url).href)],
      bundle: true,
      define: { TAU_ARCHIVE_DIAGNOSTICS: "true" },
      write: false,
      format: "esm",
      platform: "neutral",
      target: "es2022",
      external: ["cloudflare:workers", "node:crypto", "node:zlib"],
    })
  ).outputFiles[0].text;
  const logs: string[] = [];
  class CapturedLog extends Log {
    override log(message: string) {
      logs.push(message);
    }
    override warn(message: string) {
      logs.push(message);
    }
    override error(message: Error | string) {
      logs.push(String(message));
    }
  }
  const mf = new Miniflare(
    convertV4MiniflareOptions({
      name: "tau-tests",
      modules: true,
      script: bundle,
      compatibilityDate: "2026-12-01",
      compatibilityFlags: ["nodejs_compat"],
      durableObjects: { HUB: { className: "TestHub", useSQLite: true } },
      r2Buckets: ["BLOBS"],
      log: new CapturedLog(LogLevel.DEBUG),
      bindings: {
        TAU_SYNC_TOKEN: token,
        TAU_SYNC_TOKENS: JSON.stringify({ [otherToken]: ["other"] }),
        TAU_SYNC_RATE_LIMIT: "100000",
        ...variables,
      },
    })
  );
  await mf.ready;
  const request = (
    path: string,
    init: NonNullable<Parameters<Miniflare["dispatchFetch"]>[1]> = {},
    namespace = "default",
    credential = token
  ) => {
    return mf.dispatchFetch(`http://localhost${path}`, {
      ...init,
      headers: {
        Authorization: `Bearer ${credential}`,
        "X-Tau-Namespace": namespace,
        ...init.headers,
      },
    });
  };
  const control = async <T = Record<string, unknown>[]>(command: object): Promise<T> =>
    (await (
      await mf.dispatchFetch("http://localhost/__control", {
        method: "POST",
        body: JSON.stringify(command),
      })
    ).json()) as T;
  const sql = (query: string, ...params: (string | number)[]) =>
    control({ action: "sql", sql: query, params });
  return { mf, logs, request, control, sql, bucket: await mf.getR2Bucket("BLOBS") };
}
