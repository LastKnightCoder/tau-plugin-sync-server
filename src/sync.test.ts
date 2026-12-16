import { afterAll, beforeAll, expect, it, vi } from "vitest";
import { spawn, execFile } from "node:child_process";
import { createHash, randomBytes } from "node:crypto";
import { promisify } from "node:util";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { createServer } from "node:net";
import WebSocket from "ws";
import type { PluginWebSocket, SyncWatchState } from "@tau/plugins";
import { createSyncServerProvider } from "./sync";

let directory: string,
  url: string,
  server: ReturnType<typeof spawn>,
  logs = "";
const token = "integration-token-canary-" + "x".repeat(32);
const sockets = new Set<WebSocket>();
const network: PluginWebSocket = {
  connect(address, protocols, options) {
    const socket = new WebSocket(address, protocols, { headers: options?.headers });
    sockets.add(socket);
    const abort = () => socket.terminate();
    options?.signal?.addEventListener("abort", abort, { once: true });
    socket.once("close", () => {
      sockets.delete(socket);
      options?.signal?.removeEventListener("abort", abort);
    });
    return socket as unknown as globalThis.WebSocket;
  },
};
beforeAll(async () => {
  directory = await mkdtemp(join(tmpdir(), "tau-sync-plugin-"));
  await promisify(execFile)(
    "go",
    ["build", "-o", join(directory, "server"), "./cmd/tau-sync-server"],
    {
      cwd: fileURLToPath(new URL("../server", import.meta.url)),
      env: { ...process.env, CGO_ENABLED: "0" },
    }
  );
  const probe = createServer();
  await new Promise<void>(resolve => probe.listen(0, "127.0.0.1", resolve));
  const address = probe.address();
  if (!address || typeof address === "string") throw new Error("test port unavailable");
  const port = address.port;
  await new Promise<void>((resolve, reject) =>
    probe.close(error => (error ? reject(error) : resolve()))
  );
  url = `http://127.0.0.1:${port}/`;
  server = spawn(join(directory, "server"), [], {
    env: {
      ...process.env,
      TAU_SYNC_ADDR: `127.0.0.1:${port}`,
      TAU_SYNC_DATA_DIR: join(directory, "data"),
      TAU_SYNC_TOKEN: token,
      TAU_SYNC_TOKENS: "",
      TAU_SYNC_RATE_LIMIT: "10000",
    },
    stdio: ["ignore", "pipe", "pipe"],
  });
  server.stdout?.on("data", bytes => {
    logs += String(bytes);
  });
  server.stderr?.on("data", bytes => {
    logs += String(bytes);
  });
  await vi.waitFor(async () => expect((await fetch(new URL("readyz", url))).status).toBe(200), {
    timeout: 15_000,
  });
}, 60_000);
afterAll(async () => {
  for (const socket of sockets) socket.terminate();
  if (server && server.exitCode === null) {
    const exited = new Promise<void>(resolve => server.once("exit", () => resolve()));
    server.kill("SIGTERM");
    await exited;
  }
  if (directory) await rm(directory, { recursive: true, force: true });
  expect(logs).not.toContain(token);
  expect(logs).not.toContain("private-content-canary");
});
const provider = (namespace = "default") =>
  createSyncServerProvider({ url, token, namespace }, fetch, network);

it("本轮证明绑定挑战、对象名和完整字节，旧服务的 ETag 不充当证明", async () => {
  const client = provider();
  const name = "proof/资料.bin";
  const bytes = randomBytes(100_000);
  await client.uploadFile(name, bytes);
  for (const nonce of [randomBytes(32).toString("hex"), randomBytes(32).toString("hex")]) {
    const expected = createHash("sha256")
      .update(`tau-object-v1\n${nonce}\n${name}\n`)
      .update(bytes)
      .digest("hex");
    expect(await client.proveObject(name, nonce)).toBe(expected);
    const batch = [
      { name: "proof/missing", nonce: randomBytes(32).toString("hex") },
      { name, nonce },
    ];
    expect(await client.proveObjects(batch)).toEqual([null, expected]);
    const legacy = createSyncServerProvider(
      { url, token },
      async () => new Response(null, { headers: { ETag: expected } }),
      network
    );
    expect(await legacy.proveObject(name, nonce)).toBeNull();
  }
});

it("旧服务不支持批量时仍可单页挑战，重复或跨请求回执整批失效", async () => {
  const challenges = ["a", "b"].map(name => ({ name, nonce: randomBytes(32).toString("hex") }));
  const proof = randomBytes(32).toString("hex");
  const replies = [
    new Response(null, { status: 404 }),
    new Response(null, { headers: { "X-Tau-Proof": proof } }),
  ];
  const old = createSyncServerProvider({ url, token }, async () => replies.shift()!, network);
  expect(await old.proveObjects(challenges)).toBeNull();
  expect(await old.proveObject("a", challenges[0].nonce)).toBe(proof);
  for (const names of [
    ["a", "a"],
    ["a", "foreign"],
  ]) {
    const bad = createSyncServerProvider(
      { url, token },
      async () => Response.json({ proofs: names.map(name => ({ name, proof })) }),
      network
    );
    expect(await bad.proveObjects(challenges)).toBeNull();
  }
});

it("真实服务保持二进制与不可变创建语义，分页完整并批量删除明确对象", async () => {
  const client = provider();
  const bytes = new Uint8Array(2 * 1024 * 1024 + 13);
  for (let n = 0; n < bytes.length; n++) bytes[n] = n % 251;
  expect(await client.createFileIfAbsent("binary/large.bin", bytes)).toBe(true);
  expect(await client.createFileIfAbsent("binary/large.bin", new Uint8Array([2]))).toBe(false);
  expect(await client.downloadFile("binary/large.bin")).toEqual(bytes);
  expect(await client.fileExists("binary/large.bin")).toBe(true);
  for (let n = 0; n < 260; n++)
    await client.uploadFile(`pages/${String(n).padStart(4, "0")}.bin`, new Uint8Array([n % 256]));
  const files = await client.listFiles("pages/");
  expect(files.map(file => file.path)).toEqual(
    Array.from({ length: 260 }, (_, n) => `pages/${String(n).padStart(4, "0")}.bin`)
  );
  expect(await client.deleteObjects(["binary/large.bin", "pages/0000.bin"])).toEqual({
    deleted: ["binary/large.bin", "pages/0000.bin"],
  });
  expect(await client.fileExists("binary/large.bin")).toBe(false);
  expect(await client.fileExists("pages/0001.bin")).toBe(true);
});

it("首帧鉴权确认后发轻量信号，断线自动重连且 connected 可触发补偿读取", async () => {
  const client = provider(),
    controller = new AbortController();
  let signals = 0,
    connections = 0;
  const states: SyncWatchState[] = [];
  const head = await client.listChanges();
  const watch = client.watch({
    signal: controller.signal,
    onChange() {
      signals++;
    },
    onState(state) {
      states.push(state);
      if (state === "connected") connections++;
    },
  });
  try {
    await vi.waitFor(() => expect(connections).toBe(1));
    await client.uploadFile(
      "live/private-content-canary",
      new TextEncoder().encode("private-content-canary")
    );
    await vi.waitFor(() => expect(signals).toBeGreaterThan(0));
    const first = await client.listChanges(head.cursor);
    expect(first.changes).toEqual([{ path: "live/private-content-canary", type: "put" }]);
    for (const socket of sockets) socket.terminate();
    await vi.waitFor(() => expect(states.at(-1)).toBe("reconnecting"));
    await client.uploadFile("live/offline-a", new Uint8Array([1]));
    await client.uploadFile("live/offline-b", new Uint8Array([2]));
    await vi.waitFor(() => expect(connections).toBe(2), { timeout: 5000 });
    const resumed = await client.listChanges(first.cursor);
    expect(resumed.changes).toEqual([
      { path: "live/offline-a", type: "put" },
      { path: "live/offline-b", type: "put" },
    ]);
  } finally {
    controller.abort();
    await watch.close();
  }
  await vi.waitFor(() => expect(sockets.size).toBe(0));
}, 10_000);

it("拒绝越权空间与不安全配置，错误不回显访问令牌", async () => {
  await expect(provider("forbidden").listFiles()).rejects.toThrow("SYNC_HTTP_401");
  for (const address of [
    "http://public.example/",
    `https://example.com/?token=${token}`,
    "https://user:password@example.com/",
  ])
    expect(() => createSyncServerProvider({ url: address, token }, fetch, network)).toThrow(
      "SYNC_SERVER_URL_REQUIRES_TLS"
    );
  await expect(provider().downloadFile("missing")).rejects.toThrow("SYNC_HTTP_404");
  const untrusted = createSyncServerProvider(
    { url, token },
    async () => new Response(`invalid-${token}`),
    network
  );
  await expect(untrusted.listChanges()).rejects.toThrow(/^SYNC_RESPONSE_INVALID$/);
});

// 公网 8 MiB 附件持续有进展时，固定 30 秒控制请求期限曾令冷启动永久重试。
it("大对象响应越过控制请求期限后仍可完整接收", async () => {
  vi.useFakeTimers();
  const timeout = vi.spyOn(AbortSignal, "timeout").mockImplementation(milliseconds => {
    const controller = new AbortController();
    setTimeout(
      () => controller.abort(new DOMException("Transfer timed out", "TimeoutError")),
      milliseconds
    );
    return controller.signal;
  });
  try {
    const fetcher: typeof fetch = async (_input, init) =>
      new Response(
        new ReadableStream<Uint8Array>({
          start(controller) {
            init?.signal?.addEventListener("abort", () => controller.error(init.signal?.reason), {
              once: true,
            });
            setTimeout(() => {
              if (init?.signal?.aborted) return;
              controller.enqueue(new Uint8Array([0, 255, 128]));
              controller.close();
            }, 45_000);
          },
        })
      );
    const client = createSyncServerProvider({ url, token }, fetcher, network);
    const received = client.downloadFile("slow/chunk.bin").then(
      value => ({ value }),
      error => ({ error })
    );
    await vi.advanceTimersByTimeAsync(45_000);
    expect(await received).toEqual({ value: new Uint8Array([0, 255, 128]) });
  } finally {
    timeout.mockRestore();
    vi.clearAllTimers();
    vi.useRealTimers();
  }
});
