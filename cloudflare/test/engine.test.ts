import { afterAll, beforeAll, expect, it, vi } from "vitest";
import { spawn } from "node:child_process";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { randomBytes, randomUUID, createHash } from "node:crypto";
import { createServer } from "node:net";
import { peer, ordinary, closeTableReferencePeers } from "@tau-e2e/business";
import { PluginSyncSessions } from "@tau-e2e/sessions";
import { PluginWebSocketService } from "@tau-e2e/sockets";
import { managedReplicaDatabase } from "@tau-e2e/managed";
import { ReplicaResourceFiles } from "@tau-e2e/resources";
import TodoItemTable from "@tau-e2e/todo";
import TodoGroupTable from "@tau-e2e/groups";
import EbookTable from "@tau-e2e/ebook";
import { PluginHost, createMemoryStorage } from "@tau/plugins/host";
import { RendererSyncRegistry } from "@tau/plugins/provider-host";
import { createBridgeWebSocket } from "@tau/plugins/websocket-bridge";
import { AutomaticReplicaSync, bytesHash } from "@tau/database-replication/transport";
import { ReplicaProviderSession } from "@tau/database-replication/provider-session";
import { defaultReplicaSyncConfiguration } from "@tau/database-replication/schedule";
import definition from "../../src/index";

vi.mock("electron", () => ({
  app: { getVersion: () => "0.77.0" },
  BrowserWindow: { getAllWindows: () => [] },
}));
let directory: string,
  url: string,
  server: ReturnType<typeof spawn>,
  logs = "";
const token = "local-engine-only-" + randomBytes(32).toString("hex");
const native = new PluginWebSocketService();
const clients: { close(): Promise<void> }[] = [];
const hash = (bytes: Uint8Array) => createHash("sha256").update(bytes).digest("hex");

beforeAll(async () => {
  if (typeof CloseEvent === "undefined")
    vi.stubGlobal(
      "CloseEvent",
      class extends Event {
        code: number;
        reason: string;
        wasClean: boolean;
        constructor(type: string, value: CloseEventInit) {
          super(type);
          this.code = value.code ?? 0;
          this.reason = value.reason ?? "";
          this.wasClean = value.wasClean ?? false;
        }
      }
    );
  directory = await mkdtemp(join(tmpdir(), "tau-cloudflare-engines-"));
  const listener = createServer();
  await new Promise<void>(resolve => listener.listen(0, "127.0.0.1", resolve));
  const address = listener.address();
  if (!address || typeof address === "string") throw new Error("port unavailable");
  const port = address.port;
  await new Promise<void>((resolve, reject) =>
    listener.close(error => (error ? reject(error) : resolve()))
  );
  url = `http://127.0.0.1:${port}/`;
  await writeFile(join(directory, ".dev.vars"), `TAU_SYNC_TOKEN=${token}\n`, { mode: 0o600 });
  await writeFile(
    join(directory, "wrangler.toml"),
    `
name = "tau-sync-local-e2e"
main = ${JSON.stringify(fileURLToPath(new URL("../src/index.ts", import.meta.url)))}
compatibility_date = "2026-12-01"
compatibility_flags = ["nodejs_compat"]
workers_dev = false
[[r2_buckets]]
binding = "BLOBS"
bucket_name = "tau-sync-e2e"
[[durable_objects.bindings]]
name = "HUB"
class_name = "SyncHub"
[[migrations]]
tag = "v1"
new_sqlite_classes = ["SyncHub"]
[vars]
TAU_SYNC_RATE_LIMIT = "100000"
[observability]
enabled = false
`
  );
  server = spawn(
    process.execPath,
    [
      fileURLToPath(new URL("../node_modules/wrangler/bin/wrangler.js", import.meta.url)),
      "dev",
      "--local",
      "--config",
      join(directory, "wrangler.toml"),
      "--port",
      String(port),
      "--persist-to",
      join(directory, "state"),
      "--log-level",
      "error",
    ],
    {
      cwd: directory,
      env: {
        ...process.env,
        WRANGLER_SEND_METRICS: "false",
        WRANGLER_LOG_PATH: join(directory, "wrangler.log"),
      },
      stdio: ["ignore", "pipe", "pipe"],
    }
  );
  server.stdout?.on("data", bytes => {
    logs += String(bytes);
  });
  server.stderr?.on("data", bytes => {
    logs += String(bytes);
  });
  await vi.waitFor(
    async () => {
      if (server.exitCode !== null) throw new Error(`wrangler exited: ${logs}`);
      expect((await fetch(new URL("readyz", url))).status).toBe(200);
    },
    { timeout: 30_000 }
  );
});
afterAll(async () => {
  for (const client of clients.splice(0).reverse()) await client.close();
  await closeTableReferencePeers();
  if (server && server.exitCode === null) {
    const done = new Promise<void>(resolve => server.once("exit", () => resolve()));
    server.kill("SIGTERM");
    await done;
  }
  if (directory) await rm(directory, { recursive: true, force: true });
  expect(logs).not.toContain(token);
  vi.unstubAllGlobals();
});

async function client(store: Awaited<ReturnType<typeof peer>>, owner: number) {
  const registry = new RendererSyncRegistry();
  let offline = false,
    connected = 0,
    signals = 0,
    lastState = "";
  const requests: { method: string; path: string }[] = [];
  const websocket = createBridgeWebSocket({
    async open(id, request) {
      if (offline) throw new Error("test socket disconnected");
      return native.open(owner, id, request);
    },
    send: (id, message) => native.send(owner, id, message),
    receive: id => native.receive(owner, id),
    close: async (id, code, reason) => native.close(owner, id, code, reason),
    dispose: async id => native.dispose(owner, id),
  });
  const fetcher: typeof fetch = async (input, init) => {
    const address = new URL(String(input));
    expect(address.searchParams.has("token")).toBe(false);
    requests.push({ method: init?.method ?? "GET", path: address.pathname });
    return fetch(input, init);
  };
  const host = new PluginHost({
    workspaceId: `cloudflare-${owner}`,
    storage: createMemoryStorage(),
    sync: registry,
    websocket,
    fetch: fetcher,
    settings: { register: () => ({ dispose() {} }) },
  });
  host.registerTrusted(definition);
  await host.enable(definition.id);
  const sessions = new PluginSyncSessions(
    async () => undefined,
    async (_owner, request) => registry.execute(request)
  );
  const stop = registry.onEvent(event => {
    if (event.type === "state") {
      lastState = event.state;
      if (event.state === "connected") connected++;
    } else if (event.type === "change") signals++;
    sessions.acceptEvent(owner, event);
  });
  const provider = new ReplicaProviderSession(() =>
    sessions.openReplica(owner, definition.id, { url, token }, store.configuration)
  );
  const resources = new ReplicaResourceFiles(
    store,
    join(directory, `resources-${owner}`),
    provider
  );
  const sync = new AutomaticReplicaSync(
    store,
    provider,
    1,
    undefined,
    check => resources.sync(check),
    undefined,
    undefined,
    undefined,
    undefined,
    { ...defaultReplicaSyncConfiguration, pollIntervalMs: 300_000, syncOnForeground: false }
  );
  clients.push({
    async close() {
      await sync.stop();
      await provider.close();
      stop();
      native.releaseOwner(owner);
      await host.dispose();
    },
  });
  await sync.start({ foreground: false });
  await vi.waitFor(() => expect(connected).toBe(1), { timeout: 10_000 });
  return {
    sync,
    provider,
    resources,
    requests,
    probe: registry.list()[0].definition.create({ url, token }),
    counts: () => ({ connected, signals, lastState }),
    disconnect() {
      offline = true;
      native.releaseOwner(owner);
    },
    reconnect() {
      offline = false;
    },
    visible: () =>
      store.driver.db.prepare("SELECT title FROM todo_item ORDER BY title").pluck().all(),
  };
}

it("unmodified Tau engines converge over real Worker HTTP/WS before polling and recover missed changes plus an attachment", async () => {
  const identity = { source: randomUUID(), epoch: "cloudflare-e2e" };
  const source = await peer(
    "client-a",
    undefined,
    join(directory, "a.db"),
    { fail: false },
    false,
    { operation: { scope: "local" } },
    identity
  );
  const target = await peer(
    "client-b",
    source.checkpoint(),
    join(directory, "b.db"),
    { fail: false },
    false,
    { operation: { scope: "local" } },
    identity
  );
  const a = await client(source, 101),
    b = await client(target, 202);
  await vi.waitFor(
    () => expect([a.sync.status.phase, b.sync.status.phase]).toEqual(["idle", "idle"]),
    { timeout: 10_000 }
  );
  const db = ordinary(managedReplicaDatabase(source));
  const group = TodoGroupTable.createGroup(db, { title: "cloudflare" });
  if (!group) throw new Error("group unavailable");
  TodoItemTable.createItem(db, { title: "live", groupId: group.id });
  await vi.waitFor(() => expect(b.visible()).toEqual(["live"]), { timeout: 7000 });
  expect(b.counts().signals).toBeGreaterThan(0);
  // The edit is visible before the peers finish publishing their batched watermarks.
  await vi.waitFor(
    () => expect([a.sync.status.phase, b.sync.status.phase]).toEqual(["idle", "idle"]),
    { timeout: 10_000 }
  );
  b.disconnect();
  await vi.waitFor(() => expect(b.counts().lastState).toBe("reconnecting"));
  const checkpoint = await a.probe.listChanges!();
  await Promise.all(
    Array.from({ length: 6 }, (_, n) =>
      Promise.resolve().then(() =>
        TodoItemTable.createItem(db, { title: `offline-${n}`, groupId: group.id })
      )
    )
  );
  const attachment = randomBytes(9 * 1024 * 1024 + 173);
  const original = join(directory, "attachment.bin");
  await writeFile(original, attachment);
  const reference = await a.resources.importFile(original);
  EbookTable.createEbook(db, {
    isLocal: true,
    fileName: "attachment.bin",
    filePath: reference,
    remoteUrl: "",
    title: "attachment",
    tags: [],
  });
  await vi.waitFor(() => expect(a.sync.status.phase).toBe("idle"), { timeout: 15_000 });
  await vi.waitFor(
    async () =>
      expect((await a.probe.listChanges!(checkpoint.cursor)).changes.length).toBeGreaterThan(1),
    { timeout: 10_000 }
  );
  expect(b.visible()).toEqual(["live"]);
  const beforeReconnect = b.requests.length;
  b.reconnect();
  await vi.waitFor(() => expect(b.counts().connected).toBe(2), { timeout: 7000 });
  await vi.waitFor(() => expect(b.visible()).toEqual(a.visible()), { timeout: 10_000 });
  expect(b.requests.slice(beforeReconnect).some(request => request.path === "/v1/changes")).toBe(
    true
  );
  await vi.waitFor(
    () =>
      expect(target.driver.db.prepare("SELECT file_path FROM ebooks").pluck().get()).toBe(
        reference
      ),
    { timeout: 10_000 }
  );
  const restored = await b.resources.resolve(reference);
  expect(restored).toBeTypeOf("string");
  const downloaded = await readFile(restored!);
  expect(hash(downloaded)).toBe(hash(attachment));
  expect(Buffer.compare(downloaded, attachment)).toBe(0);
  await vi.waitFor(
    () =>
      expect(target.frames().map(bytesHash).sort()).toEqual(source.frames().map(bytesHash).sort()),
    { timeout: 10_000 }
  );
  const temporary = ["probe/a.bin", "probe/b.bin"].map(key => `${a.sync.libraryRoot}${key}`);
  await Promise.all(
    temporary.map((key, n) => a.provider.putImmutable(key, new Uint8Array([n, 255])))
  );
  const deletionHead = await b.probe.listChanges!();
  expect(await a.provider.deleteObjects!(temporary)).toEqual({ deleted: temporary });
  expect(await Promise.all(temporary.map(key => b.provider.get(key)))).toEqual([
    undefined,
    undefined,
  ]);
  const deleted = await b.probe.listChanges!(deletionHead.cursor);
  expect(
    deleted.changes.filter(change => temporary.includes(change.path)).map(change => change.type)
  ).toEqual(["delete", "delete"]);
  expect(a.sync.configuration.pollIntervalMs).toBe(300_000);
  expect(b.sync.configuration.pollIntervalMs).toBe(300_000);
  expect(target.outcomes().filter(outcome => outcome.status !== "applied")).toEqual([]);
  expect(b.visible()).toEqual(a.visible());
});
