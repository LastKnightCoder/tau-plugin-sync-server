import { afterAll, beforeAll, expect, it, vi } from "vitest";
import { spawn, execFile } from "node:child_process";
import { promisify } from "node:util";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { createServer } from "node:net";
import { peer } from "@tau-e2e/fixture";
import { PluginSyncSessions } from "@tau-e2e/sessions";
import { PluginWebSocketService } from "@tau-e2e/sockets";
import { PluginHost, createMemoryStorage } from "@tau/plugins/host";
import { RendererSyncRegistry } from "@tau/plugins/provider-host";
import { createBridgeWebSocket } from "@tau/plugins/websocket-bridge";
import { AutomaticReplicaSync, bytesHash } from "@tau/database-replication/transport";
import { ReplicaProviderSession } from "@tau/database-replication/provider-session";
import { defaultReplicaSyncConfiguration } from "@tau/database-replication/schedule";
import definition from "../src/index";

vi.mock("electron", () => ({ app: { getVersion: () => "0.75.2" } }));
let directory: string,
  url: string,
  server: ReturnType<typeof spawn>,
  logs = "";
const token = "engine-canary-token-" + "x".repeat(40);
const native = new PluginWebSocketService();
const clients: { close(): Promise<void> }[] = [];
const urls: string[] = [];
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
  directory = await mkdtemp(join(tmpdir(), "tau-real-engines-"));
  await promisify(execFile)(
    "go",
    ["build", "-o", join(directory, "server"), "./cmd/tau-sync-server"],
    {
      cwd: fileURLToPath(new URL("../server", import.meta.url)),
      env: { ...process.env, CGO_ENABLED: "0" },
    }
  );
  const listener = createServer();
  await new Promise<void>(resolve => listener.listen(0, "127.0.0.1", resolve));
  const address = listener.address();
  if (!address || typeof address === "string") throw new Error("port unavailable");
  const port = address.port;
  await new Promise<void>((resolve, reject) =>
    listener.close(error => (error ? reject(error) : resolve()))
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
});
afterAll(async () => {
  for (const client of clients.reverse()) await client.close();
  if (server && server.exitCode === null) {
    const done = new Promise<void>(resolve => server.once("exit", () => resolve()));
    server.kill("SIGTERM");
    await done;
  }
  if (directory) await rm(directory, { recursive: true, force: true });
  expect(logs).not.toContain(token);
  expect(logs).not.toContain("engine-business-canary");
  expect(
    urls.every(value => !value.includes(token) && !/[?&](token|access_token)=/.test(value))
  ).toBe(true);
  vi.unstubAllGlobals();
});
async function client(store: Awaited<ReturnType<typeof peer>>, owner: number) {
  const registry = new RendererSyncRegistry();
  let offline = false,
    opens = 0,
    connected = 0,
    lastState = "",
    reorder = false;
  let release: (() => void) | undefined, held: string | undefined, second: string | undefined;
  const reordered = new Promise<void>(resolve => {
    release = resolve;
  });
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
    const address = String(input);
    urls.push(address);
    if (reorder && init?.method === "PUT" && address.includes("/events/")) {
      if (!held) {
        held = decodeURIComponent(new URL(address).pathname.split("/v1/objects/")[1]);
        await reordered;
      } else if (!second) {
        second = decodeURIComponent(new URL(address).pathname.split("/v1/objects/")[1]);
        const response = await fetch(input, init);
        release?.();
        return response;
      }
    }
    return fetch(input, init);
  };
  const host = new PluginHost({
    workspaceId: `client-${owner}`,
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
    async (_owner, request) => {
      if (request.kind === "open") opens++;
      return registry.execute(request);
    }
  );
  const stop = registry.onEvent(event => {
    if (event.type === "state") {
      lastState = event.state;
      if (event.state === "connected") connected++;
    }
    sessions.acceptEvent(owner, event);
  });
  const provider = new ReplicaProviderSession(() =>
    sessions.openReplica(owner, definition.id, { url, token }, store.configuration)
  );
  const sync = new AutomaticReplicaSync(
    store,
    provider,
    1,
    undefined,
    undefined,
    undefined,
    undefined,
    undefined,
    undefined,
    { ...defaultReplicaSyncConfiguration, pollIntervalMs: 60_000, syncOnForeground: false }
  );
  const close = async () => {
    await sync.stop();
    await provider.close();
    stop();
    native.releaseOwner(owner);
    await host.dispose();
    store.close();
  };
  clients.push({ close });
  await sync.start({ foreground: false });
  await vi.waitFor(() => expect(connected).toBe(1), { timeout: 5000 });
  return {
    sync,
    store,
    provider,
    registry,
    counts: () => ({ opens, connected, lastState }),
    disconnect() {
      offline = true;
      native.releaseOwner(owner);
    },
    reconnect() {
      offline = false;
    },
    reorder() {
      reorder = true;
    },
    order: () => ({ held, second }),
    visible: () => store.driver.db.prepare("SELECT title,body FROM notes ORDER BY title").all(),
  };
}

it("真实插件、桌面桥与双引擎在轮询前收敛，断线漏推和乱序并发可补偿，大字段及删除完整可读", async () => {
  const source = await peer(),
    target = await peer(source.checkpoint());
  const a = await client(source, 101),
    b = await client(target, 202);
  await vi.waitFor(
    () => expect([a.sync.status.phase, b.sync.status.phase]).toEqual(["idle", "idle"]),
    { timeout: 5000 }
  );
  const began = Date.now();
  source.write(db =>
    db.exec("INSERT INTO notes(title,body)VALUES('original','engine-business-canary')")
  );
  await vi.waitFor(
    () => expect(b.visible()).toEqual([{ title: "original", body: "engine-business-canary" }]),
    { timeout: 5000 }
  );
  expect(Date.now() - began).toBeLessThan(60_000);
  b.disconnect();
  await vi.waitFor(() => expect(b.counts().lastState).toBe("reconnecting"));
  source.write(db => db.exec("UPDATE notes SET body='concurrent-a'"));
  target.write(db => db.exec("UPDATE notes SET title='concurrent-b'"));
  await vi.waitFor(
    () => expect(a.visible()).toEqual([{ title: "concurrent-b", body: "concurrent-a" }]),
    { timeout: 5000 }
  );
  await vi.waitFor(() => expect(b.sync.status.phase).toBe("idle"), { timeout: 5000 });
  const probe = a.registry.list()[0].definition.create({ url, token });
  const beforeBatch = await probe.listChanges!();
  a.reorder();
  for (let n = 0; n < 5; n++)
    source.write(db => db.prepare("INSERT INTO folders(title)VALUES(?)").run(`missed-${n}`));
  await vi.waitFor(() => expect(a.order().second).toBeTypeOf("string"), { timeout: 5000 });
  await vi.waitFor(() => expect(a.sync.status.phase).toBe("idle"), { timeout: 5000 });
  expect(target.driver.db.prepare("SELECT title FROM folders").all()).toEqual([]);
  const batch = await probe.listChanges!(beforeBatch.cursor);
  const paths = batch.changes.map(change => change.path);
  expect(paths.indexOf(a.order().second!)).toBeGreaterThanOrEqual(0);
  expect(paths.indexOf(a.order().held!)).toBeGreaterThan(paths.indexOf(a.order().second!));
  b.reconnect();
  await vi.waitFor(() => expect(b.counts().connected).toBe(2), { timeout: 6000 });
  await vi.waitFor(
    () =>
      expect(
        target.driver.db.prepare("SELECT title FROM folders ORDER BY title").pluck().all()
      ).toEqual(Array.from({ length: 5 }, (_, n) => `missed-${n}`)),
    { timeout: 5000 }
  );
  expect(b.visible()).toEqual(a.visible());
  expect(b.counts().opens).toBe(1);
  const large = "engine-business-canary" + "x".repeat(2 * 1024 * 1024);
  source.write(db => db.prepare("UPDATE notes SET body=?").run(large));
  await vi.waitFor(
    () => expect(target.driver.db.prepare("SELECT body FROM notes").pluck().get()).toBe(large),
    { timeout: 7000 }
  );
  await vi.waitFor(
    () =>
      expect(target.frames().map(bytesHash).sort()).toEqual(source.frames().map(bytesHash).sort()),
    { timeout: 5000 }
  );
  expect(
    (await probe.listFiles(a.sync.libraryRoot)).some(file => file.path.includes("/fields/"))
  ).toBe(true);
  const temporary = `${a.sync.libraryRoot}validation/temporary.bin`;
  await a.provider.putImmutable(temporary, new Uint8Array([0, 255, 8]));
  expect(await a.provider.get(temporary)).toEqual(new Uint8Array([0, 255, 8]));
  expect(await a.provider.deleteObjects!([temporary])).toEqual({ deleted: [temporary] });
  expect(await a.provider.get(temporary)).toBeUndefined();
}, 30_000);
