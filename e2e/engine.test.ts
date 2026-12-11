import { afterAll, afterEach, beforeAll, expect, it, vi } from "vitest";
import { spawn, execFile } from "node:child_process";
import { promisify } from "node:util";
import { mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { randomUUID } from "node:crypto";
import Database from "better-sqlite3";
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
import {
  peer as businessPeer,
  ordinary,
  createBody,
  closeTableReferencePeers,
} from "@tau-e2e/business";
import { prepareFlashcardQuestion } from "@tau-e2e/question";
import { createPluginRecordSdkHost } from "@tau-e2e/records";
import { managedReplicaDatabase } from "@tau-e2e/managed";
import { ReplicaResourceFiles } from "@tau-e2e/resources";
import CardTable from "@tau-e2e/card";
import ContentTable from "@tau-e2e/content";
import FlashcardTable from "@tau-e2e/flashcard";
import TodoItemTable from "@tau-e2e/todo";
import TodoGroupTable from "@tau-e2e/groups";
import { captureLibraryHistory } from "@tau-e2e/history";
import { HistoryResourceSets } from "@tau-e2e/inventory";
import { CollaborationLocalStore } from "@tau-e2e/cache";
import EbookTable from "@tau-e2e/ebook";

vi.mock("electron", () => ({
  app: { getVersion: () => "0.75.2" },
  BrowserWindow: { getAllWindows: () => [] },
}));
let directory: string,
  url: string,
  server: ReturnType<typeof spawn>,
  logs = "";
const token = "engine-canary-token-" + "x".repeat(40);
const native = new PluginWebSocketService();
const clients: { close(): Promise<void> }[] = [];
const urls: string[] = [];
async function startServer() {
  server = spawn(join(directory, "server"), [], {
    env: {
      ...process.env,
      TAU_SYNC_ADDR: new URL(url).host,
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
}
async function stopServer() {
  if (server && server.exitCode === null) {
    const done = new Promise<void>(resolve => server.once("exit", () => resolve()));
    server.kill("SIGTERM");
    await done;
  }
}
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
  await startServer();
});
afterEach(async () => {
  for (const client of clients.splice(0).reverse()) await client.close();
  await closeTableReferencePeers();
});
afterAll(async () => {
  await stopServer();
  if (directory) await rm(directory, { recursive: true, force: true });
  expect(logs).not.toContain(token);
  expect(logs).not.toContain("engine-business-canary");
  expect(logs).not.toContain(directory);
  expect(
    urls.every(value => !value.includes(token) && !/[?&](token|access_token)=/.test(value))
  ).toBe(true);
  vi.unstubAllGlobals();
});
async function client(store: Awaited<ReturnType<typeof peer>>, owner: number, cache?: string) {
  const registry = new RendererSyncRegistry();
  let offline = false,
    opens = 0,
    connected = 0,
    lastState = "",
    reorder = false,
    networkOffline = false,
    resets = 0,
    heldDownloads = 0,
    loseAcknowledgement = false;
  let downloadGate: Promise<void> | undefined, releaseDownloads: (() => void) | undefined;
  const requests: { method: string; path: string }[] = [];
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
    requests.push({ method: init?.method ?? "GET", path: new URL(address).pathname });
    if (networkOffline) throw new Error("test network disconnected");
    if (downloadGate && (init?.method ?? "GET") === "GET" && address.includes("/events/")) {
      heldDownloads++;
      await downloadGate;
    }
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
    const response = await fetch(input, init);
    if (loseAcknowledgement && init?.method === "PUT" && address.includes("/events/")) {
      loseAcknowledgement = false;
      await response.body?.cancel();
      throw new Error("test committed response lost");
    }
    if (new URL(address).pathname.endsWith("/changes") && response.ok) {
      const batch = (await response.clone().json()) as { resetRequired?: boolean };
      if (batch.resetRequired === true) resets++;
    }
    return response;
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
  const resources = cache ? new ReplicaResourceFiles(store, cache, provider) : undefined;
  const sync = new AutomaticReplicaSync(
    store,
    provider,
    1,
    undefined,
    resources ? check => resources.sync(check) : undefined,
    undefined,
    undefined,
    undefined,
    undefined,
    { ...defaultReplicaSyncConfiguration, pollIntervalMs: 300_000, syncOnForeground: false }
  );
  const close = async () => {
    downloadGate = undefined;
    releaseDownloads?.();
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
    resources,
    counts: () => ({
      opens,
      connected,
      lastState,
      resets,
      heldDownloads,
      requests: requests.length,
    }),
    requests,
    slowDownloads() {
      downloadGate = new Promise<void>(resolve => {
        releaseDownloads = resolve;
      });
    },
    resumeDownloads() {
      downloadGate = undefined;
      releaseDownloads?.();
    },
    loseAcknowledgement() {
      loseAcknowledgement = true;
    },
    network(available: boolean) {
      networkOffline = !available;
      offline = !available;
      if (!available) native.releaseOwner(owner);
    },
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

it.runIf(process.env.TAU_REALTIME_STRESS === "1")(
  "三端真实业务风暴在五分钟轮询前收敛，断网、丢回执、服务重启及游标裁剪后冷开零上传",
  async () => {
    const began = performance.now();
    const evidence = process.env.TAU_REALTIME_STRESS_REPORT_DIR ?? join(directory, "evidence");
    await mkdir(evidence, { recursive: true });
    const identity = { source: randomUUID(), epoch: "storm" };
    const actors = ["desktop-a", "desktop-b", "mobile-c"];
    const files = actors.map(actor => join(directory, `${actor}.db`));
    const stores = [] as Awaited<ReturnType<typeof businessPeer>>[];
    for (const [index, actor] of actors.entries())
      stores.push(
        await businessPeer(
          actor,
          stores[0]?.checkpoint(),
          files[index],
          { fail: false },
          false,
          { operation: { scope: "local" } },
          identity
        )
      );
    const peers = [] as Awaited<ReturnType<typeof client>>[];
    for (const [index, store] of stores.entries())
      peers.push(await client(store, 300 + index, join(directory, `resources-${index}`)));
    const expected: string[] = [];
    const hotWrites: number[] = [];
    const question = await prepareFlashcardQuestion("concurrent rich-text question");
    const producers = [] as { write(label: string): Promise<void> }[];
    for (const [index, store] of stores.entries()) {
      const db = ordinary(managedReplicaDatabase(store));
      const deck = FlashcardTable.createDeck(db, { name: actors[index] });
      const group = TodoGroupTable.createGroup(db, { title: actors[index] });
      if (!group) throw new Error("storm todo group unavailable");
      const cache = new CollaborationLocalStore(join(directory, `history-${index}`));
      clients.push({
        close: async () => {
          cache.db.close();
        },
      });
      const sdk = createPluginRecordSdkHost(
        db,
        { databaseName: `${actors[index]}.db`, pluginId: "storm-producer" },
        "items",
        { version: 1 }
      );
      await sdk.host.enable("storm-producer");
      clients.push({ close: () => sdk.host.dispose() });
      producers.push({
        async write(label) {
          const content = await createBody(store, label);
          const started = performance.now();
          db.transaction(() => {
            CardTable.buildCardFromContent(db, content);
            ContentTable.releaseDeferred(db, content);
            FlashcardTable.createFlashcard(db, {
              deckId: deck.id,
              type: "qa",
              ...question,
              data: { answer: label },
            });
            TodoItemTable.createItem(db, { title: label, groupId: group.id });
          })();
          hotWrites.push(performance.now() - started);
          const state = db
            .prepare(
              "SELECT d.document_id,s.state_hash FROM content_documents d JOIN content_document_states s USING(content_id) WHERE content_id=?"
            )
            .get(content) as { document_id: string; state_hash: string };
          captureLibraryHistory(db, cache, state.document_id, false, undefined, {
            contentId: content,
            stateHash: state.state_hash,
          });
          if (!new HistoryResourceSets(db).prepare(state.document_id))
            throw new Error("storm content history inventory incomplete");
          await sdk.context().records.insert("items", { label });
          expected.push(label);
        },
      });
    }
    const summary = (store: (typeof stores)[number]) => {
      const db = store.driver.db;
      return {
        cards: Number(db.prepare("SELECT count(*) FROM cards").pluck().get()),
        flashcards: db
          .prepare("SELECT json_extract(data,'$.answer') FROM flashcards ORDER BY 1")
          .pluck()
          .all(),
        todos: db.prepare("SELECT title FROM todo_item ORDER BY title").pluck().all(),
        records: db
          .prepare("SELECT json_extract(data,'$.label') FROM plugin_records ORDER BY 1")
          .pluck()
          .all(),
      };
    };
    const converged = async () => {
      const values = [...expected].sort();
      try {
        await vi.waitFor(
          () => {
            for (const store of stores)
              expect(summary(store)).toEqual({
                cards: values.length,
                flashcards: values,
                todos: values,
                records: values,
              });
            expect(peers.map(peer => peer.sync.status.phase)).toEqual(["idle", "idle", "idle"]);
          },
          { timeout: 15_000 }
        );
      } catch (error) {
        const failure = [];
        for (const [index, store] of stores.entries()) {
          await store.driver.db.backup(join(evidence, `failed-peer-${index}.db`));
          failure.push({
            actor: actors[index],
            status: peers[index].sync.status,
            outcomes: store.outcomes(),
            outbox: store.driver.db.prepare("SELECT * FROM replica_outbox").all(),
            publication: store.driver.db.prepare("SELECT * FROM replica_publication_pending").all(),
          });
        }
        await writeFile(
          join(evidence, "failure.json"),
          JSON.stringify(
            failure,
            (_, value) => (typeof value === "bigint" ? String(value) : value),
            2
          )
        );
        throw error;
      }
    };
    const phaseTimes: Record<string, number> = {};
    for (let round = 0; round < 25; round++)
      await Promise.all(
        producers.map((producer, index) => producer.write(`initial-${index}-${round}`))
      );
    await converged();
    phaseTimes.initial = performance.now() - began;
    for (const [index, peer] of peers.entries()) {
      const assetBytes = Buffer.from(`ebook-original-canary-${index}`.repeat(16000));
      const path = join(directory, `original-${index}.txt`);
      await writeFile(path, assetBytes);
      const reference = await peer.resources!.importFile(path);
      EbookTable.createEbook(ordinary(managedReplicaDatabase(stores[index])), {
        isLocal: true,
        fileName: `original-${index}.txt`,
        filePath: reference,
        remoteUrl: "",
        title: `book-${index}`,
        tags: [],
      });
    }
    for (let cycle = 0; cycle < 3; cycle++) {
      peers[2].network(false);
      peers[0].loseAcknowledgement();
      for (let round = 0; round < 5; round++)
        await Promise.all(
          producers
            .slice(0, 2)
            .map((producer, index) => producer.write(`offline-${cycle}-${index}-${round}`))
        );
      await vi.waitFor(() => expect(summary(stores[0]).cards).toBe(expected.length), {
        timeout: 15_000,
      });
      await stopServer();
      const serverRoot = fileURLToPath(new URL("../server", import.meta.url));
      const pruner = await mkdtemp(join(serverRoot, ".e2e-prune-"));
      try {
        await writeFile(
          join(pruner, "main.go"),
          `package main
import("context";"os";"time"; metadata "github.com/taunote/tau-sync-server/internal/index")
func main(){i,e:=metadata.NewSQLiteIndex(os.Args[1]);if e!=nil{panic(e)};defer i.Close();if e=i.Prune(context.Background(),time.Now().Add(time.Hour));e!=nil{panic(e)}}`
        );
        await promisify(execFile)(
          "go",
          ["run", join(pruner, "main.go"), join(directory, "data/index.db")],
          { cwd: serverRoot }
        );
      } finally {
        await rm(pruner, { recursive: true, force: true });
      }
      await producers[2].write(`retained-offline-input-${cycle}`);
      await startServer();
      peers[2].network(true);
      await converged();
    }
    expect(peers.some(peer => peer.counts().resets > 0)).toBe(true);
    expect(peers.map(peer => peer.counts().opens)).toEqual([1, 1, 1]);
    phaseTimes.recovered = performance.now() - began;
    peers[1].sync.configure({ ...peers[1].sync.configuration, autoSyncEnabled: false });
    await vi.waitFor(() => expect(peers[1].sync.status.phase).toBe("idle"));
    const disabledRequests = peers[1].counts().requests;
    await producers[1].write("manual-only");
    await producers[0].write("while-peer-disabled");
    await vi.waitFor(() => expect(summary(stores[2]).todos).toContain("while-peer-disabled"), {
      timeout: 15_000,
    });
    expect(peers[1].counts().requests).toBe(disabledRequests);
    await peers[1].sync.syncNow();
    await converged();
    expect(peers[1].sync.status.watchState).toBe("unsupported");
    peers[1].sync.configure({ ...peers[1].sync.configuration, autoSyncEnabled: true });
    await peers[2].sync.stop();
    const backgroundRequests = peers[2].counts().requests;
    await producers[0].write("while-peer-backgrounded");
    await vi.waitFor(() => expect(summary(stores[0]).todos).toContain("while-peer-backgrounded"));
    expect(peers[2].counts().requests).toBe(backgroundRequests);
    await peers[2].sync.start({ foreground: true });
    await converged();
    const connectedBeforeKick = peers[2].counts().connected;
    peers[2].disconnect();
    await vi.waitFor(() => expect(peers[2].counts().lastState).toBe("reconnecting"));
    peers[2].slowDownloads();
    await Promise.all(
      producers.slice(0, 2).map((producer, index) => producer.write(`socket-kick-${index}`))
    );
    peers[2].reconnect();
    await vi.waitFor(
      () => expect(peers[2].counts().connected).toBeGreaterThan(connectedBeforeKick),
      { timeout: 6000 }
    );
    await vi.waitFor(() => expect(peers[2].counts().heldDownloads).toBeGreaterThan(0), {
      timeout: 5000,
    });
    for (const index of [0, 1])
      await vi.waitFor(() => expect(summary(stores[index]).cards).toBe(expected.length), {
        timeout: 15_000,
      });
    expect(summary(stores[2]).cards).toBeLessThan(expected.length);
    peers[2].resumeDownloads();
    await converged();
    phaseTimes.slowClientRecovered = performance.now() - began;
    for (const store of stores)
      expect(store.outcomes().filter(outcome => outcome.status !== "applied")).toEqual([]);
    for (const peer of peers) {
      const uploaded = new Set<string>();
      for (const request of peer.requests) {
        if (!request.path.includes("/resources/chunks/")) continue;
        if (request.method === "PUT") uploaded.add(request.path);
        if (request.method === "GET") expect(uploaded.has(request.path)).toBe(true);
      }
    }
    for (const item of clients.splice(0).reverse()) await item.close();
    const cold = [] as Awaited<ReturnType<typeof client>>[];
    for (const [index, actor] of actors.entries()) {
      const store = await businessPeer(
        actor,
        undefined,
        files[index],
        { fail: false },
        false,
        { operation: { scope: "local" } },
        identity
      );
      cold.push(await client(store, 400 + index, join(directory, `resources-${index}`)));
    }
    for (const peer of cold) await peer.sync.syncNow();
    for (const peer of cold)
      expect(peer.requests.filter(request => request.method === "PUT")).toEqual([]);
    for (const peer of cold) expect(summary(peer.store)).toEqual(summary(cold[0].store));
    for (const [index, peer] of cold.entries()) {
      const file = join(evidence, `peer-${index}.db`);
      await peer.store.driver.db.backup(file);
      const copy = new Database(file);
      try {
        copy.pragma("journal_mode=DELETE");
      } finally {
        copy.close();
      }
    }
    const workspace =
      process.env.TAU_WORKSPACE ?? fileURLToPath(new URL("../../../", import.meta.url));
    for (const index of [1, 2]) {
      const report = join(evidence, `physical-${index}.json`);
      await promisify(execFile)(
        process.execPath,
        [
          join(workspace, "apps/desktop/src-electron/eval/replication/full-receiver-audit/run.mjs"),
          "--physical",
          join(evidence, "peer-0.db"),
          join(evidence, `peer-${index}.db`),
          report,
        ],
        { cwd: workspace }
      );
      expect(JSON.parse(await readFile(report, "utf8")).passed).toBe(true);
    }
    await writeFile(
      join(evidence, "storm.json"),
      JSON.stringify(
        {
          passed: true,
          devices: actors,
          mixedRecords: expected.length * 4,
          phaseTimes,
          elapsedMs: performance.now() - began,
          peakRssKiB: process.resourceUsage().maxRSS,
          coldPuts: 0,
          resets: peers.map(peer => peer.counts().resets),
          providerOpens: peers.map(peer => peer.counts().opens),
          faultCycles: 3,
          slowClientHeldDownloads: peers[2].counts().heldDownloads,
          hotWriteMs: {
            samples: hotWrites.length,
            median: [...hotWrites].sort((a, b) => a - b)[Math.floor(hotWrites.length / 2)],
            p95: [...hotWrites].sort((a, b) => a - b)[Math.floor(hotWrites.length * 0.95)],
            max: Math.max(...hotWrites),
          },
        },
        null,
        2
      )
    );
  },
  180_000
);
