import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { createHash } from "node:crypto";
import { runtime, token, otherToken } from "./runtime";
import { activated, archiveContracts, interruptedDirectories, plainArchive } from "./archive-contracts";
import { hubName } from "../src/protocol";
import { loadConfig } from "../src/config";
import NodeWebSocket from "ws";

let app: Awaited<ReturnType<typeof runtime>>;
beforeEach(async () => {
  app = await runtime();
});
afterEach(async () => {
  await app.mf.dispose();
});
const hash = (bytes: Uint8Array | string) => createHash("sha256").update(bytes).digest("hex");
const put = (
  key: string,
  body: string | Uint8Array = key,
  namespace = "default",
  credential = token,
  immutable = false
) =>
  app.request(
    `/v1/objects/${key}`,
    { method: "PUT", body, headers: immutable ? { "If-None-Match": "*" } : {} },
    namespace,
    credential
  );
const changes = async (cursor?: string, namespace = "default", credential = token, limit = 256) =>
  (
    await app.request(
      `/v1/changes?${new URLSearchParams({ ...(cursor ? { cursor } : {}), limit: String(limit) })}`,
      {},
      namespace,
      credential
    )
  ).json() as Promise<{
    changes: { path: string; type: string }[];
    cursor: string;
    hasMore?: boolean;
    resetRequired?: boolean;
  }>;
const error = async (
  response: Awaited<ReturnType<typeof app.request>>,
  status: number,
  code: string
) => {
  expect(response.status).toBe(status);
  expect(await response.json()).toEqual({ error: code });
};
async function socket(namespace = "default", credential = token, header?: string) {
  const response = await app.mf.dispatchFetch("http://localhost/v1/ws", {
    headers: { Upgrade: "websocket", ...(header ? { Authorization: `Bearer ${header}` } : {}) },
  });
  expect(response.status).toBe(101);
  const ws = response.webSocket;
  if (!ws) throw new Error("upgrade missing socket");
  const messages: { type: string; heartbeatMs?: number }[] = [];
  const closed: number[] = [];
  ws.accept();
  ws.addEventListener("message", event => messages.push(JSON.parse(String(event.data))));
  ws.addEventListener("close", event => {
    closed.push(event.code);
    if (ws.readyState < 2) ws.close();
  });
  ws.send(JSON.stringify({ type: "auth", token: credential, namespace }));
  await vi.waitFor(() => expect(messages.length + closed.length).toBeGreaterThan(0));
  return { ws, messages, closed };
}

archiveContracts(() => app);

describe("combined realtime checks in workerd", () => {
  it("returns the same archive and paged changes as separate reads, including prune resets", async () => {
    const { lib, owner, claim } = await activated(app, "check");
    const { target, syncCheck } = await lib.request({ command: "capability", root: lib.root });
    expect(syncCheck).toBe(1);
    const check = async (cursor: string) => {
      const reply = await lib.request(
        { command: "check", scope: lib.scope, target, actor: "desk", cursor },
        owner
      );
      const page = await changes(cursor);
      expect(reply).toEqual({ active: true, head: await lib.read(), batch: page });
      return page;
    };
    const { cursor } = await changes();
    await check(cursor);
    // The archive head can change without an object write.
    await lib.request({ command: "claim", scope: lib.scope, task: claim("desk") }, owner);
    expect((await check(cursor)).changes).toEqual([]);
    await app.sql(
      `WITH RECURSIVE rows(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM rows WHERE i<257)
       INSERT INTO changes(namespace,key,type,created)
       SELECT 'default','item/'||i,'put',? FROM rows`,
      Date.now()
    );
    const first = await check(cursor);
    expect(first.hasMore).toBe(true);
    expect((await check(first.cursor)).changes).toEqual([{ path: "item/257", type: "put" }]);
    await app.sql("UPDATE changes SET created=0");
    expect((await check(cursor)).resetRequired).toBe(true);
  });

  it("never releases a head or cursor for mismatched or retired devices", async () => {
    const { lib, owner, phone } = await activated(app, "check-auth");
    const { target } = await lib.capability();
    const { cursor } = await changes();
    const request = { command: "check", scope: lib.scope, target, actor: "phone", cursor };
    const denied = async (device?: string, fields = {}, code: number | "reject" = 403) => {
      const reply = await lib.request({ ...request, ...fields }, device, code);
      expect(reply).toEqual({ error: expect.any(String) });
    };
    await denied();
    await denied(owner);
    await denied(phone, { target: hash("elsewhere") });
    await denied(phone, { scope: { ...lib.scope, checkpoint: "other" } }, "reject");
    await denied(phone, { cursor: (await changes(undefined, "other", otherToken)).cursor }, 400);
    await lib.retire("desk", "phone", owner);
    expect(await lib.request(request, phone)).toEqual({ active: true, retired: true });
    await denied(owner);
  });
});

describe("HTTP byte-object and scope contracts in workerd", () => {
  it("authorizes both token forms and keeps namespaces isolated", async () => {
    expect((await put("same", "private")).status).toBe(200);
    expect((await put("same", "separate", "other", otherToken)).status).toBe(200);
    expect(await (await app.request("/v1/objects/same")).text()).toBe("private");
    expect(await (await app.request("/v1/objects/same", {}, "other", otherToken)).text()).toBe(
      "separate"
    );
    await error(await app.request("/v1/objects/same", {}, "other"), 401, "unauthorized");
    await error(await app.request("/v1/objects/same", {}, "default", "wrong"), 401, "unauthorized");
    await error(await app.request("/metrics", {}, "bad/name"), 401, "unauthorized");
    await error(await app.mf.dispatchFetch("http://localhost/metrics"), 401, "unauthorized");
  });
  it.each(["token", "access_token", "AUTHORIZATION", "someTokenValue"])(
    "rejects query credential %s before processing the request",
    async name => {
      await error(
        await app.request(`/healthz?${name}=sensitive`),
        400,
        "credential_query_forbidden"
      );
    }
  );
  it.each([
    "a%2F..%2Fb",
    "%2Fabsolute",
    "a%5Cb",
    "a%2F%2Fb",
    "a%2F.%2Fb",
    "C%3Afile",
    "a%00b",
    "a%C2%80b",
    "%FF",
    "a".repeat(4097),
    encodeURIComponent("字".repeat(1366)),
  ])("rejects unsafe object path %#", async key => {
    await error(await put(key), 400, "invalid_object_key");
  });
  it("preserves exact bytes and digest through GET and HEAD and accepts zero-byte objects", async () => {
    const body = new Uint8Array([0, 255, 128, 1]);
    const key = encodeURIComponent("资料/100% ?#.bin");
    expect((await app.request(`/v1/objects/${key}`, { method: "PUT", body })).status).toBe(200);
    const get = await app.request(`/v1/objects/${key}`),
      head = await app.request(`/v1/objects/${key}`, { method: "HEAD" });
    expect(new Uint8Array(await get.arrayBuffer())).toEqual(body);
    expect(head.status).toBe(200);
    expect(await head.text()).toBe("");
    expect(head.headers.get("Content-Length")).toBe(String(body.length));
    expect(head.headers.get("ETag")).toBe(`"${hash(body)}"`);
    expect(get.headers.get("ETag")).toBe(head.headers.get("ETag"));
    expect((await put("empty", "")).status).toBe(200);
    expect(await (await app.request("/v1/objects/empty")).text()).toBe("");
    await error(await app.request("/v1/objects/missing"), 404, "not_found");
    expect((await app.request("/v1/objects/missing", { method: "HEAD" })).status).toBe(404);
    await error(await app.request("/v1/objects/x", { method: "PATCH" }), 405, "method_not_allowed");
    await error(await app.request("/unknown"), 404, "not_found");
  });
  it("rejects empty, malformed and repeated HEAD challenges before looking up the object", async () => {
    await put("proof");
    const nonce = "a".repeat(64);
    for (const key of ["proof", "missing"]) {
      for (const challenge of ["", "short", `${nonce}, ${nonce}`]) {
        const response = await app.request(`/v1/objects/${key}`, {
          method: "HEAD",
          headers: { "X-Tau-Challenge": challenge },
        });
        expect(response.status).toBe(400);
        expect(response.headers.has("X-Tau-Proof")).toBe(false);
      }
    }
  });
  it("challenges read the R2 bytes even when the index and length are unchanged", async () => {
    await put("proof", "good");
    const key = (await app.bucket.list()).objects[0].key;
    const nonce = "a".repeat(64);
    for (const body of ["good", "evil"]) {
      await app.bucket.put(key, body);
      const response = await app.request("/v1/objects/proof", {
        method: "HEAD",
        headers: { "X-Tau-Challenge": nonce },
      });
      expect(response.headers.get("ETag")).toBe(`"${hash("good")}"`);
      expect(response.headers.get("X-Tau-Proof")).toBe(
        hash(`tau-object-v1\n${nonce}\nproof\n${body}`)
      );
      expect(await response.text()).toBe("");
      const batch = await app.request("/v1/proofs", {
        method: "POST",
        body: JSON.stringify({
          challenges: [
            { name: "missing", nonce: "b".repeat(64) },
            { name: "proof", nonce },
          ],
        }),
      });
      expect(await batch.json()).toEqual({
        proofs: [
          { name: "missing", proof: null },
          { name: "proof", proof: response.headers.get("X-Tau-Proof") },
        ],
      });
    }
  });
  it("rejects duplicate challenges and reads beyond the aggregate byte budget", async () => {
    const challenge = { name: "big", nonce: "a".repeat(64) };
    const request = (challenges: unknown[]) =>
      app.request("/v1/proofs", { method: "POST", body: JSON.stringify({ challenges }) });
    expect((await request([challenge, challenge])).status).toBe(400);
    await put("tail", "x");
    expect(
      (
        await app.request("/v1/objects/big", {
          method: "PUT",
          body: new Uint8Array(8 * 1024 * 1024),
        })
      ).status
    ).toBe(200);
    expect((await request([{ name: "tail", nonce: "b".repeat(64) }, challenge])).status).toBe(413);
  });
  it("does not append changes for identical PUTs and atomically protects immutable versions", async () => {
    const initial = await changes();
    for (const immutable of [true, true, false])
      expect((await put("one", "same", "default", token, immutable)).status).toBe(200);
    await error(await put("one", "different", "default", token, true), 412, "immutable_conflict");
    expect((await changes(initial.cursor)).changes).toEqual([{ path: "one", type: "put" }]);
    expect((await put("one", "replacement")).status).toBe(200);
    expect(await (await app.request("/v1/objects/one")).text()).toBe("replacement");
    expect((await changes(initial.cursor)).changes).toEqual([
      { path: "one", type: "put" },
      { path: "one", type: "put" },
    ]);
  });
  it("serializes competing immutable creates with exactly one winner and no orphaned live version", async () => {
    const initial = await changes();
    const responses = await Promise.all(
      Array.from({ length: 12 }, (_, n) => put("race", `value-${n}`, "default", token, true))
    );
    expect(responses.filter(response => response.status === 200)).toHaveLength(1);
    expect(responses.filter(response => response.status === 412)).toHaveLength(11);
    expect((await changes(initial.cursor)).changes).toEqual([{ path: "race", type: "put" }]);
    await app.control({ action: "alarm" });
    expect((await app.bucket.list()).objects).toHaveLength(1);
    expect(await (await app.request("/v1/objects/race")).text()).toMatch(/^value-\d+$/);
  });
  it("retains a committed version if the metadata acknowledgement is lost", async () => {
    await app.control({ action: "loseCommit" });
    await error(await put("committed", "preserved"), 500, "index_unavailable");
    await app.control({ action: "alarm" });
    expect(await (await app.request("/v1/objects/committed")).text()).toBe("preserved");
    expect((await put("committed", "preserved", "default", token, true)).status).toBe(200);
  });
  it("enforces declared and chunked byte budgets without publishing partial metadata", async () => {
    await app.mf.dispose();
    app = await runtime({ TAU_SYNC_MAX_OBJECT_BYTES: "32" });
    await error(
      await app.request("/v1/objects/declared", { method: "PUT", body: "x".repeat(33) }),
      413,
      "object_too_large"
    );
    const body = new ReadableStream({
      start(controller) {
        controller.enqueue(new Uint8Array(16));
        controller.enqueue(new Uint8Array(17));
        controller.close();
      },
    });
    await error(
      await app.request("/v1/objects/chunked", { method: "PUT", body, duplex: "half" }),
      413,
      "object_too_large"
    );
    expect((await changes()).changes).toEqual([]);
    await app.control({ action: "alarm" });
    expect((await app.bucket.list()).objects).toEqual([]);
  });
  it.each([false, true])(
    "streams an object larger than 8 MiB with exact SHA-256 (chunked=%s)",
    async chunked => {
      const length = 9 * 1024 * 1024 + 173;
      const bytes = Uint8Array.from({ length }, (_, n) => (n * 31) % 251);
      let offset = 0;
      const stream = new ReadableStream({
        pull(controller) {
          if (offset === length) {
            controller.close();
            return;
          }
          const next = Math.min(offset + 65_537, length);
          controller.enqueue(bytes.subarray(offset, next));
          offset = next;
        },
      });
      const response = await app.request("/v1/objects/large", {
        method: "PUT",
        body: chunked ? stream : bytes,
        duplex: "half",
      });
      expect(response.status).toBe(200);
      const downloaded = await app.request("/v1/objects/large");
      expect(downloaded.headers.get("Content-Length")).toBe(String(length));
      expect(downloaded.headers.get("ETag")).toBe(`"${hash(bytes)}"`);
      const result = new Uint8Array(await downloaded.arrayBuffer());
      expect(hash(result)).toBe(hash(bytes));
      expect(Buffer.compare(Buffer.from(result), Buffer.from(bytes))).toBe(0);
    }
  );
  it("lists a literal Unicode prefix in exclusive path order and validates list inputs", async () => {
    for (const key of [
      "dir%2Fz",
      "dir%2Fa",
      "other",
      encodeURIComponent("资料/一"),
      "dir_%2Fliteral",
    ])
      expect((await put(key)).status).toBe(200);
    const first = (await (await app.request("/v1/objects?prefix=dir/&limit=1")).json()) as {
      files: { path: string; hash: string; size: number; lastModified: number }[];
      next: string;
    };
    expect(first.files.map(file => file.path)).toEqual(["dir/a"]);
    expect(first.files[0]).toEqual({
      path: "dir/a",
      hash: hash("dir%2Fa"),
      size: 7,
      lastModified: expect.any(Number),
    });
    const last = (await (
      await app.request(`/v1/objects?prefix=dir/&after=${encodeURIComponent(first.next)}&limit=1`)
    ).json()) as { files: { path: string }[]; next: string };
    expect(last.files.map(file => file.path)).toEqual(["dir/z"]);
    expect(last.next).toBe("");
    expect(
      (await (
        await app.request(`/v1/objects?prefix=${encodeURIComponent("资料/")}`)
      ).json()) as object
    ).toMatchObject({ files: [{ path: "资料/一" }] });
    for (const query of ["limit=0", "limit=257", "limit=1.5", "prefix=../", "after=../a"])
      await error(await app.request(`/v1/objects?${query}`), 400, "invalid_list");
  });
  it("deletes a validated batch atomically and emits tombstones only for existing objects", async () => {
    await put("a");
    await put("b");
    const initial = await changes();
    for (const names of [
      ["a", "a"],
      ["a", "../bad"],
      Array.from({ length: 257 }, (_, n) => String(n)),
    ])
      await error(
        await app.request("/v1/objects/delete", {
          method: "POST",
          body: JSON.stringify({ names }),
        }),
        400,
        "invalid_delete"
      );
    expect((await app.request("/v1/objects/a")).status).toBe(200);
    await error(
      await app.request("/v1/objects/delete", {
        method: "POST",
        body: "x".repeat(2 * 1024 * 1024 + 1),
      }),
      400,
      "invalid_delete"
    );
    expect(
      await (
        await app.request("/v1/objects/delete", {
          method: "POST",
          body: JSON.stringify({ names: ["a", "b", "missing"] }),
        })
      ).json()
    ).toEqual({ deleted: ["a", "b", "missing"] });
    expect((await app.request("/v1/objects/a", { method: "DELETE" })).status).toBe(200);
    expect((await changes(initial.cursor)).changes).toEqual([
      { path: "a", type: "delete" },
      { path: "b", type: "delete" },
    ]);
    await app.control({ action: "alarm" });
    expect((await app.bucket.list()).objects).toEqual([]);
  });
  it("retries failed GC and protects a reader's selected version until R2 has opened it", async () => {
    await app.control({ action: "failGarbage", enabled: true });
    await put("read", "old");
    const lease = await app.control<{ lease: string; blob_key: string }>({
      action: "acquire",
      namespace: "default",
      key: "read",
    });
    await put("read", "new");
    await app.control({ action: "alarm" });
    expect(await (await app.bucket.get(lease.blob_key))?.text()).toBe("old");
    await app.control({ action: "release", lease: lease.lease });
    await app.control({ action: "alarm" });
    expect(await app.sql("SELECT blob_key FROM gc_blobs")).toHaveLength(1);
    await app.control({ action: "failGarbage", enabled: false });
    await app.control({ action: "alarm" });
    expect(await app.bucket.get(lease.blob_key)).toBeNull();
    expect(await (await app.request("/v1/objects/read")).text()).toBe("new");
    expect(await app.sql("SELECT blob_key FROM gc_blobs")).toEqual([]);
  });
  it("reclaims abandoned upload versions after their durable lease expires", async () => {
    await app.bucket.put("blobs/default/abandoned", "partial");
    await app.sql("INSERT INTO uploads VALUES(?,?,?)", "blobs/default/abandoned", "default", 0);
    await app.control({ action: "alarm" });
    expect(await app.bucket.get("blobs/default/abandoned")).toBeNull();
  });
});

describe("incremental cursor contracts", () => {
  it("returns the initial head then paginates by sequence even for later earlier-named keys", async () => {
    await put("old");
    const head = await changes();
    expect(head.changes).toEqual([]);
    await put("z");
    await put("a");
    await put("elsewhere", "data", "other", otherToken);
    const first = await changes(head.cursor, "default", token, 1);
    expect(first.changes).toEqual([{ path: "z", type: "put" }]);
    expect(first.hasMore).toBe(true);
    expect(first.cursor).not.toBe(head.cursor);
    const last = await changes(first.cursor, "default", token, 1);
    expect(last.changes).toEqual([{ path: "a", type: "put" }]);
    expect(last.hasMore ?? false).toBe(false);
    expect((await changes(last.cursor)).changes).toEqual([]);
    await error(
      await app.request(`/v1/changes?cursor=${head.cursor}`, {}, "other", otherToken),
      400,
      "invalid_cursor"
    );
    await error(await app.request("/v1/changes?cursor=malformed"), 400, "invalid_cursor");
    await error(await app.request("/v1/changes?limit=257"), 400, "invalid_limit");
  });
  it("retains the prune watermark and resets old, future and previous-generation cursors without deleting live objects", async () => {
    const head = await changes();
    await put("retained");
    await app.sql("UPDATE changes SET created=0");
    const reset = await changes(head.cursor);
    expect(reset).toMatchObject({ changes: [], resetRequired: true });
    expect((await app.request("/v1/objects/retained")).status).toBe(200);
    expect(await app.sql("SELECT pruned_through FROM floors")).toEqual([{ pruned_through: 1 }]);
    const decoded = JSON.parse(Buffer.from(reset.cursor, "base64url").toString());
    for (const cursor of [
      { ...decoded, after: "999999" },
      { ...decoded, after: "9223372036854775807" },
      { ...decoded, generation: "previous" },
    ])
      expect(
        await changes(Buffer.from(JSON.stringify(cursor)).toString("base64url"))
      ).toMatchObject({ changes: [], resetRequired: true });
    await put("next");
    expect((await changes(reset.cursor)).changes).toEqual([{ path: "next", type: "put" }]);
  });
  it("advances 64-bit sequence cursors beyond the JavaScript integer precision boundary", async () => {
    await put("seed");
    await app.sql("UPDATE sqlite_sequence SET seq=9007199254740991 WHERE name='changes'");
    let head = await changes();
    for (const key of ["z", "a", "m"]) await put(key);
    for (const key of ["z", "a", "m"]) {
      const page = await changes(head.cursor, "default", token, 1);
      expect(page.changes).toEqual([{ path: key, type: "put" }]);
      expect(page.cursor).not.toBe(head.cursor);
      head = page;
    }
    expect((await changes(head.cursor)).changes).toEqual([]);
  });
  it("keeps generation and sequence through an object eviction", async () => {
    await put("before");
    const head = await changes();
    await app.mf.unsafeEvictDurableObject("tau-tests", "TestHub", { name: hubName });
    await put("after");
    expect(await changes(head.cursor)).toMatchObject({ changes: [{ path: "after", type: "put" }] });
    expect((await app.request("/v1/objects/before")).status).toBe(200);
  });
});

describe("hibernatable WebSocket contracts", () => {
  it("rejects query upgrades and enforces first-frame credentials and frame type/size", async () => {
    await error(
      await app.mf.dispatchFetch("http://localhost/v1/ws?namespace=default", {
        headers: { Upgrade: "websocket" },
      }),
      400,
      "invalid_socket_query"
    );
    expect((await socket("default", "bad")).closed).toEqual([1008]);
    const wrongNamespace = await socket("other", token);
    expect(wrongNamespace.closed).toEqual([1008]);
    for (const frame of [
      "not-json",
      JSON.stringify({ type: "auth", token, namespace: "default", padding: "界".repeat(1400) }),
      new Uint8Array([1, 2]),
    ]) {
      const response = await app.mf.dispatchFetch("http://localhost/v1/ws", {
        headers: { Upgrade: "websocket" },
      });
      const ws = response.webSocket!;
      ws.accept();
      const closed: number[] = [];
      ws.addEventListener("close", event => {
        closed.push(event.code);
        ws.close();
      });
      ws.send(frame);
      await vi.waitFor(() => expect(closed).toEqual([1008]));
    }
  });
  it("closes an unauthenticated socket at the default five-second deadline", async () => {
    const address = new URL("/v1/ws", await app.mf.ready);
    address.protocol = "ws:";
    // Bound TCP teardown after receiving the actual protocol Close frame.
    const options: NodeWebSocket.ClientOptions & { closeTimeout: number } = { closeTimeout: 100 };
    const ws = new NodeWebSocket(address.href, options);
    const closed: number[] = [];
    ws.on("close", code => closed.push(code));
    await new Promise<void>((resolve, reject) => {
      ws.once("open", resolve);
      ws.once("error", reject);
    });
    const attachments = await app.control<{ authDeadline: number; lastActivityAt: number }[]>({
      action: "attachments",
    });
    expect(attachments[0].authDeadline - attachments[0].lastActivityAt).toBe(5000);
    await vi.waitFor(() => expect(closed).toEqual([1008]), { timeout: 7000 });
    expect(await app.control({ action: "alarmAt" })).toBeNull();
  });
  it("authenticates header or frame credentials and broadcasts committed changes only within a namespace", async () => {
    const a = await socket(),
      b = await socket("other", otherToken),
      header = await socket("default", "ignored", token);
    expect(a.messages[0]).toEqual({ type: "authenticated", heartbeatMs: 15_000 });
    expect(header.messages[0].type).toBe("authenticated");
    await put("signal");
    await app.request("/v1/objects/signal", { method: "DELETE" });
    await vi.waitFor(() =>
      expect(a.messages.filter(message => message.type === "change")).toHaveLength(2)
    );
    expect(b.messages).toEqual([{ type: "authenticated", heartbeatMs: 15_000 }]);
    expect(header.messages.filter(message => message.type === "change")).toHaveLength(2);
    const attachments = await app.control({ action: "attachments" });
    expect(JSON.stringify(attachments)).not.toContain(token);
  });
  it("wakes subscribers only after the archive root is committed, keeping staged files in changes", async () => {
    // A ping is an ordered barrier for earlier frames on this fresh subscription.
    const expectQuiet = async (client: Awaited<ReturnType<typeof socket>>) => {
      const start = client.messages.length;
      await app.control({ action: "alarm" });
      await vi.waitFor(() => expect(client.messages.slice(start).some(m => m.type === "ping")).toBe(true));
      expect(client.messages.some(m => m.type === "change")).toBe(false);
    };
    const { lib, frame, claim, owner } = await activated(app, "archive-notifications");
    const task = claim("desk");
    const archive = plainArchive(lib, task, frame.hash);
    const commit = { command: "commit", scope: lib.scope, task, root: archive.digest };
    const staging = await socket();
    const { cursor } = await changes();
    await lib.request({ command: "claim", scope: lib.scope, task }, owner);
    for (const [name, bytes] of archive.blobs) await lib.write(name, bytes, owner);
    const staged = await changes(cursor);
    expect(staged.changes.map(entry => entry.path)).toEqual([...archive.blobs.keys()]);
    await expectQuiet(staging);

    const edit = lib.event("desk", "2", "11");
    await lib.write(edit.key, edit.body, owner);
    await vi.waitFor(() => expect(staging.messages.at(-1)).toEqual({ type: "change" }));
    const ordinary = await socket("other", otherToken);
    const [name, bytes] = [...archive.blobs][0];
    expect((await put(name, bytes, "other", otherToken, true)).status).toBe(200);
    await vi.waitFor(() => expect(ordinary.messages.at(-1)).toEqual({ type: "change" }));

    await interruptedDirectories(lib, owner);
    const subscriber = await socket();
    const isolated = await socket("other", otherToken);
    const before = await changes();
    await lib.request({ ...commit, root: hash("missing") }, owner, "reject");
    expect((await lib.read()).parent).toBe(lib.scope.checkpoint);
    let pending = false;
    await lib.request(commit, owner, 200, async () => {
      pending = true;
      expect((await lib.read()).parent).toBe(lib.scope.checkpoint);
      await expectQuiet(subscriber);
    });
    expect(pending).toBe(true);
    await vi.waitFor(() => expect(subscriber.messages.at(-1)).toEqual({ type: "change" }));
    expect((await lib.read()).parent).toBe(archive.digest);
    expect((await changes(before.cursor)).changes).toEqual([]);
    await expectQuiet(isolated);
    const rejoined = await socket();
    await lib.request(commit, owner, "reject");
    expect((await lib.read()).parent).toBe(archive.digest);
    await expectQuiet(rejoined);
  });
  it("keeps rollup staging writes in the feed and wakes subscribers on publication", async () => {
    const peer = await socket();
    const { cursor } = await changes();
    const root = `tau-replica-v1/${hash("library")}/data/epoch-1/rollups/`;
    const staged = [root + "parts/" + hash("page") + ".bin", root + "frame-index/" + hash("index") + ".bin"];
    for (const key of staged) expect((await put(key)).status).toBe(200);
    expect((await changes(cursor)).changes.map(change => change.path)).toEqual(staged);
    expect(peer.messages.some(message => message.type === "change")).toBe(false);

    const manifest = root + "manifests/" + hash("manifest") + ".json";
    expect((await put(manifest)).status).toBe(200);
    await vi.waitFor(() => expect(peer.messages.at(-1)).toEqual({ type: "change" }));
  });
  it("records immutable checkpoint repairs silently and notifies publication, replacement and deletion", async () => {
    const peer = await socket();
    const { cursor } = await changes();
    const root = `tau-replica-v1/${hash("library")}/data/epoch-1/checkpoints/60/${hash("profile")}/`;
    const parts = ["first", "second"].map(body => ({
      key: root + "checkpoint-parts/" + hash(body) + ".bin",
      body,
    }));
    for (const { key, body } of parts)
      expect((await put(key, body, "default", token, true)).status).toBe(200);
    expect((await changes(cursor)).changes.map(change => change.path)).toEqual(parts.map(p => p.key));
    expect(peer.messages.some(message => message.type === "change")).toBe(false);

    expect((await put(root + "checkpoint.json", "manifest", "default", token, true)).status).toBe(200);
    await vi.waitFor(() => expect(peer.messages.at(-1)).toEqual({ type: "change" }));
    const replacement = await socket();
    expect((await put(parts[0].key, "updated")).status).toBe(200);
    await vi.waitFor(() => expect(replacement.messages.at(-1)).toEqual({ type: "change" }));
    const deletion = await socket();
    expect((await app.request("/v1/objects/" + parts[1].key, { method: "DELETE" })).status).toBe(200);
    await vi.waitFor(() => expect(deletion.messages.at(-1)).toEqual({ type: "change" }));
    const unknown = await socket();
    const nextEpoch = parts[0].key.replace("/epoch-1/", "/epoch-2/");
    expect((await put(nextEpoch, parts[0].body, "default", token, true)).status).toBe(200);
    await vi.waitFor(() => expect(unknown.messages.at(-1)).toEqual({ type: "change" }));
  });
  it("restores authenticated namespace subscriptions across real hibernation eviction", async () => {
    const a = await socket();
    await app.mf.unsafeEvictDurableObject("tau-tests", "TestHub", {
      name: hubName,
      webSockets: "hibernate",
    });
    await put("wake");
    await vi.waitFor(() => expect(a.messages.at(-1)).toEqual({ type: "change" }));
    a.ws.send(JSON.stringify({ type: "pong" }));
    await app.control({ action: "alarm" });
    await vi.waitFor(() => expect(a.messages.at(-1)).toEqual({ type: "ping" }));
    expect(a.closed).toEqual([]);
  });
  it("uses alarm heartbeats, accepts pong, and closes idle peers independently", async () => {
    const a = await socket(),
      b = await socket("other", otherToken);
    await app.control({ action: "alarm", advanceMs: 30_000 });
    await vi.waitFor(() => expect(a.messages.at(-1)?.type).toBe("ping"));
    const lastActivity = async () => {
      const peers = await app.control<{ namespace: string; lastActivityAt: number }[]>({
        action: "attachments",
      });
      const peer = peers.find(value => value.namespace === "default");
      if (!peer) throw new Error("Missing default namespace subscription");
      return peer.lastActivityAt;
    };
    const idle = await lastActivity();
    a.ws.send(JSON.stringify({ type: "pong" }));
    await vi.waitFor(async () => expect(await lastActivity()).toBeGreaterThan(idle));
    await app.control({ action: "alarm", advanceMs: 16_000 });
    await vi.waitFor(() =>
      expect(a.messages.filter(message => message.type === "ping")).toHaveLength(2)
    );
    await vi.waitFor(() => expect(b.closed).toEqual([1008]));
    expect(a.closed).toEqual([]);
    const metrics = (await (await app.request("/metrics")).json()) as { connections: number };
    expect(metrics.connections).toBe(1);
  });
  it("coalesces a burst before the first pong and wakes the same subscriber after writes stop", async () => {
    const peer = await socket();
    const before = await changes();
    await app.control({ action: "burst" });
    await app.mf.unsafeEvictDurableObject("tau-tests", "TestHub", {
      name: hubName,
      webSockets: "hibernate",
    });
    await vi.waitFor(() =>
      expect(peer.messages.filter(message => message.type === "change")).toEqual([
        { type: "change" },
        { type: "change" },
      ])
    );
    expect(peer.closed).toEqual([]);
    expect((await changes(before.cursor)).changes).toHaveLength(66);
    await app.control({ action: "alarm" });
    await vi.waitFor(() => expect(peer.messages.at(-1)).toEqual({ type: "ping" }));
  });
});

describe("health, capacity and redaction", () => {
  it("reports only global numeric metrics and redacts tokens, object keys and bodies", async () => {
    expect(await (await app.mf.dispatchFetch("http://localhost/healthz")).json()).toEqual({
      ok: true,
    });
    expect((await app.mf.dispatchFetch("http://localhost/readyz")).status).toBe(200);
    await put("business-canary-key", "business-canary-body");
    await app.request("/v1/objects/business-canary-key");
    await app.request("/v1/objects/business-canary-key", {}, "default", "credential-canary");
    const metrics = (await (await app.request("/metrics")).json()) as Record<string, number>;
    expect(metrics.uploadedBytes).toBe(Buffer.byteLength("business-canary-body"));
    expect(metrics.downloadedBytes).toBe(Buffer.byteLength("business-canary-body"));
    expect(metrics.errors).toBeGreaterThan(0);
    expect(Object.values(metrics).every(value => typeof value === "number")).toBe(true);
    const logs = (await app.control<string[]>({ action: "logs" })).join("\n");
    expect(logs).toContain("request_rejected");
    for (const secret of [
      token,
      "credential-canary",
      "business-canary-key",
      "business-canary-body",
      "/v1/objects/",
    ])
      expect(logs).not.toContain(secret);
  });
  it("bounds requests and connections while leaving liveness available", async () => {
    await app.mf.dispose();
    app = await runtime({ TAU_SYNC_RATE_LIMIT: "2", TAU_SYNC_MAX_CONNECTIONS: "1" });
    const a = await socket();
    await error(
      await app.mf.dispatchFetch("http://localhost/v1/ws", { headers: { Upgrade: "websocket" } }),
      503,
      "connection_limit"
    );
    await error(await app.request("/metrics"), 429, "rate_limited");
    expect((await app.mf.dispatchFetch("http://localhost/healthz")).status).toBe(200);
    a.ws.close();
  });
  it("keeps storage ready and rejects access after every credential is removed", async () => {
    await app.mf.dispose();
    app = await runtime({ TAU_SYNC_TOKEN: "", TAU_SYNC_TOKENS: "" });
    expect((await app.request("/healthz")).status).toBe(200);
    expect((await app.request("/readyz")).status).toBe(200);
    await error(await app.request("/v1/objects"), 401, "unauthorized");
    const denied = await socket();
    expect(denied.closed).toEqual([1008]);
  });
  it("validates configuration without exposing its contents", async () => {
    expect(
      loadConfig({ TAU_SYNC_TOKEN: token, TAU_SYNC_HEARTBEAT: "1m2s", TAU_SYNC_IDLE_TIMEOUT: "2m" })
        .heartbeatMs
    ).toBe(62_000);
    for (const variables of [
      { TAU_SYNC_TOKEN: "short" },
      { TAU_SYNC_TOKEN: token, TAU_SYNC_NAMESPACE: "../" },
      { TAU_SYNC_TOKEN: token, TAU_SYNC_MAX_OBJECT_BYTES: "100663297" },
      { TAU_SYNC_TOKEN: token, TAU_SYNC_IDLE_TIMEOUT: "1s" },
    ])
      expect(() => loadConfig(variables)).toThrow();
    await app.mf.dispose();
    app = await runtime({ TAU_SYNC_TOKEN: "configuration-canary" });
    await error(await app.request("/readyz"), 503, "not_ready");
    expect(app.logs.join("\n")).not.toContain("configuration-canary");
    const logs = await (await app.mf.dispatchFetch("http://localhost/__logs")).json();
    expect(JSON.stringify(logs)).not.toContain("configuration-canary");
    await app.mf.dispose();
    app = await runtime({ TAU_SYNC_TOKENS: '{"configuration-canary":' });
    await error(await app.request("/readyz"), 503, "not_ready");
    expect(app.logs.join("\n")).not.toContain("configuration-canary");
  });
});
