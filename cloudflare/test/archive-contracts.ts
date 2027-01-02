import { createHash, randomBytes, randomUUID } from "node:crypto";
import { deflateSync } from "node:zlib";
import { describe, expect, it, vi } from "vitest";
import { otherToken, type runtime } from "./runtime";
import { hubName } from "../src/protocol";

type App = Awaited<ReturnType<typeof runtime>>;
type Reply = Record<string, unknown>;
type Vector = Record<string, string>;
const sha = (value: string | Uint8Array) => createHash("sha256").update(value).digest("hex");
const device = () => randomBytes(32).toString("hex");
const encode = (value: unknown) =>
  JSON.stringify(value, (_, v) =>
    v && typeof v === "object" && !Array.isArray(v)
      ? Object.fromEntries(
          Object.keys(v)
            .sort()
            .map(key => [key, v[key]])
        )
      : v
  );
const credentials = (id?: string) => ({
  "X-Tau-Automatic": "1",
  ...(id && { "X-Tau-Device": id }),
});
const fingerprint = { version: 1, tables: [] };

async function restart(app: App) {
  await app.mf.unsafeEvictDurableObject("tau-tests", "TestHub", { name: hubName });
}

function library(app: App, source: string) {
  const scope = {
    source,
    epoch: "epoch",
    checkpoint: "initial",
    profile: sha(encode(fingerprint)),
    schemaRevision: 1,
    protocolEpoch: 1,
  };
  const root = "tau-replica-v1/" + sha(encode([source, scope.epoch])) + "/";
  const data = root + "data/epoch-1/";
  const checkpoint = data + "checkpoints/1/" + scope.profile + "/checkpoint.json";
  const header = {
    protocol: 1,
    source,
    epoch: scope.epoch,
    id: scope.checkpoint,
    profile: scope.profile,
    rows: [],
  };
  const put = (key: string, body: string | Uint8Array, id?: string) =>
    app.request("/v1/objects/" + key, {
      method: "PUT",
      body,
      headers: { "If-None-Match": "*", ...(id && credentials(id)) },
    });
  const write = async (key: string, body: string | Uint8Array, id?: string) => {
    expect((await put(key, body, id)).status, key).toBe(200);
  };
  const seed = () =>
    write(
      checkpoint,
      encode({
        format: "checkpoint-pages-zlib-v1",
        header,
        rowCount: 0,
        parts: [],
      })
    );
  async function request(
    command: Reply,
    id?: string,
    expected: number | "reject" = 200,
    onPause?: () => Promise<void>
  ) {
    const body = encode(command);
    for (let i = 0; i < 1024; i++) {
      const response = await app.request("/v1/archive", {
        method: "POST",
        body,
        headers: { "Content-Type": "application/json", ...credentials(id) },
      });
      const reply = (await response.json()) as Reply;
      if (response.status === 202) {
        expect(reply.pending).toBe(true);
        if (i === 0) await onPause?.();
        continue;
      }
      if (expected === "reject")
        expect([400, 403, 409, 503], String(command.command)).toContain(response.status);
      else
        expect(response.status, String(command.command) + ": " + JSON.stringify(reply)).toBe(
          expected
        );
      return reply;
    }
    throw new Error("Archive command never completed");
  }
  const capability = async () => {
    const result = await request({ command: "capability", root });
    expect(result).toMatchObject({
      automatic: true,
      target: expect.stringMatching(/^[a-f0-9]{64}$/),
    });
    return { active: result.archive === 1, target: String(result.target) };
  };
  const peer = async (actor: string, sequence: string, record: Reply, credential?: string) => {
    const body = encode({
      format: "tau-replica-peer",
      version: 1,
      source,
      epoch: scope.epoch,
      actor,
      issuer: actor,
      sequence,
      updatedAt: 1,
      ...record,
    });
    await write(root + "peers/" + sha(actor) + "/" + sha(body) + ".json", body, credential);
    return sha(body);
  };
  const watermark = (
    actor: string,
    sequence = "1",
    applied: Vector = {},
    changes: Reply = {},
    id?: string
  ) =>
    peer(
      actor,
      sequence,
      { ...scope, kind: "watermark", name: actor, settled: true, applied, ...changes },
      id
    );
  const retire = (issuer: string, actor: string, id?: string) =>
    peer(actor, "2", { kind: "retirement", issuer }, id);
  const enroll = async (actor: string, digest: string, id: string, members = [actor]) =>
    request(
      { command: "enroll", scope, actor, digest, members, target: (await capability()).target },
      id
    );
  const event = (actor: string, sequence: string, clock: string, fields: Reply = {}) => {
    const body = encode({
      protocol: 1,
      source,
      epoch: scope.epoch,
      profile: scope.profile,
      id: actor + "#" + sequence,
      actor,
      sequence,
      clock,
      dependencies: [],
      mutations: [
        {
          kind: "create",
          row: { table: "folders", key: "k" + sequence, birth: actor + "#" + sequence },
          fields,
        },
      ],
    });
    return { body, hash: sha(body), key: data + "events/" + sha(body) + ".bin" };
  };
  const read = () => request({ command: "read", scope });
  return {
    scope,
    header,
    root,
    data,
    checkpoint,
    put,
    write,
    seed,
    request,
    capability,
    watermark,
    retire,
    enroll,
    event,
    read,
  };
}

type Library = ReturnType<typeof library>;
export async function activated(app: App, source: string) {
  const lib = library(app, source),
    owner = device(),
    phone = device();
  await lib.seed();
  const frame = lib.event("desk", "1", "10");
  await lib.write(frame.key, frame.body);
  const candidate = { desk: "1" };
  const first = await lib.watermark("desk", "1", candidate);
  const second = await lib.watermark("phone", "1", candidate);
  const members = ["desk", "phone"];
  await lib.enroll("desk", first, owner, members);
  expect(await lib.enroll("phone", second, phone, members)).toMatchObject({
    accepted: true,
    active: true,
  });
  const { target, parent, revision, covered } = await lib.read();
  const claim = (actor: string) => ({
    ...lib.scope,
    target,
    parent,
    revision,
    members,
    covered,
    owner: actor,
    round: randomUUID(),
    candidate,
  });
  return { lib, frame, owner, phone, claim, phoneWatermark: second };
}

// Fixed, tiny wire documents for the storage service. The independent engine
// suite covers replay and the application schema.
export function plainArchive(lib: Library, task: Reply, frameHash: string) {
  const { source, epoch, profile, protocolEpoch, schemaRevision } = lib.scope;
  const prefix = lib.root + "archive-v1/";
  const blobs = new Map<string, Uint8Array>();
  function keep(kind: string, bytes: Uint8Array) {
    const hash = sha(bytes);
    blobs.set(prefix + kind + "/" + hash + ".bin", bytes);
    return hash;
  }
  function directory(kind: string, items: string[]) {
    const hash = keep("directories", Buffer.from(encode({ height: 0, kind, offset: 0, items })));
    return { height: 0, count: items.length, hash };
  }
  function part(kind: string, value: unknown) {
    const raw = Buffer.from(encode(value));
    const integer = (n: number) =>
      n < 128 ? Buffer.from([n]) : Buffer.from([(n % 128) + 128, Math.floor(n / 128)]);
    const payload = Buffer.concat([Buffer.from([1]), integer(raw.length), raw]);
    const bytes = Buffer.concat([
      Buffer.from("TR\x01\x00" + payload.length + "|"),
      integer(payload.length),
      deflateSync(payload),
    ]);
    const hash = keep("pages", bytes);
    const descriptor = encode({
      kind,
      hash,
      items: 1,
      bytes: bytes.length,
      rawBytes: payload.length,
    });
    return { page: prefix + "pages/" + hash + ".bin", dir: directory("parts", [descriptor]) };
  }
  const anchor = part("anchor", lib.header),
    profiles = part("profiles", { ...fingerprint, schemaNames: [], fingerprint });
  const empty = directory("parts", []);
  const pages = {
    fields: directory("fields", []),
    frames: directory("frames", [frameHash]),
    sections: {
      anchor: anchor.dir,
      profiles: profiles.dir,
      current: empty,
      origins: empty,
      metadata: empty,
      frames: empty,
    },
  };
  const header = {
    format: "tau-replica-rollup",
    version: 1,
    source,
    epoch,
    protocolEpoch,
    schemaRevision,
    original: lib.header,
    current: lib.header,
    profiles: [profile],
    covered: task.candidate,
    clock: "10",
    currentRowCount: 0,
    baselineRowCount: 0,
  };
  const digest = keep(
    "roots",
    Buffer.from(
      encode({
        format: "tau-replica-archive",
        version: 1,
        task,
        header,
        pages,
        basis: sha(""),
        clock: "10",
      })
    )
  );
  return { digest, blobs, anchor: anchor.page };
}

export async function interruptedDirectories(lib: Library, owner: string) {
  // Interrupted prior attempts can leave unreferenced immutable directories.
  const orphaned: string[] = [];
  for (let offset = 1; offset <= 40; offset++) {
    const old = encode({ kind: "parts", height: 0, items: [], offset });
    const path = lib.root + "archive-v1/directories/" + sha(old) + ".bin";
    await lib.write(path, old, owner);
    orphaned.push(path);
  }
  return orphaned;
}

export function archiveContracts(current: () => App) {
  describe("automatic archive contracts in workerd", () => {
    it("retries a failed read without skipping events that finished out of order", async () => {
      const app = current(),
        lib = library(app, "interrupted"),
        owner = device();
      await lib.seed();
      for (let n = 1; n <= 5; n++) {
        const event = lib.event("desk", String(n), String(n));
        await lib.write(event.key, event.body);
      }
      const digest = await lib.watermark("desk", "1", { desk: "5" });
      const { target } = await lib.capability();
      const blobs = (
        await app.sql("SELECT blob_key FROM objects WHERE key LIKE '%/events/%' ORDER BY key")
      ).map(row => row.blob_key);
      expect(blobs.length).toBeGreaterThan(1);
      await app.control({ action: "holdReads", blobs });
      const first = lib.request(
        { command: "enroll", scope: lib.scope, actor: "desk", digest, members: ["desk"], target },
        owner,
        500
      );
      try {
        await vi.waitFor(async () => {
          const reads = await app.control({ action: "readAttempts" });
          expect(Object.keys(reads).length).toBeGreaterThan(1);
        });
      } finally {
        await app.control({ action: "releaseReads", key: blobs[1] });
      }
      await first;
      expect((await lib.capability()).active).toBe(false);
      expect(await lib.enroll("desk", digest, owner)).toMatchObject({ active: true });
      expect(await app.sql("SELECT sequence FROM archive_tail ORDER BY sequence")).toEqual(
        ["1", "2", "3", "4", "5"].map(sequence => ({ sequence }))
      );
    });

    it("shares in-flight inspection but requires another device to confirm its own result", async () => {
      const app = current(),
        lib = library(app, "shared"),
        desk = device(),
        phone = device(),
        members = ["desk", "phone"];
      await lib.seed();
      const frame = lib.event("desk", "1", "1"),
        applied = { desk: "1" };
      await lib.write(frame.key, frame.body);
      const first = await lib.watermark("desk", "1", applied);
      const second = await lib.watermark("phone", "1", applied);
      expect((await lib.enroll("desk", first, desk, members)).active).toBe(false);
      const { target } = await lib.capability();
      const [{ blob_key: blob }] = await app.sql(
        "SELECT blob_key FROM objects WHERE key=?",
        frame.key
      );
      await app.control({ action: "holdReads", blobs: [blob] });
      const scanning = lib.enroll("phone", second, phone, members);
      let waiting;
      try {
        await vi.waitFor(async () =>
          expect(await app.control({ action: "readAttempts" })).toEqual({ [String(blob)]: 1 })
        );
        const digest = await lib.watermark("desk", "2", applied);
        waiting = app.request("/v1/archive", {
          method: "POST",
          headers: credentials(desk),
          body: encode({
            command: "enroll",
            scope: lib.scope,
            target,
            actor: "desk",
            digest,
            members,
          }),
        });
        await vi.waitFor(async () =>
          expect(await app.sql("SELECT digest FROM archive_enrollment WHERE actor='desk'")).toEqual(
            [{ digest }]
          )
        );
        const other = library(app, "separate");
        await other.seed();
        expect(
          (await other.enroll("mobile", await other.watermark("mobile"), device())).active
        ).toBe(true);
        expect(await app.control({ action: "readAttempts" })).toEqual({ [String(blob)]: 1 });
      } finally {
        await app.control({ action: "releaseReads" });
      }
      expect((await waiting).status).toBe(202);
      expect(await scanning).toMatchObject({ active: true });
      expect((await lib.read()).members).toEqual(members);
      await lib.request({ command: "status", target, root: lib.root, actor: "desk" }, phone, 403);
    });

    it.each(["complete", "replace", "expire"])(
      "rechecks checkpoint repairs after interruption (%s)",
      async mode => {
        const app = current(),
          lib = library(app, "repair"),
          owner = device();
        const page = encode([{ ref: { table: "folders", key: "key", birth: "seed" }, fields: {} }]);
        const part = { hash: sha(page), rows: 1, bytes: page.length, rawBytes: page.length };
        const path = lib.checkpoint.replace(
          "checkpoint.json",
          "checkpoint-parts/" + part.hash + ".bin"
        );
        await lib.write(
          lib.checkpoint,
          encode({
            format: "checkpoint-pages-zlib-v1",
            header: lib.header,
            rowCount: 1,
            parts: [part],
          })
        );
        const proof = await lib.watermark("desk");
        expect(await lib.enroll("desk", proof, owner)).toMatchObject({
          active: false,
          repair: true,
        });
        const cached = () => app.sql("SELECT blob FROM archive_checks");
        expect((await cached()).length).toBeGreaterThan(0);
        if (mode === "expire") {
          const [{ expires }] = await app.sql("SELECT expires FROM archive_scan");
          const alarm = await app.control<number | null>({ action: "alarmAt" });
          expect(alarm).not.toBeNull();
          expect(alarm).toBeLessThanOrEqual(Number(expires));
          await app.control({ action: "advanceClock", advanceMs: 61 * 60000 });
          await app.control({ action: "alarm" });
          expect(await cached()).toEqual([]);
          expect(await app.sql("SELECT job FROM archive_scan")).toEqual([]);
          expect((await lib.capability()).active).toBe(false);
          return;
        }
        await restart(app);
        if (mode === "replace") {
          const key = "/v1/objects/" + lib.checkpoint;
          expect((await app.request(key, { method: "DELETE" })).status).toBe(200);
          await lib.write(lib.checkpoint, "changed checkpoint");
        }
        await lib.write(path, page);
        expect((await lib.enroll("desk", proof, owner)).active).toBe(mode === "complete");
        if (mode === "complete") {
          const traces = (await app.control<string[]>({ action: "logs" })).map(line =>
            JSON.parse(line)
          );
          expect(traces.filter(t => t.command === "enroll").at(-1)).toMatchObject({
            reads: 1,
            files: { checkpoints: 1 },
          });
        }
        expect(await cached()).toEqual([]);
      }
    );

    it("drops detached checks when a replacement arrives behind the cursor", async () => {
      const app = current(),
        lib = library(app, "rewind"),
        owner = device();
      await lib.seed();
      const frames = Array.from({ length: 40 }, (_, n) =>
        lib.event("desk", String(n + 1), String(n + 1))
      );
      for (const f of frames) await lib.write(f.key, f.body);
      const digest = await lib.watermark("desk", "1", { desk: String(frames.length) });
      const { target } = await lib.capability();
      const next = () =>
        app.request("/v1/archive", {
          method: "POST",
          headers: credentials(owner),
          body: encode({
            command: "enroll",
            scope: lib.scope,
            target,
            actor: "desk",
            digest,
            members: ["desk"],
          }),
        });
      expect((await next()).status).toBe(202);
      const [{ key, blob_key }] = await app.sql(
        "SELECT key,blob_key FROM objects JOIN archive_checks ON blob=blob_key WHERE key LIKE '%/events/%' LIMIT 1"
      );
      const frame = frames.find(f => f.key === key)!;
      expect((await app.request("/v1/objects/" + frame.key, { method: "DELETE" })).status).toBe(
        200
      );
      await lib.write(frame.key, frame.body);
      expect((await next()).status).toBe(202);
      expect(await app.sql("SELECT 1 FROM archive_checks WHERE blob=?", String(blob_key))).toEqual(
        []
      );
      expect((await lib.enroll("desk", digest, owner)).active).toBe(true);
    });

    it("rechecks a field root after a missing chunk is supplied", async () => {
      const app = current(),
        lib = library(app, "field-repair"),
        owner = device();
      const prefix = lib.data + "fields/";
      const chunks = ["a".repeat(1024 * 1024), "z"];
      const index = encode(["tau.field-parts@1", chunks.map(c => [String(c.length), sha(c)])]);
      const whole = chunks.join("");
      const root = encode([
        "tau.field@1",
        "canonical-field-json@1",
        String(whole.length),
        sha(whole),
        [["2", sha(index)]],
      ]);
      const id = sha(root);
      await lib.write(prefix + "roots/" + id + ".bin", root);
      await lib.write(prefix + "pages/" + sha(index) + ".bin", index);
      const put = (part: string) => lib.write(prefix + "chunks/" + sha(part) + ".bin", part);
      await put(chunks[0]);
      const page = encode([
        {
          ref: { table: "folders", key: "f", birth: "seed" },
          fields: { body: { value: { $tauField: id } } },
        },
      ]);
      const part = { hash: sha(page), rows: 1, bytes: page.length, rawBytes: page.length };
      await lib.write(
        lib.checkpoint.replace("checkpoint.json", "checkpoint-parts/" + part.hash + ".bin"),
        page
      );
      await lib.write(
        lib.checkpoint,
        encode({
          format: "checkpoint-pages-zlib-v1",
          header: lib.header,
          rowCount: 1,
          parts: [part],
          fieldRoots: [id],
        })
      );
      const proof = await lib.watermark("desk");
      expect(await lib.enroll("desk", proof, owner)).toMatchObject({ active: false, repair: true });
      await put(chunks[1]);
      expect(await lib.enroll("desk", proof, owner)).toMatchObject({ active: true });
    });

    it("distinguishes resumed scans and rejected registrations without exposing library or device values", async () => {
      const app = current(),
        source = "private-source-canary",
        actor = "private-actor-canary",
        lib = library(app, source),
        owner = device();
      await lib.seed();
      const proof = await lib.watermark(actor);
      for (let n = 2; n < 70; n++) await lib.watermark(actor, String(n));
      const latest = await lib.watermark(actor, "70");
      expect(await lib.enroll(actor, proof, owner)).toMatchObject({
        accepted: false,
        active: false,
      });
      expect(await lib.enroll(actor, latest, owner)).toMatchObject({ active: true });
      const lines = await app.control<string[]>({ action: "logs" });
      const traces = lines
        .map(line => JSON.parse(line))
        .filter(row => row.event === "archive_scan");
      const first = traces[0];
      expect(first).toMatchObject({ transition: "start", outcome: "pending", requester: 1 });
      expect(first.checked).toBeGreaterThan(0);
      expect(first.remaining).toBeGreaterThan(0);
      expect(first.checked + first.remaining).toBe(71);
      expect(traces[1]).toMatchObject({ transition: "resume", job: first.job });
      const rejected = traces.findIndex(
        t => t.outcome === "rejected" && t.stage === "stale-registration"
      );
      expect(rejected).toBeGreaterThan(0);
      const retried = traces.slice(rejected + 1);
      expect(retried.reduce((total, t) => total + t.reads, 0)).toBeLessThan(first.checked);
      expect(traces.at(-1).outcome).toBe("activated");
      for (const value of [
        source,
        actor,
        proof,
        owner,
        latest,
        lib.root,
        lib.checkpoint,
        lib.scope.profile,
      ])
        expect(lines.join(" ")).not.toContain(value);
    });

    it("keeps old clients ordinary and binds automatic enrollment to its namespace and target", async () => {
      const app = current(),
        lib = library(app, "scope");
      const body = encode({ command: "capability", root: lib.root });
      const old = await app.request("/v1/archive", { method: "POST", body });
      expect(await old.json()).toEqual({ archive: 0 });
      const other = await app.request(
        "/v1/archive",
        { method: "POST", body, headers: credentials() },
        "other",
        otherToken
      );
      const { target } = await lib.capability();
      const otherTarget = String(((await other.json()) as Reply).target);
      expect(otherTarget).toMatch(/^[a-f0-9]{64}$/);
      expect(otherTarget).not.toEqual(target);
      await lib.seed();
      const actor = device(),
        digest = await lib.watermark("desk");
      await lib.request(
        { command: "status", actor: "desk", root: lib.root, target: otherTarget },
        actor,
        403
      );
      expect(await lib.enroll("desk", digest, actor, ["desk", "absent"])).toMatchObject({
        accepted: true,
        active: false,
      });
      expect((await lib.capability()).active).toBe(false);
      await lib.request({ command: "claim", scope: lib.scope }, actor, 403);
      await lib.request({ command: "collect", scope: lib.scope, target }, actor, 403);
      await lib.write(lib.root + "old.bin", "ordinary upload");
    });

    it.each(["complete", "missing origin", "wrong material", "wrong origin", "fork"])(
      "accepts repeated fingerprints without history only with matching declarations (%s)",
      async mode => {
        const app = current(),
          lib = library(app, "revision");
        const { profile } = lib.scope;
        const scope = { ...lib.scope, schemaRevision: 2 };
        const dataScope = { profile, schemaRevision: 1 };
        const descriptor = { protocol: 1, protocolEpoch: 1 };
        const prefix = lib.root + "schema/epoch-1/";
        await lib.seed();
        await lib.write(
          lib.root + "profiles/" + profile + ".bin",
          encode({ fingerprint: mode === "wrong material" ? { version: 2 } : fingerprint })
        );
        if (mode !== "missing origin")
          await lib.write(
            prefix + "1/" + profile + ".json",
            encode({ ...descriptor, ...dataScope })
          );
        await lib.write(
          prefix + "2/" + profile + ".json",
          encode({
            ...descriptor,
            profile,
            schemaRevision: 2,
            dataScope:
              mode === "wrong origin" ? { ...dataScope, profile: "c".repeat(64) } : dataScope,
          })
        );
        if (mode === "fork") {
          const other = { version: 2 },
            id = sha(encode(other));
          await lib.write(lib.root + "profiles/" + id + ".bin", encode({ fingerprint: other }));
          await lib.write(
            prefix + "2/" + id + ".json",
            encode({ ...descriptor, profile: id, schemaRevision: 2, dataScope })
          );
        }
        await lib.watermark("desk");
        const digest = await lib.watermark("desk", "2", {}, { schemaRevision: 2 });
        const { target } = await lib.capability();
        const registration = {
          command: "enroll",
          scope,
          actor: "desk",
          digest,
          members: ["desk"],
          dataScope,
          target,
        };
        const owner = device();
        const { active } = await lib.request(registration, owner);
        expect(active).toBe(mode === "complete");
        await restart(app);
        expect((await lib.capability()).active).toBe(mode === "complete");
        if (active) {
          const after = await lib.request({ command: "read", scope });
          expect(after.members).toEqual(["desk"]);
          expect(after.parent).toBe(scope.checkpoint);
          await lib.watermark("desk", "3", {}, { schemaRevision: 2 }, owner);
        } else {
          await lib.write(lib.root + "ordinary.bin", "no destructive activation");
        }
      }
    );

    it.each([
      "unreported",
      "unsettled",
      "fork",
      "stale",
      "credential",
      "shared device",
      "silent author",
      "cycle",
      "missing witness",
    ])("leaves the ordinary root writable when admission evidence is %s", async mode => {
      const app = current(),
        lib = library(app, "ordinary");
      await lib.seed();
      const owner = device(),
        phone = device();
      const first = await lib.watermark("desk");
      if (mode !== "missing witness") await lib.watermark("a");
      const second = await lib.watermark("b", "1", {}, { settled: mode !== "unsettled" });
      if (mode === "cycle" || mode === "missing witness") {
        await lib.retire("a", "b");
        await lib.retire(mode === "cycle" ? "b" : "desk", "a");
        await lib.enroll("desk", first, owner);
      } else {
        const third = await lib.watermark("a", "2");
        if (mode === "silent author") {
          const unreported = lib.event("unknown", "1", "1");
          await lib.write(unreported.key, unreported.body);
        }
        if (mode === "fork") await lib.watermark("b", "1", {}, { name: "conflict" });
        if (mode === "stale") await lib.watermark("b", "2");
        await lib.enroll("desk", first, owner);
        if (mode === "credential") {
          expect(await lib.enroll("desk", first, device())).toMatchObject({ accepted: false });
          await restart(app);
          await lib.enroll("desk", await lib.watermark("desk", "2"), owner);
        }
        await lib.enroll("a", third, device());
        if (mode !== "unreported")
          await lib.enroll("b", second, mode === "shared device" ? owner : phone);
      }
      expect((await lib.capability()).active).toBe(false);
      await lib.write(lib.root + "ordinary.bin", "still ordinary");
      expect((await app.request("/v1/objects/" + lib.checkpoint)).status).toBe(200);
    });
    it("persists an independently witnessed retirement chain and never reassigns its credentials", async () => {
      const app = current(),
        lib = library(app, "retired");
      await lib.seed();
      const owner = device(),
        digest = await lib.watermark("desk");
      await lib.watermark("a");
      await lib.watermark("b");
      await lib.retire("a", "b");
      await lib.retire("desk", "a");
      const { target } = await lib.capability();
      for (const bad of [undefined, sha("other")]) {
        await lib.request(
          {
            command: "enroll",
            scope: lib.scope,
            actor: "desk",
            digest,
            members: ["desk"],
            target: bad,
          },
          owner,
          403
        );
      }
      expect(await lib.enroll("desk", digest, owner)).toMatchObject({ active: true });
      await restart(app);
      expect(await lib.enroll("desk", digest, owner)).toMatchObject({ active: true });
      expect((await lib.read()).members).toEqual(["desk"]);
      const status = { command: "status", root: lib.root, target, actor: "desk" };
      await lib.request(status, device(), 403);
      expect(await lib.request({ ...status, actor: "a" }, device())).toMatchObject({
        active: true,
        retired: true,
      });
      expect(await lib.request(status, owner)).toMatchObject({ active: true });
      await lib.request({ command: "register", scope: lib.scope, actor: "desk" }, device(), 403);
      await lib.request({ command: "register", scope: lib.scope, actor: "b" }, device(), 403);
      expect((await lib.read()).members).toEqual(["desk"]);
      expect(JSON.stringify(await app.control({ action: "logs" }))).not.toContain(owner);
    });
    it("renews a pairing hold on one library without admitting a phantom device", async () => {
      const app = current(),
        lib = library(app, "joining"),
        sibling = library(app, "sibling");
      await lib.seed();
      await sibling.seed();
      const actor = device(),
        digest = await lib.watermark("desk");
      const join = { command: "joining", root: lib.root, target: (await lib.capability()).target };
      await lib.request({ ...join, target: (await sibling.capability()).target }, undefined, 403);
      expect(await lib.request(join)).toMatchObject({ accepted: true });
      expect((await lib.enroll("desk", digest, actor)).active).toBe(false);
      expect((await sibling.enroll("desk", await sibling.watermark("desk"), device())).active).toBe(
        true
      );
      const advance = (minutes: number) =>
        app.control({ action: "advanceClock", advanceMs: minutes * 60_000 });
      await advance(10);
      expect((await lib.request(join)).accepted).toBe(true);
      await restart(app);
      await advance(16);
      expect((await lib.enroll("desk", digest, actor)).active).toBe(false);
      await advance(26);
      expect((await lib.enroll("desk", digest, actor)).active).toBe(true);
      expect((await lib.request(join)).accepted).toBe(false);
      expect((await lib.read()).members).toEqual(["desk"]);
    });
    it("unblocks archiving after abandoned registration and requires the new root on retry", async () => {
      const app = current(),
        { lib, frame, owner, claim } = await activated(app, "cancelled-registration");
      const { scope } = lib;
      const pending = device();
      const register = { command: "register", scope, actor: "tablet" };
      const advance = (minutes: number) =>
        app.control({ action: "advanceClock", advanceMs: minutes * 60_000 });
      await lib.request(register, pending);
      await advance(10);
      await lib.request(register, pending);
      await restart(app);
      await advance(16);
      expect(await lib.read()).toMatchObject({
        blocked: true,
        members: ["desk", "phone", "tablet"],
      });
      await advance(26);
      const late = lib.event("tablet", "1", "11");
      expect((await lib.put(late.key, late.body, pending)).status).toBe(403);
      const head = await lib.read();
      expect(head).toMatchObject({ blocked: false, members: ["desk", "phone"] });
      const status = { command: "status", root: lib.root, target: head.target, actor: "tablet" };
      const { cursor } = (await (await app.request("/v1/changes")).json()) as { cursor: string };
      const check = { command: "check", scope, target: head.target, actor: "tablet", cursor };
      for (const request of [status, check]) {
        expect(await lib.request(request, pending, 403)).toEqual({ error: "archive_join_expired" });
        for (const credential of [undefined, device(), owner]) {
          const denied = await lib.request(request, credential, 403);
          expect(denied).toEqual({ error: expect.any(String) });
          expect(denied.error).not.toBe("archive_join_expired");
        }
        expect(await lib.request({ ...request, target: sha("elsewhere") }, pending, 403)).toEqual({
          error: "archive_forbidden",
        });
      }
      await lib.request(register, device(), 403);
      await lib.request({ ...register, actor: "someone-else" }, pending, 403);
      const task = { ...claim("desk"), revision: head.revision };
      await lib.request({ command: "claim", scope, task }, owner);
      const archive = plainArchive(lib, task, frame.hash);
      for (const [key, bytes] of archive.blobs) await lib.write(key, bytes, owner);
      await lib.request({ command: "commit", task, scope, root: archive.digest }, owner);
      await lib.request(register, pending, "reject");
      const pin = { target: head.target, root: archive.digest };
      await lib.request({ ...register, pin: { ...pin, root: head.parent } }, pending, "reject");
      expect((await lib.read()).members).toEqual(["desk", "phone"]);
      await lib.request({ ...register, pin }, pending);
      await lib.watermark("tablet", "1", { desk: "1" }, {}, pending);
      await lib.request({ ...register, pin }, pending);
      expect(await lib.request(status, pending)).toMatchObject({ active: true });
      expect(await lib.request(check, pending)).toMatchObject({
        active: true,
        head: { members: ["desk", "phone", "tablet"] },
      });
      await advance(45);
      expect(await lib.read()).toMatchObject({
        blocked: false,
        members: ["desk", "phone", "tablet"],
      });
    });
    it("renews only an active temporary device during long local preparation", async () => {
      const app = current(),
        { lib } = await activated(app, "preparing-registration");
      const pending = device();
      const { target } = await lib.capability();
      const register = { command: "register", scope: lib.scope, actor: "tablet" };
      const status = { command: "status", root: lib.root, target, actor: "tablet" };
      const advance = (minutes: number) =>
        app.control({ action: "advanceClock", advanceMs: minutes * 60_000 });
      await lib.request(register, pending);
      for (const minute of [10, 20, 30]) {
        await advance(minute);
        expect(await lib.request(status, pending)).toMatchObject({ active: true, joining: true });
      }
      await advance(46);
      expect(await lib.request(status, pending, 403)).toEqual({ error: "archive_join_expired" });
      expect((await lib.read()).members).not.toContain("tablet");
      await lib.request(register, pending);
      await lib.watermark("tablet", "1", { desk: "1" }, {}, pending);
      const settled = await lib.request(status, pending);
      expect(settled.active).toBe(true);
      expect(settled.joining).not.toBe(true);
      await advance(90);
      expect(await lib.request(status, pending)).toMatchObject({ active: true });
    });

    it("gives legacy joins time to finish and preserves writes and active field uploads", async () => {
      const app = current(),
        { lib } = await activated(app, "upgraded-registration");
      const writer = device(),
        uploading = device();
      const register = { command: "register", scope: lib.scope };
      await lib.request({ ...register, actor: "writer" }, writer);
      await lib.request({ ...register, actor: "uploading" }, uploading);
      const head = await lib.request({ ...register, actor: "cancelled" }, device());
      const frame = lib.event("writer", "1", "11");
      await lib.write(frame.key, frame.body, writer);
      await lib.request(
        {
          command: "stage",
          scope: lib.scope,
          target: head.target,
          parent: head.parent,
          revision: head.revision,
          frame: sha("upload"),
          actor: "uploading",
          sequence: "1",
        },
        uploading
      );
      // The previous server persisted the join holds without recording their start time.
      await app.sql("UPDATE archive_head SET ledger=json_remove(ledger,'$.joinExpires')");
      await restart(app);
      await app.control({ action: "advanceClock", advanceMs: 60 * 60_000 });
      expect((await lib.read()).members).toContain("cancelled");
      await app.control({ action: "advanceClock", advanceMs: 76 * 60_000 });
      expect(await lib.read()).toMatchObject({
        blocked: true,
        members: ["desk", "phone", "uploading", "writer"],
      });
      expect(await (await app.request("/v1/objects/" + frame.key)).text()).toBe(frame.body);
    });
    it("keeps an earlier progress report when the retired device's latest report was unsettled", async () => {
      const app = current(),
        { lib, frame, owner, phone, claim, phoneWatermark } = await activated(
          app,
          "retired-progress"
        );
      const { scope } = lib;
      await lib.watermark("phone", "2", { desk: "1" }, { settled: false }, phone);
      await lib.retire("desk", "phone", owner);
      const { members, revision, target } = await lib.read();
      const task = { ...claim("desk"), members, revision };
      await lib.request({ command: "claim", scope, task }, owner);
      const archive = plainArchive(lib, task, frame.hash);
      for (const [key, bytes] of archive.blobs) await lib.write(key, bytes, owner);
      await lib.request({ command: "commit", scope, task, root: archive.digest }, owner);
      await lib.request(
        { command: "collect", scope, target, revision, root: archive.digest },
        owner
      );
      expect((await app.request("/v1/objects/" + frame.key)).status).toBe(404);
      const old =
        "/v1/objects/" + lib.root + "peers/" + sha("phone") + "/" + phoneWatermark + ".json";
      const restored = await app.request(old);
      expect(restored.status).toBe(200);
      expect(sha(await restored.text())).toBe(phoneWatermark);
    });
    it("checks the authority again at PUT commit and leaves unrelated roots intact", async () => {
      const app = current(),
        lib = library(app, "live"),
        other = library(app, "other");
      const backup = "ordinary/backup.zip";
      await lib.seed();
      const sibling = other.root + "keep.bin";
      await lib.write(sibling, "sibling");
      await lib.write(backup, "backup");
      const path = "/v1/objects/" + lib.checkpoint;
      expect(
        (await app.request(path, { method: "PUT", body: "other namespace" }, "other", otherToken))
          .status
      ).toBe(200);
      const digest = await lib.watermark("desk");
      let release!: () => void;
      const delayed = "/v1/objects/" + lib.root + "delayed.bin";
      const stream = new ReadableStream({
        start(controller) {
          controller.enqueue(new Uint8Array([1]));
          release = () => controller.close();
        },
      });
      const pending = app.request(delayed, { method: "PUT", body: stream, duplex: "half" });
      try {
        await vi.waitFor(async () =>
          expect((await app.sql("SELECT blob_key FROM uploads")).length).toBeGreaterThan(0)
        );
        expect((await lib.enroll("desk", digest, device())).active).toBe(true);
      } finally {
        release();
        await pending;
      }
      expect((await pending).status).toBe(403);
      expect((await app.request(delayed)).status).toBe(404);
      expect((await app.request(path, { method: "DELETE" })).status).toBe(403);
      for (const names of [
        [sibling, lib.checkpoint, backup],
        [lib.checkpoint, sibling, backup],
      ]) {
        expect(
          (await app.request("/v1/objects/delete", { method: "POST", body: encode({ names }) }))
            .status
        ).toBe(403);
        expect(await (await app.request("/v1/objects/" + sibling)).text()).toBe("sibling");
        expect(await (await app.request("/v1/objects/" + backup)).text()).toBe("backup");
      }
      expect(
        (await app.request("/v1/objects/" + sibling, { method: "PUT", body: "still editable" }))
          .status
      ).toBe(200);
      expect((await app.request("/v1/objects/" + backup, { method: "DELETE" })).status).toBe(200);
      expect(await (await app.request(path, {}, "other", otherToken)).text()).toBe(
        "other namespace"
      );
      expect((await app.request(path)).status).toBe(200);
    });
    it("rechecks new members after evicting the Durable Object between inspection batches", async () => {
      const app = current(),
        lib = library(app, "interrupted");
      await lib.seed();
      const frames = Array.from({ length: 72 }, (_, index) =>
        lib.event("desk", String(index + 1), String(index + 1))
      );
      for (const frame of frames) await lib.write(frame.key, frame.body);
      const owner = device(),
        phone = device();
      const applied = { desk: String(frames.length) };
      const digest = await lib.watermark("desk", "1", applied);
      const { target } = await lib.capability();
      let mobile = "";
      const result = await lib.request(
        { command: "enroll", scope: lib.scope, target, actor: "desk", digest, members: ["desk"] },
        owner,
        200,
        async () => {
          await restart(app);
          mobile = await lib.watermark("phone", "1", applied);
        }
      );
      expect(mobile, "fixture did not span an inspection boundary").not.toBe("");
      expect(result.active).toBe(false);
      expect((await lib.capability()).active).toBe(false);
      expect((await lib.enroll("phone", mobile, phone, ["phone", "desk"])).active).toBe(true);
      expect((await lib.read()).members).toEqual(["desk", "phone"]);
    });
    it("requires the original event fields before takeover", async () => {
      const app = current(),
        lib = library(app, "dependency");
      await lib.seed();
      const frame = lib.event("desk", "1", "1", { body: { $tauField: sha("missing field") } });
      await lib.write(frame.key, frame.body);
      const digest = await lib.watermark("desk", "1", { desk: "1" });
      expect((await lib.enroll("desk", digest, device())).active).toBe(false);
      expect((await lib.capability()).active).toBe(false);
      expect(await (await app.request("/v1/objects/" + frame.key)).text()).toBe(frame.body);
    });
    it("serializes competing claims, rejects an old clock and invalidates the winner on membership change", async () => {
      const app = current(),
        { lib, owner, phone, claim, frame } = await activated(app, "contest");
      const old = lib.event("desk", "2", "9");
      expect([403, 409]).toContain((await lib.put(old.key, old.body, owner)).status);
      expect((await app.request("/v1/objects/" + old.key)).status).toBe(404);
      const wrong = lib.event("desk", "2", "11");
      expect((await lib.put(wrong.key, wrong.body, phone)).status).toBe(403);
      const tasks = [claim("desk"), claim("phone")];
      const compete = (n: number) =>
        lib.request({ command: "claim", scope: lib.scope, task: tasks[n] }, [owner, phone][n]);
      await Promise.all([compete(0), compete(1)]);
      const winner = (await lib.read()).task;
      expect(tasks).toContainEqual(winner);
      const reports = (await app.control<string[]>({ action: "logs" })).map(line =>
        JSON.parse(line)
      );
      const claimLogs = reports.filter(
        row => row.event === "archive_scan" && row.command === "claim"
      );
      expect(new Set(claimLogs.map(row => row.owner))).toEqual(
        new Set([(winner as Reply).owner === "desk" ? 1 : 2])
      );
      await restart(app);
      await Promise.all([compete(0), compete(1)]);
      expect((await lib.read()).task).toEqual(winner);
      const index = tasks.findIndex(task => task.round === (winner as Reply).round);
      const path = lib.root + "archive-v1/pages/" + sha("page") + ".bin";
      expect((await lib.put(path, "page", [phone, owner][index])).status).toBe(403);
      await lib.write(path, "page", [owner, phone][index]);
      await lib.retire(tasks[1 - index].owner, tasks[index].owner, [phone, owner][index]);
      expect((await lib.read()).task).toBeUndefined();
      const next = lib.root + "archive-v1/pages/" + sha("late") + ".bin";
      expect((await lib.put(next, "late", [owner, phone][index])).status).toBe(403);
      expect(await (await app.request("/v1/objects/" + frame.key)).text()).toBe(frame.body);
    });
    it("never promotes a format the current join reader cannot decode", async () => {
      const { lib, owner, claim, frame } = await activated(current(), "bad-header");
      const task = claim("desk"),
        scope = lib.scope;
      await lib.request({ command: "claim", scope, task }, owner);
      const archive = plainArchive(lib, task, frame.hash);
      const prefix = lib.root + "archive-v1/roots/";
      for (const [key, bytes] of archive.blobs)
        if (!key.startsWith(prefix)) await lib.write(key, bytes, owner);
      const raw = archive.blobs.get(prefix + archive.digest + ".bin")!;
      const malformed = encode({ ...JSON.parse(new TextDecoder().decode(raw)), unsupported: true });
      const root = sha(malformed);
      await lib.write(prefix + root + ".bin", malformed, owner);
      await lib.request({ command: "commit", task, scope, root }, owner, "reject");
      expect((await lib.read()).parent).toBe(scope.checkpoint);
    });
    it("rechecks the owner if a peer retires it while the root is being verified", async () => {
      const app = current(),
        { lib, owner, phone, claim, frame } = await activated(app, "revoked");
      const task = claim("desk"),
        scope = lib.scope;
      await lib.request({ command: "claim", scope, task }, owner);
      const archive = plainArchive(lib, task, frame.hash);
      for (const [key, bytes] of archive.blobs) await lib.write(key, bytes, owner);
      await interruptedDirectories(lib, owner);
      await lib.request(
        { command: "commit", task, scope, root: archive.digest },
        owner,
        "reject",
        async () => {
          await lib.retire("phone", "desk", phone);
        }
      );
      await restart(app);
      const head = await lib.read();
      expect(head.members).toEqual(["phone"]);
      expect(head.parent).toBe(scope.checkpoint);
      expect(head.task).toBeUndefined();
      expect(await (await app.request("/v1/objects/" + frame.key)).text()).toBe(frame.body);
    });
    it("won't replace or reclaim a checkpoint until its replacement is durably readable", async () => {
      const app = current(),
        { lib, owner, claim, frame } = await activated(app, "closure");
      const task = claim("desk"),
        scope = lib.scope;
      await lib.request({ command: "claim", scope, task }, owner);
      const archive = plainArchive(lib, task, frame.hash);
      const commit = { command: "commit", task, scope, root: archive.digest };
      const collect = {
        command: "collect",
        scope,
        root: archive.digest,
        target: task.target,
        revision: task.revision,
      };
      for (const [key, bytes] of archive.blobs)
        if (key !== archive.anchor) await lib.write(key, bytes, owner);
      await lib.request(commit, owner, "reject");
      expect((await lib.read()).parent).toBe(scope.checkpoint);
      await lib.request(collect, owner, "reject");
      expect((await app.request("/v1/objects/" + lib.checkpoint)).status).toBe(200);
      await restart(app);
      const original = archive.blobs.get(archive.anchor)!;
      await lib.write(archive.anchor, original, owner);
      const stale = plainArchive(lib, { ...task, round: randomUUID() }, frame.hash);
      for (const [key, bytes] of stale.blobs)
        if (!archive.blobs.has(key)) await lib.write(key, bytes, owner);
      await lib.request({ ...commit, root: stale.digest }, owner, "reject");
      expect((await lib.read()).parent).toBe(scope.checkpoint);
      const orphaned = await interruptedDirectories(lib, owner);
      let interrupted = false;
      await lib.request(commit, owner, 200, async () => {
        await restart(app);
        expect((await lib.read()).parent).toBe(scope.checkpoint);
        interrupted = true;
      });
      expect(interrupted, "fixture did not span a verification boundary").toBe(true);
      const traces = (await app.control<string[]>({ action: "logs" })).map(line =>
        JSON.parse(line)
      );
      const committed = traces
        .filter(row => row.event === "archive_scan" && row.command === "commit")
        .at(-1);
      expect(committed).toMatchObject({ outcome: "ok", committedBy: 1 });
      expect(committed.owner).toBeUndefined();
      await restart(app);
      expect((await lib.read()).parent).toBe(archive.digest);
      expect(
        (
          await app.request("/v1/objects/" + archive.anchor, {
            method: "DELETE",
            headers: credentials(owner),
          })
        ).status
      ).toBe(403);
      const version = await app.control<{ lease: string; blob_key: string }>({
        action: "acquire",
        key: archive.anchor,
      });
      await app.control({ action: "release", lease: version.lease });
      await app.bucket.delete(version.blob_key);
      await lib.request(collect, owner, "reject");
      expect((await lib.read()).reclaimed).not.toBe(true);
      expect(await (await app.request("/v1/objects/" + frame.key)).text()).toBe(frame.body);
      await app.bucket.put(version.blob_key, original);
      const reader = await app.control<{ lease: string; blob_key: string }>({
        action: "acquire",
        key: frame.key,
      });
      const tail = lib.event("desk", "2", "11");
      await lib.request(
        {
          command: "stage",
          scope,
          target: task.target,
          parent: archive.digest,
          revision: task.revision,
          frame: tail.hash,
          actor: "desk",
          sequence: "2",
        },
        owner
      );
      await lib.request(collect, owner, "reject");
      expect((await app.request("/v1/objects/" + frame.key)).status).toBe(200);
      await lib.write(tail.key, tail.body, owner);
      await app.control({ action: "failGarbage", enabled: true });
      const racing = lib.event("desk", "3", "12");
      await lib.request(collect, owner, 200, async () => {
        await restart(app);
        await app.control({ action: "failGarbage", enabled: true });
        await lib.write(racing.key, racing.body, owner);
      });
      expect(await (await app.request("/v1/objects/" + racing.key)).text()).toBe(racing.body);
      expect((await app.request("/v1/objects/" + orphaned[0])).status).toBe(404);
      expect((await lib.read()).reclaimed).toBe(true);
      expect((await app.request("/v1/objects/" + frame.key)).status).toBe(404);
      expect((await app.request("/v1/objects/" + lib.checkpoint)).status).toBe(404);
      await app.control({ action: "alarm" });
      expect(await (await app.bucket.get(reader.blob_key))?.text()).toBe(frame.body);
      await app.control({ action: "release", lease: reader.lease });
      await app.control({ action: "alarm" });
      expect(await app.bucket.head(reader.blob_key)).not.toBeNull();
      await app.control({ action: "failGarbage", enabled: false });
      await vi.waitFor(async () => {
        await app.control({ action: "alarm" });
        expect(await app.bucket.head(reader.blob_key)).toBeNull();
      });
      await restart(app);
      expect(await lib.request(collect, owner)).toMatchObject({ deleted: 0, bytes: 0 });
      expect(await (await app.request("/v1/objects/" + tail.key)).text()).toBe(tail.body);
      for (const [name, bytes] of archive.blobs) {
        const response = await app.request("/v1/objects/" + name);
        expect(response.status).toBe(200);
        expect(sha(new Uint8Array(await response.arrayBuffer()))).toBe(sha(bytes));
      }
    });
  });
}
