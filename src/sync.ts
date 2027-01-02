import type {
  PluginWebSocket,
  SyncChangeBatch,
  SyncProvider,
  SyncWatchCallbacks,
  SyncWatchHandle,
} from "@tau/plugins";

interface Config {
  url: string;
  token: string;
  namespace: string;
}
function parse(value: unknown): Config {
  if (!value || typeof value !== "object" || Array.isArray(value))
    throw new Error("SYNC_CONFIG_INVALID");
  const input = value as Record<string, unknown>;
  if (
    typeof input.url !== "string" ||
    typeof input.token !== "string" ||
    !input.token ||
    /[\r\n]/.test(input.token)
  )
    throw new Error("SYNC_CONFIG_INVALID");
  let url: URL;
  try {
    url = new URL(input.url);
  } catch {
    throw new Error("SYNC_SERVER_URL_INVALID");
  }
  if (
    url.username ||
    url.password ||
    url.search ||
    url.hash ||
    !(
      url.protocol === "https:" ||
      (url.protocol === "http:" && ["localhost", "127.0.0.1", "[::1]"].includes(url.hostname))
    )
  )
    throw new Error("SYNC_SERVER_URL_REQUIRES_TLS");
  const namespace =
    typeof input.namespace === "string" && input.namespace ? input.namespace : "default";
  if (!/^[a-zA-Z0-9_-]{1,128}$/.test(namespace)) throw new Error("SYNC_NAMESPACE_INVALID");
  return { url: url.href.replace(/\/?$/, "/"), token: input.token, namespace };
}
function key(name: string): string {
  if (
    !name ||
    name.length > 4096 ||
    /[\\:]/.test(name) ||
    Array.from(name).some(c => c.charCodeAt(0) < 32 || c.charCodeAt(0) === 127) ||
    name.split("/").some(part => !part || part === "." || part === "..")
  )
    throw new Error("SYNC_OBJECT_KEY_INVALID");
  return name.split("/").map(encodeURIComponent).join("/");
}
export class SyncServerProvider implements SyncProvider {
  constructor(
    private readonly config: Config,
    private readonly fetcher: typeof globalThis.fetch,
    private readonly websocket: PluginWebSocket
  ) {}
  private controlled = false;
  private automatic = false;
  private roundCheck = false;
  #device?: string;
  bindArchiveDevice(credential: string) {
    if (!this.automatic || !/^[0-9a-f]{64}$/.test(credential))
      throw new Error("REPLICA_DEVICE_CREDENTIAL_UNAVAILABLE");
    this.#device = credential;
  }
  async archive(input: unknown): Promise<unknown> {
    if (!input || typeof input !== "object") throw new Error("REPLICA_ARCHIVE_INVALID");
    const command = Reflect.get(input, "command");
    const probe = command === "capability";
    const negotiate = probe && Reflect.get(input, "auto") === 1;
    const check = command === "check";
    if (check && (!this.roundCheck || !this.#device || !this.controlled))
      throw new Error("REPLICA_ARCHIVE_INVALID");
    const upgrade = command === "status" || command === "enroll";
    const joining = command === "joining";
    if (
      joining
        ? !this.automatic
        : upgrade
          ? !this.automatic || !this.#device
          : !probe && !this.controlled
    )
      throw new Error("REPLICA_ARCHIVE_INVALID");
    const next = () =>
      this.request(
        "v1/archive",
        {
          method: "POST",
          headers: {
            "Content-Type": "application/json",
            ...(negotiate ? { "X-Tau-Automatic": "1" } : {}),
          },
          body: JSON.stringify(negotiate ? { command, root: Reflect.get(input, "root") } : input),
        },
        probe ? 30000 : 120000
      );
    let response = await next();
    const started = Date.now();
    while (response.status === 202) {
      const page = await this.json<unknown>(response);
      if (
        !page ||
        typeof page !== "object" ||
        Reflect.get(page, "pending") !== true ||
        (command !== "enroll" && command !== "commit" && command !== "collect")
      )
        throw new Error("REPLICA_ARCHIVE_INVALID");
      if (Date.now() - started >= 90000) {
        if (command === "enroll") return { accepted: true, active: false };
        throw new Error("SYNC_HTTP_503");
      }
      response = await next();
    }
    if (!response.ok) {
      if ((command === "status" || check) && response.status === 403) {
        const rejected = await this.json<unknown>(response).catch(() => undefined);
        if (
          rejected &&
          typeof rejected === "object" &&
          !Array.isArray(rejected) &&
          Reflect.get(rejected, "error") === "archive_join_expired"
        )
          throw new Error("REPLICA_ARCHIVE_JOIN_EXPIRED");
        throw new Error("REPLICA_ARCHIVE_DEVICE_UNREGISTERED");
      }
      await response.body?.cancel().catch(() => undefined);
      if (probe && [404, 405, 501].includes(response.status)) return { archive: 0 };
      if (check && [404, 405, 409, 501].includes(response.status)) {
        this.roundCheck = false;
        return { unsupported: true };
      }
      if (command === "collect" && response.status === 403)
        throw new Error("REPLICA_DELETE_FORBIDDEN");
      throw new Error(`SYNC_HTTP_${response.status}`);
    }
    const result = await this.json<unknown>(response);
    if (probe) {
      this.automatic =
        !!result &&
        typeof result === "object" &&
        negotiate &&
        Reflect.get(result, "automatic") === true;
      this.controlled =
        !!result && typeof result === "object" && Reflect.get(result, "archive") === 1;
      this.roundCheck =
        this.automatic &&
        Reflect.get(input, "roundCheck") === 1 &&
        Reflect.get(result as object, "syncCheck") === 1;
    } else if (
      upgrade &&
      result &&
      typeof result === "object" &&
      Reflect.get(result, "active") === true
    )
      this.controlled = true;
    if (probe && this.automatic) {
      const reply: Record<string, unknown> = { ...(result as object) };
      // Older plugins forward the service capability unchanged. Only advertise our own handshake.
      delete reply.syncCheck;
      delete reply.roundCheck;
      if (this.roundCheck) reply.roundCheck = 1;
      reply.deviceScope = JSON.stringify([this.config.url, this.config.namespace]);
      return reply;
    }
    if (check) {
      if (!result || typeof result !== "object" || Reflect.get(result, "active") !== true)
        throw new Error("REPLICA_ARCHIVE_INVALID");
      const retired = Reflect.get(result, "retired");
      if (retired !== undefined && typeof retired !== "boolean")
        throw new Error("REPLICA_ARCHIVE_INVALID");
      if (retired) return { active: true, retired: true };
      const head = Reflect.get(result, "head");
      if (!head || typeof head !== "object" || Array.isArray(head))
        throw new Error("REPLICA_ARCHIVE_INVALID");
      return { active: true, head, batch: this.changes(Reflect.get(result, "batch")) };
    }
    return result;
  }
  private url(path: string): URL {
    return new URL(path, this.config.url);
  }
  private async request(
    path: string,
    init: RequestInit = {},
    timeoutMs = 30_000
  ): Promise<Response> {
    const headers = new Headers(init.headers);
    headers.set("Authorization", `Bearer ${this.config.token}`);
    headers.set("X-Tau-Namespace", this.config.namespace);
    if (this.automatic) headers.set("X-Tau-Automatic", "1");
    if (this.#device) headers.set("X-Tau-Device", this.#device);
    if (this.controlled) headers.set("X-Tau-Archive", "1");
    try {
      return await this.fetcher(this.url(path), {
        ...init,
        ...(this.#device ? { redirect: "error" as const } : {}),
        headers,
        signal: AbortSignal.timeout(timeoutMs),
      });
    } catch {
      throw new Error("SYNC_NETWORK_UNAVAILABLE");
    }
  }
  private async checked(
    path: string,
    init: RequestInit = {},
    timeoutMs = 30_000
  ): Promise<Response> {
    const response = await this.request(path, init, timeoutMs);
    if (!response.ok) {
      await response.body?.cancel().catch(() => undefined);
      throw new Error(`SYNC_HTTP_${response.status}`);
    }
    return response;
  }
  private async json<T>(response: Response): Promise<T> {
    try {
      return (await response.json()) as T;
    } catch {
      throw new Error("SYNC_RESPONSE_INVALID");
    }
  }
  uploadFile(name: string, content: Uint8Array): Promise<boolean> {
    return this.put(name, content, false);
  }
  createFileIfAbsent(name: string, content: Uint8Array): Promise<boolean> {
    return this.put(name, content, true);
  }
  private async put(name: string, bytes: Uint8Array, immutable: boolean): Promise<boolean> {
    const response = await this.request(
      `v1/objects/${key(name)}`,
      {
        method: "PUT",
        body: new Blob([new Uint8Array(bytes)]),
        headers: immutable ? { "If-None-Match": "*" } : undefined,
      },
      300_000
    );
    await response.body?.cancel().catch(() => undefined);
    if (immutable && response.status === 412) return false;
    if (!response.ok) throw new Error(`SYNC_HTTP_${response.status}`);
    return true;
  }
  async downloadFile(name: string): Promise<Uint8Array> {
    // Public 8 MiB chunks can take longer than the control-request deadline on a slow link.
    const response = await this.checked(`v1/objects/${key(name)}`, {}, 300_000);
    try {
      return new Uint8Array(await response.arrayBuffer());
    } catch {
      throw new Error("SYNC_RESPONSE_INCOMPLETE");
    }
  }
  async fileExists(name: string): Promise<boolean> {
    const response = await this.request(`v1/objects/${key(name)}`, { method: "HEAD" });
    await response.body?.cancel().catch(() => undefined);
    if (response.status === 404) return false;
    if (!response.ok) throw new Error(`SYNC_HTTP_${response.status}`);
    return true;
  }
  private supportsChallenge = true;
  private supportsBatch = true;
  async proveObjects(
    challenges: readonly { name: string; nonce: string }[]
  ): Promise<readonly (string | null)[] | null> {
    if (!this.supportsBatch) return null;
    if (!challenges.length || challenges.length > 16) throw new Error("SYNC_CHALLENGE_INVALID");
    const names = new Set<string>(),
      nonces = new Set<string>();
    for (const { name, nonce } of challenges) {
      key(name);
      if (names.has(name) || nonces.has(nonce) || !/^[a-f0-9]{64}$/.test(nonce))
        throw new Error("SYNC_CHALLENGE_INVALID");
      names.add(name);
      nonces.add(nonce);
    }
    const response = await this.request("v1/proofs", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ challenges }),
    });
    if (response.status !== 200) {
      await response.body?.cancel().catch(() => undefined);
      if ([404, 405, 501].includes(response.status)) this.supportsBatch = false;
      return null;
    }
    const value = await this.json<{ proofs?: unknown }>(response);
    if (!Array.isArray(value?.proofs) || value.proofs.length > names.size) return null;
    const results = new Map<string, string | null>();
    for (const entry of value.proofs) {
      if (
        !entry ||
        !names.has(entry.name) ||
        results.has(entry.name) ||
        !(
          entry.proof === null ||
          (typeof entry.proof === "string" && /^[a-f0-9]{64}$/.test(entry.proof))
        )
      )
        return null;
      results.set(entry.name, entry.proof);
    }
    return challenges.map(({ name }) => results.get(name) ?? null);
  }
  async proveObject(name: string, nonce: string): Promise<string | null> {
    if (!this.supportsChallenge) return null;
    if (!/^[a-f0-9]{64}$/.test(nonce)) throw new Error("SYNC_CHALLENGE_INVALID");
    const response = await this.request(`v1/objects/${key(name)}`, {
      method: "HEAD",
      headers: { "X-Tau-Challenge": nonce },
    });
    await response.body?.cancel().catch(() => undefined);
    if (response.status !== 200) return null;
    const proof = response.headers.get("X-Tau-Proof");
    // Earlier servers implement ordinary HEAD and return only the upload ETag.
    if (!proof) this.supportsChallenge = false;
    return proof && /^[a-f0-9]{64}$/.test(proof) ? proof : null;
  }
  async listFiles(prefix = "") {
    if (prefix) key(prefix.replace(/\/$/, ""));
    const files: {
      path: string;
      name: string;
      size: number;
      hash?: string;
      lastModified?: number;
    }[] = [];
    const cursors = new Set<string>();
    let after = "";
    do {
      const search = new URLSearchParams({ prefix, limit: "256", ...(after ? { after } : {}) });
      const response = await this.checked(`v1/objects?${search}`);
      const page = await this.json<{ files?: unknown; next?: unknown }>(response);
      if (
        !page ||
        !Array.isArray(page.files) ||
        page.files.length > 256 ||
        typeof page.next !== "string"
      )
        throw new Error("SYNC_LIST_INVALID");
      for (const entry of page.files) {
        if (
          !entry ||
          typeof entry !== "object" ||
          typeof entry.path !== "string" ||
          !entry.path.startsWith(prefix) ||
          (after && entry.path <= after) ||
          !Number.isSafeInteger(entry.size) ||
          entry.size < 0
        )
          throw new Error("SYNC_LIST_INVALID");
        key(entry.path);
        files.push({
          path: entry.path,
          name: entry.path.slice(entry.path.lastIndexOf("/") + 1),
          size: entry.size,
          ...(typeof entry.hash === "string" ? { hash: entry.hash } : {}),
          ...(typeof entry.lastModified === "number" ? { lastModified: entry.lastModified } : {}),
        });
      }
      after = page.next;
      if (after && (cursors.has(after) || !page.files.length)) throw new Error("SYNC_LIST_STALLED");
      if (after) cursors.add(after);
    } while (after);
    if (new Set(files.map(file => file.path)).size !== files.length)
      throw new Error("SYNC_LIST_DUPLICATED");
    return files;
  }
  async deleteObjects(names: readonly string[]) {
    if (names.length > 256 || new Set(names).size !== names.length)
      throw new Error("SYNC_DELETE_INVALID");
    names.forEach(key);
    const response = await this.checked("v1/objects/delete", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ names }),
    });
    const value = await this.json<{ deleted?: unknown }>(response);
    if (
      !value ||
      !Array.isArray(value.deleted) ||
      value.deleted.length !== names.length ||
      new Set(value.deleted).size !== names.length ||
      value.deleted.some(name => typeof name !== "string" || !names.includes(name))
    )
      throw new Error("SYNC_DELETE_INVALID");
    return { deleted: value.deleted as string[] };
  }
  async listChanges(cursor?: string): Promise<SyncChangeBatch> {
    if (cursor !== undefined && (!cursor || cursor.length > 4096))
      throw new Error("SYNC_CURSOR_INVALID");
    const search = new URLSearchParams({ limit: "256", ...(cursor ? { cursor } : {}) });
    const response = await this.checked(`v1/changes?${search}`);
    return this.changes(await this.json<SyncChangeBatch>(response));
  }
  private changes(batch: SyncChangeBatch): SyncChangeBatch {
    if (
      !batch ||
      typeof batch.cursor !== "string" ||
      !batch.cursor ||
      batch.cursor.length > 4096 ||
      !Array.isArray(batch.changes) ||
      batch.changes.length > 256 ||
      (batch.hasMore !== undefined && typeof batch.hasMore !== "boolean") ||
      (batch.resetRequired !== undefined && typeof batch.resetRequired !== "boolean")
    )
      throw new Error("SYNC_CHANGES_INVALID");
    for (const change of batch.changes) {
      if (
        !change ||
        (change.type !== "put" && change.type !== "delete") ||
        typeof change.path !== "string"
      )
        throw new Error("SYNC_CHANGES_INVALID");
      key(change.path);
    }
    return batch;
  }
  watch(
    callbacks: SyncWatchCallbacks & { isCurrent?(): boolean; websocket?: PluginWebSocket }
  ): SyncWatchHandle {
    let stopped = false,
      attempt = 0,
      controller: AbortController | undefined;
    let retry: ReturnType<typeof setTimeout> | undefined,
      deadline: ReturnType<typeof setTimeout> | undefined;
    let closing: Promise<void> | undefined;
    const pendingSockets = new Set<Promise<void>>();
    const state = (value: "connected" | "reconnecting" | "disconnected") => {
      if (!stopped) callbacks.onState(value);
    };
    const connect = () => {
      if (stopped || callbacks.signal.aborted || callbacks.isCurrent?.() === false) return;
      state("reconnecting");
      if (stopped || callbacks.signal.aborted || callbacks.isCurrent?.() === false) return;
      controller = new AbortController();
      const scope = controller;
      const failed = () => {
        if (stopped || scope !== controller || retry !== undefined) return;
        clearTimeout(deadline);
        scope.abort();
        state("reconnecting");
        const delay =
          Math.min(1000 * 2 ** Math.min(attempt++, 5), 30_000) * (0.8 + Math.random() * 0.4);
        retry = setTimeout(() => {
          retry = undefined;
          connect();
        }, delay);
      };
      try {
        const url = this.url("v1/ws");
        url.protocol = url.protocol === "https:" ? "wss:" : "ws:";
        const current = (callbacks.websocket ?? this.websocket).connect(url.href, [], {
          signal: scope.signal,
        });
        const released = new Promise<void>(resolve =>
          current.addEventListener("close", () => resolve(), { once: true })
        );
        pendingSockets.add(released);
        void released.then(() => pendingSockets.delete(released));
        let authenticated = false,
          idleMilliseconds = 45_000;
        const arm = (milliseconds: number) => {
          clearTimeout(deadline);
          deadline = setTimeout(failed, milliseconds);
        };
        arm(10_000);
        current.addEventListener("open", () => {
          if (stopped || scope !== controller || callbacks.isCurrent?.() === false) return;
          current.send(
            JSON.stringify({
              type: "auth",
              token: this.config.token,
              namespace: this.config.namespace,
            })
          );
        });
        current.addEventListener("message", event => {
          if (stopped || scope !== controller || callbacks.isCurrent?.() === false) return;
          try {
            if (typeof event.data !== "string" || event.data.length > 4096) throw new Error();
            const message = JSON.parse(event.data) as { type?: unknown; heartbeatMs?: unknown };
            if (message.type === "authenticated" && !authenticated) {
              if (
                typeof message.heartbeatMs === "number" &&
                Number.isSafeInteger(message.heartbeatMs) &&
                message.heartbeatMs > 0
              )
                idleMilliseconds = Math.min(
                  2_147_483_647,
                  Math.max(45_000, message.heartbeatMs * 3)
                );
              authenticated = true;
              attempt = 0;
              arm(idleMilliseconds);
              state("connected");
            } else if (message.type === "ping" && authenticated) {
              arm(idleMilliseconds);
              current.send(JSON.stringify({ type: "pong" }));
            } else if (message.type === "change" && authenticated) {
              arm(idleMilliseconds);
              callbacks.onChange();
            } else throw new Error();
          } catch {
            failed();
          }
        });
        current.addEventListener("error", failed);
        current.addEventListener("close", failed);
      } catch {
        failed();
      }
    };
    const close = (): Promise<void> => {
      if (closing) return closing;
      stopped = true;
      clearTimeout(retry);
      clearTimeout(deadline);
      callbacks.signal.removeEventListener("abort", aborted);
      controller?.abort();
      closing = Promise.all([...pendingSockets]).then(() => undefined);
      return closing;
    };
    const aborted = () => {
      void close();
    };
    callbacks.signal.addEventListener("abort", aborted, { once: true });
    if (callbacks.signal.aborted) void close();
    else connect();
    return { close };
  }
}
export function createSyncServerProvider(
  config: unknown,
  fetch: typeof globalThis.fetch,
  websocket: PluginWebSocket
): SyncServerProvider {
  return new SyncServerProvider(parse(config), fetch, websocket);
}
