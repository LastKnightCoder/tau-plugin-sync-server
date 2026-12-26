import { hash, digest } from "./archive-format";
import { createHash } from "node:crypto";
import { Authenticator, bearer, credentialQuery } from "./auth";
import { loadConfig, type Env } from "./config";
import { objectKey, validKey, validPrefix } from "./keys";
import { failure, hubName, json, log, pageLimit, ProtocolError, record } from "./protocol";
import { controlPayload, upload } from "./uploads";
export { SyncHub } from "./hub";

async function objectProof(
  result: R2ObjectBody,
  key: string,
  nonce: string,
  expected: number,
  signal: AbortSignal
) {
  if (result.size !== expected) throw new Error("object_unavailable");
  const hash = createHash("sha256").update(`tau-object-v1\n${nonce}\n${key}\n`);
  let size = 0;
  await result.body.pipeTo(
    new WritableStream<Uint8Array>({
      write(chunk) {
        size += chunk.byteLength;
        if (size > expected) throw new Error("object_unavailable");
        hash.update(chunk);
      },
    }),
    { signal }
  );
  if (size !== expected) throw new Error("object_unavailable");
  return hash.digest("hex");
}

function challenges(payload: unknown) {
  if (
    !record(payload) ||
    !Array.isArray(payload.challenges) ||
    !payload.challenges.length ||
    payload.challenges.length > 16
  )
    throw new ProtocolError(400, "invalid_challenge");
  const names = new Set<string>(),
    nonces = new Set<string>();
  return payload.challenges.map(item => {
    if (
      !record(item) ||
      typeof item.name !== "string" ||
      !validKey(item.name) ||
      typeof item.nonce !== "string" ||
      !/^[a-f0-9]{64}$/.test(item.nonce) ||
      names.has(item.name) ||
      nonces.has(item.nonce)
    )
      throw new ProtocolError(400, "invalid_challenge");
    names.add(item.name);
    nonces.add(item.nonce);
    return { name: item.name, nonce: item.nonce };
  });
}

export default {
  async fetch(request: Request, env: Env, ctx: ExecutionContext): Promise<Response> {
    const hub = env.HUB.get(env.HUB.idFromName(hubName));
    let unavailable = "index_unavailable";
    let configured = false;
    try {
      let config;
      try {
        config = loadConfig(env);
      } catch {
        throw new ProtocolError(503, "not_ready");
      }
      configured = true;
      const url = new URL(request.url),
        path = url.pathname;
      if (
        !(await hub.admit(
          request.headers.get("CF-Connecting-IP") ?? "local",
          path === "/healthz" || path === "/readyz"
        ))
      )
        throw new ProtocolError(429, "rate_limited");
      if (credentialQuery(url.searchParams))
        throw new ProtocolError(400, "credential_query_forbidden");
      let headerBytes = 0;
      for (const [key, value] of request.headers) headerBytes += key.length + value.length + 4;
      if (headerBytes > 16 * 1024) throw new ProtocolError(400, "invalid_headers");
      if (path === "/healthz" && request.method === "GET") return json({ ok: true });
      if (path === "/readyz" && request.method === "GET") {
        try {
          const [ready] = await Promise.all([
            hub.ready(),
            env.BLOBS.list({ prefix: "blobs/", limit: 1 }),
          ]);
          if (!ready) throw new Error();
        } catch {
          throw new ProtocolError(503, "not_ready");
        }
        return json({ ok: true });
      }
      if (path === "/v1/ws" && request.method === "GET") {
        if (url.search) throw new ProtocolError(400, "invalid_socket_query");
        const response = await hub.fetch(request);
        if (response.status >= 400) await hub.record({ errors: 1 });
        return response;
      }
      const namespace = request.headers.get("X-Tau-Namespace") ?? "";
      const token = bearer(request.headers);
      if (token === undefined || !new Authenticator(config).authorize(token, namespace))
        throw new ProtocolError(401, "unauthorized");
      const automatic = request.headers.get("X-Tau-Automatic") === "1";
      const device = request.headers.get("X-Tau-Device");
      const access = { automatic, device: automatic && hash(device) ? digest(device) : "" };
      if (path === "/v1/archive" && request.method === "POST") {
        const input = await controlPayload(request, "archive_invalid", 1024 * 1024);
        const reply = await hub.archive(namespace, input, access);
        return json(reply.value, reply.status);
      }
      if (path === "/metrics" && request.method === "GET") return json(await hub.metrics());
      if (path === "/v1/objects" && request.method === "GET") {
        let limit: number;
        try {
          limit = pageLimit(url.searchParams);
        } catch {
          throw new ProtocolError(400, "invalid_list");
        }
        const prefix = url.searchParams.get("prefix") ?? "",
          after = url.searchParams.get("after") ?? "";
        if (!validPrefix(prefix) || (after && !validKey(after)))
          throw new ProtocolError(400, "invalid_list");
        return json(await hub.list(namespace, prefix, after, limit));
      }
      if (path === "/v1/changes" && request.method === "GET") {
        const result = await hub.changes(
          namespace,
          url.searchParams.get("cursor") ?? "",
          pageLimit(url.searchParams)
        );
        if ("error" in result) throw new ProtocolError(400, result.error);
        return json(result);
      }
      if (path === "/v1/proofs" && request.method === "POST") {
        const batch = challenges(await controlPayload(request, "invalid_challenge", 128 * 1024));
        let remaining = 8 * 1024 * 1024;
        const proofs = [];
        for (const { name, nonce } of batch) {
          request.signal.throwIfAborted();
          const object = await hub.acquire(namespace, name);
          let proof: string | null = null;
          if (object) {
            try {
              if (object.size > remaining) throw new ProtocolError(413, "proof_budget_exceeded");
              remaining -= object.size;
              const result = await env.BLOBS.get(object.blob_key);
              if (result)
                proof = await objectProof(result, name, nonce, object.size, request.signal);
            } catch (error) {
              if (error instanceof ProtocolError) throw error;
              request.signal.throwIfAborted();
            } finally {
              ctx.waitUntil(
                hub.release(object.lease).catch(() => log("read_cleanup", "index_unavailable", 500))
              );
            }
          }
          proofs.push({ name, proof });
        }
        return json({ proofs });
      }
      if (path === "/v1/objects/delete" && request.method === "POST") {
        const payload = await controlPayload(request, "invalid_delete", 2 * 1024 * 1024);
        if (
          !record(payload) ||
          !Array.isArray(payload.names) ||
          payload.names.length > 256 ||
          !payload.names.every(name => typeof name === "string" && validKey(name)) ||
          new Set(payload.names).size !== payload.names.length
        )
          throw new ProtocolError(400, "invalid_delete");
        unavailable = "delete_unavailable";
        if (!(await hub.delete(namespace, payload.names, access)))
          throw new ProtocolError(403, "archive_forbidden");
        return json({ deleted: payload.names });
      }
      if (!path.startsWith("/v1/objects/")) throw new ProtocolError(404, "not_found");
      const key = objectKey(path);
      if (!validKey(key)) throw new ProtocolError(400, "invalid_object_key");
      switch (request.method) {
        case "GET":
        case "HEAD": {
          const nonce = request.method === "HEAD" ? request.headers.get("X-Tau-Challenge") : null;
          if (nonce !== null && !/^[a-f0-9]{64}$/.test(nonce))
            throw new ProtocolError(400, "invalid_challenge");
          const object = await hub.acquire(namespace, key);
          if (!object) throw new ProtocolError(404, "not_found");
          let stored: R2Object | null;
          let body: ReadableStream | null = null;
          let proof: string | undefined;
          try {
            if (request.method === "HEAD" && !nonce) stored = await env.BLOBS.head(object.blob_key);
            else {
              const result = await env.BLOBS.get(object.blob_key);
              stored = result;
              body = result?.body ?? null;
              if (nonce && result) {
                proof = await objectProof(result, key, nonce, object.size, request.signal);
              }
            }
          } catch {
            throw new ProtocolError(503, "object_unavailable");
          } finally {
            ctx.waitUntil(
              hub.release(object.lease).catch(() => log("read_cleanup", "index_unavailable", 500))
            );
          }
          if (!stored || stored.size !== object.size)
            throw new ProtocolError(503, "object_unavailable");
          const headers = {
            "Content-Type": "application/octet-stream",
            "Content-Length": String(object.size),
            ETag: `"${object.hash}"`,
            ...(proof && { "X-Tau-Proof": proof }),
            "Cache-Control": "no-store",
          };
          if (request.method === "HEAD") return new Response(null, { headers });
          ctx.waitUntil(
            hub
              .record({ downloadedBytes: object.size })
              .catch(() => log("metrics_failed", "index_unavailable", 500))
          );
          return new Response(body, { headers });
        }
        case "PUT": {
          const declared = request.headers.get("Content-Length");
          if (declared !== null && Number(declared) > config.maxObjectBytes)
            throw new ProtocolError(413, "object_too_large");
          const blobKey = await hub.beginUpload(namespace);
          try {
            unavailable = "storage_unavailable";
            const value = await upload(request, env.BLOBS, blobKey, config.maxObjectBytes);
            unavailable = "index_unavailable";
            const result = await hub.put(
              namespace,
              key,
              blobKey,
              value.size,
              value.hash,
              request.headers.get("If-None-Match") === "*",
              access
            );
            if ("status" in result && result.status)
              throw new ProtocolError(
                result.status,
                result.status === 403 ? "archive_forbidden" : "archive_invalid"
              );
            if (result.conflict) throw new ProtocolError(412, "immutable_conflict");
            await hub.record({ uploadedBytes: value.size });
          } catch (error) {
            // The DO alone decides whether an upload is referenced after an ambiguous commit.
            ctx.waitUntil(
              hub.abandon(blobKey).catch(() => log("upload_cleanup", "index_unavailable", 500))
            );
            throw error;
          }
          return json({ ok: true });
        }
        case "DELETE":
          unavailable = "delete_unavailable";
          if (!(await hub.delete(namespace, [key], access)))
            throw new ProtocolError(403, "archive_forbidden");
          return json({ ok: true });
        default:
          throw new ProtocolError(405, "method_not_allowed");
      }
    } catch (error) {
      const status = error instanceof ProtocolError ? error.status : 500;
      const code = error instanceof ProtocolError ? error.code : unavailable;
      if (configured) await hub.record({ errors: 1 }).catch(() => undefined);
      return failure(status, code);
    }
  },
} satisfies ExportedHandler<Env>;
