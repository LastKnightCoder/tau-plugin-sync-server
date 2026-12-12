import { Authenticator, bearer, credentialQuery } from "./auth";
import { loadConfig, type Env } from "./config";
import { objectKey, validKey, validPrefix } from "./keys";
import { failure, hubName, json, log, pageLimit, ProtocolError, record } from "./protocol";
import { deletePayload, upload } from "./uploads";
export { SyncHub } from "./hub";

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
      if (path === "/v1/objects/delete" && request.method === "POST") {
        const payload = await deletePayload(request);
        if (
          !record(payload) ||
          !Array.isArray(payload.names) ||
          payload.names.length > 256 ||
          !payload.names.every(name => typeof name === "string" && validKey(name)) ||
          new Set(payload.names).size !== payload.names.length
        )
          throw new ProtocolError(400, "invalid_delete");
        unavailable = "delete_unavailable";
        await hub.delete(namespace, payload.names);
        return json({ deleted: payload.names });
      }
      if (!path.startsWith("/v1/objects/")) throw new ProtocolError(404, "not_found");
      const key = objectKey(path);
      if (!validKey(key)) throw new ProtocolError(400, "invalid_object_key");
      switch (request.method) {
        case "GET":
        case "HEAD": {
          const object = await hub.acquire(namespace, key);
          if (!object) throw new ProtocolError(404, "not_found");
          let stored: R2Object | null;
          let body: ReadableStream | null = null;
          try {
            if (request.method === "HEAD") stored = await env.BLOBS.head(object.blob_key);
            else {
              const result = await env.BLOBS.get(object.blob_key);
              stored = result;
              body = result?.body ?? null;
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
              request.headers.get("If-None-Match") === "*"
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
          await hub.delete(namespace, [key]);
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
