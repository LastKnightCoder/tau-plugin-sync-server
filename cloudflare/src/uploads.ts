import { createHash } from "node:crypto";
import { ProtocolError, log } from "./protocol";

const partBytes = 5 * 1024 * 1024;
const transferTimeoutMs = 300_000;

export async function upload(request: Request, bucket: R2Bucket, blobKey: string, maximum: number) {
  const text = request.headers.get("Content-Length");
  const length = text === null ? undefined : Number(text);
  if (
    length !== undefined &&
    (!/^\d+$/.test(text ?? "") || !Number.isSafeInteger(length) || length < 0)
  )
    throw new ProtocolError(400, "invalid_content_length");
  if (length !== undefined && length > maximum) throw new ProtocolError(413, "object_too_large");
  const hash = createHash("sha256");
  let size = 0;
  const count = (chunk: Uint8Array) => {
    size += chunk.byteLength;
    if (size > maximum) throw new ProtocolError(413, "object_too_large");
    hash.update(chunk);
  };
  if (!request.body) {
    if (length) throw new ProtocolError(400, "invalid_content_length");
    await bucket.put(blobKey, new Uint8Array());
  } else if (length !== undefined) {
    // FixedLengthStream preserves the length R2 requires after hashing transforms.
    const stream = new FixedLengthStream(length);
    const controller = new AbortController();
    let inputError: unknown;
    const pump = request.body
      .pipeThrough(
        new TransformStream<Uint8Array, Uint8Array>({
          transform(chunk, controller) {
            count(chunk);
            controller.enqueue(chunk);
          },
        })
      )
      .pipeTo(stream.writable, {
        signal: AbortSignal.any([
          request.signal,
          controller.signal,
          AbortSignal.timeout(transferTimeoutMs),
        ]),
      })
      .catch(error => {
        inputError = error;
        throw error;
      });
    const write = bucket.put(blobKey, stream.readable).catch(error => {
      controller.abort(error);
      throw error;
    });
    const result = await Promise.allSettled([pump, write]);
    if (inputError) throw inputError;
    for (const item of result) if (item.status === "rejected") throw item.reason;
  } else {
    // Unknown lengths use sequential multipart writes with one bounded 5 MiB buffer.
    const reader = request.body.getReader();
    const signal = AbortSignal.timeout(transferTimeoutMs);
    const abort = () => {
      void reader.cancel().catch(() => undefined);
    };
    signal.addEventListener("abort", abort, { once: true });
    let multipart: R2MultipartUpload | undefined;
    const parts: R2UploadedPart[] = [];
    const buffer = new Uint8Array(partBytes);
    let used = 0;
    try {
      while (true) {
        const { value, done } = await reader.read();
        signal.throwIfAborted();
        if (done) break;
        count(value);
        let offset = 0;
        while (offset < value.byteLength) {
          const length = Math.min(partBytes - used, value.byteLength - offset);
          buffer.set(value.subarray(offset, offset + length), used);
          used += length;
          offset += length;
          if (used === partBytes) {
            multipart ??= await bucket.createMultipartUpload(blobKey);
            parts.push(await multipart.uploadPart(parts.length + 1, buffer));
            used = 0;
          }
        }
      }
      if (multipart) {
        if (used)
          parts.push(await multipart.uploadPart(parts.length + 1, buffer.subarray(0, used)));
        await multipart.complete(parts);
      } else await bucket.put(blobKey, buffer.subarray(0, used));
    } catch (error) {
      await reader.cancel().catch(() => undefined);
      if (multipart)
        await multipart.abort().catch(() => log("upload_cleanup", "storage_unavailable", 500));
      throw error;
    } finally {
      signal.removeEventListener("abort", abort);
      reader.releaseLock();
    }
  }
  return { size, hash: hash.digest("hex") };
}

export async function controlPayload(
  request: Request,
  code: string,
  limit: number
): Promise<unknown> {
  const reader = request.body?.getReader();
  if (!reader) throw new ProtocolError(400, code);
  const chunks: Uint8Array[] = [];
  let size = 0;
  try {
    while (true) {
      const { value, done } = await reader.read();
      if (done) break;
      size += value.byteLength;
      if (size > limit) throw new Error();
      chunks.push(value);
    }
    const bytes = new Uint8Array(size);
    let offset = 0;
    for (const chunk of chunks) {
      bytes.set(chunk, offset);
      offset += chunk.byteLength;
    }
    return JSON.parse(new TextDecoder("utf-8", { fatal: true, ignoreBOM: false }).decode(bytes));
  } catch {
    await reader.cancel().catch(() => undefined);
    throw new ProtocolError(400, code);
  } finally {
    reader.releaseLock();
  }
}
