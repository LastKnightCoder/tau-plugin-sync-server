import { createHash, timingSafeEqual } from "node:crypto";
import type { Config } from "./config";

export function validNamespace(value: string): boolean {
  return /^[a-zA-Z0-9_-]{1,128}$/.test(value);
}
export function credentialQuery(search: URLSearchParams): boolean {
  return [...search.keys()].some(
    key => key.toLowerCase().includes("token") || key.toLowerCase() === "authorization"
  );
}
export function bearer(headers: Headers): string | undefined {
  const value = headers.get("Authorization");
  return value?.startsWith("Bearer ") ? value.slice(7) : undefined;
}
export class Authenticator {
  private readonly credentials: { digest: Buffer; names: Set<string> }[];
  constructor(config: Config) {
    this.credentials = [...config.tokens].map(([token, names]) => ({
      digest: createHash("sha256").update(token).digest(),
      names: new Set(names),
    }));
  }
  authorize(token: string, namespace: string): boolean {
    const digest = createHash("sha256").update(token).digest();
    let allowed = 0;
    for (const item of this.credentials)
      allowed |= Number(timingSafeEqual(digest, item.digest)) & Number(item.names.has(namespace));
    return allowed === 1 && validNamespace(namespace);
  }
  digest(token: string): string {
    return createHash("sha256").update(token).digest("hex");
  }
  authorizeDigest(digest: string, namespace: string): boolean {
    let allowed = 0;
    const bytes = Buffer.from(digest, "hex");
    if (bytes.length !== 32) return false;
    for (const item of this.credentials)
      allowed |= Number(timingSafeEqual(bytes, item.digest)) & Number(item.names.has(namespace));
    return allowed === 1 && validNamespace(namespace);
  }
}
