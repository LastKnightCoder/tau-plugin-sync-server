const encoder = new TextEncoder();

export function validKey(key: string): boolean {
  return (
    key.length > 0 &&
    encoder.encode(key).length <= 4096 &&
    !/[\\:\p{Cc}\p{Cs}]/u.test(key) &&
    !key.split("/").some(part => !part || part === "." || part === "..")
  );
}

export function validPrefix(prefix: string): boolean {
  return !prefix || validKey(prefix.endsWith("/") ? prefix.slice(0, -1) : prefix);
}

export function objectKey(pathname: string): string {
  try {
    return decodeURIComponent(pathname.slice("/v1/objects/".length));
  } catch {
    return "";
  }
}
