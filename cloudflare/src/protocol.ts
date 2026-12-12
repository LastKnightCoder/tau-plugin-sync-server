export const hubName = "tau-sync-control";

export class ProtocolError extends Error {
  constructor(
    readonly status: number,
    readonly code: string
  ) {
    super(code);
  }
}

export function json(value: unknown, status = 200): Response {
  return Response.json(value, { status, headers: { "Cache-Control": "no-store" } });
}

export function log(event: string, code: string, status: number): void {
  console.warn(JSON.stringify({ event, code, status }));
}

export function failure(status: number, code: string): Response {
  log("request_rejected", code, status);
  return json({ error: code }, status);
}

export function pageLimit(search: URLSearchParams): number {
  const text = search.get("limit") ?? "";
  if (!text) return 256;
  const number = Number(text);
  if (!/^\+?\d+$/.test(text) || !Number.isInteger(number) || number < 1 || number > 256)
    throw new ProtocolError(400, "invalid_limit");
  return number;
}

export function record(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}
