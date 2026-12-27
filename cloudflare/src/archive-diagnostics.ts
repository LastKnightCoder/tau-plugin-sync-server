import type { Archive, RequestData } from "./archive";
import { digest, type Head } from "./archive-format";
import { record } from "./protocol";

declare const TAU_ARCHIVE_DIAGNOSTICS: boolean;
const enabled = typeof TAU_ARCHIVE_DIAGNOSTICS !== "undefined" && TAU_ARCHIVE_DIAGNOSTICS === true;
const commands = ["status", "enroll", "read", "claim", "commit", "collect"] as const;
const categories = {
  peers: "peers/",
  schema: "schema/",
  profiles: "profiles/",
  history: "schema-history/",
  events: "data/epoch-1/events/",
  fields: "data/epoch-1/fields/roots/",
  checkpoints: "data/epoch-1/checkpoints/",
  manifests: "data/epoch-1/rollups/manifests/",
  parts: "data/epoch-1/rollups/parts/",
  archive: "archive-v1/",
};
let nextSample = 0;

export function archiveDiagnostics(command: string) {
  if (!enabled) return;
  const known = commands.find(value => value === command);
  if (known) return new ArchiveDiagnostics(known);
}

export function expiredScan(target: string, job: string) {
  if (!enabled) return;
  try {
    console.warn(
      JSON.stringify({
        event: "archive_scan",
        job: digest(target + "/" + job).slice(0, 16),
        outcome: "expired",
      })
    );
  } catch {
    // Diagnostics must never interrupt cleanup.
  }
}

class ArchiveDiagnostics {
  private readonly started = Date.now();
  private readonly files: Record<string, number> = {};
  private counts?: { checked: number; remaining: number } | { limited: true };
  job?: string;
  transition?: "start" | "resume" | "replace" | "gap" | "superseded" | "overlap";
  stage?:
    | "format"
    | "roster"
    | "stale-registration"
    | "checkpoint"
    | "rollup"
    | "events"
    | "reports";
  repairEvents?: number;
  repairInputs?: boolean;
  private active = 0;
  private since = 0;
  private getMs = 0;
  private peak = 0;
  startRead() {
    if (!this.active++) this.since = Date.now();
    this.peak = Math.max(this.peak, this.active);
  }
  endRead() {
    if (!--this.active) this.getMs += Date.now() - this.since;
  }
  head?: Head;
  constructor(private readonly command: (typeof commands)[number]) {}

  inspected(path: string) {
    const kind =
      Object.keys(categories).find(k =>
        path.startsWith(categories[k as keyof typeof categories])
      ) ?? "other";
    this.files[kind] = (this.files[kind] ?? 0) + 1;
  }

  // Sample the current index without reading any extra R2 objects or persisting counters.
  sample(a: Archive, relevant: (path: string) => boolean) {
    if (Date.now() < nextSample) return;
    nextSample = Date.now() + 60000;
    try {
      let checked = 0,
        remaining = 0;
      for (const prefix of Object.values(categories)) {
        if (!relevant(prefix)) continue;
        const start = a.root + prefix;
        const row = a.sql
          .exec<{ total: number; done: number }>(
            `SELECT count(*) AS total,count(c.blob) AS done FROM
          (SELECT blob_key FROM objects WHERE namespace=? AND key>=? AND key<? LIMIT ?) o
          LEFT JOIN archive_checks c ON c.target=? AND c.blob=o.blob_key`,
            a.ns,
            start,
            start.slice(0, -1) + "0",
            25001 - checked - remaining,
            a.target
          )
          .one();
        checked += row.done;
        remaining += row.total - row.done;
        if (checked + remaining > 25000) {
          this.counts = { limited: true };
          return;
        }
      }
      this.counts = { checked, remaining };
    } catch {
      // Missing telemetry must not change the response or cursor.
    }
  }

  report(a: Archive, request: RequestData, result: unknown) {
    try {
      const reply = record(result) ? result : undefined;
      const committed = this.command === "commit" && reply && !reply.pending;
      const task = committed ? undefined : this.head?.task;
      const published = committed ? this.head?.task : this.head?.committed?.task;
      const status = this.command === "status" && reply;
      if (status && !this.job) {
        this.job = a.sql
          .exec<{ job: string }>("SELECT job FROM archive_scan WHERE target=?", a.target)
          .toArray()[0]?.job;
      }
      const members = task?.members ?? this.head?.members ?? request.members;
      const slot = (actor: unknown, group = members) => {
        if (
          !Array.isArray(group) ||
          typeof actor !== "string" ||
          !group.every(v => typeof v === "string")
        )
          return;
        const i = group.slice().sort().indexOf(actor);
        return i < 0 ? undefined : i + 1;
      };
      let outcome = "ok";
      if (!reply) outcome = "error";
      else if (reply.pending) outcome = "pending";
      else if (reply.repair) outcome = "repair";
      else if (reply.accepted === false) outcome = "rejected";
      else if (status) outcome = reply.active ? "active" : "inactive";
      else if (this.command === "enroll") outcome = reply.active ? "activated" : "waiting";
      else if (reply.blocked) outcome = "blocked";
      console.warn(
        JSON.stringify({
          event: "archive_scan",
          library: digest("trace/" + a.target).slice(0, 16),
          command: this.command,
          outcome,
          job: this.job ? digest(a.target + "/" + this.job).slice(0, 16) : undefined,
          transition: this.transition,
          stage: this.stage,
          files: this.files,
          ...this.counts,
          reads: a.reads,
          bytes: a.readBytes,
          getMs: this.getMs,
          peak: this.peak,
          elapsedMs: Date.now() - this.started,
          requester: this.command === "enroll" || status ? slot(request.actor) : undefined,
          task: task ? digest(a.target + "/" + task.round).slice(0, 16) : undefined,
          owner: slot(task?.owner),
          committedBy: slot(published?.owner, published?.members),
          repairEvents: this.repairEvents,
          repairInputs: this.repairInputs,
        })
      );
    } catch {
      // Do not expose errors, submitted values, or object keys in logs.
    }
  }
}
