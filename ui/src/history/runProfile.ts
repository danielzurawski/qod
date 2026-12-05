/** How one distributed statement ran, as statement history keeps it (`run_profile`, format v1),
 * and the answer of `GET /api/history/statements/{id}/run` and `GET /api/profile/statements/{id}/run`. */

export interface ProfileOp { label: string; estimate: number }
/** A table a stage reads: cut on `column` in `ranges` ranges, or (no column) read whole by every task. */
export interface ProfileCut { table: string; column?: string; ranges: number }
export interface ProfileStage {
  id: number;
  tasks: number;
  final: boolean;
  ops: ProfileOp[];
  cuts: ProfileCut[];
}
export interface ProfileExchange {
  id: number;
  kind: string; // hash | range | broadcast | gather
  from: number;
  readers: number[];
  partitions: number;
  keys: string[];
  /** The bytes its producers produced, uncompressed. */
  bytes: number;
  /** The bytes of those that crossed the wire to another node, after compression; absent from profiles
   * recorded without them. Summed over every stream: a partition sent to several nodes counts once per
   * node, so it can exceed `bytes`. */
  wireBytes?: number;
}
export interface ProfileRange { lo?: string; hi?: string; nulls: boolean }
export interface ProfileTask {
  stage: number;
  task: number;
  node: string;
  startMs: number;
  durationMs: number;
  rows?: number;
  bytes?: number;
  status: string;
  range?: ProfileRange;
}
export interface RunProfile {
  v: 1;
  wallMs: number;
  stages: ProfileStage[];
  exchanges: ProfileExchange[];
  tasks: ProfileTask[];
  tasksDropped?: number;
}

export interface StatementRunResponse {
  runMode: string;
  shapeShown: boolean;
  profile: unknown | null;
}

const isNum = (x: unknown): x is number => typeof x === 'number' && Number.isFinite(x);
const isObj = (x: unknown): x is Record<string, unknown> => typeof x === 'object' && x !== null;

/** The profile when the console can draw it: version 1, at least one stage, every task, exchange
 * source and reader naming a stage of it. Null otherwise ("run detail unreadable"). */
export function parseProfile(raw: unknown): RunProfile | null {
  if (!isObj(raw) || raw.v !== 1 || !isNum(raw.wallMs)) return null;
  const { stages, exchanges, tasks } = raw;
  if (!Array.isArray(stages) || stages.length === 0) return null;
  if (!Array.isArray(exchanges) || !Array.isArray(tasks)) return null;
  const ids = new Set<number>();
  for (const s of stages) {
    if (!isObj(s) || !isNum(s.id) || !isNum(s.tasks) || !Array.isArray(s.ops) || !Array.isArray(s.cuts)) {
      return null;
    }
    ids.add(s.id);
  }
  for (const e of exchanges) {
    if (!isObj(e) || !isNum(e.id) || !ids.has(e.from as number) || !Array.isArray(e.readers)) return null;
    if (!(e.readers as unknown[]).every(r => ids.has(r as number))) return null;
    if (!Array.isArray(e.keys)) return null;
    if (e.wireBytes !== undefined && !isNum(e.wireBytes)) return null;
  }
  for (const t of tasks) {
    if (!isObj(t) || !ids.has(t.stage as number) || !isNum(t.startMs) || !isNum(t.durationMs)) return null;
    if (typeof t.node !== 'string' || typeof t.status !== 'string') return null;
  }
  return raw as unknown as RunProfile;
}

/** `1.2 GB`, `312 MB`, `4.0 KB`, `120 B` (powers of 1024). */
export function formatBytes(bytes: number): string {
  const units = ['B', 'KB', 'MB', 'GB', 'TB'];
  let v = bytes;
  let u = 0;
  while (v >= 1024 && u < units.length - 1) { v /= 1024; u++; }
  if (u === 0) return `${Math.round(v)} B`;
  return `${v >= 100 ? Math.round(v) : v.toFixed(1)} ${units[u]}`;
}

/** An exchange's kind, with its partition count when it has several. */
export function exchangeKindLabel(e: ProfileExchange): string {
  return e.kind === 'hash' || e.kind === 'range' ? `${e.kind} ×${e.partitions}` : e.kind;
}

/** An exchange's tooltip line: its kind, its keys, the bytes it moved and, when reported, the bytes on the wire. */
export function exchangeTitle(e: ProfileExchange): string {
  const keys = e.keys.length ? ` on ${e.keys.join(', ')}` : '';
  const wire = e.wireBytes != null ? ` · ${formatBytes(e.wireBytes)} on the wire` : '';
  return `${exchangeKindLabel(e)}${keys} · ${formatBytes(e.bytes)}${wire}`;
}

/** `850 ms`, `5.9 s`, `2 min 05 s`. */
export function formatMs(ms: number): string {
  if (ms < 1000) return `${Math.round(ms)} ms`;
  if (ms < 60_000) return `${(ms / 1000).toFixed(ms < 10_000 ? 1 : 0)} s`;
  const m = Math.floor(ms / 60_000);
  const s = Math.round((ms % 60_000) / 1000);
  return `${m} min ${String(s).padStart(2, '0')} s`;
}

/** `5.1M`, `41k`, `812`. */
export function formatCount(n: number): string {
  if (n >= 1e9) return `${(n / 1e9).toFixed(1)}B`;
  if (n >= 1e6) return `${(n / 1e6).toFixed(1)}M`;
  if (n >= 1e4) return `${Math.round(n / 1e3)}k`;
  return String(n);
}

/** A task's range of its stage's first cut table, `[lo, hi)`, an open side shown as `..`. */
export function formatRange(r: ProfileRange | undefined): string {
  if (!r) return '';
  const span = `[${r.lo ?? '..'}, ${r.hi ?? '..'})`;
  return r.nulls ? `${span} + nulls` : span;
}

/** One colour per stage, in a fixed order validated on the console's dark surface (#1a1d24: lightness
 * band, chroma, colour-blind and normal-vision separation of neighbours, 3:1 contrast). Red is left
 * out: it marks a failed task. Past seven stages the hues repeat; the stage number is written in its
 * box and in every tooltip, so colour never carries meaning alone. */
const PALETTE = ['#338ced', '#e76624', '#00a888', '#d28e05', '#e24d8b', '#0aac23', '#9887ef'];

export function stageColor(index: number): string {
  return PALETTE[((index % PALETTE.length) + PALETTE.length) % PALETTE.length];
}
