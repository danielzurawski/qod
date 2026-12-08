import { useEffect, useMemo, useRef, useState } from 'react';
import { layoutGraph } from '../history/graphLayout';
import {
  formatBytes,
  formatCount,
  formatMs,
  stageColor,
  type ProfileExchange,
  type ProfileStage,
  type RunProfile,
} from '../history/runProfile';

/** What the viewer picked in the graph or the timeline: a stage, or one task of it. */
export type RunSelection = { stage: number; task?: number } | null;

const MinBoxW = 180;
const GapX = 96;
const GapY = 18;
const Pad = 12;
const LineH = 16;
const ClientW = 56;
const MaxOps = 5;

/** The lines a stage box shows under its title: operators (root last), each read's cut, and a
 * summary of its tasks. */
function boxLines(s: ProfileStage, p: RunProfile, expanded: boolean): { ops: string[]; more: number; reads: string[]; summary: string } {
  const all = s.ops.map(o => o.label);
  const ops = expanded || all.length <= MaxOps ? all : all.slice(0, MaxOps - 1);
  const reads = s.cuts.map(c =>
    c.column ? `${c.table}: cut on ${c.column}, ${c.ranges} ${c.ranges === 1 ? 'range' : 'ranges'}` : `${c.table}: read whole by every task`,
  );
  const tasks = p.tasks.filter(t => t.stage === s.id);
  const slowest = tasks.reduce((m, t) => Math.max(m, t.durationMs), 0);
  const rows = tasks.reduce((n, t) => n + (t.rows ?? 0), 0);
  const sent = tasks.some(t => t.rows != null);
  const summary = tasks.length === 0
    ? 'no task detail'
    : `slowest ${formatMs(slowest)}` + (sent ? ` · ${formatCount(rows)} rows sent` : '');
  return { ops, more: all.length - ops.length, reads, summary };
}

function exchangeKind(e: ProfileExchange): string {
  return e.kind === 'hash' ? `hash ×${e.partitions}` : e.kind;
}

/** An exchange's label beside its producer: its kind, its keys, the bytes it moved. */
function labelLines(e: ProfileExchange): string[] {
  return [exchangeKind(e), ...(e.keys.length ? [e.keys.join(', ')] : []), formatBytes(e.bytes)];
}

function edgeLabel(e: ProfileExchange): string {
  return `${exchangeKind(e)}${e.keys.length ? ` on ${e.keys.join(', ')}` : ''} · ${formatBytes(e.bytes)}`;
}

/** Stroke width 1 to 4 px on log10 of the bytes an exchange moved (1 KB and less: 1 px; 1 GB: 4 px). */
function strokeOf(bytes: number): number {
  const t = Math.min(1, Math.max(0, (Math.log10(Math.max(bytes, 1)) - 3) / 6));
  return 1 + 3 * t;
}

/** The stage graph: stages as boxes in columns left to right, exchanges as arrows from producer to
 * each reader, the final stage last, then the client. Fitted to the drawer's width down to a box of
 * 180 px, past which it scrolls. A click selects a stage. */
export function RunGraph({
  profile,
  selection,
  onSelect,
}: {
  profile: RunProfile;
  selection: RunSelection;
  onSelect: (s: RunSelection) => void;
}) {
  const wrap = useRef<HTMLDivElement>(null);
  const [width, setWidth] = useState(800);
  const [expanded, setExpanded] = useState<Set<number>>(new Set());
  useEffect(() => {
    const el = wrap.current;
    if (!el) return;
    const ro = new ResizeObserver(entries => setWidth(Math.max(300, entries[0].contentRect.width)));
    ro.observe(el);
    return () => ro.disconnect();
  }, []);

  const layout = useMemo(() => layoutGraph(profile.stages, profile.exchanges), [profile]);
  const byId = useMemo(() => new Map(profile.stages.map(s => [s.id, s])), [profile]);
  const cols = layout.columns.length;
  const boxW = Math.max(MinBoxW, Math.floor((width - 2 * Pad - ClientW - cols * GapX) / cols));

  const geo = useMemo(() => {
    const boxes = new Map<number, { x: number; y: number; h: number; lines: ReturnType<typeof boxLines> }>();
    let height = 0;
    layout.columns.forEach((ids, c) => {
      let y = Pad;
      for (const id of ids) {
        const s = byId.get(id)!;
        const lines = boxLines(s, profile, expanded.has(id));
        const n = 1 + lines.ops.length + (lines.more > 0 ? 1 : 0) + lines.reads.length + 1;
        const h = n * LineH + 14;
        boxes.set(id, { x: Pad + c * (boxW + GapX), y, h, lines });
        y += h + GapY;
      }
      height = Math.max(height, y);
    });
    return { boxes, height: height - GapY + Pad };
  }, [layout, byId, profile, expanded, boxW]);

  const finalId = profile.stages.find(s => s.final)?.id;
  const finalBox = finalId !== undefined ? geo.boxes.get(finalId) : undefined;
  const svgW = Pad + cols * (boxW + GapX) + ClientW + Pad;
  const selectedStage = selection?.stage;
  const dim = (id: number) => selectedStage !== undefined && selectedStage !== id;

  return (
    <div ref={wrap} className="run-graph" style={{ overflowX: 'auto' }}>
      <svg width={svgW} height={geo.height} role="img" aria-label="Stage graph">
        <defs>
          <marker id="run-arrow" viewBox="0 0 8 8" refX="7" refY="4" markerWidth="7" markerHeight="7" orient="auto-start-reverse">
            <path d="M0,0 L8,4 L0,8 z" fill="var(--text-mute)" />
          </marker>
        </defs>

        {layout.edges.map(e => {
          const a = geo.boxes.get(e.from)!;
          const b = geo.boxes.get(e.to)!;
          const ex = profile.exchanges.find(x => x.id === e.exchange)!;
          const x1 = a.x + boxW, y1 = a.y + a.h / 2, x2 = b.x - 2, y2 = b.y + b.h / 2;
          const mx = (x1 + x2) / 2;
          const faded = selectedStage !== undefined && selectedStage !== e.from && selectedStage !== e.to;
          return (
            <g key={`${e.exchange}-${e.to}`} opacity={faded ? 0.25 : 1}>
              <path
                d={`M${x1},${y1} C${mx},${y1} ${mx},${y2} ${x2},${y2}`}
                fill="none"
                stroke="var(--text-mute)"
                strokeWidth={strokeOf(ex.bytes)}
                markerEnd="url(#run-arrow)"
              >
                <title>{`exchange ${ex.id}: ${edgeLabel(ex)}, stage ${ex.from} to stage ${e.to}`}</title>
              </path>
              {ex.readers[0] === e.to && (
                <text x={x1 + 6} y={y1 + 14} className="run-edge-label">
                  {labelLines(ex).map((l, i) => (
                    <tspan key={i} x={x1 + 6} dy={i === 0 ? 0 : 12}>{clipTo(l, GapX - 14)}</tspan>
                  ))}
                </text>
              )}
            </g>
          );
        })}

        {finalBox && (
          <g>
            <path
              d={`M${finalBox.x + boxW},${finalBox.y + finalBox.h / 2} L${finalBox.x + boxW + GapX - 4},${finalBox.y + finalBox.h / 2}`}
              stroke="var(--text-mute)" strokeWidth={1.5} markerEnd="url(#run-arrow)"
            />
            <rect x={finalBox.x + boxW + GapX} y={finalBox.y + finalBox.h / 2 - 14} width={ClientW} height={28} rx={6}
              fill="var(--bg-card)" stroke="var(--border)" />
            <text x={finalBox.x + boxW + GapX + ClientW / 2} y={finalBox.y + finalBox.h / 2 + 4} textAnchor="middle" className="run-box-text">
              client
            </text>
          </g>
        )}

        {profile.stages.map(s => {
          const g = geo.boxes.get(s.id)!;
          const color = stageColor(s.id);
          const selected = selectedStage === s.id;
          let line = 0;
          const y = () => g.y + 20 + LineH * line++;
          const title = `Stage ${s.id} · ${s.tasks} ${s.tasks === 1 ? 'task' : 'tasks'}${s.final ? ' · final' : ''}`;
          return (
            <g
              key={s.id}
              opacity={dim(s.id) ? 0.35 : 1}
              style={{ cursor: 'pointer' }}
              onClick={() => onSelect(selected && selection?.task === undefined ? null : { stage: s.id })}
            >
              <title>{[title, ...g.lines.ops, ...g.lines.reads, g.lines.summary].join('\n')}</title>
              <rect x={g.x} y={g.y} width={boxW} height={g.h} rx={6} fill="var(--bg-card)"
                stroke={color} strokeWidth={selected ? 2.5 : 1} />
              <rect x={g.x} y={g.y} width={5} height={g.h} rx={2} fill={color} />
              <text x={g.x + 14} y={y()} className="run-box-title">{title}</text>
              {g.lines.ops.map((o, i) => (
                <text key={`o${i}`} x={g.x + 14} y={y()} className="run-box-text">{clip(o, boxW)}</text>
              ))}
              {g.lines.more > 0 && (
                <text
                  x={g.x + 14} y={y()} className="run-box-more"
                  onClick={ev => { ev.stopPropagation(); setExpanded(prev => new Set(prev).add(s.id)); }}
                >
                  +{g.lines.more} more
                </text>
              )}
              {g.lines.reads.map((r, i) => (
                <text key={`r${i}`} x={g.x + 14} y={y()} className="run-box-read">{clip(r, boxW)}</text>
              ))}
              <text x={g.x + 14} y={y()} className="run-box-summary">{clip(g.lines.summary, boxW)}</text>
            </g>
          );
        })}
      </svg>
    </div>
  );
}

/** Cut a line to what a box of width `w` holds at about 6.6 px a character. */
function clip(s: string, w: number): string {
  return clipTo(s, w - 22);
}

/** Cut a line to `px` pixels at about 6.6 px a character. */
function clipTo(s: string, px: number): string {
  const max = Math.max(8, Math.floor(px / 6.6));
  return s.length <= max ? s : s.slice(0, max - 1) + '…';
}
