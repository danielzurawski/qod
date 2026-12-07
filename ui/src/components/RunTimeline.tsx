import { useEffect, useMemo, useRef, useState } from 'react';
import { layoutTimeline } from '../history/timelineLayout';
import { formatCount, formatMs, formatRange, stageColor, type ProfileTask, type RunProfile } from '../history/runProfile';
import type { RunSelection } from './RunGraph';

const LabelW = 190;
const BarH = 12;
const SubGap = 3;
const LanePad = 6;
const AxisH = 22;
const Right = 16;

export function taskFacts(t: ProfileTask): string {
  return [
    `stage ${t.stage}, task ${t.task} on ${t.node}`,
    t.range ? `range ${formatRange(t.range)}` : null,
    `started at ${formatMs(t.startMs)}, ran ${formatMs(t.durationMs)}`,
    t.rows != null ? `${formatCount(t.rows)} rows sent` : null,
    t.status,
  ].filter(Boolean).join(' · ');
}

/** The node timeline: one lane per node, each task a bar from its start to its end in its stage's
 * colour, overlapping tasks on one node stacked; cancelled tasks hatched, failed ones outlined red,
 * the slowest task of each stage marked. A click on a bar selects that task. */
export function RunTimeline({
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
  useEffect(() => {
    const el = wrap.current;
    if (!el) return;
    const ro = new ResizeObserver(entries => setWidth(Math.max(360, entries[0].contentRect.width)));
    ro.observe(el);
    return () => ro.disconnect();
  }, []);

  const tl = useMemo(() => layoutTimeline(profile.tasks, profile.stages, profile.wallMs), [profile]);
  const plotW = width - LabelW - Right;
  const xOf = (ms: number) => LabelW + (ms / tl.axisMs) * plotW;

  let y = 0;
  const lanes = tl.lanes.map(lane => {
    const h = lane.rows * (BarH + SubGap) - SubGap + 2 * LanePad;
    const top = y;
    y += h;
    return { lane, top, h };
  });
  const height = y + AxisH;

  return (
    <div ref={wrap} className="run-timeline">
      <div className="run-legend">
        {profile.stages.map(s => (
          <span key={s.id}><i style={{ background: stageColor(s.id) }} />Stage {s.id}</span>
        ))}
        <span><i className="hatched" />cancelled</span>
        <span><i className="failed" />failed</span>
        <span><i className="slowest">▲</i>slowest of its stage</span>
      </div>
      <svg width={width} height={height} role="img" aria-label="Node timeline">
        <defs>
          {profile.stages.map(s => (
            <pattern key={s.id} id={`run-hatch-${s.id}`} width="6" height="6" patternUnits="userSpaceOnUse" patternTransform="rotate(45)">
              <rect width="6" height="6" fill="var(--bg-card)" />
              <line x1="0" y1="0" x2="0" y2="6" stroke={stageColor(s.id)} strokeWidth="2.5" />
            </pattern>
          ))}
        </defs>

        {tl.ticks.map(t => (
          <g key={t}>
            <line x1={xOf(t)} x2={xOf(t)} y1={0} y2={height - AxisH} stroke="var(--border)" strokeWidth={1} />
            <text x={xOf(t)} y={height - 6} textAnchor="middle" className="run-axis">{formatMs(t)}</text>
          </g>
        ))}

        {lanes.map(({ lane, top, h }, i) => (
          <g key={lane.node}>
            {i > 0 && <line x1={0} x2={width} y1={top} y2={top} stroke="var(--border)" strokeWidth={1} />}
            <text x={4} y={top + h / 2 + 4} className="run-lane-label">
              <title>{lane.node}</title>
              {shortNode(lane.node)}
            </text>
            {lane.coordinator && (
              <text x={LabelW - 8} y={top + h / 2 + 4} textAnchor="end" className="run-lane-tag">coordinator</text>
            )}
            {lane.bars.map(({ task, row, slowest }) => {
              const x = xOf(task.startMs);
              const w = Math.max(2, xOf(task.startMs + task.durationMs) - x);
              const by = top + LanePad + row * (BarH + SubGap);
              const picked = selection?.stage === task.stage && (selection.task === undefined || selection.task === task.task);
              const faded = selection !== null && !picked;
              const cancelled = task.status === 'cancelled';
              const failed = task.status !== 'ok' && !cancelled;
              return (
                <g
                  key={`${task.stage}-${task.task}`}
                  opacity={faded ? 0.25 : 1}
                  style={{ cursor: 'pointer' }}
                  onClick={() => onSelect(selection?.stage === task.stage && selection.task === task.task ? null : { stage: task.stage, task: task.task })}
                >
                  <title>{taskFacts(task) + (slowest ? ' · slowest of its stage' : '')}</title>
                  {/* a hit target taller than the bar */}
                  <rect x={x} y={by - SubGap / 2} width={Math.max(w, 6)} height={BarH + SubGap} fill="transparent" />
                  <rect
                    x={x} y={by} width={w} height={BarH} rx={2}
                    fill={cancelled ? `url(#run-hatch-${task.stage})` : stageColor(task.stage)}
                    stroke={failed ? 'var(--bad)' : picked && selection?.task !== undefined ? 'var(--text)' : 'none'}
                    strokeWidth={failed ? 2 : 1.5}
                  />
                  {slowest && (
                    <text x={x + w + 3} y={by + BarH - 2} className="run-slowest">▲</text>
                  )}
                </g>
              );
            })}
          </g>
        ))}
      </svg>
    </div>
  );
}

/** A node id is long (`quack--acme--tpch--bi--3`): show its pool and index (the full id is in the
 * lane's tooltip). */
function shortNode(node: string): string {
  const parts = node.split('--');
  const tail = parts.length > 2 ? '…' + parts.slice(-2).join('--') : node;
  return tail.length <= 16 ? tail : '…' + tail.slice(-15);
}
