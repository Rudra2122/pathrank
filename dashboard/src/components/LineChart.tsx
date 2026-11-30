// Dependency-free SVG line chart: labelled x/y axes with ticks, readable numbers, an accessible
// title/description. (v2.0 had no axis ticks, only "max <raw float>", so the charts were unreadable.)
type Series = { name: string; points: [number, number][] };

export function fmt(v: number): string {
  if (!Number.isFinite(v)) return "–";
  const a = Math.abs(v);
  if (a >= 1e6) return `${(v / 1e6).toFixed(a >= 1e7 ? 0 : 1)}M`;
  if (a >= 1e4) return `${(v / 1e3).toFixed(0)}k`;
  if (a >= 100) return v.toFixed(0);
  if (a >= 10) return v.toFixed(1);
  return v.toFixed(2);
}

// 0 plus ~5 "nice" steps (1, 2, 5 x 10^k) up to at least max
export function niceTicks(max: number, n = 5): number[] {
  if (!(max > 0)) return [0, 1];
  const raw = max / n, mag = 10 ** Math.floor(Math.log10(raw));
  const step = [1, 2, 5, 10].map((m) => m * mag).find((s) => s >= raw) ?? 10 * mag;
  const out: number[] = [];
  for (let t = 0; t < max + step * 0.999; t += step) out.push(+t.toPrecision(12));
  return out;
}

export function LineChart({ title, series, yLabel, xLabel = "seconds since first commit", xScale = 1 / 1000, height = 240 }:
  { title: string; series: Series[]; yLabel: string; xLabel?: string; xScale?: number; height?: number }) {
  const w = 640, padL = 56, padR = 16, padT = 24, padB = 40;
  const all = series.flatMap((s) => s.points);
  if (!all.length) return <p role="status">No data for {title}.</p>;
  const xs = all.map((p) => p[0] * xScale), ys = all.map((p) => p[1]);
  const x0 = Math.min(...xs), x1 = Math.max(...xs);
  const yt = niceTicks(Math.max(...ys, 0)), y1 = yt[yt.length - 1];
  const xt = niceTicks(x1 - x0).map((t) => t + x0).filter((t) => t <= x1 + 1e-9);
  const sx = (x: number) => padL + ((x - x0) / Math.max(x1 - x0, 1e-9)) * (w - padL - padR);
  const sy = (y: number) => height - padB - (y / y1) * (height - padT - padB);
  const id = title.replace(/\W+/g, "-");
  const colors = ["#2563eb", "#dc2626", "#059669"];
  return (
    <figure>
      <svg viewBox={`0 0 ${w} ${height}`} role="img" aria-labelledby={`${id}-t ${id}-d`} width="100%">
        <title id={`${id}-t`}>{title}</title>
        <desc id={`${id}-d`}>{series.map((s) => `${s.name}: ${s.points.length} points, max ${fmt(Math.max(...s.points.map((p) => p[1])))}`).join("; ")}</desc>
        {yt.map((t) => (
          <g key={`y${t}`}>
            <line x1={padL} x2={w - padR} y1={sy(t)} y2={sy(t)} stroke="currentColor" strokeOpacity={t ? 0.08 : 0.3} />
            <text x={padL - 6} y={sy(t) + 4} fontSize={11} textAnchor="end">{fmt(t)}</text>
          </g>
        ))}
        {xt.map((t) => (
          <text key={`x${t}`} x={sx(t)} y={height - padB + 16} fontSize={11} textAnchor="middle">{fmt(t)}</text>
        ))}
        <text x={padL} y={14} fontSize={11}>{yLabel}</text>
        <text x={(padL + w - padR) / 2} y={height - 6} fontSize={11} textAnchor="middle">{xLabel}</text>
        {series.map((s, i) => (
          <polyline key={s.name} fill="none" strokeWidth={2} stroke={colors[i % 3]}
            strokeDasharray={i ? "6 3" : undefined}
            points={s.points.map(([x, y]) => `${sx(x * xScale)},${sy(y)}`).join(" ")} />
        ))}
      </svg>
      <figcaption>{series.map((s, i) => (
        <span key={s.name} style={{ marginRight: 12, color: colors[i % 3] }}>{i ? "dashed" : "solid"}: {s.name}</span>))}
      </figcaption>
    </figure>
  );
}
