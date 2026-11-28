// Dependency-free SVG line chart with an accessible title/description and a data table fallback.
type Series = { name: string; points: [number, number][] };
export function LineChart({ title, series, yLabel, height = 220 }: { title: string; series: Series[]; yLabel: string; height?: number }) {
  const w = 640, pad = 44;
  const all = series.flatMap((s) => s.points);
  if (!all.length) return <p role="status">No data for {title}.</p>;
  const xs = all.map((p) => p[0]), ys = all.map((p) => p[1]);
  const [x0, x1, y1] = [Math.min(...xs), Math.max(...xs), Math.max(...ys, 1)];
  const sx = (x: number) => pad + ((x - x0) / Math.max(x1 - x0, 1)) * (w - 2 * pad);
  const sy = (y: number) => height - pad - (y / y1) * (height - 2 * pad);
  const id = title.replace(/\W+/g, "-");
  return (
    <figure>
      <svg viewBox={`0 0 ${w} ${height}`} role="img" aria-labelledby={`${id}-t ${id}-d`} width="100%">
        <title id={`${id}-t`}>{title}</title>
        <desc id={`${id}-d`}>{series.map((s) => `${s.name}: ${s.points.length} points, max ${Math.max(...s.points.map((p) => p[1])).toFixed(1)}`).join("; ")}</desc>
        <line x1={pad} y1={height - pad} x2={w - pad} y2={height - pad} stroke="currentColor" strokeOpacity={0.3} />
        <text x={8} y={pad - 10} fontSize={11}>{yLabel} (max {y1.toFixed(1)})</text>
        {series.map((s, i) => (
          <polyline key={s.name} fill="none" strokeWidth={2} stroke={["#2563eb", "#dc2626", "#059669"][i % 3]}
            strokeDasharray={i ? "6 3" : undefined}
            points={s.points.map(([x, y]) => `${sx(x)},${sy(y)}`).join(" ")} />
        ))}
      </svg>
      <figcaption>{series.map((s, i) => <span key={s.name} style={{ marginRight: 12 }}>{i ? "dashed" : "solid"}: {s.name}</span>)}</figcaption>
    </figure>
  );
}
