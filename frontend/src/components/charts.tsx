import {
  Bar,
  BarChart,
  CartesianGrid,
  Cell,
  ReferenceLine,
  ResponsiveContainer,
  Scatter,
  ScatterChart,
  Tooltip,
  XAxis,
  YAxis,
} from "recharts";

const axis = { stroke: "#7ea8bc", fontSize: 11, fontFamily: "IBM Plex Mono, ui-monospace, monospace" };
const grid = { stroke: "#16485f" };

function tipStyle() {
  return {
    contentStyle: {
      background: "#04131c",
      border: "1px solid #3ddcff",
      borderRadius: 8,
      fontFamily: "IBM Plex Mono, ui-monospace, monospace",
      fontSize: 12,
      color: "#d7f6ff",
    },
  };
}

export function HorizontalBars({
  data,
  label,
  domain,
  mark,
}: {
  data: { state: string; value: number }[];
  label: string;
  domain: [number, number];
  mark?: { x: number; name: string }[];
}) {
  const height = Math.max(220, data.length * 16);
  return (
    <div style={{ maxHeight: 320, overflowY: "auto" }}>
      <div style={{ height }}>
      <ResponsiveContainer width="100%" height="100%">
        <BarChart data={data} layout="vertical" margin={{ left: 8, right: 12, top: 8, bottom: 8 }}>
          <CartesianGrid stroke={grid.stroke} horizontal={false} />
          <XAxis type="number" domain={domain} tick={axis} />
          <YAxis type="category" dataKey="state" width={36} tick={axis} />
          <Tooltip {...tipStyle()} formatter={(v) => [Number(v ?? 0).toFixed(2), label]} />
          {mark?.map((m) => (
            <ReferenceLine key={m.name} x={m.x} stroke="#7ea8bc" strokeDasharray="4 4" />
          ))}
          <Bar dataKey="value" radius={[0, 4, 4, 0]} isAnimationActive={false}>
            {data.map((d) => (
              <Cell key={d.state} fill={d.value >= (domain[0] + domain[1]) / 2 ? "#3ddcff" : "#1a6f8a"} />
            ))}
          </Bar>
        </BarChart>
      </ResponsiveContainer>
      </div>
    </div>
  );
}

export function DistanceScatter({
  data,
}: {
  data: { distanceKm: number; dissolvedOxygen: number; state: string }[];
}) {
  return (
    <div style={{ height: 240 }}>
      <ResponsiveContainer width="100%" height="100%">
        <ScatterChart margin={{ left: 8, right: 12, top: 12, bottom: 8 }}>
          <CartesianGrid stroke={grid.stroke} />
          <XAxis type="number" dataKey="distanceKm" name="km" tick={axis} unit=" km" />
          <YAxis type="number" dataKey="dissolvedOxygen" name="DO" tick={axis} unit=" mg/L" />
          <Tooltip
            {...tipStyle()}
            formatter={(v, name) => [
              typeof v === "number" ? v.toFixed(2) : String(v ?? ""),
              String(name),
            ]}
          />
          <ReferenceLine y={6} stroke="#ffb020" strokeDasharray="4 4" />
          <Scatter data={data} fill="#3ddcff" isAnimationActive={false} />
        </ScatterChart>
      </ResponsiveContainer>
    </div>
  );
}

export function TurbidityHist({ bins }: { bins: { bin: string; count: number }[] }) {
  return (
    <div style={{ height: 240 }}>
      <ResponsiveContainer width="100%" height="100%">
        <BarChart data={bins} margin={{ left: 8, right: 8, top: 12, bottom: 8 }}>
          <CartesianGrid stroke={grid.stroke} vertical={false} />
          <XAxis dataKey="bin" tick={axis} interval={3} />
          <YAxis tick={axis} />
          <Tooltip {...tipStyle()} />
          <Bar dataKey="count" fill="#3ddcff" radius={[3, 3, 0, 0]} isAnimationActive={false} />
        </BarChart>
      </ResponsiveContainer>
    </div>
  );
}
