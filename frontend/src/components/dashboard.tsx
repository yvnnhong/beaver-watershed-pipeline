import { useEffect, useMemo, useState } from "react";
import { SightingMap } from "./sighting-map";
import { DistanceScatter, HorizontalBars, TurbidityHist } from "./charts";
import { applyFilters, groupMean, mean, type Sighting, type Snapshot } from "../lib/rows";

function fmt(n: number | null, digits = 1) {
  if (n == null || Number.isNaN(n)) return "—";
  return n.toLocaleString(undefined, { maximumFractionDigits: digits, minimumFractionDigits: digits });
}

function minOf(values: number[]): number | null {
  if (!values.length) return null;
  let m = values[0];
  for (let i = 1; i < values.length; i++) if (values[i] < m) m = values[i];
  return m;
}

function maxOf(values: number[]): number | null {
  if (!values.length) return null;
  let m = values[0];
  for (let i = 1; i < values.length; i++) if (values[i] > m) m = values[i];
  return m;
}

export function Dashboard() {
  const [snap, setSnap] = useState<Snapshot | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [mode, setMode] = useState<"anomaly" | "oxygen">("anomaly");
  const [states, setStates] = useState<string[]>([]);
  const [doMin, setDoMin] = useState(0);
  const [doMax, setDoMax] = useState(20);
  const [maxDistance, setMaxDistance] = useState(500);
  const [ready, setReady] = useState(false);

  useEffect(() => {
    let dead = false;
    fetch("/snapshot.json")
      .then((r) => {
        if (!r.ok) throw new Error("Snapshot not ready");
        return r.json() as Promise<Snapshot>;
      })
      .then((data) => {
        if (dead) return;
        setSnap(data);
        const uniq = [...new Set(data.rows.map((r) => r.state))].sort();
        setStates(uniq);
        const dos = data.rows.map((r) => r.dissolvedOxygen).filter((v): v is number => v != null);
        const d0 = Math.floor((minOf(dos) ?? 0) * 10) / 10;
        const d1 = Math.ceil((maxOf(dos) ?? 20) * 10) / 10;
        setDoMin(d0);
        setDoMax(d1);
        setMaxDistance(500);
        setReady(true);
      })
      .catch((err: Error) => {
        if (!dead) setError(err.message);
      });
    return () => {
      dead = true;
    };
  }, []);

  const bounds = useMemo(() => {
    if (!snap) return { states: [] as string[], doMin: 0, doMax: 20 };
    const uniq = [...new Set(snap.rows.map((r) => r.state))].sort();
    const dos = snap.rows.map((r) => r.dissolvedOxygen).filter((v): v is number => v != null);
    return {
      states: uniq,
      doMin: Math.floor((minOf(dos) ?? 0) * 10) / 10,
      doMax: Math.ceil((maxOf(dos) ?? 20) * 10) / 10,
    };
  }, [snap]);

  const filtered = useMemo(() => {
    if (!snap || !ready) return [] as Sighting[];
    return applyFilters(snap.rows, { states, doMin, doMax, maxDistance });
  }, [snap, ready, states, doMin, doMax, maxDistance]);

  const stats = useMemo(() => {
    const dos = filtered.map((r) => r.dissolvedOxygen).filter((v): v is number => v != null);
    const dists = filtered.map((r) => r.distanceKm);
    const temps = filtered.map((r) => r.waterTemp).filter((v): v is number => v != null);
    const phs = filtered.map((r) => r.ph).filter((v): v is number => v != null);
    const turbs = filtered.map((r) => r.turbidity).filter((v): v is number => v != null);
    const anomalies = filtered.filter((r) => r.anomaly === -1);
    const healthy = dos.filter((v) => v >= 6).length;
    const counts = new Map<string, number>();
    for (const r of filtered) counts.set(r.state, (counts.get(r.state) ?? 0) + 1);
    const top = [...counts.entries()].sort((a, b) => b[1] - a[1])[0];
    let corr: number | null = null;
    if (dos.length > 2) {
      const mx = mean(dists) ?? 0;
      const my = mean(dos) ?? 0;
      let num = 0;
      let dx = 0;
      let dy = 0;
      filtered.forEach((r) => {
        if (r.dissolvedOxygen == null) return;
        const a = r.distanceKm - mx;
        const b = r.dissolvedOxygen - my;
        num += a * b;
        dx += a * a;
        dy += b * b;
      });
      corr = dx && dy ? num / Math.sqrt(dx * dy) : null;
    }
    const stationMap = new Map<
      string,
      { station: string; state: string; n: number; do: number; temp: number; ph: number; turb: number; nd: number; nt: number; np: number; nu: number }
    >();
    for (const r of anomalies) {
      const cur = stationMap.get(r.station) ?? {
        station: r.station,
        state: r.state,
        n: 0,
        do: 0,
        temp: 0,
        ph: 0,
        turb: 0,
        nd: 0,
        nt: 0,
        np: 0,
        nu: 0,
      };
      cur.n += 1;
      if (r.dissolvedOxygen != null) {
        cur.do += r.dissolvedOxygen;
        cur.nd += 1;
      }
      if (r.waterTemp != null) {
        cur.temp += r.waterTemp;
        cur.nt += 1;
      }
      if (r.ph != null) {
        cur.ph += r.ph;
        cur.np += 1;
      }
      if (r.turbidity != null) {
        cur.turb += r.turbidity;
        cur.nu += 1;
      }
      stationMap.set(r.station, cur);
    }
    const topStations = [...stationMap.values()]
      .sort((a, b) => b.n - a.n)
      .slice(0, 12)
      .map((s) => ({
        station: s.station,
        state: s.state,
        flagged: s.n,
        dissolvedOxygen: s.nd ? s.do / s.nd : null,
        waterTemp: s.nt ? s.temp / s.nt : null,
        ph: s.np ? s.ph / s.np : null,
        turbidity: s.nu ? s.turb / s.nu : null,
      }));
    const scatter = filtered
      .filter((r) => r.dissolvedOxygen != null)
      .filter((_, i) => i % Math.ceil(filtered.length / 1800) === 0)
      .map((r) => ({
        distanceKm: r.distanceKm,
        dissolvedOxygen: r.dissolvedOxygen as number,
        state: r.state,
      }));
    const turbVals = turbs.slice().sort((a, b) => a - b);
    const bins: { bin: string; count: number }[] = [];
    if (turbVals.length) {
      const hi = Math.min(400, turbVals[turbVals.length - 1]);
      const width = hi / 16 || 1;
      for (let i = 0; i < 16; i++) bins.push({ bin: `${Math.round(i * width)}`, count: 0 });
      for (const v of turbVals) {
        const idx = Math.min(15, Math.floor(v / width));
        if (bins[idx]) bins[idx].count += 1;
      }
    }
    return {
      dos,
      avgDo: mean(dos),
      avgDist: mean(dists),
      avgTemp: mean(temps),
      avgPh: mean(phs),
      avgTurb: mean(turbs),
      healthyPct: dos.length ? (healthy / dos.length) * 100 : null,
      stations: new Set(filtered.map((r) => r.station)).size,
      anomalyPct: filtered.length ? (anomalies.length / filtered.length) * 100 : null,
      anomalyCount: anomalies.length,
      top,
      corr,
      doMin: minOf(dos),
      doMax: maxOf(dos),
      distMin: minOf(dists),
      distMax: maxOf(dists),
      topStations,
      tempCoverage: filtered.length ? (temps.length / filtered.length) * 100 : 0,
      phCoverage: filtered.length ? (phs.length / filtered.length) * 100 : 0,
      turbCoverage: filtered.length ? (turbs.length / filtered.length) * 100 : 0,
      doByState: groupMean(filtered, "dissolvedOxygen"),
      tempByState: groupMean(filtered, "waterTemp"),
      phByState: groupMean(filtered, "ph"),
      scatter,
      bins,
      table: filtered.slice(0, 80),
    };
  }, [filtered]);

  if (error) {
    return (
      <main className="mx-auto max-w-3xl px-6 py-16">
        <h1 className="font-mono text-2xl text-glow">Snapshot unavailable</h1>
        <p className="mt-3 text-muted">{error}</p>
      </main>
    );
  }

  if (!snap || !ready) {
    return (
      <main className="mx-auto flex min-h-screen max-w-3xl flex-col justify-center px-6">
        <p className="kicker">Beaver Watershed</p>
        <h1 className="mt-3 font-mono text-3xl text-glow">Loading snapshot</h1>
        <p className="mt-3 text-muted">Pulling the joined GBIF and USGS file into the dashboard.</p>
      </main>
    );
  }

  const allOn = states.length === bounds.states.length;

  return (
    <main className="mx-auto max-w-[1440px] px-4 py-6 md:px-6">
      <header className="mb-4 flex flex-col gap-2 md:flex-row md:items-end md:justify-between">
        <div>
          <p className="kicker">Weekly automated AWS pipeline · Ball tree join</p>
          <h1 className="mt-1 font-mono text-3xl font-medium tracking-tight text-ice">Beaver Watershed</h1>
          <p className="mt-1 max-w-3xl text-sm text-muted">
            Weekly-automated AWS data engineering pipeline that spatially joins GBIF beaver sighting records with USGS water quality data (dissolved oxygen, temperature, pH, turbidity) to identify anomalous monitoring stations near beaver habitat.
            Each dot is a beaver sighting from the most recent weekly data pull. It is matched to the nearest USGS
water-quality station (also updated weekly). Red means that station's water looks unusual.
Green means it looks normal. Each week has around 1,000 new beaver sightings (before accounting for duplicate submissions).
The number of water quality monitoring stations in the USA stays consistent at 569.
          </p>
        </div>
        <p className="font-mono text-xs text-muted">
          {snap.meta.joined.toLocaleString()} joined · {snap.meta.stations.toLocaleString()} stations ·{" "}
          {snap.meta.anomalies.toLocaleString()} anomalies
        </p>
      </header>

      <section className="mb-4 grid grid-cols-2 gap-3 md:grid-cols-3 xl:grid-cols-6">
        <Kpi label="Sightings" value={filtered.length.toLocaleString()} />
        <Kpi label="Avg DO" value={`${fmt(stats.avgDo, 2)} mg/L`} />
        <Kpi label="Avg distance" value={`${fmt(stats.avgDist, 1)} km`} />
        <Kpi label="Healthy DO" value={`${fmt(stats.healthyPct, 1)}%`} />
        <Kpi label="Stations" value={stats.stations.toLocaleString()} />
        <Kpi label="Anomaly" value={`${fmt(stats.anomalyPct, 1)}%`} />
      </section>

      <section className="mb-4 grid gap-4 xl:grid-cols-[220px_1fr_300px]">
        <aside className="panel space-y-3 p-3">
          <div className="flex items-center justify-between">
            <h2 className="kicker">Filters</h2>
            <button
              type="button"
              className="min-h-11 font-mono text-xs text-cyan"
              onClick={() => setStates(allOn ? [] : bounds.states)}
            >
              {allOn ? "Clear" : "All"}
            </button>
          </div>
          <div className="max-h-36 space-y-1 overflow-auto pr-1 xl:max-h-64">
            {bounds.states.map((st) => {
              const on = states.includes(st);
              return (
                <label key={st} className="flex min-h-8 items-center gap-2 text-sm text-ice">
                  <input
                    type="checkbox"
                    checked={on}
                    onChange={() =>
                      setStates((cur) => (cur.includes(st) ? cur.filter((s) => s !== st) : [...cur, st]))
                    }
                  />
                  {st}
                </label>
              );
            })}
          </div>
          <label className="block text-xs text-muted">
            Oxygen {fmt(doMin, 1)}–{fmt(doMax, 1)} mg/L
            <input type="range" min={bounds.doMin} max={bounds.doMax} step={0.1} value={doMax} onChange={(e) => setDoMax(Number(e.target.value))} />
            <input type="range" min={bounds.doMin} max={bounds.doMax} step={0.1} value={doMin} onChange={(e) => setDoMin(Number(e.target.value))} />
          </label>
          <label className="block text-xs text-muted">
            Max distance {Math.round(maxDistance)} km
            <input type="range" min={10} max={500} step={10} value={maxDistance} onChange={(e) => setMaxDistance(Number(e.target.value))} />
          </label>
        </aside>
        <div className="panel p-3">
          <div className="mb-3 flex flex-wrap items-end justify-between gap-3">
            <div>
              <h2 className="font-mono text-lg text-ice">Sighting map</h2>
              <p className="text-xs text-muted">
                {mode === "anomaly"
                  ? "Red = anomalous water quality versus the EPA climate region. Green = normal."
                  : "Amber = lower dissolved oxygen. Cyan = higher dissolved oxygen. Dashed healthy line on charts is 6.0 mg/L."}
              </p>
            </div>
            <div className="flex gap-2">
              <button
                type="button"
                className={`min-h-11 rounded-md border px-3 font-mono text-xs ${mode === "anomaly" ? "border-cyan text-cyan" : "border-line text-muted"}`}
                onClick={() => setMode("anomaly")}
              >
                Anomaly
              </button>
              <button
                type="button"
                className={`min-h-11 rounded-md border px-3 font-mono text-xs ${mode === "oxygen" ? "border-cyan text-cyan" : "border-line text-muted"}`}
                onClick={() => setMode("oxygen")}
              >
                Dissolved oxygen
              </button>
            </div>
          </div>
          {filtered.length ? (
            <SightingMap rows={filtered} mode={mode} />
          ) : (
            <p className="py-16 text-center text-muted">No sightings match these filters.</p>
          )}
        </div>
        <div className="panel p-4">
          <h2 className="font-mono text-lg text-ice">Top anomalous stations</h2>
          <p className="mb-3 text-xs text-muted">
            {stats.anomalyCount.toLocaleString()} flagged sightings in the current filter. One bad station
            can flag many nearby sightings.
          </p>
          <div className="max-h-[520px] overflow-auto">
            <table className="w-full text-left font-mono text-xs">
              <thead className="text-cyan">
                <tr>
                  <th className="py-2 pr-2 font-medium">Station</th>
                  <th className="py-2 pr-2 font-medium">N</th>
                  <th className="py-2 pr-2 font-medium">DO</th>
                  <th className="py-2 font-medium">pH</th>
                </tr>
              </thead>
              <tbody>
                {stats.topStations.map((s) => (
                  <tr key={s.station} className="border-t border-line text-ice">
                    <td className="max-w-48 py-2 pr-2">
                      <div className="truncate">{s.station}</div>
                      <div className="text-muted">{s.state}</div>
                    </td>
                    <td className="py-2 pr-2 text-bad">{s.flagged}</td>
                    <td className="py-2 pr-2">{fmt(s.dissolvedOxygen, 2)}</td>
                    <td className="py-2">{fmt(s.ph, 2)}</td>
                  </tr>
                ))}
                {!stats.topStations.length ? (
                  <tr>
                    <td colSpan={4} className="py-6 text-muted">
                      No anomalies in this filter.
                    </td>
                  </tr>
                ) : null}
              </tbody>
            </table>
          </div>
        </div>
      </section>

      <section className="mb-4 grid gap-4 xl:grid-cols-2">
        <div className="panel p-4">
          <h2 className="font-mono text-lg text-ice">Average dissolved oxygen by state</h2>
          <p className="mb-2 text-xs text-muted">Healthy aquatic threshold is 6.0 mg/L.</p>
          <HorizontalBars
            data={stats.doByState}
            label="mg/L"
            domain={[4, 14]}
            mark={[{ x: 6, name: "healthy" }]}
          />
        </div>
        <div className="panel p-4">
          <h2 className="font-mono text-lg text-ice">Key findings</h2>
          <dl className="mt-3 space-y-3 font-mono text-sm">
            <Row k="Records at or above 6.0 mg/L" v={`${fmt(stats.healthyPct, 1)}%`} />
            <Row
              k="Top state"
              v={stats.top ? `${stats.top[0]} (${stats.top[1].toLocaleString()})` : "—"}
            />
            <Row k="DO range" v={`${fmt(stats.doMin, 1)} – ${fmt(stats.doMax, 1)} mg/L`} />
            <Row k="Distance vs DO correlation" v={fmt(stats.corr, 3)} />
            <Row k="Distance range" v={`${fmt(stats.distMin, 1)} – ${fmt(stats.distMax, 1)} km`} />
            <Row k="Mean temperature" v={`${fmt(stats.avgTemp, 1)} °C`} />
            <Row k="Mean pH" v={fmt(stats.avgPh, 2)} />
            <Row k="Mean turbidity" v={`${fmt(stats.avgTurb, 1)} FNU`} />
          </dl>
          <p className="mt-4 text-sm leading-relaxed text-muted">
            High dissolved oxygen across most matched sightings is the main pattern. A weak distance
            correlation means beavers are not only sitting on the gauges. Anomaly flags are unusual
            combinations of oxygen, temperature, pH, and turbidity versus the same EPA climate region,
            not a pollution verdict.
          </p>
        </div>
      </section>

      <section className="mb-4 panel p-4">
        <h2 className="font-mono text-lg text-ice">Distance to station vs dissolved oxygen</h2>
        <p className="mb-2 text-xs text-muted">
          Each point is a sighting. The amber line is 6.0 mg/L. Plot is sampled when the filter is large.
        </p>
        <DistanceScatter data={stats.scatter} />
      </section>

      <section className="mb-4 grid gap-4 xl:grid-cols-2">
        <div className="panel p-4">
          <h2 className="font-mono text-lg text-ice">Average water temperature by state</h2>
          <p className="mb-2 text-xs text-muted">Coverage {fmt(stats.tempCoverage, 0)}% of filtered sightings.</p>
          <HorizontalBars data={stats.tempByState} label="°C" domain={[0, 30]} />
        </div>
        <div className="panel p-4">
          <h2 className="font-mono text-lg text-ice">Average pH by state</h2>
          <p className="mb-2 text-xs text-muted">
            Coverage {fmt(stats.phCoverage, 0)}%. Healthy band is about 6.5 to 8.5.
          </p>
          <HorizontalBars
            data={stats.phByState}
            label="pH"
            domain={[6, 9]}
            mark={[
              { x: 6.5, name: "low" },
              { x: 8.5, name: "high" },
            ]}
          />
        </div>
      </section>

      <section className="mb-4 grid gap-4 xl:grid-cols-[1.4fr_0.8fr]">
        <div className="panel p-4">
          <h2 className="font-mono text-lg text-ice">Turbidity near beaver sightings</h2>
          <p className="mb-2 text-xs text-muted">
            Lower FNU is clearer water. Coverage {fmt(stats.turbCoverage, 0)}%.
          </p>
          <TurbidityHist bins={stats.bins} />
        </div>
        <div className="panel p-4">
          <h2 className="font-mono text-lg text-ice">How this snapshot was built</h2>
          <ul className="mt-3 space-y-2 text-sm leading-relaxed text-muted">
            <li>GBIF occurrence search for Castor canadensis in the US, coordinates required, {snap.meta.beaverYears}.</li>
            <li>USGS daily values for parameter codes 00300, 00010, 00400, and 63680 across stream sites in {snap.meta.usgsYears}.</li>
            <li>Sentinel and out-of-range readings dropped before the station mean.</li>
            <li>{snap.meta.join}, cap {snap.meta.distanceCapKm} km.</li>
            <li>{snap.meta.anomaly}.</li>
          </ul>
        </div>
      </section>

      <section className="panel p-4">
        <h2 className="font-mono text-lg text-ice">Sample of filtered rows</h2>
        <p className="mb-3 text-xs text-muted">First 80 of {filtered.length.toLocaleString()} matching sightings.</p>
        <div className="overflow-auto">
          <table className="w-full min-w-[720px] text-left font-mono text-xs">
            <thead className="text-cyan">
              <tr>
                <th className="py-2 pr-3 font-medium">State</th>
                <th className="py-2 pr-3 font-medium">Year</th>
                <th className="py-2 pr-3 font-medium">DO</th>
                <th className="py-2 pr-3 font-medium">Temp</th>
                <th className="py-2 pr-3 font-medium">pH</th>
                <th className="py-2 pr-3 font-medium">Turb</th>
                <th className="py-2 pr-3 font-medium">km</th>
                <th className="py-2 font-medium">Flag</th>
              </tr>
            </thead>
            <tbody>
              {stats.table.map((r, i) => (
                <tr key={`${r.lat}-${r.lon}-${i}`} className="border-t border-line">
                  <td className="py-1.5 pr-3">{r.state}</td>
                  <td className="py-1.5 pr-3">{r.year ?? "—"}</td>
                  <td className="py-1.5 pr-3">{fmt(r.dissolvedOxygen, 2)}</td>
                  <td className="py-1.5 pr-3">{fmt(r.waterTemp, 1)}</td>
                  <td className="py-1.5 pr-3">{fmt(r.ph, 2)}</td>
                  <td className="py-1.5 pr-3">{fmt(r.turbidity, 1)}</td>
                  <td className="py-1.5 pr-3">{fmt(r.distanceKm, 1)}</td>
                  <td className={`py-1.5 ${r.anomaly === -1 ? "text-bad" : "text-good"}`}>
                    {r.anomaly === -1 ? "anomaly" : "normal"}
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      </section>
    </main>
  );
}

function Kpi({ label, value }: { label: string; value: string }) {
  return (
    <div className="panel flex flex-col justify-between p-3">
      <div className="kicker text-cyan">{label}</div>
      <div className="metric-value mt-3 text-xl">{value}</div>
    </div>
  );
}

function Row({ k, v }: { k: string; v: string }) {
  return (
    <div className="flex items-baseline justify-between gap-4 border-b border-line pb-2">
      <dt className="text-muted">{k}</dt>
      <dd className="text-glow">{v}</dd>
    </div>
  );
}
