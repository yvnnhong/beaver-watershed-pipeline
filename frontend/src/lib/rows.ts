export type Sighting = {
  lat: number;
  lon: number;
  state: string;
  year: number | null;
  dissolvedOxygen: number | null;
  waterTemp: number | null;
  ph: number | null;
  turbidity: number | null;
  distanceKm: number;
  station: string;
  anomaly: number;
};

export type Snapshot = {
  meta: {
    source: string;
    taxon: string;
    beaverYears: string;
    usgsYears: string;
    join: string;
    distanceCapKm: number;
    anomaly: string;
    beaverRecords: number;
    stations: number;
    joined: number;
    anomalies: number;
    generatedAt: string;
  };
  rows: Sighting[];
};

export type Filters = {
  states: string[];
  doMin: number;
  doMax: number;
  maxDistance: number;
};

export function applyFilters(rows: Sighting[], f: Filters): Sighting[] {
  const allow = new Set(f.states);
  return rows.filter((r) => {
    if (!allow.has(r.state)) return false;
    if (r.distanceKm > f.maxDistance) return false;
    if (r.dissolvedOxygen == null) return false;
    if (r.dissolvedOxygen < f.doMin || r.dissolvedOxygen > f.doMax) return false;
    return true;
  });
}

export function mean(values: number[]): number | null {
  if (!values.length) return null;
  return values.reduce((a, b) => a + b, 0) / values.length;
}

export function groupMean(
  rows: Sighting[],
  key: keyof Pick<Sighting, "dissolvedOxygen" | "waterTemp" | "ph" | "turbidity">,
): { state: string; value: number }[] {
  const acc = new Map<string, { s: number; n: number }>();
  for (const r of rows) {
    const v = r[key];
    if (v == null) continue;
    const cur = acc.get(r.state) ?? { s: 0, n: 0 };
    cur.s += v;
    cur.n += 1;
    acc.set(r.state, cur);
  }
  return [...acc.entries()]
    .map(([state, { s, n }]) => ({ state, value: s / n }))
    .sort((a, b) => a.value - b.value);
}
