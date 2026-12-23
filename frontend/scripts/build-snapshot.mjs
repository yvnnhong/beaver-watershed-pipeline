/**
 * One-shot snapshot builder.
 * GBIF occurrence search (Castor canadensis, US, 2022-2024)
 * + USGS daily values (DO, temp, pH, turbidity, calendar 2024)
 * joined with a haversine ball tree (500 km cap)
 * and scored with an isolation forest on EPA-region z-scores.
 */
import { writeFile, mkdir } from "node:fs/promises";
import { dirname } from "node:path";

const STATES = [
  "AL","AK","AZ","AR","CA","CO","CT","DE","FL","GA",
  "HI","ID","IL","IN","IA","KS","KY","LA","ME","MD",
  "MA","MI","MN","MS","MO","MT","NE","NV","NH","NJ",
  "NM","NY","NC","ND","OH","OK","OR","PA","RI","SC",
  "SD","TN","TX","UT","VT","VA","WA","WV","WI","WY","DC",
];

const NAME_TO_ABBR = {
  alabama:"AL",alaska:"AK",arizona:"AZ",arkansas:"AR",california:"CA",colorado:"CO",
  connecticut:"CT",delaware:"DE","district of columbia":"DC",florida:"FL",georgia:"GA",
  hawaii:"HI",idaho:"ID",illinois:"IL",indiana:"IN",iowa:"IA",kansas:"KS",kentucky:"KY",
  louisiana:"LA",maine:"ME",maryland:"MD",massachusetts:"MA",michigan:"MI",minnesota:"MN",
  mississippi:"MS",missouri:"MO",montana:"MT",nebraska:"NE",nevada:"NV","new hampshire":"NH",
  "new jersey":"NJ","new mexico":"NM","new york":"NY","north carolina":"NC","north dakota":"ND",
  ohio:"OH",oklahoma:"OK",oregon:"OR",pennsylvania:"PA","rhode island":"RI","south carolina":"SC",
  "south dakota":"SD",tennessee:"TN",texas:"TX",utah:"UT",vermont:"VT",virginia:"VA",
  washington:"WA","west virginia":"WV",wisconsin:"WI",wyoming:"WY",
};

const EPA = {
  CT:1,ME:1,MA:1,NH:1,RI:1,VT:1,
  NJ:2,NY:2,
  DE:3,MD:3,PA:3,VA:3,WV:3,DC:3,
  AL:4,FL:4,GA:4,KY:4,MS:4,NC:4,SC:4,TN:4,
  IL:5,IN:5,MI:5,MN:5,OH:5,WI:5,
  AR:6,LA:6,NM:6,OK:6,TX:6,
  IA:7,KS:7,MO:7,NE:7,
  CO:8,MT:8,ND:8,SD:8,UT:8,WY:8,
  AZ:9,CA:9,HI:9,NV:9,
  AK:10,ID:10,OR:10,WA:10,
};

const PARAMS = ["00300", "00010", "00400", "63680"];
const RANGES = {
  "00300": [0, 20],
  "00010": [0, 35],
  "00400": [0, 14],
  "63680": [0, 2000],
};

function abbrOf(raw) {
  if (!raw) return null;
  const s = String(raw).trim();
  const upper = s.toUpperCase();
  if (EPA[upper]) return upper;
  const key = s.toLowerCase().replace(/\s+/g, " ");
  if (NAME_TO_ABBR[key]) return NAME_TO_ABBR[key];
  const m = s.match(/\(([A-Z]{2})\)/);
  if (m && EPA[m[1]]) return m[1];
  return null;
}

function haversine(lat1, lon1, lat2, lon2) {
  const R = 6371;
  const p = Math.PI / 180;
  const dLat = (lat2 - lat1) * p;
  const dLon = (lon2 - lon1) * p;
  const a =
    Math.sin(dLat / 2) ** 2 +
    Math.cos(lat1 * p) * Math.cos(lat2 * p) * Math.sin(dLon / 2) ** 2;
  return 2 * R * Math.asin(Math.min(1, Math.sqrt(a)));
}

/** Metric ball tree on lat/lon using haversine. */
function buildBallTree(points) {
  function build(idxs) {
    if (idxs.length === 0) return null;
    let slat = 0;
    let slon = 0;
    for (const i of idxs) {
      slat += points[i].lat;
      slon += points[i].lon;
    }
    const clat = slat / idxs.length;
    const clon = slon / idxs.length;
    let radius = 0;
    for (const i of idxs) {
      const d = haversine(clat, clon, points[i].lat, points[i].lon);
      if (d > radius) radius = d;
    }
    if (idxs.length === 1) {
      return { idxs, clat, clon, radius, left: null, right: null };
    }
    let minLat = Infinity, maxLat = -Infinity, minLon = Infinity, maxLon = -Infinity;
    for (const i of idxs) {
      const p = points[i];
      if (p.lat < minLat) minLat = p.lat;
      if (p.lat > maxLat) maxLat = p.lat;
      if (p.lon < minLon) minLon = p.lon;
      if (p.lon > maxLon) maxLon = p.lon;
    }
    const splitLon = maxLon - minLon > maxLat - minLat;
    const keyed = idxs
      .map((i) => [splitLon ? points[i].lon : points[i].lat, i])
      .sort((a, b) => a[0] - b[0]);
    const mid = Math.floor(keyed.length / 2);
    const leftIdx = keyed.slice(0, mid).map((x) => x[1]);
    const rightIdx = keyed.slice(mid).map((x) => x[1]);
    return {
      idxs,
      clat,
      clon,
      radius,
      left: build(leftIdx),
      right: build(rightIdx),
    };
  }

  function nearest(node, lat, lon, best) {
    if (!node) return best;
    const dCenter = haversine(lat, lon, node.clat, node.clon);
    if (dCenter - node.radius >= best.dist) return best;
    if (!node.left && !node.right) {
      const i = node.idxs[0];
      const d = haversine(lat, lon, points[i].lat, points[i].lon);
      if (d < best.dist) return { dist: d, index: i };
      return best;
    }
    const dl = node.left ? haversine(lat, lon, node.left.clat, node.left.clon) : Infinity;
    const dr = node.right ? haversine(lat, lon, node.right.clat, node.right.clon) : Infinity;
    if (dl < dr) {
      best = nearest(node.left, lat, lon, best);
      best = nearest(node.right, lat, lon, best);
    } else {
      best = nearest(node.right, lat, lon, best);
      best = nearest(node.left, lat, lon, best);
    }
    return best;
  }

  const root = build(points.map((_, i) => i));
  return {
    query(lat, lon) {
      return nearest(root, lat, lon, { dist: Infinity, index: -1 });
    },
  };
}

function cFactor(n) {
  if (n <= 1) return 0;
  const h = Math.log(n - 1) + 0.5772156649;
  return 2 * h - (2 * (n - 1)) / n;
}

function isolationForest(matrix, contamination = 0.05, trees = 80) {
  const n = matrix.length;
  if (n < 20) return matrix.map(() => 1);
  const sampleSize = Math.min(256, n);
  const maxHeight = Math.ceil(Math.log2(sampleSize));

  function build(rows, height) {
    if (rows.length <= 1 || height >= maxHeight) return { leaf: true, size: rows.length };
    const f = Math.floor(Math.random() * 4);
    let min = Infinity;
    let max = -Infinity;
    for (const r of rows) {
      const v = r[f];
      if (v < min) min = v;
      if (v > max) max = v;
    }
    if (!(max > min)) return { leaf: true, size: rows.length };
    const split = min + Math.random() * (max - min);
    const left = [];
    const right = [];
    for (const r of rows) (r[f] < split ? left : right).push(r);
    if (!left.length || !right.length) return { leaf: true, size: rows.length };
    return {
      leaf: false,
      f,
      split,
      left: build(left, height + 1),
      right: build(right, height + 1),
    };
  }

  function pathLen(node, row, h) {
    if (node.leaf) return h + cFactor(node.size);
    return pathLen(row[node.f] < node.split ? node.left : node.right, row, h + 1);
  }

  const forest = [];
  for (let t = 0; t < trees; t++) {
    const sample = [];
    const used = new Set();
    while (sample.length < sampleSize) {
      const i = Math.floor(Math.random() * n);
      if (used.has(i)) continue;
      used.add(i);
      sample.push(matrix[i]);
    }
    forest.push(build(sample, 0));
  }

  const cn = cFactor(sampleSize);
  const scores = matrix.map((row) => {
    let s = 0;
    for (const tree of forest) s += pathLen(tree, row, 0);
    const eh = s / forest.length;
    return 2 ** (-eh / cn);
  });
  const order = scores.map((s, i) => [s, i]).sort((a, b) => b[0] - a[0]);
  const cut = Math.max(1, Math.round(n * contamination));
  const flags = new Array(n).fill(1);
  for (let i = 0; i < cut; i++) flags[order[i][1]] = -1;
  return flags;
}

async function getJson(url, tries = 3) {
  let last;
  for (let i = 0; i < tries; i++) {
    try {
      const res = await fetch(url, { signal: AbortSignal.timeout(120000) });
      if (!res.ok) throw new Error(`${res.status} ${url.slice(0, 80)}`);
      const text = await res.text();
      return JSON.parse(text);
    } catch (err) {
      last = err;
      await new Promise((r) => setTimeout(r, 800 * (i + 1)));
    }
  }
  throw last;
}

async function fetchYear(year) {
  const base =
    `https://api.gbif.org/v1/occurrence/search?taxonKey=2439838&country=US&hasCoordinate=true&year=${year}&limit=300`;
  const first = await getJson(base + "&offset=0");
  const total = Math.min(first.count, 9000);
  console.log("GBIF", year, first.count);
  const pages = [first];
  for (let off = 300; off < total; off += 300) {
    const page = await getJson(`${base}&offset=${off}`);
    pages.push(page);
  }
  const rows = [];
  for (const page of pages) {
    for (const r of page.results || []) {
      if (typeof r.decimalLatitude !== "number" || typeof r.decimalLongitude !== "number") continue;
      const st = abbrOf(r.stateProvince);
      if (!st) continue;
      rows.push({
        lat: r.decimalLatitude,
        lon: r.decimalLongitude,
        st,
        year: r.year ?? year,
      });
    }
  }
  console.log("GBIF usable", year, rows.length);
  return rows;
}

async function fetchBeavers() {
  const years = await mapPool([2022, 2023, 2024], 2, fetchYear);
  return years.flat();
}

async function fetchState(code) {
  const url =
    `https://waterservices.usgs.gov/nwis/dv/?format=json&stateCd=${code}` +
    `&parameterCd=00300,00010,00400,63680&siteType=ST&startDT=2024-01-01&endDT=2024-12-31&siteStatus=all`;
  const data = await getJson(url, 2);
  const series = data?.value?.timeSeries || [];
  const sites = new Map();
  for (const ts of series) {
    const info = ts.sourceInfo;
    const loc = info?.geoLocation?.geogLocation;
    const id = info?.siteCode?.[0]?.value;
    const param = ts.variable?.variableCode?.[0]?.value;
    if (!id || !loc || !PARAMS.includes(param)) continue;
    const [lo, hi] = RANGES[param];
    let site = sites.get(id);
    if (!site) {
      site = {
        id,
        name: info.siteName || id,
        lat: loc.latitude,
        lon: loc.longitude,
        acc: { "00300": [], "00010": [], "00400": [], "63680": [] },
      };
      sites.set(id, site);
    }
    const values = ts.values?.[0]?.value || [];
    const bucket = site.acc[param];
    for (const v of values) {
      const n = Number(v.value);
      if (!Number.isFinite(n) || n < lo || n > hi) continue;
      bucket.push(n);
    }
  }
  const out = [];
  for (const site of sites.values()) {
    const avg = (arr) => (arr.length ? arr.reduce((a, b) => a + b, 0) / arr.length : null);
    const rec = {
      id: site.id,
      name: site.name,
      lat: site.lat,
      lon: site.lon,
      dissolvedOxygen: avg(site.acc["00300"]),
      waterTemp: avg(site.acc["00010"]),
      ph: avg(site.acc["00400"]),
      turbidity: avg(site.acc["63680"]),
    };
    if (
      rec.dissolvedOxygen == null &&
      rec.waterTemp == null &&
      rec.ph == null &&
      rec.turbidity == null
    ) continue;
    out.push(rec);
  }
  console.log("USGS", code, "stations", out.length, "series", series.length);
  return out;
}

async function mapPool(items, limit, fn) {
  const ret = new Array(items.length);
  let i = 0;
  async function worker() {
    while (i < items.length) {
      const idx = i++;
      try {
        ret[idx] = await fn(items[idx], idx);
      } catch (err) {
        console.error("fail", items[idx], err.message);
        ret[idx] = [];
      }
    }
  }
  await Promise.all(Array.from({ length: limit }, worker));
  return ret;
}

function round(n, d) {
  if (n == null || !Number.isFinite(n)) return null;
  const p = 10 ** d;
  return Math.round(n * p) / p;
}

async function main() {
  const [beavers, stateStations] = await Promise.all([
    fetchBeavers(),
    mapPool(STATES, 4, fetchState),
  ]);
  const stations = stateStations.flat();
  console.log("stations total", stations.length);
  const tree = buildBallTree(stations);
  const joined = [];
  let skipped = 0;
  for (const b of beavers) {
    const hit = tree.query(b.lat, b.lon);
    if (hit.index < 0 || hit.dist > 500) {
      skipped++;
      continue;
    }
    const s = stations[hit.index];
    joined.push({
      lat: round(b.lat, 5),
      lon: round(b.lon, 5),
      state: b.st,
      year: b.year,
      dissolvedOxygen: round(s.dissolvedOxygen, 3),
      waterTemp: round(s.waterTemp, 2),
      ph: round(s.ph, 2),
      turbidity: round(s.turbidity, 2),
      distanceKm: round(hit.dist, 2),
      station: s.name,
      anomaly: 1,
    });
  }
  console.log("joined", joined.length, "skipped", skipped);

  const completeIdx = [];
  for (let i = 0; i < joined.length; i++) {
    const r = joined[i];
    if (r.dissolvedOxygen != null && r.waterTemp != null && r.ph != null && r.turbidity != null) {
      completeIdx.push(i);
    }
  }
  const byRegion = new Map();
  for (const i of completeIdx) {
    const region = EPA[joined[i].state] || 0;
    if (!byRegion.has(region)) byRegion.set(region, []);
    byRegion.get(region).push(i);
  }
  const matrix = completeIdx.map(() => [0, 0, 0, 0]);
  const indexOf = new Map(completeIdx.map((idx, k) => [idx, k]));
  for (const [, idxs] of byRegion) {
    const cols = [0, 1, 2, 3].map(() => ({ s: 0, n: 0 }));
    const keys = ["dissolvedOxygen", "waterTemp", "ph", "turbidity"];
    for (const i of idxs) {
      keys.forEach((k, c) => {
        cols[c].s += joined[i][k];
        cols[c].n += 1;
      });
    }
    const mean = cols.map((c) => c.s / c.n);
    const std = cols.map((c, ci) => {
      let v = 0;
      for (const i of idxs) v += (joined[i][keys[ci]] - mean[ci]) ** 2;
      return Math.sqrt(v / c.n) || 1;
    });
    for (const i of idxs) {
      const row = keys.map((k, c) => (joined[i][k] - mean[c]) / std[c]);
      matrix[indexOf.get(i)] = row;
    }
  }
  const flags = isolationForest(matrix, 0.05, 60);
  completeIdx.forEach((idx, k) => {
    joined[idx].anomaly = flags[k];
  });
  const anomalies = joined.filter((r) => r.anomaly === -1).length;
  console.log("anomalies", anomalies, "complete", completeIdx.length);

  const payload = {
    meta: {
      source: "GBIF occurrence search + USGS NWIS daily values",
      taxon: "Castor canadensis",
      taxonKey: 2439838,
      beaverYears: "2022-2024",
      usgsYears: "2024",
      join: "haversine ball tree",
      distanceCapKm: 500,
      anomaly: "isolation forest, contamination 0.05, z-scored inside EPA climate regions",
      beaverRecords: beavers.length,
      stations: stations.length,
      joined: joined.length,
      anomalies,
      generatedAt: new Date().toISOString(),
    },
    rows: joined,
  };
  const out = "/workspace/public/snapshot.json";
  await mkdir(dirname(out), { recursive: true });
  await writeFile(out, JSON.stringify(payload));
  console.log("wrote", out, "bytes", Buffer.byteLength(JSON.stringify(payload)));
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
