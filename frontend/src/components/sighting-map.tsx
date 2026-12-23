import { useEffect, useRef, useState } from "react";
import type { Sighting } from "../lib/rows";

type Mode = "anomaly" | "oxygen";

function oxygenColor(value: number) {
  const t = Math.max(0, Math.min(1, (value - 6) / 6));
  const r = Math.round(255 * (1 - t) + 61 * t);
  const g = Math.round(176 * (1 - t) + 220 * t);
  const b = Math.round(32 * (1 - t) + 255 * t);
  return `rgb(${r},${g},${b})`;
}

type Tip = { x: number; y: number; row: Sighting } | null;

export function SightingMap({ rows, mode }: { rows: Sighting[]; mode: Mode }) {
  const host = useRef<HTMLDivElement>(null);
  const mapRef = useRef<import("leaflet").Map | null>(null);
  const layerRef = useRef<import("leaflet").LayerGroup | null>(null);
  const leafletRef = useRef<typeof import("leaflet") | null>(null);
  const rowsRef = useRef(rows);
  const [tip, setTip] = useState<Tip>(null);
  const [ready, setReady] = useState(false);
  rowsRef.current = rows;

  useEffect(() => {
    let dead = false;
    (async () => {
      const L = await import("leaflet");
      if (!document.querySelector("link[data-leaflet-css]")) {
        const link = document.createElement("link");
        link.rel = "stylesheet";
        link.href = "https://unpkg.com/leaflet@1.9.4/dist/leaflet.css";
        link.dataset.leafletCss = "1";
        document.head.appendChild(link);
      }
      if (dead || !host.current || mapRef.current) return;
      const map = L.map(host.current, {
        zoomControl: true,
        attributionControl: true,
        minZoom: 3,
      }).setView([39.8, -98.5], 4);
      L.tileLayer(
        "https://server.arcgisonline.com/ArcGIS/rest/services/Canvas/World_Dark_Gray_Base/MapServer/tile/{z}/{y}/{x}",
        {
          attribution: "Tiles &copy; Esri",
          maxZoom: 16,
        },
      ).addTo(map);
      const layer = L.layerGroup().addTo(map);
      mapRef.current = map;
      layerRef.current = layer;
      leafletRef.current = L;
      setReady(true);
      map.on("mousemove", (event) => {
        const current = rowsRef.current;
        if (!current.length) {
          setTip(null);
          return;
        }
        let best: Sighting | null = null;
        let bestD = 14 * 14;
        const point = event.containerPoint;
        for (let i = 0; i < current.length; i += Math.max(1, Math.floor(current.length / 4000))) {
          const row = current[i];
          const p = map.latLngToContainerPoint([row.lat, row.lon]);
          const dx = p.x - point.x;
          const dy = p.y - point.y;
          const d = dx * dx + dy * dy;
          if (d < bestD) {
            bestD = d;
            best = row;
          }
        }
        if (!best) {
          setTip(null);
          return;
        }
        const p = map.latLngToContainerPoint([best.lat, best.lon]);
        setTip({ x: p.x, y: p.y, row: best });
      });
      map.on("mouseout", () => setTip(null));
    })();
    return () => {
      dead = true;
      mapRef.current?.remove();
      mapRef.current = null;
    };
  }, []);

  useEffect(() => {
    const L = leafletRef.current;
    const layer = layerRef.current;
    if (!L || !layer) return;
    layer.clearLayers();
    const renderer = L.canvas({ padding: 0.4 });
    const step = rows.length > 12000 ? 2 : 1;
    for (let i = 0; i < rows.length; i += step) {
      const row = rows[i];
      const color =
        mode === "anomaly"
          ? row.anomaly === -1
            ? "#ff4d6a"
            : "#3dffb0"
          : row.dissolvedOxygen == null
            ? "#7ea8bc"
            : oxygenColor(row.dissolvedOxygen);
      L.circleMarker([row.lat, row.lon], {
        renderer,
        radius: mode === "anomaly" && row.anomaly === -1 ? 5 : 3.2,
        color,
        weight: 1,
        fillColor: color,
        fillOpacity: mode === "anomaly" && row.anomaly === -1 ? 0.9 : 0.72,
        interactive: false,
      }).addTo(layer);
    }
  }, [rows, mode, ready]);

  return (
    <div className="relative h-96 w-full lg:h-[32rem]">
      <div ref={host} className="h-full w-full" />
      {tip ? (
        <div
          className="pointer-events-none absolute z-[500] max-w-64 rounded-md border border-cyan bg-bg px-3 py-2 font-mono text-xs text-ice shadow-lg"
          style={{ left: tip.x + 12, top: tip.y + 12 }}
        >
          <div className="text-cyan">{tip.row.anomaly === -1 ? "ANOMALY" : "NORMAL"}</div>
          <div>{tip.row.state} · {tip.row.year ?? "—"}</div>
          <div>DO {tip.row.dissolvedOxygen ?? "—"} mg/L</div>
          <div>Temp {tip.row.waterTemp ?? "—"} °C · pH {tip.row.ph ?? "—"}</div>
          <div>Turb {tip.row.turbidity ?? "—"} FNU</div>
          <div>{tip.row.distanceKm} km · {tip.row.station}</div>
        </div>
      ) : null}
    </div>
  );
}
