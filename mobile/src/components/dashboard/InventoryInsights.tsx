import React, { useEffect, useMemo, useRef, useState } from "react";
import { PanResponder, Pressable, StyleSheet, View, useWindowDimensions } from "react-native";
import Svg, { Circle, ClipPath, Defs, G, Path, Rect, Text as SvgText } from "react-native-svg";
import { Ionicons } from "@expo/vector-icons";
import { Text } from "../typography";
import Heading from "../ui/Heading";
import ViewportLoader from "../ui/ViewportLoader";
import SegmentedToggle from "../ui/SegmentedToggle";
import { COLORS } from "../../constants/colors";
import { API_BASE_URL } from "../../constants/config";
import type { MtdView } from "../../services/dashboard/dashboardApi";

type Props = { token: string | null; view: MtdView; globalCountry: "uk" | "us"; onGlobalCountryChange: (v: "uk" | "us") => void; month: string; year: number; previewMode?: boolean };
type Row = Record<string, any>;
const buckets = [
  { label: "0–180 Days", key: "inv-age-0-to-180-days", color: "#7B9A6D" },
  { label: "181–270 Days", key: "inv-age-181-to-270-days", color: "#ED9F50" },
  { label: "271–365 Days", key: "inv-age-271-to-365-days", color: "#C49466" },
  { label: "365+ Days", key: "inv-age-365-plus-days", color: "#B75A5A" },
  { label: "Unsellable", key: "unfulfillable-quantity", color: "#3A8EA4" },
];
const n = (v: any) => Number(String(v ?? 0).replace(/,/g, "")) || 0;
const get = (r: Row, k: string) => n(r[k]);
const months = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
const monthIndex = (value: any) => {
  const raw = String(value ?? "").trim().toLowerCase();
  const idx = months.findIndex((m) => raw.startsWith(m.toLowerCase()));
  if (idx >= 0) return idx;
  const num = Number(value);
  return Number.isFinite(num) && num >= 1 && num <= 12 ? num - 1 : -1;
};

function Card({ title, children, titleSize }: { title: string; children: React.ReactNode; titleSize?: number }) {
  return <View style={styles.card}><Text style={[styles.title, titleSize ? { fontSize: titleSize } : null]}>{title}</Text>{children}</View>;
}

export default function InventoryInsights({ token, view, globalCountry, onGlobalCountryChange, month, year, previewMode = false }: Props) {
  const [response, setResponse] = useState<any>(null);
  const [ageSummary, setAgeSummary] = useState<any>(null);
  const [selectedTrendKeys, setSelectedTrendKeys] = useState<string[]>(buckets.map((b) => b.key));
  const [trendZoom, setTrendZoom] = useState(1);
  const [trendStart, setTrendStart] = useState(0);
  const [selectedTrendPoint, setSelectedTrendPoint] = useState<number | null>(null);
  const [selectedDonutSlice, setSelectedDonutSlice] = useState<number | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [loading, setLoading] = useState(true);
  const scope = view === "global" ? "global" : view;
  useEffect(() => {
    if (previewMode) {
      const monthNow = new Date().getMonth();
      const yearNow = new Date().getFullYear();
      const history = Array.from({ length: 6 }, (_, index) => {
        const date = new Date(yearNow, monthNow - 5 + index, 1);
        return { month: months[date.getMonth()], month_number: date.getMonth() + 1, year: date.getFullYear(), totals: Object.fromEntries(buckets.map((bucket) => [bucket.key, 0])) };
      });
      setResponse({ success: true, rows: [], categories: {}, history: [], inventory_age_summary: { total: 0, sellable_total: 0, unfulfillable_total: 0, columns: {} } });
      setAgeSummary({ success: true, total: 0, percentage_base_total: 0, sellable_total: 0, unfulfillable_total: 0, month_summary: history });
      setError(null);
      setLoading(false);
      return;
    }
    if (!token) { setLoading(false); setError("Your session has expired. Please sign in again."); return; }
    let active = true;
    const controller = new AbortController();
    setLoading(true); setError(null);
    const fetchOne = async (path: string) => {
      const url = new URL(`${API_BASE_URL}${path}`);
      url.searchParams.set("country_key", scope);
      url.searchParams.set("month_name", month.toLowerCase());
      url.searchParams.set("year", String(year));
      if (path === "/inventory_current") url.searchParams.set("sales_window", "last30days");
      const res = await fetch(url.toString(), { headers: { Accept: "application/json", Authorization: `Bearer ${token}` }, signal: controller.signal });
      const json = await res.json().catch(() => null);
      if (!res.ok || json?.success === false) throw new Error(json?.message || json?.error || `Inventory request failed (${res.status})`);
      return json;
    };
    Promise.all([fetchOne("/inventory_current"), fetchOne("/inventory_current_age_summary")])
      .then(([inv, age]) => { if (active) { setResponse(inv); setAgeSummary(age); } })
      .catch((e) => { if (active && !controller.signal.aborted) setError(e instanceof Error ? e.message : "Could not load inventory insights."); })
      .finally(() => { if (active) setLoading(false); });
    return () => { active = false; controller.abort(); };
  }, [token, scope, month, year, previewMode]);

  const selected = useMemo(() => {
    const key = view === "global" ? globalCountry : view;
    const inv = response?.country_results?.[key] ?? response;
    const age = ageSummary?.country_results?.[key] ?? ageSummary;
    return { inv, age };
  }, [response, ageSummary, view, globalCountry]);
  const rows: Row[] = useMemo(() => {
    const categoryRows = selected.inv?.categories ? Object.values(selected.inv.categories).flatMap((category: any) => Array.isArray(category?.items) ? category.items : []) : [];
    const merged = [...(Array.isArray(selected.inv?.rows) ? selected.inv.rows : []), ...categoryRows];
    const bySku = new Map<string, Row>();
    merged.forEach((row) => {
      const sku = String(row?.sku ?? row?.SKU ?? row?.["Seller SKU"] ?? "").trim().toLowerCase();
      const product = String(row?.product_name ?? row?.["Product Name"] ?? "").trim().toLowerCase();
      const key = sku || product;
      if (!key || ["total", "grand total", "percentage", "% of total"].includes(key) || row?.is_total || row?.is_percentage) return;
      const next = { ...(bySku.get(key) ?? {}) };
      Object.entries(row).forEach(([field, value]) => {
        if (value !== null && value !== undefined && value !== "" && !["nan", "none", "null"].includes(String(value).trim().toLowerCase())) next[field] = value;
      });
      bySku.set(key, next);
    });
    return [...bySku.values()];
  }, [selected.inv]);
  const isSplit = previewMode || rows.some((r) => get(r, "inv-age-0-to-90-days") + get(r, "inv-age-91-to-180-days") > 0);
  const donut = useMemo(() => {
    const age = selected.inv?.inventory_age_summary;
    const columns = age?.columns ?? {};
    const value = (key: string) => age
      ? n(columns[key]?.total)
      : rows.reduce((sum, row) => sum + get(row, key), 0);
    const firstRowValue = (row: Row, keys: string[]) => {
      for (const key of keys) if (row?.[key] !== undefined && row?.[key] !== null && row?.[key] !== "") return n(row[key]);
      return 0;
    };
    const unfulfillable = age
      ? n(age?.unfulfillable_total ?? age?.total_units_summary?.unfulfillable?.total)
      : rows.reduce((sum, row) => sum + firstRowValue(row, ["Unsellable Inventory FBA", "Unsellable FBA", "unfulfillable-quantity", "unfulfillable_quantity", "Unfulfillable Units"]) + firstRowValue(row, ["Unsellable Inventory AWD", "Unsellable AWD", "unsellable_awd", "unfulfillable_awd"]), 0);
    const sellable = n(age?.sellable_total ?? age?.total_units_summary?.sellable?.total);
    const firstPositive = (...values: number[]) => values.find((candidate) => candidate > 0) ?? 0;
    const summaryTotal = firstPositive(n(age?.percentage_base_total), n(age?.total), sellable + unfulfillable);
    const splitFirst180 = age
      ? value("inv-age-0-to-90-days") > 0 || value("inv-age-91-to-180-days") > 0
      : isSplit;
    const ageBuckets = splitFirst180
      ? [["0–90 Days", "inv-age-0-to-90-days", "#7B9A6D"], ["91–180 Days", "inv-age-91-to-180-days", "#FDD36F"]]
      : [["0–180 Days", "inv-age-0-to-180-days", "#7B9A6D"]];
    const definitions = [...ageBuckets, ["181–270 Days", "inv-age-181-to-270-days", "#ED9F50"], ["271–365 Days", "inv-age-271-to-365-days", "#C49466"], ["365+ Days", "inv-age-365-plus-days", "#B75A5A"]];
    const computedTotal = definitions.reduce((sum, item) => sum + value(item[1]), 0) + unfulfillable;
    const finalTotal = firstPositive(computedTotal, summaryTotal);
    const items = definitions.map(([bucket, column, color]) => ({ bucket, units: value(column), color, percentageShare: finalTotal > 0 ? value(column) / finalTotal * 100 : undefined }));
    items.push({ bucket: "Unsellable", units: unfulfillable, color: "#3A8EA4", percentageShare: finalTotal > 0 ? unfulfillable / finalTotal * 100 : undefined });
    const chartTotal = firstPositive(items.reduce((sum, item) => sum + item.units, 0), n(age?.percentage_base_total), n(age?.total));
    return { items, totalUnits: chartTotal };
  }, [selected.inv, rows, isSplit]);
  const total = donut.items.reduce((sum, item) => sum + item.units, 0);
  const actions = useMemo(() => {
    const count = (predicate: (r: Row) => boolean) => new Set(rows.filter(predicate).map((r) => String(r.sku ?? r.SKU ?? r["Seller SKU"] ?? ""))).size;
    const units = (predicate: (r: Row) => boolean, keys: string[]) => rows.filter(predicate).reduce((s, r) => s + keys.reduce((x, k) => x + get(r, k), 0), 0);
    const old = ["inv-age-181-to-270-days", "inv-age-271-to-365-days", "inv-age-365-plus-days"];
    const active = (r: Row) => !!(r.sku ?? r.SKU ?? r["Seller SKU"]);
    const ageRows = rows.filter((r) => ["inv-age-0-to-90-days", "inv-age-91-to-180-days", "inv-age-0-to-180-days", ...old, "unfulfillable-quantity"].some((key) => get(r, key) > 0));
    const data = isSplit ? [
      ["Healthy", "Stock aged 0–90 days", "#7B9A6D", "inv-age-0-to-90-days"], ["High Alert", "Shipment Required", "#B75A5A", "high"], ["Discount", "Stock aged 91–180 days", "#FDD36F", "inv-age-91-to-180-days"],
    ] : [["Healthy", "Stock covers 0–180 days", "#7B9A6D", "inv-age-0-to-180-days"], ["High Alert", "Shipment Required", "#B75A5A", "high"]];
    return [...data.map(([label, description, color, key]) => {
      const predicate = key === "high" ? () => false : (r: Row) => active(r) && get(r, key) > 0;
      return { label, description, color, count: key === "high" ? n(selected.inv?.high_alert_coverage_summary?.high_alert_sku_count) : count(predicate), unitCount: key === "high" ? n(selected.inv?.high_alert_coverage_summary?.high_alert_unit_count) : units(predicate, [key]), suffix: key === "high" ? `Avg Coverage Ratio: ${n(selected.inv?.high_alert_coverage_summary?.average_coverage_ratio).toFixed(2)}` : "", value: "", deltaPercentage: null as number | null };
    }), ...[
      { label: "Liquidate", description: "Stock older than 180 days", color: "#ED9F50", test: (r: Row) => old.some((k) => get(r, k) > 0), keys: old },
      { label: "Unfulfillable", description: "Remove or dispose stock", color: "#3A8EA4", test: (r: Row) => get(r, "unfulfillable-quantity") > 0, keys: ["unfulfillable-quantity"] },
      { label: "Estimated Storage Cost", description: "Includes Short and Long Term", color: "#C49466", test: (r: Row) => get(r, "estimated-storage-cost-next-month") > 0, keys: ["estimated-storage-cost-next-month"] },
    ].map((a) => {
      const storageCategory = selected.inv?.categories?.estimated_storage_cost;
      const storageItems: Row[] = Array.isArray(storageCategory?.items) ? storageCategory.items : [];
      const storageTotalRow = storageItems.find((r) => String(r?.product_name ?? "").trim().toLowerCase() === "total" || String(r?.sku ?? "").trim().toLowerCase() === "total" || String(r?.sku ?? "").trim() === "");
      const storageTotal = get(storageTotalRow ?? {}, "estimated-storage-cost-next-month") || storageItems.reduce((sum, r) => sum + get(r, "estimated-storage-cost-next-month"), 0) || ageRows.reduce((sum, r) => sum + get(r, "estimated-storage-cost-next-month"), 0);
      const previousStorageTotal = n(storageCategory?.previous_storage_cost);
      const deltaPercentage = previousStorageTotal > 0 ? ((storageTotal - previousStorageTotal) / Math.abs(previousStorageTotal)) * 100 : null;
      const symbol = view === "global" ? globalCountry === "uk" ? "£" : "$" : view === "uk" ? "£" : view === "ca" ? "C$" : "$";
      const predicate = (r: Row) => active(r) && a.test(r);
      const matchedRows = ageRows.filter(predicate);
      const skuCount = new Set(matchedRows.map((r) => String(r.sku ?? r.SKU ?? r["Seller SKU"] ?? "").trim()).filter(Boolean)).size;
      return { ...a, count: skuCount, unitCount: matchedRows.reduce((sum, r) => sum + a.keys.reduce((x, key) => x + get(r, key), 0), 0), value: a.label === "Estimated Storage Cost" ? `${symbol}${storageTotal.toLocaleString("en-GB", { maximumFractionDigits: 0 })}` : "", deltaPercentage };
    })];
  }, [rows, isSplit, selected.inv, view, globalCountry]);
  const trendSeries = useMemo(() => {
    const summary = selected.age?.month_summary;
    const history = Array.isArray(summary) ? summary : Array.isArray(selected.inv?.history) ? selected.inv.history : [];
    const orderedHistory = [...history].sort((a: Row, b: Row) => {
      const am = monthIndex(a.month_number ?? a.month ?? a.label);
      const bm = monthIndex(b.month_number ?? b.month ?? b.label);
      return (Number(a.year ?? 0) - Number(b.year ?? 0)) || am - bm;
    });
    return buckets.map((item) => ({ ...item, data: orderedHistory.map((point: Row) => ({ label: String(point.month ?? point.label ?? ""), value: get(point.totals ?? point, item.key) })) }));
  }, [selected.inv, selected.age]);
  const trend = trendSeries[0]?.data ?? [];
  const { width } = useWindowDimensions();
  const actionColumns = 2;
  const actionCardWidth = (width - 32 - 8 * (actionColumns - 1)) / actionColumns;
  const chartW = Math.max(240, width - 64), chartH = 250;
  const plot = { left: 44, right: 8, top: 12, bottom: 30 };
  const plotW = chartW - plot.left - plot.right, plotH = chartH - plot.top - plot.bottom;
  const pointCount = Math.max(1, trend.length);
  const zoomRef = useRef(trendZoom);
  const startRef = useRef(trendStart);
  const pointCountRef = useRef(pointCount);
  const plotWRef = useRef(plotW);
  const gestureRef = useRef({ startDistance: 0, startZoom: 1, startIndex: 0 });
  zoomRef.current = trendZoom; startRef.current = trendStart; pointCountRef.current = pointCount; plotWRef.current = plotW;
  useEffect(() => {
    const initialSpan = Math.min(6, pointCount);
    const initialZoom = initialSpan > 1 ? (pointCount - 1) / (initialSpan - 1) : 1;
    const initialStart = Math.max(0, pointCount - initialSpan);
    zoomRef.current = initialZoom;
    startRef.current = initialStart;
    setTrendZoom(initialZoom);
    setTrendStart(initialStart);
    setSelectedTrendPoint(null);
  }, [pointCount]);
  const distanceBetweenTouches = (touches: readonly { pageX: number; pageY: number }[]) => touches.length < 2 ? 0 : Math.hypot(touches[0].pageX - touches[1].pageX, touches[0].pageY - touches[1].pageY);
  const trendPanResponder = useRef(PanResponder.create({
    onMoveShouldSetPanResponderCapture: (event, gesture) => event.nativeEvent.touches.length > 1 || (zoomRef.current > 1 && Math.abs(gesture.dx) > 3 && Math.abs(gesture.dx) > Math.abs(gesture.dy)),
    onPanResponderGrant: (event) => { gestureRef.current = { startDistance: distanceBetweenTouches(event.nativeEvent.touches), startZoom: zoomRef.current, startIndex: startRef.current }; },
    onPanResponderMove: (event, gesture) => {
      const count = pointCountRef.current; const start = gestureRef.current; const maxZoom = Math.max(1, count - 1);
      if (event.nativeEvent.touches.length > 1 && start.startDistance > 0) {
        const nextZoom = Math.max(1, Math.min(maxZoom, start.startZoom * distanceBetweenTouches(event.nativeEvent.touches) / start.startDistance));
        const span = (count - 1) / nextZoom + 1; const nextStart = Math.min(Math.max(0, start.startIndex), Math.max(0, count - span));
        zoomRef.current = nextZoom; startRef.current = nextStart; setTrendZoom(nextZoom); setTrendStart(nextStart); setSelectedTrendPoint(null); return;
      }
      if (zoomRef.current > 1) {
        const span = (count - 1) / zoomRef.current + 1; const maxStart = Math.max(0, count - span);
        const nextStart = Math.min(maxStart, Math.max(0, start.startIndex - gesture.dx / Math.max(1, plotWRef.current) * span));
        startRef.current = nextStart; setTrendStart(nextStart); setSelectedTrendPoint(null);
      }
    },
  })).current;
  if (loading && !previewMode) return <ViewportLoader size={150} label="Loading Inventory Insights…" />;
  if (error && !previewMode) return <Card title="Unable to Load Inventory Insights"><Text style={styles.muted}>{error}</Text></Card>;
  if (!response && !previewMode) return <Card title="Inventory Insights"><Text style={styles.muted}>No inventory insights found for this period.</Text></Card>;
  const visibleMonthSpan = (pointCount - 1) / trendZoom + 1;
  const maxTrendStart = Math.max(0, pointCount - visibleMonthSpan);
  const clampedTrendStart = Math.min(maxTrendStart, Math.max(0, trendStart));
  const visibleTrendIndices = trend.map((_: any, i: number) => i).filter((i: number) => i >= clampedTrendStart && i <= clampedTrendStart + visibleMonthSpan - 1);
  const visibleTrendValues = trendSeries.filter((s) => selectedTrendKeys.includes(s.key)).flatMap((s) => visibleTrendIndices.map((i: number) => s.data[i]?.value ?? 0));
  const largestTrend = Math.max(1, ...visibleTrendValues);
  const magnitude = 10 ** Math.floor(Math.log10(largestTrend));
  const step = largestTrend < 10 ? 1 : largestTrend / magnitude <= 10 ? magnitude : 2 * magnitude;
  const yMax = Math.max(step, Math.ceil(largestTrend / step) * step);
  const yTicks = Array.from({ length: Math.round(yMax / step) + 1 }, (_, i) => i * step);
  const chartX = (i: number, count: number) => plot.left + (count <= 1 ? plotW / 2 : plotW * (i - clampedTrendStart) / Math.max(0.001, visibleMonthSpan - 1));
  const chartY = (value: number) => plot.top + plotH * (1 - value / yMax);
  const smoothPath = (values: number[]) => {
    const points = values.map((value, i) => [chartX(i, values.length), chartY(value)] as const);
    if (points.length < 2) return points.length ? `M ${points[0][0]} ${points[0][1]}` : "";
    let d = `M ${points[0][0]} ${points[0][1]}`;
    for (let i = 0; i < points.length - 1; i++) {
      const [x0, y0] = points[i]; const [x1, y1] = points[i + 1];
      const mid = (x0 + x1) / 2;
      d += ` C ${mid} ${y0}, ${mid} ${y1}, ${x1} ${y1}`;
    }
    return d;
  };
  let angle = -Math.PI / 2;
  const slices = donut.items.map((item, i) => {
    const sweep = total ? item.units / total * Math.PI * 2 : 0;
    const gap = Math.PI * 1.5 / 180;
    const start = angle + gap / 2;
    const end = angle + sweep - gap / 2;
    const pt = (a: number, r: number) => [100 + Math.cos(a) * r, 100 + Math.sin(a) * r];
    const [x1, y1] = pt(start, 82); const [x2, y2] = pt(end, 82); const [x3, y3] = pt(end, 50); const [x4, y4] = pt(start, 50);
    const largeArc = end - start > Math.PI ? 1 : 0;
    const d = sweep <= gap
      ? ""
      : `M ${x1} ${y1} A 82 82 0 ${largeArc} 1 ${x2} ${y2} L ${x3} ${y3} A 50 50 0 ${largeArc} 0 ${x4} ${y4} Z`;
    angle += sweep;
    return <Path key={`${item.bucket}-${i}`} d={d} fill={item.color} stroke="#FFFFFF" strokeWidth={4} onPress={() => setSelectedDonutSlice((current) => current === i ? null : i)} accessibilityLabel={`${item.bucket}: ${item.units.toLocaleString()} units`} />;
  });
  const selectedDonutItem = selectedDonutSlice == null ? null : donut.items[selectedDonutSlice] ?? null;
  const selectedDonutPercentage = selectedDonutItem
    ? typeof selectedDonutItem.percentageShare === "number"
      ? selectedDonutItem.percentageShare
      : donut.totalUnits > 0 ? selectedDonutItem.units / donut.totalUnits * 100 : 0
    : 0;
  const selectedDonutStart = selectedDonutSlice == null ? 0 : donut.items.slice(0, selectedDonutSlice).reduce((sum, item) => sum + (total ? item.units / total * Math.PI * 2 : 0), -Math.PI / 2);
  const selectedDonutSweep = selectedDonutItem && total ? selectedDonutItem.units / total * Math.PI * 2 : 0;
  const selectedDonutAngle = selectedDonutStart + selectedDonutSweep / 2;
  const selectedDonutX = 100 + Math.cos(selectedDonutAngle) * 72;
  const selectedDonutY = 100 + Math.sin(selectedDonutAngle) * 72;
  const donutTooltipLeft = Math.max(4, Math.min(6, selectedDonutX > 100 ? selectedDonutX - 194 : selectedDonutX + 8));
  const donutTooltipTop = Math.max(4, Math.min(152, selectedDonutY - 24));
  return <View style={{ gap: 12 }}>
    {view === "global" ? <View style={styles.scope}><SegmentedToggle value={globalCountry} options={[{ value: "uk", label: "UK" }, { value: "us", label: "US" }]} onChange={onGlobalCountryChange} /></View> : null}
    <Heading variant="dashboard">Inventory Insights</Heading>
    <View style={styles.grid}>{actions.map((a) => <View key={a.label} style={[styles.action, { width: actionCardWidth, borderColor: a.color, borderTopColor: a.color }]}><Text style={styles.actionTitle} numberOfLines={1}>{a.label}</Text><Text style={styles.actionDescription} numberOfLines={1}>{a.description}</Text><Text style={styles.actionValue}>{a.label === "Estimated Storage Cost" ? a.value : `${a.count.toLocaleString()} SKUs`}</Text>{a.label === "Estimated Storage Cost" && typeof a.deltaPercentage === "number" ? <Text style={[styles.actionDetail, { color: a.deltaPercentage <= 0 ? "#059669" : "#dc2626" }]}>{a.deltaPercentage <= 0 ? "▼" : "▲"} {Math.abs(a.deltaPercentage).toFixed(2)}%</Text> : a.label !== "High Alert" && a.label !== "Estimated Storage Cost" ? <Text style={styles.actionDetail}>{a.unitCount.toLocaleString()} Units</Text> : null}{"suffix" in a && a.suffix && a.label === "High Alert" ? <Text style={styles.actionDetail}>{a.suffix}</Text> : null}</View>)}</View>
    <Card title="FBA Inventory Ageing Trend Over Time" titleSize={19}>
      <View style={styles.trendLegend}>{buckets.map((item) => {
        const checked = selectedTrendKeys.includes(item.key);
        return <Pressable key={item.key} onPress={() => setSelectedTrendKeys((current) => checked ? current.length > 1 ? current.filter((key) => key !== item.key) : current : [...current, item.key])} style={styles.trendLegendItem}>
          <View style={[styles.trendCheckbox, { borderColor: item.color, backgroundColor: checked ? item.color : "#fff" }]}>{checked ? <Text style={styles.checkmark}>✓</Text> : null}</View>
          <Text style={styles.trendLegendText}>{item.label}</Text>
        </Pressable>;
      })}</View>
      {trend.length ? <View style={{ width: chartW, height: chartH, position: "relative" }} {...trendPanResponder.panHandlers}><Svg width={chartW} height={chartH}>
        <Defs><ClipPath id="inventory-age-trend-clip"><Rect x={plot.left} y={plot.top} width={plotW} height={plotH} /></ClipPath></Defs>
        {yTicks.map((tick, i) => <React.Fragment key={`tick-${i}`}><Path d={`M ${plot.left} ${chartY(tick)} H ${chartW - plot.right}`} stroke="#E5E7EB" strokeWidth={1} /><SvgText x={plot.left - 5} y={chartY(tick) + 4} fontSize={10} textAnchor="end" fill="#6B7280">{Math.round(tick).toLocaleString("en-GB")}</SvgText></React.Fragment>)}
        <Path d={`M ${plot.left} ${chartY(0)} H ${chartW - plot.right}`} stroke="#D1D5DB" strokeWidth={1} />
        <Path d={`M ${plot.left} ${plot.top} V ${chartY(0)}`} stroke="#D1D5DB" strokeWidth={1} />
        {visibleTrendIndices.map((i: number) => <SvgText key={`month-${i}`} x={chartX(i, trend.length)} y={chartH - 7} fontSize={10} textAnchor="middle" fill="#6B7280">{months[monthIndex(trend[i].label)] ?? trend[i].label.slice(0, 3)}</SvgText>)}
        <G clipPath="url(#inventory-age-trend-clip)">{trendSeries.filter((series) => selectedTrendKeys.includes(series.key) && series.data.length).map((series) => {
          const values = series.data.map((point: any) => point.value);
          const path = smoothPath(values);
          const area = `${path} L ${chartX(values.length - 1, values.length)} ${chartY(0)} L ${chartX(0, values.length)} ${chartY(0)} Z`;
          return <React.Fragment key={series.key}><Path d={area} fill={series.color} opacity={0.08} /><Path d={path} fill="none" stroke={series.color} strokeWidth={2} />{values.map((value, i) => <Circle key={i} cx={chartX(i, values.length)} cy={chartY(value)} r={3.5} fill={series.color} />)}</React.Fragment>;
        })}</G>
        {visibleTrendIndices.map((i: number) => <Rect key={`point-hit-${i}`} x={Math.max(plot.left, chartX(i, trend.length) - plotW / Math.max(1, visibleTrendIndices.length - 1) / 2)} y={plot.top} width={Math.max(18, plotW / Math.max(1, visibleTrendIndices.length - 1))} height={plotH} fill="rgba(0,0,0,0.01)" onPress={() => setSelectedTrendPoint(i)} />)}
      </Svg>{selectedTrendPoint != null && <View pointerEvents="none" style={[styles.trendTooltip, { left: Math.max(3, Math.min(chartW - 158, chartX(selectedTrendPoint, trend.length) > chartW - 165 ? chartX(selectedTrendPoint, trend.length) - 154 : chartX(selectedTrendPoint, trend.length) + 6)), top: Math.max(3, chartY(Math.max(...trendSeries.map((s) => s.data[selectedTrendPoint]?.value ?? 0))) - 62) }]}><Text style={styles.trendTooltipTitle}>{months[monthIndex(trend[selectedTrendPoint]?.label)] ?? trend[selectedTrendPoint]?.label}</Text>{trendSeries.filter((series) => selectedTrendKeys.includes(series.key)).map((series) => <View key={series.key} style={styles.trendTooltipRow}><View style={[styles.trendTooltipDot, { backgroundColor: series.color }]} /><Text style={styles.trendTooltipText}>{series.label}: <Text style={styles.trendTooltipValue}>{(series.data[selectedTrendPoint]?.value ?? 0).toLocaleString("en-GB")} units</Text></Text></View>)}</View>}</View> : <Text style={styles.muted}>Ageing history is unavailable.</Text>}
    </Card>
    <Card title="FBA Ageing Donut Chart" titleSize={24}>
      <View style={styles.donutStack}>
        <View style={styles.pieChartWrap}><View style={styles.pieCanvas}><Svg width={200} height={200} viewBox="0 0 200 200">{slices}<SvgText x="100" y="94" textAnchor="middle" fontSize="12" fill="#64748b">Total Units</SvgText><SvgText x="100" y="122" textAnchor="middle" fontSize="20" fontWeight="700" fill="#263238">{donut.totalUnits.toLocaleString()}</SvgText></Svg>{selectedDonutItem ? <View pointerEvents="none" style={[styles.donutTooltip, { left: donutTooltipLeft, top: donutTooltipTop }]}><View style={[styles.donutTooltipDot, { backgroundColor: selectedDonutItem.color }]} /><Text style={styles.donutTooltipLabel} numberOfLines={1}>{selectedDonutItem.bucket}</Text><Text style={styles.donutTooltipValue}>{selectedDonutItem.units.toLocaleString("en-GB")} ({selectedDonutPercentage.toFixed(2)}%)</Text></View> : null}</View></View>
        <View style={styles.donutTable}>
          <View style={styles.donutTableHeader}><Text style={[styles.donutMetric, styles.donutHeaderText]}>Metric</Text><Text style={[styles.donutUnits, styles.donutHeaderText, styles.donutCentered]}>Units</Text><Text style={[styles.donutPercent, styles.donutHeaderText, styles.donutCentered]}>% of Total</Text></View>
          {donut.items.map((item) => {
            const percentage = typeof item.percentageShare === "number" ? item.percentageShare : donut.totalUnits > 0 ? item.units / donut.totalUnits * 100 : 0;
            return <View key={item.bucket} style={styles.donutTableRow}><View style={[styles.donutMetric, styles.donutMetricValue]}><View style={[styles.donutColorDot, { backgroundColor: item.color }]} /><Text style={styles.donutCellText} numberOfLines={1}>{item.bucket}</Text></View><Text style={[styles.donutUnits, styles.donutCellText, styles.donutCentered]}>{item.units.toLocaleString("en-GB")}</Text><Text style={[styles.donutPercent, styles.donutCellText, styles.donutCentered]}>{percentage.toFixed(2)}%</Text></View>;
          })}
          <View style={[styles.donutTableRow, styles.donutTotalRow]}><Text style={[styles.donutMetric, styles.donutTotalText]}>Total</Text><Text style={[styles.donutUnits, styles.donutTotalText, styles.donutCentered]}>{donut.totalUnits.toLocaleString("en-GB")}</Text><Text style={[styles.donutPercent, styles.donutTotalText, styles.donutCentered]}>{donut.totalUnits > 0 ? "100%" : "0.00%"}</Text></View>
        </View>
      </View>
    </Card>
    <View style={styles.sectionCard}>
      <View style={styles.sectionHeading}>
        <View style={{ flex: 1, minWidth: 0 }}><Heading variant="section">Ageing Risk Heatmap</Heading></View>
      </View>
      <View style={styles.exportMessage}>
        <View style={styles.exportMessageIcon}><Ionicons name="desktop-outline" size={20} color={COLORS.green} /></View>
        <View style={{ flex: 1 }}>
          <Text style={styles.exportMessageTitle}>View the table on desktop</Text>
          <Text style={styles.exportMessageText}>To see the full table, open this section on desktop.</Text>
        </View>
      </View>
    </View>
  </View>;
}

const styles=StyleSheet.create({card:{backgroundColor:COLORS.bgCard,borderRadius:14,borderWidth:1,borderColor:COLORS.lightGray,padding:14,marginBottom:0},title:{fontSize:17,fontWeight:"700",color:COLORS.darkText,marginBottom:12},muted:{fontSize:12,color:COLORS.charcoal},small:{fontSize:10,color:COLORS.charcoal},loading:{minHeight:220,alignItems:"center",justifyContent:"center",gap:10},scope:{alignItems:"flex-start"},grid:{flexDirection:"row",flexWrap:"wrap",gap:8},action:{minHeight:100,padding:10,borderRadius:8,borderWidth:1,borderTopWidth:4,alignItems:"center",justifyContent:"flex-start",backgroundColor:"#ffffff"},actionTitle:{fontWeight:"500",fontSize:10,color:COLORS.charcoal,textAlign:"center",width:"100%"},actionDescription:{fontSize:10,lineHeight:16,height:16,color:COLORS.charcoal,textAlign:"center",width:"100%",marginTop:4},actionValue:{fontSize:14,fontWeight:"600",lineHeight:18,color:COLORS.charcoal,marginTop:8,textAlign:"center"},actionDetail:{fontSize:10,fontWeight:"600",lineHeight:14,color:COLORS.charcoal,textAlign:"center",marginTop:5},trendLegend:{flexDirection:"row",flexWrap:"wrap",justifyContent:"center",alignItems:"center",columnGap:12,rowGap:4,marginTop:-2,marginBottom:8},trendLegendItem:{flexDirection:"row",alignItems:"center",gap:5},trendLegendText:{fontSize:10,fontWeight:"600",color:COLORS.charcoal},trendCheckbox:{width:14,height:14,borderWidth:1,borderRadius:4,alignItems:"center",justifyContent:"center"},checkmark:{fontSize:10,lineHeight:12,color:"#fff",fontWeight:"700"},trendTooltip:{position:"absolute",width:154,padding:8,borderRadius:6,backgroundColor:"#fff",borderWidth:1,borderColor:"#D1D5DB",shadowColor:"#000",shadowOpacity:0.16,shadowRadius:6,elevation:4},trendTooltipTitle:{fontSize:11,fontWeight:"700",color:COLORS.darkText,marginBottom:4},trendTooltipRow:{flexDirection:"row",alignItems:"center",gap:5,marginTop:2},trendTooltipDot:{width:7,height:7,borderRadius:4},trendTooltipText:{flex:1,fontSize:9,color:COLORS.charcoal},trendTooltipValue:{fontWeight:"700",color:COLORS.darkText},donutStack:{flexDirection:"column",gap:12},pieChartWrap:{width:"100%",alignItems:"center",justifyContent:"center"},pieCanvas:{width:200,height:200,position:"relative"},donutTooltip:{position:"absolute",width:188,minHeight:38,flexDirection:"row",alignItems:"center",gap:5,paddingHorizontal:7,paddingVertical:6,borderRadius:6,backgroundColor:"#fff",borderWidth:1,borderColor:"#D1D5DB",shadowColor:"#000",shadowOpacity:0.14,shadowRadius:5,elevation:4},donutTooltipDot:{width:9,height:9,borderRadius:5},donutTooltipLabel:{flex:1,fontSize:10,fontWeight:"500",color:COLORS.charcoal},donutTooltipValue:{fontSize:10,fontWeight:"700",color:COLORS.darkText},donutTable:{width:"100%"},donutTableHeader:{flexDirection:"row",alignItems:"center",paddingHorizontal:8,paddingVertical:6},donutTableRow:{flexDirection:"row",alignItems:"center",minHeight:34,borderTopWidth:1,borderTopColor:"#E2E8F0",paddingHorizontal:8,paddingVertical:6},donutMetric:{width:"48%",flexDirection:"row",alignItems:"center",gap:7},donutUnits:{width:"24%"},donutPercent:{width:"28%"},donutHeaderText:{fontSize:11,fontWeight:"700",color:COLORS.charcoal},donutMetricValue:{minHeight:20},donutCellText:{fontSize:11,color:COLORS.charcoal},donutCentered:{textAlign:"center"},donutColorDot:{width:10,height:10,borderRadius:5},donutTotalRow:{borderTopColor:"#CBD5E1"},donutTotalText:{fontSize:11,fontWeight:"700",color:COLORS.charcoal},bucketToggle:{marginBottom:8},sectionCard:{marginBottom:12,padding:14,borderRadius:16,backgroundColor:COLORS.white,borderWidth:1,borderColor:COLORS.lightGray,shadowColor:"#25332E",shadowOpacity:0.05,shadowRadius:6,shadowOffset:{width:0,height:2},elevation:2},sectionHeading:{flexDirection:"row",alignItems:"center",justifyContent:"space-between",gap:9,marginBottom:13},exportMessage:{flexDirection:"row",alignItems:"flex-start",gap:11,padding:13,borderWidth:1,borderColor:"#DCEBE5",borderRadius:11,backgroundColor:"#F7FBF9"},exportMessageIcon:{width:34,height:34,alignItems:"center",justifyContent:"center",borderRadius:17,backgroundColor:"#E6F2ED"},exportMessageTitle:{color:COLORS.darkText,fontSize:12,fontWeight:"700"},exportMessageText:{marginTop:3,color:COLORS.mutedText,fontSize:10,lineHeight:15}});
