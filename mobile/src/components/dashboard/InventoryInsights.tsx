import React, { useEffect, useMemo, useState } from "react";
import { ActivityIndicator, StyleSheet, View, useWindowDimensions } from "react-native";
import Svg, { Circle, Path, Polyline, Text as SvgText } from "react-native-svg";
import { Text } from "../typography";
import SegmentedToggle from "../ui/SegmentedToggle";
import { COLORS } from "../../constants/colors";
import { API_BASE_URL } from "../../constants/config";
import type { MtdView } from "../../services/dashboard/dashboardApi";

type Props = { token: string | null; view: MtdView; globalCountry: "uk" | "us"; onGlobalCountryChange: (v: "uk" | "us") => void; month: string; year: number };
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

function Card({ title, children }: { title: string; children: React.ReactNode }) {
  return <View style={styles.card}><Text style={styles.title}>{title}</Text>{children}</View>;
}

export default function InventoryInsights({ token, view, globalCountry, onGlobalCountryChange, month, year }: Props) {
  const [response, setResponse] = useState<any>(null);
  const [ageSummary, setAgeSummary] = useState<any>(null);
  const [selectedTrendKeys, setSelectedTrendKeys] = useState<string[]>(buckets.map((b) => b.key));
  const [error, setError] = useState<string | null>(null);
  const [loading, setLoading] = useState(true);
  const scope = view === "global" ? "global" : view;
  useEffect(() => {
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
  }, [token, scope, month, year]);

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
  const isSplit = rows.some((r) => get(r, "inv-age-0-to-90-days") + get(r, "inv-age-91-to-180-days") > 0);
  const donut = useMemo(() => {
    const summary = selected.inv?.inventory_age_summary?.columns;
    if (summary && Object.keys(summary).length) {
      const getSummary = (key: string) => n(summary[key]?.total ?? summary[key]);
      const source = isSplit ? [
        ["0–90 Days", getSummary("inv-age-0-to-90-days"), "#7B9A6D"], ["91–180 Days", getSummary("inv-age-91-to-180-days"), "#FDD36F"],
      ] : [["0–180 Days", getSummary("inv-age-0-to-180-days"), "#7B9A6D"]];
      return [...source, ["181–270 Days", getSummary("inv-age-181-to-270-days"), "#ED9F50"], ["271–365 Days", getSummary("inv-age-271-to-365-days"), "#C49466"], ["365+ Days", getSummary("inv-age-365-plus-days"), "#B75A5A"], ["Unsellable", getSummary("unfulfillable-quantity"), "#3A8EA4"]] as Array<[string, number, string]>;
    }
    const sum = (key: string) => rows.reduce((a, r) => a + get(r, key), 0);
    return (isSplit ? [["0–90 Days", sum("inv-age-0-to-90-days"), "#7B9A6D"], ["91–180 Days", sum("inv-age-91-to-180-days"), "#FDD36F"]] : [["0–180 Days", sum("inv-age-0-to-180-days"), "#7B9A6D"]]).concat([["181–270 Days", sum("inv-age-181-to-270-days"), "#ED9F50"], ["271–365 Days", sum("inv-age-271-to-365-days"), "#C49466"], ["365+ Days", sum("inv-age-365-plus-days"), "#B75A5A"], ["Unsellable", sum("unfulfillable-quantity"), "#3A8EA4"]] as any);
  }, [selected.inv, rows, isSplit]);
  const total = donut.reduce((sum, item) => sum + item[1], 0);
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
    return buckets.map((item) => ({ ...item, data: history.slice(-6).map((point: Row) => ({ label: String(point.month ?? point.label ?? ""), value: get(point.totals ?? point, item.key) })) }));
  }, [selected.inv, selected.age]);
  const trend = trendSeries[0]?.data ?? [];
  const { width } = useWindowDimensions();
  const actionColumns = 2;
  const actionCardWidth = (width - 32 - 8 * (actionColumns - 1)) / actionColumns;
  if (loading) return <View style={styles.loading}><ActivityIndicator color={COLORS.green} /><Text style={styles.muted}>Loading Inventory Insights…</Text></View>;
  if (error) return <Card title="Unable to Load Inventory Insights"><Text style={styles.muted}>{error}</Text></Card>;
  if (!response) return <Card title="Inventory Insights"><Text style={styles.muted}>No inventory insights found for this period.</Text></Card>;
  const chartW = Math.max(260, width - 64), chartH = 180;
  const maxTrend = Math.max(1, ...trendSeries.flatMap((series) => series.data.map((p: any) => p.value)));
  const linePoints = (series: typeof trendSeries[number]) => series.data.map((p: any, i: number) => `${12 + (chartW - 24) * i / Math.max(1, series.data.length - 1)},${chartH - 28 - p.value / maxTrend * (chartH - 55)}`).join(" ");
  let angle = -Math.PI / 2;
  const slices = donut.map(([label, value, color], i) => {
    const next = angle + (total ? value / total : 0) * Math.PI * 2;
    const pt = (a: number, r: number) => [90 + Math.cos(a) * r, 90 + Math.sin(a) * r];
    const [x1, y1] = pt(angle, 78); const [x2, y2] = pt(next, 78); const [x3, y3] = pt(next, 48); const [x4, y4] = pt(angle, 48);
    const d = `M ${x1} ${y1} A 78 78 0 ${next-angle > Math.PI ? 1 : 0} 1 ${x2} ${y2} L ${x3} ${y3} A 48 48 0 ${next-angle > Math.PI ? 1 : 0} 0 ${x4} ${y4} Z`;
    angle = next;
    return <Path key={`${label}-${i}`} d={d} fill={color} />;
  });
  return <View style={{ gap: 12 }}>
    {view === "global" ? <View style={styles.scope}><SegmentedToggle value={globalCountry} options={[{ value: "uk", label: "UK" }, { value: "us", label: "US" }]} onChange={onGlobalCountryChange} /></View> : null}
    <Text style={styles.sectionTitle}>Inventory Insights</Text>
    <View style={styles.grid}>{actions.map((a) => <View key={a.label} style={[styles.action, { width: actionCardWidth, borderColor: a.color, borderTopColor: a.color }]}><Text style={styles.actionTitle} numberOfLines={1}>{a.label}</Text><Text style={styles.actionDescription} numberOfLines={1}>{a.description}</Text><Text style={styles.actionValue}>{a.label === "Estimated Storage Cost" ? a.value : `${a.count.toLocaleString()} SKUs`}</Text>{a.label === "Estimated Storage Cost" && typeof a.deltaPercentage === "number" ? <Text style={[styles.actionDetail, { color: a.deltaPercentage <= 0 ? "#059669" : "#dc2626" }]}>{a.deltaPercentage <= 0 ? "▼" : "▲"} {Math.abs(a.deltaPercentage).toFixed(2)}%</Text> : a.label !== "High Alert" && a.label !== "Estimated Storage Cost" ? <Text style={styles.actionDetail}>{a.unitCount.toLocaleString()} Units</Text> : null}{a.suffix && a.label === "High Alert" ? <Text style={styles.actionDetail}>{a.suffix}</Text> : null}</View>)}</View>
    <Card title="FBA Inventory Ageing Trend Over Time">
      <View style={styles.legend}>{buckets.map((item) => <Text key={item.key} onPress={() => setSelectedTrendKeys((current) => current.includes(item.key) ? current.length > 1 ? current.filter((key) => key !== item.key) : current : [...current, item.key])} style={[styles.small, { color: selectedTrendKeys.includes(item.key) ? item.color : "#94a3b8" }]}>{selectedTrendKeys.includes(item.key) ? "☑" : "□"} {item.label}</Text>)}</View>
      {trend.length ? <Svg width={chartW} height={chartH}>{trendSeries.filter((s) => selectedTrendKeys.includes(s.key)).map((series) => <React.Fragment key={series.key}><Polyline points={linePoints(series)} fill="none" stroke={series.color} strokeWidth={2.5} />{series.data.map((p:any,i:number)=><Circle key={i} cx={12+(chartW-24)*i/Math.max(1,series.data.length-1)} cy={chartH-28-p.value/maxTrend*(chartH-55)} r={3} fill={series.color}/>)}</React.Fragment>)}{trend.map((p:any,i:number)=><SvgText key={i} x={12+(chartW-24)*i/Math.max(1,trend.length-1)} y={chartH-8} fontSize={10} textAnchor="middle" fill="#64748b">{months[Number(p.label.slice(5,7))-1] ?? p.label.slice(0,3)}</SvgText>)}</Svg> : <Text style={styles.muted}>Ageing history is unavailable.</Text>}
    </Card>
    <Card title="FBA Ageing Donut Chart"><View style={styles.donutWrap}><Svg width={180} height={180}>{slices}<SvgText x="90" y="85" textAnchor="middle" fontSize="11" fill="#64748b">Total Units</SvgText><SvgText x="90" y="106" textAnchor="middle" fontSize="17" fontWeight="700" fill="#263238">{total.toLocaleString()}</SvgText></Svg><View style={{flex:1,gap:8}}>{donut.map(([label,value,color])=><View key={label} style={styles.legendRow}><Text style={{color,fontSize:14}}>●</Text><Text style={[styles.muted,{flex:1}]}>{label}</Text><Text style={styles.small}>{value.toLocaleString()} ({total ? (value/total*100).toFixed(2):"0.00"}%)</Text></View>)}</View></View></Card>
  </View>;
}

const styles=StyleSheet.create({card:{backgroundColor:COLORS.bgCard,borderRadius:14,borderWidth:1,borderColor:COLORS.lightGray,padding:14,marginBottom:0},title:{fontSize:17,fontWeight:"700",color:COLORS.darkText,marginBottom:12},sectionTitle:{fontSize:19,fontWeight:"700",color:COLORS.darkText,marginTop:3},muted:{fontSize:12,color:COLORS.charcoal},small:{fontSize:10,color:COLORS.charcoal},loading:{minHeight:220,alignItems:"center",justifyContent:"center",gap:10},scope:{alignItems:"flex-start"},grid:{flexDirection:"row",flexWrap:"wrap",gap:8},action:{minHeight:100,padding:10,borderRadius:8,borderWidth:1,borderTopWidth:4,alignItems:"center",justifyContent:"flex-start",backgroundColor:"#ffffff"},actionTitle:{fontWeight:"500",fontSize:10,color:COLORS.charcoal,textAlign:"center",width:"100%"},actionDescription:{fontSize:10,lineHeight:16,height:16,color:COLORS.charcoal,textAlign:"center",width:"100%",marginTop:4},actionValue:{fontSize:14,fontWeight:"600",lineHeight:18,color:COLORS.charcoal,marginTop:8,textAlign:"center"},actionDetail:{fontSize:10,fontWeight:"600",lineHeight:14,color:COLORS.charcoal,textAlign:"center",marginTop:5},bucketToggle:{marginBottom:8},donutWrap:{flexDirection:"row",alignItems:"center",gap:8},legendRow:{flexDirection:"row",alignItems:"center",gap:6}});
