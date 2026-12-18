import React, { useEffect, useMemo, useRef, useState } from "react";
import { ActivityIndicator, PanResponder, ScrollView, StyleSheet, TouchableOpacity, View, useWindowDimensions } from "react-native";
import Svg, { Circle, Line, Polyline, Rect, Text as SvgText } from "react-native-svg";
import { Ionicons } from "@expo/vector-icons";
import { Text } from "../typography";
import DailySalesChart from "../dashboard/DailySalesChart";
import { COLORS } from "../../constants/colors";
import { API_BASE_URL } from "../../constants/config";
import type { BiSeries, CurrencyCode } from "../../services/dashboard/dashboardMapping";
import type { FinancePeriod } from "./PeriodSelector";

type Row = Record<string, unknown>;
type TrendSeries = { label: string; net_sales: number[] | Record<string, number>; units: number[] | Record<string, number>; asp?: number[] | Record<string, number> };
type Trend = { x: Array<string | number>; xType: string; series: TrendSeries[] };
type Point = { label: string; row: Row };
type ChartLine = { label: string; values: number[]; color: string };

const MONTHS = ["January", "February", "March", "April", "May", "June", "July", "August", "September", "October", "November", "December"];
const SHORT_MONTHS = MONTHS.map((month) => month.slice(0, 3));
const PNL_METRICS = [
  { key: "sales", label: "Net Sales", short: "Sales", color: "#75BBDA" },
  { key: "cogs", label: "COGS", short: "COGS", color: "#FDD36F" },
  { key: "fees", label: "Amazon Fees", short: "Fees", color: "#B75A5A" },
  { key: "tax", label: "Taxes & Credits", short: "Tax", color: "#ED9F50" },
  { key: "cm1", label: "CM1 Profit", short: "CM1", color: "#7B9A6D" },
  { key: "ads", label: "Advertising Cost", short: "Ads", color: "#C49466" },
  { key: "other", label: "Other", short: "Other", color: "#3A8EA4" },
  { key: "cm2", label: "CM2 Profit", short: "CM2", color: "#B8C78C" },
] as const;

const number = (value: unknown) => { const parsed = Number(value); return Number.isFinite(parsed) ? parsed : 0; };
const first = (row: Row, ...keys: string[]) => { for (const key of keys) if (row[key] != null) return number(row[key]); return 0; };
const totalRow = (rows: unknown): Row | null => {
  if (!Array.isArray(rows)) return null;
  return rows.find((row) => String(row?.sku || row?.product_name || "").toLowerCase() === "total") ?? rows[rows.length - 1] ?? null;
};
const metricValue = (row: Row, key: typeof PNL_METRICS[number]["key"]) => {
  switch (key) {
    case "sales": return first(row, "net_sales", "total_sales");
    case "cogs": return Math.abs(first(row, "cost_of_unit_sold", "total_cous"));
    case "fees": return Math.abs(first(row, "amazon_fee", "total_amazon_fee"));
    case "tax": return first(row, "tex_and_credits", "taxncredit");
    case "cm1": return first(row, "profit", "total_profit");
    case "ads": return Math.abs(first(row, "advertising_total_final", "total_advertising_cost", "advertising_total", "cost_of_advertisement"));
    case "other": return Math.abs(first(row, "otherwplatform", "platform_fee"));
    case "cm2": return first(row, "total_cm2_profit", "cm2_profit_total", "cm2_profit");
  }
};
const pointLabel = (year: number, month: number) => `${SHORT_MONTHS[month - 1]}'${String(year).slice(-2)}`;
const rollingPoints = (breakdown: unknown): Point[] => Object.entries((breakdown || {}) as Record<string, Row>)
  .sort(([left], [right]) => left.localeCompare(right))
  .map(([key, row]) => { const [year, month] = key.split("-").map(Number); return { label: pointLabel(year, month), row }; });
const seriesValues = (bucket: number[] | Record<string, number> | undefined, x: Array<string | number>) =>
  Array.isArray(bucket) ? x.map((key, index) => number(bucket[typeof key === "number" ? key - (Number(x[0]) === 0 ? 0 : 1) : index])) : x.map((key) => number(bucket?.[String(key)]));
const monthOrder = (key: string) => SHORT_MONTHS.findIndex((month) => month.toLowerCase() === key.slice(0, 3).toLowerCase());
const monthYearLabel = (label: string, year: number) => {
  const month = monthOrder(label);
  if (month < 0) return label;
  const yearSuffix = label.match(/'(\d{2})/)?.[1] ?? String(year).slice(-2);
  return `${month === 8 ? "Sept" : SHORT_MONTHS[month]}'${yearSuffix}`;
};
function trendXAxis(trend: Trend, period: FinancePeriod): string[] {
  if (period.range === "quarterly") return ["1", "2", "3"];
  const historicLabels = (labels: string[]) => period.range === "yearly" && period.year === new Date().getFullYear()
    ? labels.filter((label) => { const month = monthOrder(label); return month < 0 || month < new Date().getMonth(); })
    : labels;
  if (trend.x.length) return historicLabels(trend.x.map(String));
  const keys = Array.from(new Set(trend.series.flatMap((series) => Object.keys(Array.isArray(series.net_sales) ? {} : series.net_sales || {}))));
  return historicLabels(keys.sort((a, b) => {
    const left = monthOrder(a); const right = monthOrder(b);
    return left >= 0 && right >= 0 ? left - right : Number.isFinite(Number(a)) && Number.isFinite(Number(b)) ? Number(a) - Number(b) : a.localeCompare(b);
  }));
}
function trendBucketValues(bucket: number[] | Record<string, number> | undefined, labels: string[], range: FinancePeriod["range"], seriesLabel: string) {
  if (range !== "quarterly") return seriesValues(bucket, labels);
  const quarter = Number(seriesLabel.match(/^Q([1-4])/)?.[1]);
  if (!quarter || Array.isArray(bucket)) return seriesValues(bucket, labels);
  return labels.map((label) => {
    const key = SHORT_MONTHS[(quarter - 1) * 3 + Number(label) - 1];
    const quarterYear = 2000 + Number(seriesLabel.match(/'(\d{2})$/)?.[1]);
    if (quarterYear === new Date().getFullYear() && monthOrder(key) >= new Date().getMonth()) return 0;
    const match = Object.keys(bucket || {}).find((entry) => entry.slice(0, 3).toLowerCase() === key.toLowerCase());
    return match ? number(bucket?.[match]) : 0;
  });
}

function ChartPanel({ title, children }: { title: string; children: React.ReactNode }) {
  return <View style={styles.panel}><Text style={styles.panelTitle}>{title}</Text>{children}</View>;
}

function Plot({ labels, lines, bars = false, barColors, currency = "£", interactive = false, valueKind = "money" }: { labels: string[]; lines: ChartLine[]; bars?: boolean; barColors?: string[]; currency?: string; interactive?: boolean; valueKind?: "money" | "units" | "asp" }) {
  const { width: screenWidth } = useWindowDimensions();
  const [selected, setSelected] = useState<{ label: string; value: number; series: string } | null>(null);
  const [zoom, setZoom] = useState(1);
  const [start, setStart] = useState(0);
  const width = interactive ? Math.max(250, screenWidth - 68) : Math.max(screenWidth - 68, labels.length * (bars ? 38 : 34) + 48);
  const height = 220;
  const left = 42; const right = width - 12; const top = 16; const bottom = height - 31;
  const count = Math.max(1, labels.length);
  const initialSpan = Math.min(7, count);
  const initialZoom = initialSpan > 1 ? (count - 1) / (initialSpan - 1) : 1;
  const visibleSpan = (count - 1) / zoom + 1;
  const visibleCount = Math.min(count, Math.max(2, Math.ceil(visibleSpan)));
  const firstIndex = interactive ? Math.min(count - visibleCount, Math.max(0, Math.floor(start))) : 0;
  const plotLabels = interactive ? labels.slice(firstIndex, firstIndex + visibleCount) : labels;
  const plotLines = interactive ? lines.map((line) => ({ ...line, values: line.values.slice(firstIndex, firstIndex + visibleCount) })) : lines;
  const zoomRef = useRef(zoom); const startRef = useRef(start); const countRef = useRef(count); const widthRef = useRef(right - left);
  const gestureRef = useRef({ distance: 0, zoom: 1, start: 0 });
  zoomRef.current = zoom; startRef.current = start; countRef.current = count; widthRef.current = right - left;
  useEffect(() => {
    if (!interactive) return;
    const nextStart = Math.max(0, count - initialSpan);
    zoomRef.current = initialZoom; startRef.current = nextStart;
    setZoom(initialZoom); setStart(nextStart); setSelected(null);
  }, [interactive, count, initialZoom, initialSpan]);
  const touchDistance = (touches: readonly { pageX: number; pageY: number }[]) => touches.length < 2 ? 0 : Math.hypot(touches[0].pageX - touches[1].pageX, touches[0].pageY - touches[1].pageY);
  const panResponder = useRef(PanResponder.create({
    onMoveShouldSetPanResponderCapture: (event, gesture) => event.nativeEvent.touches.length > 1 || (zoomRef.current > 1 && Math.abs(gesture.dx) > 3 && Math.abs(gesture.dx) > Math.abs(gesture.dy)),
    onPanResponderGrant: (event) => { gestureRef.current = { distance: touchDistance(event.nativeEvent.touches), zoom: zoomRef.current, start: startRef.current }; },
    onPanResponderMove: (event, gesture) => {
      const countNow = countRef.current; const initial = gestureRef.current;
      if (event.nativeEvent.touches.length > 1 && initial.distance > 0) {
        const nextZoom = Math.max(1, Math.min(Math.max(1, countNow - 1), initial.zoom * touchDistance(event.nativeEvent.touches) / initial.distance));
        const span = (countNow - 1) / nextZoom + 1;
        const nextStart = Math.min(Math.max(0, initial.start), Math.max(0, countNow - span));
        zoomRef.current = nextZoom; startRef.current = nextStart;
        setZoom(nextZoom); setStart(nextStart); setSelected(null);
      } else if (zoomRef.current > 1) {
        const span = (countNow - 1) / zoomRef.current + 1;
        const nextStart = Math.min(Math.max(0, countNow - span), Math.max(0, initial.start - gesture.dx / Math.max(1, widthRef.current) * span));
        startRef.current = nextStart; setStart(nextStart); setSelected(null);
      }
    },
  })).current;
  const changeZoom = (factor: number) => {
    const nextZoom = Math.max(1, Math.min(Math.max(1, count - 1), zoom * factor));
    const nextSpan = (count - 1) / nextZoom + 1;
    const center = start + visibleSpan / 2;
    const nextStart = Math.min(Math.max(0, count - nextSpan), Math.max(0, center - nextSpan / 2));
    zoomRef.current = nextZoom; startRef.current = nextStart;
    setZoom(nextZoom); setStart(nextStart); setSelected(null);
  };
  const resetZoom = () => { const nextStart = Math.max(0, count - initialSpan); zoomRef.current = initialZoom; startRef.current = nextStart; setZoom(initialZoom); setStart(nextStart); setSelected(null); };
  const values = lines.flatMap((line) => line.values).filter(Number.isFinite);
  const min = Math.min(0, ...values);
  const max = Math.max(1, ...values);
  const span = max - min || 1;
  const y = (value: number) => bottom - (value - min) / span * (bottom - top);
  const x = (index: number) => left + (plotLabels.length < 2 ? (right - left) / 2 : index * (right - left) / (plotLabels.length - 1));
  const format = (value: number) => valueKind === "units" ? Math.round(value).toLocaleString("en-GB") : `${currency}${valueKind === "asp" ? value.toFixed(2) : Math.round(value).toLocaleString("en-GB")}`;
  const chart = <Svg width={width} height={height}>
        {[0, 0.5, 1].map((fraction) => {
          const value = min + span * (1 - fraction);
          const yy = top + fraction * (bottom - top);
          return <React.Fragment key={fraction}><Line x1={left} y1={yy} x2={right} y2={yy} stroke="#E5E7EB" strokeWidth={1} /><SvgText x={left - 5} y={yy + 3} textAnchor="end" fontSize={9} fill="#6B7280">{Math.abs(value) >= 1000 ? `${Math.round(value / 1000)}k` : Math.round(value)}</SvgText></React.Fragment>;
        })}
        {plotLines.map((line, lineIndex) => bars ? line.values.map((value, index) => {
          const groupWidth = Math.min(34, (right - left) / Math.max(plotLabels.length, 1) * 0.75);
          const barWidth = groupWidth / plotLines.length;
          const barX = x(index) - groupWidth / 2 + lineIndex * barWidth;
          return <Rect key={`${line.label}-${index}`} x={barX} y={Math.min(y(value), y(0))} width={Math.max(2, barWidth - 1)} height={Math.max(1, Math.abs(y(value) - y(0)))} fill={barColors?.[index] ?? line.color} onPress={() => setSelected({ label: plotLabels[index], value, series: line.label })} />;
        }) : <React.Fragment key={line.label}>
          <Polyline points={line.values.map((value, index) => `${x(index)},${y(value)}`).join(" ")} fill="none" stroke={line.color} strokeWidth={2.5} />
          {line.values.map((value, index) => <Circle key={`${line.label}-${index}`} cx={x(index)} cy={y(value)} r={5} fill={line.color} stroke="#FFFFFF" strokeWidth={1.5} onPress={() => setSelected({ label: plotLabels[index], value, series: line.label })} />)}
        </React.Fragment>)}
        {plotLabels.map((label, index) => (index === 0 || index === plotLabels.length - 1 || plotLabels.length <= 6 || index % 2 === 0) && <SvgText key={`${label}-${index}`} x={x(index)} y={height - 10} textAnchor="middle" fontSize={9} fill="#6B7280">{label.length > 8 ? label.slice(0, 7) : label}</SvgText>)}
      </Svg>;
  return <>
    {interactive && <View style={styles.zoomControls}><TouchableOpacity accessibilityRole="button" accessibilityLabel="Zoom out" onPress={() => changeZoom(0.7)} style={styles.zoomButton}><Ionicons name="remove" size={18} color={COLORS.charcoal} /></TouchableOpacity><TouchableOpacity accessibilityRole="button" accessibilityLabel="Reset zoom" onPress={resetZoom} style={styles.zoomButton}><Ionicons name="refresh" size={15} color={COLORS.charcoal} /></TouchableOpacity><TouchableOpacity accessibilityRole="button" accessibilityLabel="Zoom in" onPress={() => changeZoom(1.4)} style={styles.zoomButton}><Ionicons name="add" size={18} color={COLORS.charcoal} /></TouchableOpacity></View>}
    {selected && <Text style={styles.selectedValue}>{selected.label} · {selected.series}: {format(selected.value)}</Text>}
    {interactive ? <View style={{ width, height }} {...panResponder.panHandlers}>{chart}</View> : <ScrollView horizontal showsHorizontalScrollIndicator={false}>{chart}</ScrollView>}
  </>;
}

export default function FinanceGraphs({ period, country, token, response }: { period: FinancePeriod; country: string; token: string | null; response: Record<string, any> }) {
  const [trend, setTrend] = useState<Trend | null>(null);
  const [points, setPoints] = useState<Point[]>([]);
  const [trendLoading, setTrendLoading] = useState(false);
  const [pnlLoading, setPnlLoading] = useState(false);
  const [selectedPnl, setSelectedPnl] = useState<string[]>(["sales", "fees", "cm1", "ads", "cm2"]);
  const currency = country === "us" ? "$" : country === "ca" ? "C$" : "£";

  useEffect(() => {
    if (!token) return;
    const controller = new AbortController();
    const headers = { Accept: "application/json", Authorization: `Bearer ${token}` };
    const now = new Date();
    if (period.range === "last12months") {
      const current = rollingPoints(response.current_period?.monthly_breakdown);
      const previous = rollingPoints(response.previous_period?.monthly_breakdown);
      setPoints(current);
      setTrend({ x: current.map((point) => point.label), xType: "month", series: [
        { label: "Last 12 Months", net_sales: current.map((point) => metricValue(point.row, "sales")), units: current.map((point) => first(point.row, "total_quantity", "quantity_total")), asp: current.map((point) => { const units = first(point.row, "total_quantity", "quantity_total"); return units ? metricValue(point.row, "sales") / units : 0; }) },
        { label: "Previous 12 Months", net_sales: previous.map((point) => metricValue(point.row, "sales")), units: previous.map((point) => first(point.row, "total_quantity", "quantity_total")), asp: previous.map((point) => { const units = first(point.row, "total_quantity", "quantity_total"); return units ? metricValue(point.row, "sales") / units : 0; }) },
      ] });
      setTrendLoading(false); setPnlLoading(false);
      return () => controller.abort();
    }
    const trendUrl = new URL(`${API_BASE_URL}/upload_history`);
    trendUrl.searchParams.set("country", country);
    trendUrl.searchParams.set("period", period.range);
    trendUrl.searchParams.set("timeline", period.range === "monthly" ? String(period.month) : period.range === "quarterly" ? `Q${period.quarter}` : "ALL");
    trendUrl.searchParams.set("year", String(period.year));
    trendUrl.searchParams.set("metric", "net_sales");
    setTrend(null); setTrendLoading(true);
    void fetch(trendUrl.toString(), { headers, signal: controller.signal })
      .then(async (res) => { if (!res.ok) throw new Error("Trend unavailable"); const data = await res.json(); if (!controller.signal.aborted) setTrend(data.performance_trend ?? null); })
      .catch(() => { if (!controller.signal.aborted) setTrend(null); })
      .finally(() => { if (!controller.signal.aborted) setTrendLoading(false); });

    if (period.range === "monthly") {
      const row = totalRow(response.current_data);
      setPoints(row ? [{ label: pointLabel(period.year, period.month), row }] : []);
      setPnlLoading(false);
      return () => controller.abort();
    }
    const months = Array.from({ length: 12 }, (_, index) => index + 1).filter((month) =>
      (period.range !== "quarterly" || Math.ceil(month / 3) === period.quarter) &&
      (period.year < now.getFullYear() || month < now.getMonth() + 1)
    );
    setPoints([]); setPnlLoading(true);
    void Promise.all(months.map(async (month) => {
      const url = new URL(`${API_BASE_URL}/skutableprofit`);
      url.searchParams.set("country", country);
      url.searchParams.set("month", MONTHS[month - 1].toLowerCase());
      url.searchParams.set("year", String(period.year));
      url.searchParams.set("promotionsPlacement", "in_net_sales");
      url.searchParams.set("amazonFeesPlacement", "before_cm1");
      try {
        const res = await fetch(url.toString(), { headers, signal: controller.signal });
        if (!res.ok) return null;
        const data = await res.json();
        const row = totalRow(data.current_data);
        return row ? { label: pointLabel(period.year, month), row } : null;
      } catch { return null; }
    })).then((rows) => { if (!controller.signal.aborted) setPoints(rows.filter((row): row is Point => row !== null)); })
      .finally(() => { if (!controller.signal.aborted) setPnlLoading(false); });
    return () => controller.abort();
  }, [period.range, period.month, period.quarter, period.year, country, token, response]);

  const trendLabels = useMemo(() => trend ? trendXAxis(trend, period) : [], [trend, period.range, period.year]);
  const axisLabels = useMemo(() => period.range === "quarterly"
    ? trendLabels.map((label) => `Month ${label}`)
    : period.range === "yearly" || period.range === "last12months"
      ? trendLabels.map((label) => monthYearLabel(label, period.year))
      : trendLabels,
    [trendLabels, period.range, period.year]);
  const financeSeries = useMemo(() => trend?.series.map((item) => {
    const sales = trendBucketValues(item.net_sales, trendLabels, period.range, item.label);
    const units = trendBucketValues(item.units, trendLabels, period.range, item.label);
    const asp = trendBucketValues(item.asp, trendLabels, period.range, item.label);
    return trendLabels.map((_, index) => ({
      date: `2000-01-${String(index + 1).padStart(2, "0")}`,
      net_sales: sales[index],
      quantity: units[index],
      asp: asp[index],
    }));
  }) ?? [], [trend, trendLabels, period.range]);
  const chartSeries: BiSeries = { current_mtd: financeSeries[0] ?? [], previous: financeSeries[1] ?? [] };
  const pnlLines = PNL_METRICS.filter((item) => period.range === "monthly" || selectedPnl.includes(item.key))
    .map((item) => ({ label: item.label, color: item.color, values: points.map((point) => metricValue(point.row, item.key)) }));
  return <View style={styles.stack}>
    {trendLoading ? <ChartPanel title="Performance Trend"><ActivityIndicator style={styles.loading} color={COLORS.green} /></ChartPanel>
      : trend?.series.length && trendLabels.length ? <DailySalesChart
          key={`${country}-${period.range}-${period.year}-${period.month}-${period.quarter}`}
          series={chartSeries}
          currency={(country === "us" ? "USD" : country === "ca" ? "CAD" : "GBP") as CurrencyCode}
          currentMonthLabel={trend.series[0]?.label ?? "Current"}
          previousMonthLabel={trend.series[1]?.label ?? "Previous"}
          comparisonPeriod="mtd"
          axisLabels={axisLabels}
          defaultVisiblePoints={period.range === "yearly" || period.range === "last12months" ? 6 : 7}
          additionalSeries={financeSeries[2]}
          additionalLabel={trend.series[2]?.label}
          showAsp
          fixedPeriodLabels
        /> : <ChartPanel title="Performance Trend"><Text style={styles.empty}>No performance trend is available for this period.</Text></ChartPanel>}
    <ChartPanel title="P&L">
      {period.range !== "monthly" && <View style={styles.legend}>{PNL_METRICS.map((item) => <TouchableOpacity key={item.key} accessibilityRole="button" accessibilityState={{ selected: selectedPnl.includes(item.key) }} onPress={() => setSelectedPnl((current) => current.includes(item.key) ? current.length > 1 ? current.filter((key) => key !== item.key) : current : [...current, item.key])} style={[styles.legendItem, !selectedPnl.includes(item.key) && styles.inactive]}><View style={[styles.swatch, { backgroundColor: item.color }]} /><Text style={styles.legendText}>{item.label}</Text></TouchableOpacity>)}</View>}
      {pnlLoading ? <ActivityIndicator style={styles.loading} color={COLORS.green} /> : points.length ? <>{period.range === "monthly" ? <Plot labels={PNL_METRICS.map((item) => item.short)} lines={[{ label: points[0].label, color: "#75BBDA", values: PNL_METRICS.map((item) => metricValue(points[0].row, item.key)) }]} bars barColors={PNL_METRICS.map((item) => item.color)} currency={currency} /> : <Plot labels={points.map((point) => point.label)} lines={pnlLines} currency={currency} />}{period.range === "monthly" && <View style={styles.legend}>{PNL_METRICS.map((item) => <View key={item.key} style={styles.legendItem}><View style={[styles.swatch, { backgroundColor: item.color }]} /><Text style={styles.legendText}>{item.label}</Text></View>)}</View>}</> : <Text style={styles.empty}>No P&L graph data is available for this period.</Text>}
    </ChartPanel>
  </View>;
}

const styles = StyleSheet.create({
  stack: { gap: 14, marginTop: 18 },
  panel: { padding: 12, gap: 12, borderWidth: 1, borderColor: "#E2E8F0", borderRadius: 12, backgroundColor: COLORS.white },
  panelTitle: { color: COLORS.darkText, fontSize: 18, fontWeight: "700" },
  trendHeader: { flexDirection: "row", alignItems: "center", justifyContent: "space-between", gap: 8 },
  loading: { height: 180 },
  empty: { color: COLORS.mutedText, fontSize: 12, paddingVertical: 24 },
  selectedValue: { color: COLORS.darkText, fontSize: 11, fontWeight: "700" },
  zoomControls: { flexDirection: "row", justifyContent: "flex-end", gap: 5 },
  zoomButton: { width: 28, height: 26, alignItems: "center", justifyContent: "center", borderWidth: 1, borderColor: "#D1D5DB", borderRadius: 6, backgroundColor: COLORS.white },
  legend: { flexDirection: "row", flexWrap: "wrap", gap: 8 },
  legendItem: { flexDirection: "row", alignItems: "center", gap: 4, paddingVertical: 3 },
  inactive: { opacity: 0.38 },
  swatch: { width: 9, height: 9, borderRadius: 2 },
  legendText: { color: COLORS.charcoal, fontSize: 10 },
});
