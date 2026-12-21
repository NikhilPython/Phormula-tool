import React, { useEffect, useMemo, useState } from "react";
import { StyleSheet, View } from "react-native";
import { Text } from "../typography";
import DailySalesChart from "../dashboard/DailySalesChart";
import PnlChart, { PNL_METRICS, type PnlChartPoint } from "./PnlChart";
import ExpenseBreakupPieChart from "./ExpenseBreakupPieChart";
import { COLORS } from "../../constants/colors";
import { API_BASE_URL } from "../../constants/config";
import type { BiSeries, CurrencyCode } from "../../services/dashboard/dashboardMapping";
import type { FinancePeriod } from "./PeriodSelector";
import CMChartOfSku from "./CMChartOfSku";
import Loader from "../ui/Loader";

type Row = Record<string, unknown>;
type TrendSeries = { label: string; net_sales: number[] | Record<string, number>; units: number[] | Record<string, number>; asp?: number[] | Record<string, number> };
type Trend = { x: Array<string | number>; xType: string; series: TrendSeries[] };
type Point = { label: string; row: Row };

const MONTHS = ["January", "February", "March", "April", "May", "June", "July", "August", "September", "October", "November", "December"];
const SHORT_MONTHS = MONTHS.map((month) => month.slice(0, 3));

const number = (value: unknown) => { const parsed = Number(value); return Number.isFinite(parsed) ? parsed : 0; };
const first = (row: Row, ...keys: string[]) => { for (const key of keys) if (row[key] != null) return number(row[key]); return 0; };
const totalRow = (rows: unknown): Row | null => {
  if (!Array.isArray(rows)) return null;
  return rows.find((row) => String(row?.sku || row?.product_name || "").toLowerCase() === "total") ?? rows[rows.length - 1] ?? null;
};
const metricValue = (row: Row, key: typeof PNL_METRICS[number]["key"]) => {
  switch (key) {
    case "sales": return first(row, "net_sales", "total_sales");
    case "cogs": return first(row, "cost_of_unit_sold", "total_cous");
    case "fees": return first(row, "amazon_fee", "total_amazon_fee");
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

export default function FinanceGraphs({
  period,
  country,
  token,
  response,
  homeCurrency,
  showCm2Toggle = false,
}: {
  period: FinancePeriod;
  country: string;
  token: string | null;
  response: Record<string, any>;
  homeCurrency?: string;
  showCm2Toggle?: boolean;
}) {
  const [trend, setTrend] = useState<Trend | null>(null);
  const [points, setPoints] = useState<Point[]>([]);
  const [trendLoading, setTrendLoading] = useState(false);
  const [pnlLoading, setPnlLoading] = useState(false);
  const resolvedCurrency = homeCurrency || (
    country === "us" ? "usd" :
      country === "ca" ? "cad" :
        "gbp"
  );

  const currencyCode =
    homeCurrency ||
    (country === "us"
      ? "USD"
      : country === "ca"
        ? "CAD"
        : country === "global"
          ? "USD"
          : "GBP");

  const currency =
    currencyCode === "USD"
      ? "$"
      : currencyCode === "CAD"
        ? "C$"
        : "£";


  useEffect(() => {
    if (!token) return;
    const controller = new AbortController();
    const headers = { Accept: "application/json", Authorization: `Bearer ${token}` };
    const now = new Date();
    if (period.range === "last12months") {
      const current = rollingPoints(response.current_period?.monthly_breakdown);
      const previous = rollingPoints(response.previous_period?.monthly_breakdown);
      setPoints(current);
      setTrend({
        x: current.map((point) => point.label), xType: "month", series: [
          { label: "Last 12 Months", net_sales: current.map((point) => metricValue(point.row, "sales")), units: current.map((point) => first(point.row, "total_quantity", "quantity_total")), asp: current.map((point) => { const units = first(point.row, "total_quantity", "quantity_total"); return units ? metricValue(point.row, "sales") / units : 0; }) },
          { label: "Previous 12 Months", net_sales: previous.map((point) => metricValue(point.row, "sales")), units: previous.map((point) => first(point.row, "total_quantity", "quantity_total")), asp: previous.map((point) => { const units = first(point.row, "total_quantity", "quantity_total"); return units ? metricValue(point.row, "sales") / units : 0; }) },
        ]
      });
      setTrendLoading(false); setPnlLoading(false);
      return () => controller.abort();
    }
    const trendUrl = new URL(`${API_BASE_URL}/upload_history`);
    trendUrl.searchParams.set("country", country);

    if (homeCurrency) {
      trendUrl.searchParams.set("homeCurrency", homeCurrency);
    }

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
      (period.range === "quarterly" || period.year < now.getFullYear() || month < now.getMonth() + 1)
    );
    setPoints([]); setPnlLoading(true);
    void Promise.all(months.map(async (month) => {
      const label = pointLabel(period.year, month);
      if (period.year >= now.getFullYear() && month >= now.getMonth() + 1) return { label, row: {} };
      const url = new URL(`${API_BASE_URL}/skutableprofit`);
      url.searchParams.set("country", country);

      if (homeCurrency) {
        url.searchParams.set("homeCurrency", homeCurrency);
      }

      url.searchParams.set("month", MONTHS[month - 1].toLowerCase());
      url.searchParams.set("year", String(period.year));
      url.searchParams.set("promotionsPlacement", "in_net_sales");
      url.searchParams.set("amazonFeesPlacement", "before_cm1");
      try {
        const res = await fetch(url.toString(), { headers, signal: controller.signal });
        if (!res.ok) return { label, row: {} };
        const data = await res.json();
        const row = totalRow(data.current_data);
        return { label, row: row ?? {} };
      } catch { return { label, row: {} }; }
    })).then((rows) => { if (!controller.signal.aborted) setPoints(rows); })
      .finally(() => { if (!controller.signal.aborted) setPnlLoading(false); });
    return () => controller.abort();
  }, [ 
    period.range,
    period.month,
    period.quarter,
    period.year,
    country,
    token,
    response,
    homeCurrency,
  ]);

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
  const pnlPoints: PnlChartPoint[] = points.map((point) => ({
    label: point.label,
    values: Object.fromEntries(PNL_METRICS.map((item) => [item.key, metricValue(point.row, item.key)])) as PnlChartPoint["values"],
  }));
  const hasPnlData = pnlPoints.some((point) => Object.values(point.values).some((value) => Math.abs(value) > 0.01));
  return <View style={styles.stack}>
    {trendLoading ? <ChartPanel title="Performance Trend"><Loader size={96} label="Loading performance trend…" style={styles.loading} /></ChartPanel>
      : trend?.series.length && trendLabels.length ? <DailySalesChart
        key={`trend-${country}-${period.range}-${period.year}-${period.month}-${period.quarter}`}
        series={chartSeries}
        currency={currencyCode as CurrencyCode}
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
    {pnlLoading ? <ChartPanel title="P&L"><Loader size={96} label="Loading P&L…" style={styles.loading} /></ChartPanel>
      : hasPnlData ? <PnlChart key={`pnl-${country}-${period.range}-${period.year}-${period.month}-${period.quarter}`} points={pnlPoints} range={period.range} currency={currency} />
        : <ChartPanel title="P&L"><Text style={styles.empty}>No P&L graph data is available for this period.</Text></ChartPanel>}
    <ExpenseBreakupPieChart
      // The Financial Metrics API returns summary values inside current_data.
      // Use the same Total row already used by the monthly P&L chart.
      summary={
        totalRow(response?.current_data) ??
        response?.current_period?.total ??
        response?.summary ??
        response
      }
      currency={currencyCode as CurrencyCode}
    />
    <CMChartOfSku
      period={period}
      country={country}
      token={token}
      response={response}
      homeCurrency={currencyCode}
      showCm2Toggle={
        period.range === "monthly" || showCm2Toggle
      }
    />
  </View>;
}

const styles = StyleSheet.create({
  stack: { gap: 14, marginTop: 18 },
  panel: { padding: 12, gap: 12, borderWidth: 1, borderColor: "#E2E8F0", borderRadius: 12, backgroundColor: COLORS.white },
  panelTitle: { color: COLORS.darkText, fontSize: 18, fontWeight: "700" },
  loading: { alignSelf: "center", height: 140 },
  empty: { color: COLORS.mutedText, fontSize: 12, paddingVertical: 24 },
});
