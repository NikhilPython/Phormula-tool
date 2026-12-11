import React, { useEffect, useMemo, useState } from "react";
import { ActivityIndicator, StyleSheet, View } from "react-native";
import Svg, { Circle, Path } from "react-native-svg";
import { Text } from "../typography";
import Heading from "../ui/Heading";
import Loader from "../ui/Loader";
import SegmentedToggle from "../ui/SegmentedToggle";
import { COLORS } from "../../constants/colors";
import { API_BASE_URL } from "../../constants/config";
import type { MtdDashboardApiResponse, MtdView } from "../../services/dashboard/dashboardApi";
import { mapLast30SalesDashboard, mapMtdDashboard } from "../../services/dashboard/dashboardMapping";
import { mapPnlDashboard } from "../../services/dashboard/pnlMapping";

type Period = "mtd" | "last30";
type MetricCard = { key: string; title: string; category: string; value: number; previous?: number; format: "number" | "currency" | "currencyWhole" | "percent"; inverse?: boolean };
type Props = {
  token: string | null;
  view: MtdView;
  globalCountry: "global" | "uk" | "us";
  onGlobalCountryChange: (scope: "global" | "uk" | "us") => void;
  response: MtdDashboardApiResponse | null;
  loading: boolean;
  comparisonPeriod: Period;
  onComparisonPeriodChange: (period: Period) => void;
};

const themes = {
  up: { border: "#4FA98D", soft: "#F0FAF7", text: "#078B70" },
  down: { border: "#D97A7A", soft: "#FFF5F5", text: "#D94B4B" },
  stable: { border: "#6EA7D2", soft: "#F3F9FE", text: "#2878B8" },
};
const n = (value: unknown) => {
  const result = typeof value === "number" ? value : Number(String(value ?? "").replace(/[$£€,%\s]/g, "").replace(/\((.*)\)/, "-$1"));
  return Number.isFinite(result) ? result : 0;
};
const currencyFor = (view: MtdView, scope: MtdView) => {
  if (view === "global") return "USD";
  return scope === "uk" ? "GBP" : scope === "ca" ? "CAD" : "USD";
};
const percentChange = (current: number, previous?: number) => previous == null || previous === 0 ? null : ((current - previous) / Math.abs(previous)) * 100;
const monthNumber = (value: string) => new Date(`${value} 1, 2000`).getMonth() + 1;
function formatValue(value: number, type: MetricCard["format"], currency: string) {
  if (type === "percent") return `${value.toFixed(2)}%`;
  if (type === "number") return new Intl.NumberFormat("en-US", { maximumFractionDigits: 0 }).format(value);
  return new Intl.NumberFormat("en-US", {
    style: "currency", currency,
    minimumFractionDigits: type === "currencyWhole" ? 0 : 2,
    maximumFractionDigits: type === "currencyWhole" ? 0 : 2,
  }).format(value);
}

function CardSparkline({ current, previous, color }: { current: number; previous?: number; color: string }) {
  const start = previous ?? current;
  const low = Math.min(start, current);
  const high = Math.max(start, current);
  const spread = Math.max(high - low, Math.abs(high) * 0.08, 1);
  const fromY = 35 - ((start - low) / spread) * 24;
  const toY = 35 - ((current - low) / spread) * 24;
  const path = `M 2 ${fromY} C 24 ${fromY}, 38 ${toY}, 58 ${toY}`;
  return <Svg width={62} height={42} viewBox="0 0 62 42"><Path d={path} fill="none" stroke={color} strokeWidth={2.5} strokeLinecap="round" /><Circle cx={58} cy={toY} r={3} fill={color} /></Svg>;
}

function AnalysisCard({ item, currency }: { item: MetricCard; currency: string }) {
  const delta = percentChange(item.value, item.previous);
  const rawStatus = delta != null && delta >= 4 ? "up" : delta != null && delta <= -4 ? "down" : "stable";
  const status = item.inverse ? rawStatus === "up" ? "down" : rawStatus === "down" ? "up" : "stable" : rawStatus;
  const theme = themes[status];
  return (
    <View style={[styles.metricCard, { borderColor: theme.border, borderTopColor: theme.border }]}>
      <View style={styles.metricHeader}>
        <View style={styles.metricHeading}>
          <Text style={styles.metricTitle} numberOfLines={1}>{item.title}</Text>
          <Text style={styles.metricCategory} numberOfLines={1}>{item.category}</Text>
        </View>
      </View>
      <View style={styles.metricBody}>
        <View style={styles.metricValues}>
          <Text style={styles.metricValue} numberOfLines={1} adjustsFontSizeToFit>{formatValue(item.value, item.format, currency)}</Text>
          <Text style={[styles.metricDelta, { color: theme.text }]} numberOfLines={1}>
            {delta == null ? "No prev data" : `${delta >= 0 ? "+" : ""}${delta.toFixed(2)}%`}
          </Text>
        </View>
        <CardSparkline current={item.value} previous={item.previous} color={theme.text} />
      </View>
    </View>
  );
}

export default function BusinessAnalysis({ token, view, globalCountry, onGlobalCountryChange, response, loading, comparisonPeriod, onComparisonPeriodChange }: Props) {
  const scope: MtdView = view === "global" ? globalCountry : view;
  const [ageSummary, setAgeSummary] = useState<any>(null);
  const [ageLoading, setAgeLoading] = useState(false);
  const period = response?.countryPeriods?.[scope] ?? { monthName: response?.monthName ?? "", year: response?.year ?? new Date().getFullYear() };
  const month = period.monthName || response?.monthName || "";
  const year = period.year || response?.year || new Date().getFullYear();

  useEffect(() => {
    if (!token || !month) { setAgeSummary(null); return; }
    const controller = new AbortController();
    let active = true;
    setAgeLoading(true);
    const url = new URL(`${API_BASE_URL}/inventory_current_age_summary`);
    url.searchParams.set("country_key", view === "global" ? "global" : view);
    url.searchParams.set("month_name", month.toLowerCase());
    url.searchParams.set("year", String(year));
    fetch(url.toString(), { headers: { Accept: "application/json", Authorization: `Bearer ${token}` }, signal: controller.signal })
      .then(async (res) => {
        const json = await res.json().catch(() => null);
        if (!res.ok || json?.success === false) throw new Error(json?.message || json?.error || "Could not load ageing summary.");
        if (active) setAgeSummary(json);
      })
      .catch(() => { if (active && !controller.signal.aborted) setAgeSummary(null); })
      .finally(() => { if (active) setAgeLoading(false); });
    return () => { active = false; controller.abort(); };
  }, [token, view, month, year]);

  const cardItems = useMemo<MetricCard[]>(() => {
    if (!response) return [];
    const dashboard = comparisonPeriod === "last30"
      ? mapLast30SalesDashboard(view, response, scope)
      : mapMtdDashboard(scope, response);
    const pnl = mapPnlDashboard(response, view, scope, comparisonPeriod);
    const dashboardCard = (label: string) => dashboard.cards.find((item) => item.label === label);
    const currentTotal = pnl.rows.find((row) => row.isTotal) ?? pnl.rows[pnl.rows.length - 1];
    const previousTotal = pnl.previousRows.find((row) => row.isTotal)
      ?? pnl.previousRows[pnl.previousRows.length - 1];
    const ageCountry = view === "global" ? scope : view;
    const age = ageSummary?.country_results?.[ageCountry] ?? ageSummary;
    const summaries = Array.isArray(age?.month_summary) ? age.month_summary : [];
    const currentMonthNumber = monthNumber(month);
    const currentAge = summaries.find((row: any) => Number(row?.month_number) === currentMonthNumber && Number(row?.year) === Number(year));
    const previousDate = new Date(Date.UTC(Number(year), currentMonthNumber - 2, 1));
    const previousAge = summaries.find((row: any) => Number(row?.month_number) === previousDate.getUTCMonth() + 1 && Number(row?.year) === previousDate.getUTCFullYear());
    const ageTotal = (row: any) => row?.totals
      ? n(row.totals["inv-age-181-to-270-days"]) + n(row.totals["inv-age-271-to-365-days"]) + n(row.totals["inv-age-365-plus-days"])
      : undefined;
    const card = (label: string) => dashboardCard(label);
    const tacos = card("TACoS");
    const promotions = card("Promotions");
    return [
      { key: "units", title: "Units Sold", category: "Revenue & Demand", value: card("Units")?.current ?? 0, previous: card("Units")?.previous, format: "number" as const },
      { key: "netSales", title: "Net Sales", category: "Revenue & Demand", value: card("Net Sales")?.current ?? 0, previous: card("Net Sales")?.previous, format: "currencyWhole" as const },
      { key: "asp", title: "ASP", category: "Revenue & Demand", value: card("ASP")?.current ?? 0, previous: card("ASP")?.previous, format: "currency" as const },
      { key: "cm2Profit", title: "CM2 Profit", category: "Profitability", value: card("CM2 Profit")?.current ?? 0, previous: card("CM2 Profit")?.previous, format: "currencyWhole" as const },
      { key: "tacos", title: "TACoS", category: "Advertising & Promotion", value: tacos?.current ?? 0, previous: tacos?.previous, format: "percent" as const, inverse: true },
      { key: "agedInventory180Plus", title: "Ageing Inventory 180+", category: "Inventory & Dispatch", value: ageTotal(currentAge) ?? 0, previous: ageTotal(previousAge), format: "number" as const, inverse: true },
      { key: "platformFee", title: "Amazon Charges", category: "Amazon Fees & Charges", value: Math.abs(currentTotal?.platform_fee ?? 0), previous: previousTotal ? Math.abs(previousTotal.platform_fee) : undefined, format: "currency" as const, inverse: true },
      { key: "promotionalRebates", title: "Promotional Rebate", category: "Advertising & Promotion", value: Math.abs(promotions?.current ?? 0), previous: promotions?.previous == null ? undefined : Math.abs(promotions.previous), format: "currencyWhole" as const, inverse: true },
    ];
  }, [response, comparisonPeriod, view, scope, ageSummary, month, year]);

  if (loading && !response) return <View style={styles.loading}><Loader size={58} label="Loading Business Analysis…" /></View>;
  if (!response) return <View style={styles.empty}><Text style={styles.emptyTitle}>Business Analysis data is not available yet</Text></View>;
  const currency = currencyFor(view, scope);

  return (
    <View style={styles.container}>
      <View style={styles.headingRow}>
        <View style={styles.headingCopy}>
          <Heading variant="section">Business Analysis</Heading>
          <Text style={styles.subtitle}>Key business metrics and {comparisonPeriod === "last30" ? "previous 30-day period" : "month-over-month"} movement.</Text>
        </View>
        {ageLoading ? <ActivityIndicator size="small" color={COLORS.green} /> : null}
      </View>
      {view === "global" ? (
        <View style={styles.scopeRow}>
          <SegmentedToggle value={globalCountry} options={[{ value: "global", label: "Global" }, { value: "uk", label: "UK" }, { value: "us", label: "US" }]} onChange={onGlobalCountryChange} compact />
        </View>
      ) : null}
      <View style={styles.periodRow}>
        <SegmentedToggle value={comparisonPeriod} options={[{ value: "mtd", label: "MTD" }, { value: "last30", label: "Last 30 days", disabled: !response.last30Bi }]} onChange={onComparisonPeriodChange} compact />
      </View>
      <View style={styles.grid}>
        {cardItems.map((item) => <AnalysisCard key={item.key} item={item} currency={currency} />)}
      </View>
    </View>
  );
}

const styles = StyleSheet.create({
  container: { marginTop: 8, gap: 10 },
  headingRow: { flexDirection: "row", alignItems: "center", justifyContent: "space-between", gap: 8 },
  headingCopy: { flex: 1, minWidth: 0 },
  subtitle: { color: "#50627A", fontSize: 10, lineHeight: 14, marginTop: 2 },
  scopeRow: { alignItems: "flex-start" },
  periodRow: { alignItems: "flex-end" },
  grid: { flexDirection: "row", flexWrap: "wrap", gap: 8 },
  metricCard: { width: "48.7%", minHeight: 132, borderWidth: 1, borderTopWidth: 4, borderRadius: 14, backgroundColor: COLORS.white, padding: 11, shadowColor: "#10233A", shadowOpacity: 0.08, shadowRadius: 5, shadowOffset: { width: 0, height: 2 }, elevation: 1 },
  metricHeader: { flexDirection: "row", alignItems: "flex-start", justifyContent: "space-between" },
  metricHeading: { flex: 1, minWidth: 0 },
  metricTitle: { color: "#17304F", fontSize: 11, lineHeight: 15, fontWeight: "700" },
  metricCategory: { color: "#738299", fontSize: 8, lineHeight: 11, marginTop: 2 },
  metricBody: { flex: 1, flexDirection: "row", alignItems: "flex-end", justifyContent: "space-between", gap: 2, marginTop: 15 },
  metricValues: { flex: 1, minWidth: 0, justifyContent: "flex-end" },
  metricValue: { color: COLORS.darkText, fontSize: 16, lineHeight: 21, fontWeight: "700", letterSpacing: -0.4 },
  metricDelta: { fontSize: 9, lineHeight: 13, fontWeight: "700", marginTop: 3 },
  loading: { minHeight: 220, alignItems: "center", justifyContent: "center" },
  empty: { marginTop: 12, minHeight: 120, alignItems: "center", justifyContent: "center", padding: 20, borderRadius: 14, borderWidth: 1, borderStyle: "dashed", borderColor: "#B8D7EE", backgroundColor: "#F6FAFD" },
  emptyTitle: { color: "#17304F", fontSize: 13, fontWeight: "700", textAlign: "center" },
});
