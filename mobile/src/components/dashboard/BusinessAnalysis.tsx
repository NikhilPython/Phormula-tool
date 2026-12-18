import React, { useEffect, useMemo, useState } from "react";
import { ActivityIndicator, ScrollView, StyleSheet, View } from "react-native";
import Svg, { Circle, Polygon, Polyline } from "react-native-svg";
import { Text } from "../typography";
import Heading from "../ui/Heading";
import ViewportLoader from "../ui/ViewportLoader";
import SegmentedToggle from "../ui/SegmentedToggle";
import { COLORS } from "../../constants/colors";
import { API_BASE_URL } from "../../constants/config";
import type { MtdDashboardApiResponse, MtdView } from "../../services/dashboard/dashboardApi";
import { mapLast30SalesDashboard, mapMtdDashboard } from "../../services/dashboard/dashboardMapping";
import { mapPnlDashboard } from "../../services/dashboard/pnlMapping";
import ActionItems from "./ActionItems";
import type { ActionItemNavigationTarget } from "./ActionItems";

type Period = "mtd" | "last30";
type MetricCard = { key: string; title: string; category: string; value: number; previous?: number; format: "number" | "currency" | "currencyWhole" | "percent"; inverse?: boolean };
type Props = {
  token: string | null;
  view: MtdView;
  response: MtdDashboardApiResponse | null;
  loading: boolean;
  previewMode?: boolean;
  comparisonPeriod: Period;
  onComparisonPeriodChange: (period: Period) => void;
  pendingActionItem?: ActionItemNavigationTarget | null;
  dashboardScrollRef?: React.RefObject<React.ComponentRef<typeof ScrollView> | null>;
  dashboardScrollOffsetRef?: React.MutableRefObject<number>;
  onActionItemHandled?: () => void;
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
const MONTH_NAMES = ["january", "february", "march", "april", "may", "june", "july", "august", "september", "october", "november", "december"];
const monthNumber = (value: string) => {
  const normalized = String(value ?? "").trim().toLowerCase();
  if (!normalized) return 0;
  const index = MONTH_NAMES.findIndex((name) => name.startsWith(normalized.slice(0, 3)));
  return index < 0 ? 0 : index + 1;
};

function rawTotalRow(rows: unknown) {
  if (!Array.isArray(rows)) return undefined;
  return rows.find((row: any) => {
    const sku = String(row?.sku ?? "").trim().toUpperCase();
    const name = String(row?.product_name ?? "").trim().toLowerCase();
    return row?.isTotal || sku === "TOTAL" || sku === "GRAND_TOTAL" || name === "total" || name === "grand total";
  });
}

function feeValue(row: any) {
  return row?.platform_fee ?? row?.platformfeenew ?? row?.other_transactions ?? row?.other;
}

function firstNumber(...values: unknown[]) {
  const value = values.find((candidate) => candidate !== null && candidate !== undefined && candidate !== "");
  return value === undefined ? undefined : n(value);
}
function formatValue(value: number, type: MetricCard["format"], currency: string) {
  if (type === "percent") return `${value.toFixed(2)}%`;
  if (type === "number") return new Intl.NumberFormat("en-US", { maximumFractionDigits: 0 }).format(value);
  return new Intl.NumberFormat("en-US", {
    style: "currency", currency,
    minimumFractionDigits: type === "currencyWhole" ? 0 : 2,
    maximumFractionDigits: type === "currencyWhole" ? 0 : 2,
  }).format(value);
}

function CardSparkline({ current, previous, color, status }: { current: number; previous?: number; color: string; status: "up" | "down" | "stable" }) {
  if (current === 0 && (previous ?? 0) === 0) {
    return (
      <Svg width={74} height={44} viewBox="0 0 74 44">
        <Polyline points="0,22 12,22 24,22 37,22 49,22 61,22 74,22" fill="none" stroke={color} strokeWidth={2} />
        <Circle cx={74} cy={22} r={2.5} fill="white" stroke={color} strokeWidth={1.6} />
      </Svg>
    );
  }
  const start = previous ?? current;
  const direction = status === "stable" ? "stable" : current > start ? "up" : current < start ? "down" : "stable";
  const values = direction === "stable"
    ? (() => {
      const center = (start + current) / 2;
      const wiggle = Math.max(Math.abs(center) * 0.012, 0.35);
      return [0, 0.24, -0.22, 0.2, -0.18, 0.14, 0].map((offset) => center + offset * wiggle);
    })()
    : (() => {
      const scale = Math.max(Math.abs(start), Math.abs(current), 1);
      const move = current - start;
      const wiggle = Math.max(Math.abs(move) * 0.28, scale * 0.018);
      const visualMove = Math.sign(move || (direction === "up" ? 1 : -1)) * Math.max(Math.abs(move), scale * 0.045);
      const offsets = [0, 0.55, -0.28, 0.42, -0.18, 0.32, 0];
      return offsets.map((offset, index) => start + visualMove * (index / 6) + offset * wiggle);
    })();
  const width = 74;
  const height = 44;
  const min = Math.min(...values);
  const max = Math.max(...values);
  const padding = Math.max((max - min) * 0.18, Math.max(Math.abs(max), 1) * 0.01);
  const low = min - padding;
  const range = max + padding - low || 1;
  const points = values.map((value, index) => {
    const x = (index / (values.length - 1)) * width;
    const y = height - 4 - ((value - low) / range) * (height - 8);
    return `${x},${y}`;
  }).join(" ");
  const finalPoint = points.split(" ").slice(-1)[0]?.split(",") ?? [String(width), String(height / 2)];
  return (
    <Svg width={width} height={height} viewBox={`0 0 ${width} ${height}`}>
      <Polygon points={`0,${height} ${points} ${width},${height}`} fill={color} opacity={0.055} />
      <Polyline points={points} fill="none" stroke={color} strokeWidth={5} strokeLinecap="round" strokeLinejoin="round" opacity={0.07} />
      <Polyline points={points} fill="none" stroke={color} strokeWidth={2} strokeLinecap="round" strokeLinejoin="round" />
      <Circle cx={Number(finalPoint[0])} cy={Number(finalPoint[1])} r={2.5} fill="white" stroke={color} strokeWidth={1.6} />
    </Svg>
  );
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
        <CardSparkline current={item.value} previous={item.previous} color={theme.text} status={status} />
      </View>
    </View>
  );
}

export default function BusinessAnalysis({ token, view, response, loading, previewMode = false, comparisonPeriod, onComparisonPeriodChange, pendingActionItem, dashboardScrollRef, dashboardScrollOffsetRef, onActionItemHandled }: Props) {
  const [keepActionItemsMounted, setKeepActionItemsMounted] = useState(false);
  const [notificationPeriod, setNotificationPeriod] = useState<{ month: string; year: number } | null>(null);
  useEffect(() => {
    if (!pendingActionItem) return;
    setKeepActionItemsMounted(true);
    const now = new Date();
    setNotificationPeriod({
      month: pendingActionItem.assignment?.month || new Intl.DateTimeFormat("en-US", { month: "long" }).format(now),
      year: pendingActionItem.assignment?.year || now.getFullYear(),
    });
  }, [pendingActionItem]);
  const scope: MtdView = view;
  const [ageSummary, setAgeSummary] = useState<any[]>([]);
  const [currentInventory, setCurrentInventory] = useState<any>(null);
  const [ageLoading, setAgeLoading] = useState(false);
  const [globalMtdTacos, setGlobalMtdTacos] = useState<number | null>(null);
  const fallbackPeriod = response?.countryPeriods?.[scope] ?? { monthName: response?.monthName ?? "", year: response?.year ?? new Date().getFullYear() };
  // The web dashboard anchors inventory ageing to the saved dashboard refresh
  // timestamp. countryPeriods is generated at request time, so it can point at
  // a different month from the saved UK snapshot (and therefore compare the
  // wrong pair of months for the 180+ delta).
  const period = useMemo(() => {
    const timestamp = response?.lastUpdatedAt;
    if (!timestamp) return fallbackPeriod;
    const timeZone = scope === "uk" ? "Europe/London" : scope === "us" ? "America/Los_Angeles" : scope === "ca" ? "America/Toronto" : "Europe/London";
    const date = new Date(timestamp);
    if (!Number.isFinite(date.getTime())) return fallbackPeriod;
    const parts = new Intl.DateTimeFormat("en-US", { timeZone, month: "long", year: "numeric" }).formatToParts(date);
    const monthName = parts.find((part) => part.type === "month")?.value;
    const year = Number(parts.find((part) => part.type === "year")?.value);
    return monthName && Number.isFinite(year) ? { ...fallbackPeriod, monthName, year } : fallbackPeriod;
  }, [response?.lastUpdatedAt, fallbackPeriod.monthName, fallbackPeriod.year, scope]);
  const month = period.monthName || response?.monthName || "";
  const year = period.year || response?.year || new Date().getFullYear();

  useEffect(() => {
    if (previewMode) { setGlobalMtdTacos(0); return; }
    if (!token || view !== "global" || comparisonPeriod !== "mtd") {
      setGlobalMtdTacos(null);
      return;
    }
    const controller = new AbortController();
    const todayParts = new Intl.DateTimeFormat("en-CA", {
      timeZone: "Asia/Kolkata", day: "2-digit",
    }).formatToParts(new Date());
    const endDay = Number(todayParts.find((part) => part.type === "day")?.value) || 1;
    const url = new URL(`${API_BASE_URL}/dashboard/action-items`);
    url.searchParams.set("country_key", "global");
    url.searchParams.set("month_name", month.toLowerCase());
    url.searchParams.set("year", String(year));
    url.searchParams.set("start_day", "1");
    url.searchParams.set("end_day", String(endDay));
    fetch(url.toString(), {
      headers: { Accept: "application/json", Authorization: `Bearer ${token}` },
      signal: controller.signal,
    })
      .then((res) => res.json())
      .then((json) => {
        const tacos = json?.source_metrics?.tacos;
        if (!controller.signal.aborted) setGlobalMtdTacos(tacos == null || !Number.isFinite(Number(tacos)) ? null : Number(tacos));
      })
      .catch(() => { if (!controller.signal.aborted) setGlobalMtdTacos(null); });
    return () => controller.abort();
  }, [token, view, comparisonPeriod, month, year, previewMode]);

  useEffect(() => {
    if (previewMode) { setAgeSummary([]); setCurrentInventory(null); setAgeLoading(false); return; }
    const currentMonth = monthNumber(month);
    const currentYear = Number(year);
    if (!token || !currentMonth || !Number.isFinite(currentYear)) {
      setAgeSummary([]);
      setCurrentInventory(null);
      setAgeLoading(false);
      return;
    }
    const controller = new AbortController();
    let active = true;
    setAgeLoading(true);
    const fetchInventory = async (path: string, monthName = month, monthYear = year) => {
      const url = new URL(`${API_BASE_URL}${path}`);
      url.searchParams.set("country_key", view === "global" ? "global" : view);
      url.searchParams.set("month_name", monthName.toLowerCase());
      url.searchParams.set("year", String(monthYear));
      if (path === "/inventory_current") url.searchParams.set("sales_window", "last30days");
      const res = await fetch(url.toString(), { headers: { Accept: "application/json", Authorization: `Bearer ${token}` }, signal: controller.signal });
      const json = await res.json().catch(() => null);
      if (!res.ok || json?.success === false) throw new Error(json?.message || json?.error || "Could not load inventory summary.");
      return json;
    };
    Promise.all([
      // The endpoint already returns month_summary history. DashboardClient
      // requests it once for the active month; requesting six months and
      // summing each response double-counts historical rows (including the
      // previous-month baseline used for this delta).
      fetchInventory("/inventory_current_age_summary").then((value) => [value]),
      fetchInventory("/inventory_current").catch(() => null),
    ])
      .then(([ageResponses, inventory]) => {
        if (active) {
          setAgeSummary(ageResponses);
          setCurrentInventory(inventory);
        }
      })
      .catch(() => {
        if (active && !controller.signal.aborted) { setAgeSummary([]); setCurrentInventory(null); }
      })
      .finally(() => { if (active) setAgeLoading(false); });
    return () => { active = false; controller.abort(); };
  }, [token, view, month, year, previewMode]);

  const cardItems = useMemo<MetricCard[]>(() => {
    if (!response) return [];
    const dashboard = comparisonPeriod === "last30"
      ? mapLast30SalesDashboard(view, response, scope)
      : mapMtdDashboard(scope, response);
    const pnl = mapPnlDashboard(response, view, scope, comparisonPeriod);
    const dashboardCard = (label: string) => dashboard.cards.find((item) => item.label === label);
    const currentTotal = pnl.rows.find((row) => row.isTotal);
    const previousTotal = pnl.previousRows.find((row) => row.isTotal);
    const ageCountry = view === "global" ? scope : view;
    const inventory = currentInventory?.country_results?.[ageCountry] ?? currentInventory;
    const ageResponses = ageSummary.flatMap((result) => {
      if (result?.country_results && typeof result.country_results === "object") {
        return view === "global" && scope === "global"
          ? Object.values(result.country_results)
          : [result.country_results[ageCountry]].filter(Boolean);
      }
      return [result];
    });
    const summaries = ageResponses.flatMap((result: any) => Array.isArray(result?.month_summary) ? result.month_summary : []);
    const currentMonthNumber = monthNumber(month);
    const previousDate = new Date(Date.UTC(Number(year), currentMonthNumber - 2, 1));
    const ageTotal = (row: any) => row?.totals
      ? n(row.totals["inv-age-181-to-270-days"]) + n(row.totals["inv-age-271-to-365-days"]) + n(row.totals["inv-age-365-plus-days"])
      : undefined;
    const ageTotalForPeriod = (targetMonth: number, targetYear: number) => {
      const matching = summaries.filter((row: any) => Number(row?.month_number) === targetMonth && Number(row?.year) === targetYear);
      return matching.length ? matching.reduce((sum: number, row: any) => sum + (ageTotal(row) ?? 0), 0) : undefined;
    };
    const currentInventorySources = view === "global" && scope === "global" && currentInventory?.country_results
      ? Object.values(currentInventory.country_results)
      : [inventory];
    const currentAgeTotal = ageTotalForPeriod(currentMonthNumber, Number(year))
      ?? currentInventorySources.reduce((sum: number, source: any) => {
        const columns = source?.inventory_age_summary?.columns ?? {};
        return sum + n(columns["inv-age-181-to-270-days"]?.total)
          + n(columns["inv-age-271-to-365-days"]?.total)
          + n(columns["inv-age-365-plus-days"]?.total);
      }, 0);
    const previousAgeTotal = ageTotalForPeriod(previousDate.getUTCMonth() + 1, previousDate.getUTCFullYear());

    const transactions = response.transactions ?? {};
    const last30 = response.last30Bi ?? {};
    const currentRawRows = comparisonPeriod === "last30"
      ? (scope === "global"
        ? last30.skuwise_items_global ?? last30.skuwise_items
        : last30[`skuwise_items_${scope}`] ?? (view === "global" ? undefined : last30.skuwise_items))
      : (view === "global"
        ? transactions[`skuwise_items_${scope}`] ?? (scope === "global" ? transactions.skuwise_items_global ?? transactions.skuwise_items : undefined)
        : transactions[`skuwise_items_${view}`] ?? transactions.skuwise_items);
    const currentRawTotal = rawTotalRow(currentRawRows);
    const previousRawRows = comparisonPeriod === "last30"
      ? (scope === "global"
        ? last30.previous_skuwise_items_global ?? last30.previous_skuwise_items
        : last30[`previous_skuwise_items_${scope}`] ?? (view === "global" ? undefined : last30.previous_skuwise_items))
      : view === "global"
        ? (response.previousSkuwiseGlobalData?.[`skuwise_items_${scope}`] ?? (scope === "global" ? response.previousSkuwiseGlobalData?.skuwise_items_global : undefined))
        : transactions.previous_period?.sku_metrics;
    const previousRawTotal = rawTotalRow(previousRawRows);
    const last30Aligned = last30[`aligned_totals_${scope}`] ?? last30.aligned_totals ?? {};
    const previousSnapshot = response.previousSkuwiseGlobalData ?? {};
    const previousAligned = {
      ...(previousSnapshot.aligned_totals_global ?? {}),
      ...(previousSnapshot[`aligned_totals_${scope}`] ?? {}),
    };
    const previousDerived = {
      ...(previousSnapshot.derived_totals_global ?? {}),
      ...(previousSnapshot[`derived_totals_${scope}`] ?? {}),
    };
    const previousPeriodTotals = transactions.previous_period?.totals ?? {};
    const currentSummaryTotals = transactions.totals ?? {};
    const currentDerivedTotals = transactions.derived_totals ?? {};
    const exchangeRate = n(transactions.conversion?.rate ?? transactions.skuwise_tables?.uk?.conversion_rate);
    const feeMultiplier = view === "global" && scope === "uk" && comparisonPeriod === "last30" && exchangeRate > 0 ? exchangeRate : 1;
    const currentFeeFallback = firstNumber(
      comparisonPeriod === "last30"
        ? last30.last30_totals?.platform_fee ?? last30Aligned.total_current_platform_fees
        : currentSummaryTotals.platform_fee ?? currentDerivedTotals.platform_fee,
    );
    const currentFeeRaw = feeValue(currentRawTotal);
    const currentFee = currentFeeRaw != null
      ? Math.abs(n(currentFeeRaw)) * feeMultiplier
      : currentFeeFallback != null
        ? Math.abs(currentFeeFallback) * feeMultiplier
        : Math.abs(currentTotal?.platform_fee ?? 0);
    // DashboardClient keeps the Business Analysis previous Amazon Charges
    // mapping on the prior-period totals even while its current period is Last 30 days.
    const previousFeeFallback = view === "global"
      ? firstNumber(
        previousAligned.total_previous_platform_fees,
        previousDerived.platform_fee,
        previousDerived.platformfeenew,
        feeValue(previousTotal),
      )
      : firstNumber(
        previousPeriodTotals.platform_fee,
        previousPeriodTotals.platformfeenew,
        previousPeriodTotals.other_transactions,
        previousPeriodTotals.other,
      );
    const previousFeeRaw = feeValue(previousRawTotal);
    const previousFeeBase = firstNumber(previousFeeFallback, previousFeeRaw);
    const previousFee = previousFeeBase != null
      ? Math.abs(previousFeeBase)
        : previousTotal?.platform_fee == null
          ? undefined
          : Math.abs(previousTotal.platform_fee);
    const card = (label: string) => dashboardCard(label);
    const tacos = card("TACoS");
    const promotions = card("Promotions");
    return [
      { key: "units", title: "Units Sold", category: "Revenue & Demand", value: card("Units")?.current ?? 0, previous: card("Units")?.previous, format: "number" as const },
      { key: "netSales", title: "Net Sales", category: "Revenue & Demand", value: card("Net Sales")?.current ?? 0, previous: card("Net Sales")?.previous, format: "currencyWhole" as const },
      { key: "asp", title: "ASP", category: "Revenue & Demand", value: card("ASP")?.current ?? 0, previous: card("ASP")?.previous, format: "currency" as const },
      { key: "cm2Profit", title: "CM2 Profit", category: "Profitability", value: card("CM2 Profit")?.current ?? 0, previous: card("CM2 Profit")?.previous, format: "currencyWhole" as const },
      { key: "tacos", title: "TACoS", category: "Advertising & Promotion", value: globalMtdTacos ?? tacos?.current ?? 0, previous: tacos?.previous, format: "percent" as const, inverse: true },
      { key: "agedInventory180Plus", title: "Ageing Inventory 180+", category: "Inventory & Dispatch", value: currentAgeTotal, previous: previousAgeTotal, format: "number" as const, inverse: true },
      { key: "platformFee", title: "Amazon Charges", category: "Amazon Fees & Charges", value: currentFee, previous: previousFee, format: "currency" as const, inverse: true },
      { key: "promotionalRebates", title: "Promotional Rebate", category: "Advertising & Promotion", value: Math.abs(promotions?.current ?? 0), previous: promotions?.previous == null ? undefined : Math.abs(promotions.previous), format: "currencyWhole" as const, inverse: true },
    ];
  }, [response, comparisonPeriod, view, scope, ageSummary, currentInventory, month, year, globalMtdTacos]);

  const currency = currencyFor(view, scope);
  const actionMonth = notificationPeriod?.month || pendingActionItem?.assignment?.month || month || new Intl.DateTimeFormat("en-US", { month: "long" }).format(new Date());
  const actionYear = notificationPeriod?.year || pendingActionItem?.assignment?.year || Number(year);

  return (
    <View style={styles.container}>
      {!response && (pendingActionItem || keepActionItemsMounted) ? <Heading variant="section">Business Analysis</Heading> : loading && !response ? <ViewportLoader size={150} label="Loading Business Analysis…" /> : !response ? <View style={styles.empty}><Text style={styles.emptyTitle}>Business Analysis data is not available yet</Text></View> : <>
      <View style={styles.headingRow}>
        <View style={styles.headingCopy}>
          <Heading variant="section">Business Analysis</Heading>
        </View>
        <SegmentedToggle value={comparisonPeriod} options={[{ value: "mtd", label: "MTD" }, { value: "last30", label: "Last 30 days", disabled: !response.last30Bi }]} onChange={onComparisonPeriodChange} compact />
        {ageLoading ? <ActivityIndicator size="small" color={COLORS.green} /> : null}
      </View>
      <View style={styles.grid}>
        {cardItems.map((item) => <AnalysisCard key={item.key} item={item} currency={currency} />)}
      </View>
      </>}
      <View style={!response && !pendingActionItem && !keepActionItemsMounted ? styles.hiddenActionItems : undefined}>
        <ActionItems token={token} country={view} month={actionMonth} year={actionYear} previewMode={previewMode} pendingTarget={pendingActionItem} dashboardScrollRef={dashboardScrollRef} dashboardScrollOffsetRef={dashboardScrollOffsetRef} onTargetHandled={onActionItemHandled} />
      </View>
    </View>
  );
}

const styles = StyleSheet.create({
  container: { marginTop: 8, gap: 10 },
  hiddenActionItems: { display: "none" },
  headingRow: { flexDirection: "row", alignItems: "center", justifyContent: "space-between", gap: 8 },
  headingCopy: { flex: 1, minWidth: 0 },
  subtitle: { color: "#50627A", fontSize: 10, lineHeight: 14, marginTop: 2 },
  grid: { flexDirection: "row", flexWrap: "wrap", gap: 8 },
  metricCard: { width: "48.7%", minHeight: 110, borderWidth: 1, borderTopWidth: 4, borderRadius: 14, backgroundColor: COLORS.white, padding: 11, shadowColor: "#10233A", shadowOpacity: 0.08, shadowRadius: 5, shadowOffset: { width: 0, height: 2 }, elevation: 1 },
  metricHeader: { flexDirection: "row", alignItems: "flex-start", justifyContent: "space-between" },
  metricHeading: { flex: 1, minWidth: 0 },
  metricTitle: { color: "#17304F", fontSize: 11, lineHeight: 15, fontWeight: "700" },
  metricCategory: { color: "#738299", fontSize: 8, lineHeight: 11, marginTop: 2 },
  metricBody: { flex: 1, flexDirection: "row", alignItems: "flex-end", justifyContent: "space-between", gap: 2, marginTop: 6 },
  metricValues: { flex: 1, minWidth: 0, justifyContent: "flex-end" },
  metricValue: { color: COLORS.darkText, fontSize: 16, lineHeight: 21, fontWeight: "700", letterSpacing: -0.4 },
  metricDelta: { fontSize: 9, lineHeight: 13, fontWeight: "700", marginTop: 3 },
  empty: { marginTop: 12, minHeight: 120, alignItems: "center", justifyContent: "center", padding: 20, borderRadius: 14, borderWidth: 1, borderStyle: "dashed", borderColor: "#B8D7EE", backgroundColor: "#F6FAFD" },
  emptyTitle: { color: "#17304F", fontSize: 13, fontWeight: "700", textAlign: "center" },
});
