import type { MtdDashboardApiResponse, MtdView } from "./dashboardApi";

export type CurrencyCode = "GBP" | "USD" | "CAD";

export type DailyPoint = {
  date: string;
  net_sales?: number | null;
  quantity?: number | null;
};

export type BiSeries = {
  current_mtd: DailyPoint[];
  previous: DailyPoint[];
};

export type StatCardData = {
  label: string;
  current: number;
  previous: number;
  deltaPct?: number | null;
  inverseDelta?: boolean;
  borderColor: string;
  currentPerUnit?: number;
  previousPerUnit?: number;
  isPercent?: boolean;
  isUnits?: boolean;
  secondaryPct?: number;
  secondaryPrevPct?: number;
  secondaryIsAbsolute?: boolean;
};

export type TargetData = {
  today: number;
  mtd: number;
  lastMonthToDate: number;
  lastMonthTotal: number;
  target: number;
  salesTrendPct: number;
  targetTrendPct: number;
  reimbursementCurrent: number;
  reimbursementPrevious: number;
};

export type MtdDashboardData = {
  cards: StatCardData[];
  target: TargetData;
  series: BiSeries;
  currency: CurrencyCode;
  monthLabel: string;
  previousMonthLabel: string;
  asOf: string;
  warnings: string[];
};

const COLORS = {
  yellow: "#FDD36F",
  red: "#B75A5A",
  orange: "#ED9F50",
  blue: "#75BBDA",
  brown: "#C49466",
  teal: "#3A8EA4",
  lightGreen: "#B8C78C",
  darkGreen: "#7B9A6D",
};

const CARD_DEFINITIONS = [
  { key: "units", label: "Units", color: COLORS.yellow },
  { key: "asp", label: "ASP", color: COLORS.red },
  { key: "gross_sales", label: "Gross Sales", color: COLORS.orange, perUnit: true },
  { key: "net_sales", label: "Net Sales", color: COLORS.blue, perUnit: true },
  { key: "cost_of_ads", label: "Cost of Ads", color: COLORS.brown, perUnit: true, inverseDelta: true },
  { key: "tacos", label: "TACoS", color: COLORS.teal, isPercent: true, inverseDelta: true },
  { key: "cm2_profit", label: "CM2 Profit", color: COLORS.lightGreen, showPercentage: true },
  { key: "promotions", label: "Promotions", color: COLORS.darkGreen, showPercentage: true, inverseDelta: true, absolute: true },
] as const;

function number(value: unknown) {
  const parsed = Number(value);
  return Number.isFinite(parsed) ? parsed : 0;
}

function cardMetricsFor(view: MtdView, payload: Record<string, any>) {
  return view === "global"
    ? payload?.dashboard_card_metrics ?? {}
    : payload?.dashboard_card_metrics_by_country?.[view] ?? payload?.dashboard_card_metrics ?? {};
}

function pointsFor(view: MtdView, liveBi: Record<string, any> | null, key: "current" | "previous") {
  const series = liveBi?.daily_series ?? {};
  const candidates = key === "current"
    ? view === "global"
      ? [series.current_mtd_global, series.current_mtd]
      : [series[`current_mtd_${view}`], series.current_mtd]
    : view === "global"
      ? [series.previous_global, series.previous]
      : [series[`previous_${view}`], series.previous];
  return (candidates.find(Array.isArray) ?? []) as DailyPoint[];
}

function skuwiseTotalRow(rows: unknown) {
  if (!Array.isArray(rows)) return undefined;
  return rows.find((row: Record<string, any>) => ["GRAND_TOTAL", "TOTAL"].includes(String(row?.sku ?? "").toUpperCase()))
    ?? rows.find((row: Record<string, any>) => ["grand total", "total"].includes(String(row?.product_name ?? "").toLowerCase()))
    ?? rows.find((row: Record<string, any>) => row?.isTotal);
}

export function mapMtdDashboard(
  view: MtdView,
  response: MtdDashboardApiResponse,
): MtdDashboardData {
  const metrics = cardMetricsFor(view, response.transactions);
  const aligned = response.liveBi?.aligned_totals ?? {};
  const alignedFallback: Record<string, Record<string, unknown>> = {
    units: { current: "total_current_quantity", previous: "total_previous_quantity", delta: "units_change_percentage" },
    asp: { current: "total_current_asp", previous: "total_previous_asp", delta: "asp_change_percentage" },
    gross_sales: { current: "total_current_gross_sales", previous: "total_previous_gross_sales", delta: "gross_sales_change_percentage", currentPerUnit: "total_current_gross_sales_per_unit", previousPerUnit: "total_previous_gross_sales_per_unit" },
    net_sales: { current: "total_current_net_sales", previous: "total_previous_net_sales", delta: "net_sales_change_percentage", currentPerUnit: "total_current_net_sales_per_unit", previousPerUnit: "total_previous_net_sales_per_unit" },
    cost_of_ads: { current: "total_current_advertising", previous: "total_previous_advertising", delta: "advertising_change_percentage", currentPerUnit: "total_current_cost_of_ads_per_unit", previousPerUnit: "total_previous_cost_of_ads_per_unit" },
    tacos: { current: "total_current_tacos", previous: "total_previous_tacos", delta: "tacos_change_percentage" },
    cm2_profit: { current: "total_current_profit_cm2", previous: "total_previous_profit_cm2", delta: "cm2_profit_change_percentage", currentPct: "total_current_profit_percentage", previousPct: "total_previous_profit_percentage" },
    promotions: { current: "total_current_promotional_rebates", previous: "total_previous_promotional_rebates", delta: "promotions_change_percentage", currentPct: "total_current_promotional_rebates_percentage", previousPct: "total_previous_promotional_rebates_percentage" },
  };
  const cards = CARD_DEFINITIONS.map((definition) => {
    const metric = metrics[definition.key] ?? {};
    const fallback = alignedFallback[definition.key] ?? {};
    const alignedValue = (key: unknown) => key == null ? undefined : aligned[String(key)];
    return {
      label: definition.label,
      current: number(metric.current ?? alignedValue(fallback.current)),
      previous: number(metric.previous ?? alignedValue(fallback.previous)),
      deltaPct: metric.change_percentage == null && alignedValue(fallback.delta) == null
        ? null
        : number(metric.change_percentage ?? alignedValue(fallback.delta)),
      borderColor: definition.color,
      inverseDelta: "inverseDelta" in definition ? definition.inverseDelta : false,
      isPercent: "isPercent" in definition ? definition.isPercent : false,
      isUnits: definition.key === "units",
      currentPerUnit: "perUnit" in definition && definition.perUnit
        ? number(metric.current_per_unit ?? alignedValue(fallback.currentPerUnit)) : undefined,
      previousPerUnit: "perUnit" in definition && definition.perUnit
        ? number(metric.previous_per_unit ?? alignedValue(fallback.previousPerUnit)) : undefined,
      secondaryPct: "showPercentage" in definition && definition.showPercentage
        ? number(metric.current_percentage ?? alignedValue(fallback.currentPct)) : undefined,
      secondaryPrevPct: "showPercentage" in definition && definition.showPercentage
        ? number(metric.previous_percentage ?? alignedValue(fallback.previousPct)) : undefined,
      secondaryIsAbsolute: "absolute" in definition && definition.absolute,
    } satisfies StatCardData;
  });

  const netSales = metrics.net_sales ?? {};
  const currentPoints = pointsFor(view, response.liveBi, "current")
    .filter((point) => !point.date || point.date <= response.asOf);
  const previousPoints = pointsFor(view, response.liveBi, "previous")
    .filter((point) => !point.date || Number(point.date.slice(8, 10)) <= Number(response.asOf.slice(8, 10)));
  const todayPoint = [...currentPoints].sort((a, b) => a.date.localeCompare(b.date)).at(-1);
  const target = number(response.targetSummary?.data?.target_sales);
  const date = new Date(`${response.asOf}T12:00:00`);
  const previousDate = new Date(date.getFullYear(), date.getMonth() - 1, 1);
  const daysInMonth = new Date(date.getFullYear(), date.getMonth() + 1, 0).getDate();
  const completedPct = daysInMonth ? (date.getDate() / daysInMonth) * 100 : 0;
  const netSalesCard = cards.find((card) => card.label === "Net Sales");
  const mtdSales = number(netSalesCard?.current ?? netSales.current);
  const salesTrendPct = number(netSalesCard?.deltaPct ?? netSales.change_percentage);
  const currentSkuwiseTotal = skuwiseTotalRow(
    response.transactions?.[`skuwise_items_${view}`] ?? response.transactions?.skuwise_items,
  );
  const previousSkuwiseData = response.previousSkuwiseGlobalData;
  const previousSkuwiseTotal = skuwiseTotalRow(previousSkuwiseData?.[`skuwise_items_${view}`]);
  const previousDashboardTotals = previousSkuwiseData?.[`dashboard_totals_${view}`] ?? {};
  const previousMonthHistory = Array.isArray(response.transactions?.previous_months_skuwise)
    ? response.transactions.previous_months_skuwise.find((entry: Record<string, any>) => Array.isArray(entry?.items) && entry.items.length > 0)
    : null;
  const previousHistoryTotal = skuwiseTotalRow(previousMonthHistory?.items);
  const alignedCurrentReimbursement = aligned.total_current_rembursement_fee
    ?? aligned.total_current_reimbursement_fee;
  const alignedPreviousReimbursement = aligned.total_previous_rembursement_fee
    ?? aligned.total_previous_reimbursement_fee;
  const previousCountryAligned = previousSkuwiseData?.[`aligned_totals_${view}`] ?? {};
  const reimbursementCurrent = number(
    currentSkuwiseTotal?.current_net_reimbursement
      ?? response.liveBi?.reimbursement_current_home
      ?? response.transactions?.derived_totals?.current_net_reimbursement
      ?? response.transactions?.current_net_reimbursement
      ?? alignedCurrentReimbursement,
  );
  const reimbursementPrevious = number(
    previousDashboardTotals.previous_net_reimbursement
      ?? previousDashboardTotals.current_net_reimbursement
      ?? previousDashboardTotals.net_reimbursement
      ?? previousSkuwiseTotal?.current_net_reimbursement
      ?? previousHistoryTotal?.current_net_reimbursement
      ?? response.liveBi?.reimbursement_previous_home
      ?? previousCountryAligned.total_previous_rembursement_fee
      ?? previousCountryAligned.total_previous_reimbursement_fee
      ?? alignedPreviousReimbursement
      ?? response.transactions?.derived_totals?.total_previous_rembursement_fee
      ?? response.transactions?.derived_totals?.total_previous_reimbursement_fee
      ?? response.transactions?.derived_totals?.previous_net_reimbursement
      ?? response.transactions?.previous_net_reimbursement,
  );

  return {
    cards,
    target: {
      today: number(todayPoint?.net_sales),
      mtd: mtdSales,
      lastMonthToDate: number(netSalesCard?.previous ?? netSales.previous),
      lastMonthTotal: number(
        netSales.previous_full_month
          ?? aligned.total_previous_net_sales_full_month
          ?? previousDashboardTotals.net_sales
          ?? previousHistoryTotal?.net_sales,
      ),
      target,
      salesTrendPct,
      targetTrendPct: target > 0 ? (mtdSales / target) * 100 - completedPct : 0,
      reimbursementCurrent,
      reimbursementPrevious,
    },
    series: { current_mtd: currentPoints, previous: previousPoints },
    currency: view === "us" || view === "global" ? "USD" : view === "ca" ? "CAD" : "GBP",
    monthLabel: `${response.monthName} '${String(response.year).slice(-2)}`,
    previousMonthLabel: new Intl.DateTimeFormat("en-US", { month: "short" }).format(previousDate) + `'${String(previousDate.getFullYear()).slice(-2)}`,
    asOf: response.asOf,
    warnings: [response.liveBiError, response.targetError].filter((warning): warning is string => Boolean(warning)),
  };
}

export function emptyMtdDashboard(view: MtdView, monthLabel: string): MtdDashboardData {
  return {
    cards: CARD_DEFINITIONS.map((definition) => ({
      label: definition.label,
      current: 0,
      previous: 0,
      deltaPct: null,
      borderColor: definition.color,
      inverseDelta: "inverseDelta" in definition ? definition.inverseDelta : false,
      isPercent: "isPercent" in definition ? definition.isPercent : false,
      isUnits: definition.key === "units",
    })),
    target: {
      today: 0,
      mtd: 0,
      lastMonthToDate: 0,
      lastMonthTotal: 0,
      target: 0,
      salesTrendPct: 0,
      targetTrendPct: 0,
      reimbursementCurrent: 0,
      reimbursementPrevious: 0,
    },
    series: { current_mtd: [], previous: [] },
    currency: view === "us" || view === "global" ? "USD" : view === "ca" ? "CAD" : "GBP",
    monthLabel,
    previousMonthLabel: "Previous MTD",
    asOf: "",
    warnings: [],
  };
}
