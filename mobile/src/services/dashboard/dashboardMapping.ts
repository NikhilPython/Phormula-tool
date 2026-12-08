import type { MtdDashboardApiResponse, MtdView } from "./dashboardApi";

export type CurrencyCode = "GBP" | "USD" | "CAD";

export type DailyPoint = {
  date: string;
  net_sales?: number | null;
  quantity?: number | null;
  gross_sales?: number | null;
  advertising?: number | null;
  profit?: number | null;
  cm2_profit?: number | null;
  promotional_rebates?: number | null;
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
  const period = response.countryPeriods?.[view] ?? {
    asOf: response.asOf,
    monthName: response.monthName,
    year: response.year,
  };
  const globalRefreshTimestamp = response.snapshotView === "global" && response.lastUpdatedAt
    ? new Date(response.lastUpdatedAt)
    : null;
  const globalRefreshParts = globalRefreshTimestamp && Number.isFinite(globalRefreshTimestamp.getTime())
    ? new Intl.DateTimeFormat("en-CA", {
      timeZone: "America/Los_Angeles",
      year: "numeric",
      month: "2-digit",
      day: "2-digit",
    }).formatToParts(globalRefreshTimestamp)
    : [];
  const globalRefreshDate = globalRefreshParts.length
    ? `${globalRefreshParts.find((part) => part.type === "year")?.value ?? "0000"}-${globalRefreshParts.find((part) => part.type === "month")?.value ?? "00"}-${globalRefreshParts.find((part) => part.type === "day")?.value ?? "00"}`
    : null;
  const chartAsOf = globalRefreshDate?.slice(0, 7) === period.asOf.slice(0, 7)
    ? (globalRefreshDate < period.asOf ? globalRefreshDate : period.asOf)
    : period.asOf;
  const metrics = cardMetricsFor(view, response.transactions);
  const aligned = response.liveBi?.[`aligned_totals_${view}`]
    ?? response.liveBi?.aligned_totals
    ?? {};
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
    .filter((point) => !point.date || point.date <= chartAsOf);
  const previousPoints = pointsFor(view, response.liveBi, "previous")
    .filter((point) => !point.date || Number(point.date.slice(8, 10)) <= Number(chartAsOf.slice(8, 10)));
  const todayPoint = [...currentPoints].sort((a, b) => a.date.localeCompare(b.date)).at(-1);
  const currentTargetSummary = response.targetSummaries?.[view]
    ?? (view === "global" ? response.targetSummary?.data : null);
  const previousTargetSummary = response.prevTargetSummaries?.[view];
  const ukFromGlobalSnapshot = response.snapshotView === "global" && view === "uk";
  const globalUkToUsdRate = number(
    response.transactions?.conversion?.rate
      ?? response.transactions?.skuwise_tables?.uk?.conversion_rate,
  );
  const targetInDisplayCurrency = (value: unknown) => {
    const amount = number(value);
    return ukFromGlobalSnapshot && globalUkToUsdRate > 0 ? amount * globalUkToUsdRate : amount;
  };
  const date = new Date(`${period.asOf}T12:00:00`);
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
  const lastMonthTotal = number(
    netSales.previous_full_month
      ?? aligned.total_previous_net_sales_full_month
      ?? previousDashboardTotals.net_sales
      ?? previousHistoryTotal?.net_sales
      ?? targetInDisplayCurrency(previousTargetSummary?.net_sales_total),
  );
  const target = targetInDisplayCurrency(currentTargetSummary?.target_sales) || lastMonthTotal;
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
      lastMonthTotal,
      target,
      salesTrendPct,
      targetTrendPct: target > 0 ? (mtdSales / target) * 100 - completedPct : 0,
      reimbursementCurrent,
      reimbursementPrevious,
    },
    series: { current_mtd: currentPoints, previous: previousPoints },
    currency: view === "us" || view === "global" || ukFromGlobalSnapshot ? "USD" : view === "ca" ? "CAD" : "GBP",
    monthLabel: `${period.monthName} '${String(period.year).slice(-2)}`,
    previousMonthLabel: new Intl.DateTimeFormat("en-US", { month: "short" }).format(previousDate) + `'${String(previousDate.getFullYear()).slice(-2)}`,
    asOf: period.asOf,
    warnings: [response.liveBiError, response.targetError].filter((warning): warning is string => Boolean(warning)),
  };
}

/** Applies a selected day range to the already-loaded daily BI snapshot. */
export function mapMtdDashboardRange(data: MtdDashboardData, startDay: number, endDay: number): MtdDashboardData {
  const start = Math.min(startDay, endDay);
  const end = Math.max(startDay, endDay);
  const selectRange = (points: DailyPoint[]) => points.filter((point) => {
    const day = Number(point.date?.slice(8, 10));
    return day >= start && day <= end;
  });
  const currentPoints = selectRange(data.series.current_mtd);
  const previousPoints = selectRange(data.series.previous);
  const summarize = (points: DailyPoint[]) => {
    const sum = (key: keyof DailyPoint) => points.reduce((total, point) => total + number(point[key]), 0);
    const units = sum("quantity");
    const netSales = sum("net_sales");
    const grossSales = sum("gross_sales");
    const advertising = sum("advertising");
    const cm2Profit = points.reduce((total, point) => total + number(
      point.cm2_profit ?? (number(point.profit) - number(point.advertising)),
    ), 0);
    const promotions = sum("promotional_rebates");
    return {
      units,
      netSales,
      netSalesPerUnit: units ? netSales / units : 0,
      grossSales,
      grossSalesPerUnit: units ? grossSales / units : 0,
      advertising,
      advertisingPerUnit: units ? advertising / units : 0,
      tacos: netSales ? (advertising / netSales) * 100 : 0,
      cm2Profit,
      cm2Margin: netSales ? (cm2Profit / netSales) * 100 : 0,
      promotions,
      promotionsPct: netSales ? (Math.abs(promotions) / netSales) * 100 : 0,
    };
  };
  const current = summarize(currentPoints);
  const previous = summarize(previousPoints);
  const delta = (now: number, before: number) => before ? ((now - before) / Math.abs(before)) * 100 : 0;
  const currentByLabel: Record<string, { current: number; perUnit?: number; percent?: number }> = {
    Units: { current: current.units },
    ASP: { current: current.netSalesPerUnit },
    "Gross Sales": { current: current.grossSales, perUnit: current.grossSalesPerUnit },
    "Net Sales": { current: current.netSales, perUnit: current.netSalesPerUnit },
    "Cost of Ads": { current: current.advertising, perUnit: current.advertisingPerUnit },
    TACoS: { current: current.tacos },
    "CM2 Profit": { current: current.cm2Profit, percent: current.cm2Margin },
    Promotions: { current: Math.abs(current.promotions), percent: current.promotionsPct },
  };
  const previousByLabel: Record<string, { current: number; perUnit?: number; percent?: number }> = {
    Units: { current: previous.units },
    ASP: { current: previous.netSalesPerUnit },
    "Gross Sales": { current: previous.grossSales, perUnit: previous.grossSalesPerUnit },
    "Net Sales": { current: previous.netSales, perUnit: previous.netSalesPerUnit },
    "Cost of Ads": { current: previous.advertising, perUnit: previous.advertisingPerUnit },
    TACoS: { current: previous.tacos },
    "CM2 Profit": { current: previous.cm2Profit, percent: previous.cm2Margin },
    Promotions: { current: Math.abs(previous.promotions), percent: previous.promotionsPct },
  };
  const deltas: Record<string, number> = {
    Units: delta(current.units, previous.units),
    ASP: delta(current.netSalesPerUnit, previous.netSalesPerUnit),
    "Gross Sales": delta(current.grossSales, previous.grossSales),
    "Net Sales": delta(current.netSales, previous.netSales),
    "Cost of Ads": delta(current.advertising, previous.advertising),
    TACoS: delta(current.tacos, previous.tacos),
    "CM2 Profit": delta(current.cm2Profit, previous.cm2Profit),
    Promotions: delta(current.promotions, previous.promotions),
  };

  return {
    ...data,
    cards: data.cards.map((card) => {
      const currentMetric = currentByLabel[card.label];
      const previousMetric = previousByLabel[card.label];
      if (!currentMetric || !previousMetric) return card;
      return {
        ...card,
        current: currentMetric.current,
        previous: previousMetric.current,
        currentPerUnit: currentMetric.perUnit,
        previousPerUnit: previousMetric.perUnit,
        secondaryPct: currentMetric.percent,
        secondaryPrevPct: previousMetric.percent,
        deltaPct: deltas[card.label],
      };
    }),
    series: { current_mtd: currentPoints, previous: previousPoints },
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
