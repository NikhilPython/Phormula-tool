import type { MtdDashboardApiResponse, MtdView } from "./dashboardApi";

export type CurrencyCode = "GBP" | "USD" | "CAD";

export type DailyPoint = {
  date: string;
  period_date?: string;
  source_country?: string;
  country?: string;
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

function pointsFor(
  view: MtdView,
  liveBi: Record<string, any> | null,
  key: "current" | "previous",
  globalSnapshot = false,
) {
  const series = liveBi?.daily_series ?? {};
  const countrySeries = key === "current" ? series[`current_mtd_${view}`] : series[`previous_${view}`];
  if (Array.isArray(countrySeries)) return countrySeries as DailyPoint[];
  const generic = (key === "current" ? series.current_mtd : series.previous) as DailyPoint[] | undefined;
  if (view === "global" || !globalSnapshot) return Array.isArray(generic) ? generic : [];
  return (generic ?? []).filter((point) =>
    String(point?.source_country ?? point?.country ?? "").trim().toLowerCase() === view
  );
}

function skuwiseTotalRow(rows: unknown) {
  if (!Array.isArray(rows)) return undefined;
  return rows.find((row: Record<string, any>) => ["GRAND_TOTAL", "TOTAL"].includes(String(row?.sku ?? "").toUpperCase()))
    ?? rows.find((row: Record<string, any>) => ["grand total", "total"].includes(String(row?.product_name ?? "").toLowerCase()))
    ?? rows.find((row: Record<string, any>) => row?.isTotal);
}

function rowMetricValue(row: Record<string, any> | undefined, ...keys: string[]) {
  for (const key of keys) {
    if (row?.[key] !== undefined && row?.[key] !== null && row?.[key] !== "") return number(row[key]);
  }
  return 0;
}

/** Rebuild country metrics from the same country SKU totals used by DashboardClient. */
function countryCardMetricsFromRows(view: "uk" | "us", response: MtdDashboardApiResponse) {
  const current = skuwiseTotalRow(response.transactions?.[`skuwise_items_${view}`]);
  const previous = skuwiseTotalRow(response.previousSkuwiseGlobalData?.[`skuwise_items_${view}`]);
  if (!current || !previous) return null;

  const units = rowMetricValue(current, "total_quantity", "quantity", "net_quantity");
  const previousUnits = rowMetricValue(previous, "total_quantity", "quantity", "net_quantity");
  const currentValues = {
    units,
    asp: rowMetricValue(current, "asp"),
    gross_sales: rowMetricValue(current, "gross_sales"),
    net_sales: rowMetricValue(current, "net_sales"),
    cost_of_ads: rowMetricValue(current, "total_advertising_cost", "advertising_total_final", "total_ads", "advertising_fees", "ads_spend"),
    tacos: rowMetricValue(current, "tacos_total_advertising_cost_of_sale", "tacos", "acos"),
    cm2_profit: rowMetricValue(current, "total_cm2_profit", "cm2_profit"),
    promotions: Math.abs(rowMetricValue(current, "promotional_rebates", "total_promotional_rebates")),
  };
  const previousValues = {
    units: previousUnits,
    asp: rowMetricValue(previous, "asp"),
    gross_sales: rowMetricValue(previous, "gross_sales"),
    net_sales: rowMetricValue(previous, "net_sales"),
    cost_of_ads: rowMetricValue(previous, "total_advertising_cost", "advertising_total_final", "total_ads", "advertising_fees", "ads_spend"),
    tacos: rowMetricValue(previous, "tacos_total_advertising_cost_of_sale", "tacos", "acos"),
    cm2_profit: rowMetricValue(previous, "total_cm2_profit", "cm2_profit"),
    promotions: Math.abs(rowMetricValue(previous, "promotional_rebates", "total_promotional_rebates")),
  };
  const metrics: Record<string, Record<string, number | null>> = {};
  for (const key of Object.keys(currentValues) as (keyof typeof currentValues)[]) {
    const currentValue = currentValues[key];
    const previousValue = previousValues[key];
    metrics[key] = {
      current: currentValue,
      previous: previousValue,
      change_percentage: previousValue ? ((currentValue - previousValue) / Math.abs(previousValue)) * 100 : null,
      current_per_unit: units ? currentValue / units : 0,
      previous_per_unit: previousUnits ? previousValue / previousUnits : 0,
    };
  }
  metrics.cm2_profit.current_percentage = rowMetricValue(current, "total_cm2_profit_percentage", "cm2_profit_per", "cm2_margins", "cm2_profit_percentage");
  metrics.cm2_profit.previous_percentage = rowMetricValue(previous, "total_cm2_profit_percentage", "cm2_profit_per", "cm2_margins", "cm2_profit_percentage");
  metrics.promotions.current_percentage = rowMetricValue(current, "total_promotional_rebates_percentage", "promotional_rebates_percentage");
  metrics.promotions.previous_percentage = rowMetricValue(previous, "total_promotional_rebates_percentage", "promotional_rebates_percentage");
  return metrics;
}

function cardMetricsFor(view: MtdView, response: MtdDashboardApiResponse) {
  const payload = response.transactions;
  if (view === "global") return payload?.dashboard_card_metrics ?? {};
  if (response.snapshotView === "global" && (view === "uk" || view === "us")) {
    // DashboardClient uses this backend card contract for the Global UK/US
    // MTD selector. It includes previous Cost of Ads, TACoS, and CM2 values.
    return payload?.dashboard_card_metrics_by_country?.[view]
      ?? countryCardMetricsFromRows(view, response)
      ?? {};
  }
  return payload?.dashboard_card_metrics ?? {};
}

function withMtdChartEndpoint(points: DailyPoint[], endDate: string): DailyPoint[] {
  if (!/^\d{4}-\d{2}-\d{2}$/.test(endDate)) return points;
  if (!points.some((point) => point.date === endDate)) {
    return [...points, { date: endDate, net_sales: 0, quantity: 0 }];
  }
  return points.map((point) => point.date === endDate
    ? { ...point, net_sales: point.net_sales ?? 0, quantity: point.quantity ?? 0 }
    : point);
}

/** Mirror the web's standalone-marketplace MTD ad card sources. */
function standaloneMtdAdMetrics(response: MtdDashboardApiResponse, view: MtdView, metrics: Record<string, any>) {
  const data = response.transactions;
  const row = skuwiseTotalRow(data?.skuwise_items ?? data?.[`skuwise_items_${view}`]);
  const ads = metrics.cost_of_ads ?? {};
  const tacos = metrics.tacos ?? {};
  const source = response.mtdAdsSources;
  const adsPlacement = source?.promotionsStage === "in_ads_spend";
  const hasValue = (value: unknown) => value != null && value !== "" && Number.isFinite(Number(value));
  const firstValue = (...values: unknown[]): number | undefined => {
    const value = values.find(hasValue);
    return value === undefined ? undefined : number(value);
  };
  // DashboardClient's Cost of Ads uses the Grand Total's total_ads, not total_advertising_cost.
  const totalAds = firstValue(row?.total_ads, row?.advertising_total, row?.advertising_fees);
  const fallbackParts = [row?.ads_spend ?? totalAds, row?.brand_spend ?? row?.display_brand ?? row?.sponsored_brand, row?.dealsvouchar_ads];
  const fallbackAds = fallbackParts.some(hasValue)
    ? Math.abs(number(fallbackParts[0]) + Math.abs(number(fallbackParts[1])) + Math.abs(number(fallbackParts[2])))
    : undefined;
  const currentAds = adsPlacement ? firstValue(ads.current) :
    (totalAds ? Math.abs(totalAds) : fallbackAds ?? source?.savedAdsSpendTotal ?? firstValue(ads.current));
  const previousAds = firstValue(data?.previous_period?.totals?.advertising_fees, ads.previous);
  // TACoS intentionally comes from the DB-backed action source, as on the web.
  // It is not recalculated from the visible Cost of Ads or Net Sales card.
  const rowTacos = firstValue(row?.tacos_total_advertising_cost_of_sale);
  const currentTacos = firstValue(
    adsPlacement ? rowTacos : source?.actionTacos,
    rowTacos, data?.derived_totals?.tacos_total_advertising_cost_of_sale,
    data?.derived_totals?.tacos, data?.tacos_total_advertising_cost_of_sale, tacos.current,
  );
  const previousTacos = firstValue(tacos.previous);
  const delta = (current: number, previous: number, whole = false) => {
    const now = whole ? Math.round(current) : current;
    const before = whole ? Math.round(previous) : previous;
    return before ? ((now - before) / Math.abs(before)) * 100 : null;
  };
  return {
    ...metrics,
    cost_of_ads: {
      ...ads,
      ...(currentAds != null ? { current: currentAds } : {}),
      ...(previousAds != null ? { previous: previousAds } : {}),
      ...(currentAds != null && previousAds != null ? { change_percentage: delta(currentAds, previousAds, true) } : {}),
    },
    tacos: {
      ...tacos,
      ...(currentTacos != null ? { current: currentTacos } : {}),
      ...(currentTacos != null && previousTacos != null ? { change_percentage: delta(currentTacos, previousTacos) } : {}),
    },
  };
}

export function mapMtdDashboard(
  view: MtdView,
  response: MtdDashboardApiResponse,
  comparisonPeriod: "mtd" | "last30" = "mtd",
): MtdDashboardData {
  const period = response.countryPeriods?.[view] ?? {
    asOf: response.asOf,
    monthName: response.monthName,
    year: response.year,
  };
  const globalSnapshot = response.snapshotView === "global";
  const refreshTimestamp = response.lastUpdatedAt
    ? new Date(response.lastUpdatedAt)
    : null;
  const refreshTimeZone = globalSnapshot ? "America/Los_Angeles" : ({
    uk: "Europe/London",
    us: "America/Los_Angeles",
    ca: "America/Toronto",
    global: "America/Los_Angeles",
  } satisfies Record<MtdView, string>)[view];
  const refreshParts = refreshTimestamp && Number.isFinite(refreshTimestamp.getTime())
    ? new Intl.DateTimeFormat("en-CA", {
      timeZone: refreshTimeZone,
      year: "numeric",
      month: "2-digit",
      day: "2-digit",
    }).formatToParts(refreshTimestamp)
    : [];
  const refreshDate = refreshParts.length
    ? `${refreshParts.find((part) => part.type === "year")?.value ?? "0000"}-${refreshParts.find((part) => part.type === "month")?.value ?? "00"}-${refreshParts.find((part) => part.type === "day")?.value ?? "00"}`
    : null;
  const chartAsOf = refreshDate?.slice(0, 7) === period.asOf.slice(0, 7)
    ? (refreshDate < period.asOf ? refreshDate : period.asOf)
    : period.asOf;
  const baseMetrics = cardMetricsFor(view, response);
  const metrics = comparisonPeriod === "mtd" && view !== "global" && !globalSnapshot
    ? standaloneMtdAdMetrics(response, view, baseMetrics)
    : baseMetrics;
  const exactGlobalMtdMetrics = view === "global" && comparisonPeriod === "mtd";
  const aligned = response.liveBi?.[`aligned_totals_${view}`]
    ?? (globalSnapshot && view !== "global" ? {} : response.liveBi?.aligned_totals)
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
    const current = exactGlobalMtdMetrics
      ? number(metric.current)
      : number(metric.current ?? alignedValue(fallback.current));
    const previous = exactGlobalMtdMetrics
      ? number(metric.previous)
      : number(metric.previous ?? alignedValue(fallback.previous));
    return {
      label: definition.label,
      current: definition.key === "promotions" ? Math.abs(current) : current,
      previous: definition.key === "promotions" ? Math.abs(previous) : previous,
      deltaPct: exactGlobalMtdMetrics
        ? number(metric.change_percentage)
        : metric.change_percentage == null && alignedValue(fallback.delta) == null
        ? null
        : number(metric.change_percentage ?? alignedValue(fallback.delta)),
      borderColor: definition.color,
      inverseDelta: "inverseDelta" in definition ? definition.inverseDelta : false,
      isPercent: "isPercent" in definition ? definition.isPercent : false,
      isUnits: definition.key === "units",
      currentPerUnit: "perUnit" in definition && definition.perUnit
        ? exactGlobalMtdMetrics ? number(metric.current_per_unit) : number(metric.current_per_unit ?? alignedValue(fallback.currentPerUnit)) : undefined,
      previousPerUnit: "perUnit" in definition && definition.perUnit
        ? exactGlobalMtdMetrics ? number(metric.previous_per_unit) : number(metric.previous_per_unit ?? alignedValue(fallback.previousPerUnit)) : undefined,
      secondaryPct: "showPercentage" in definition && definition.showPercentage
        ? exactGlobalMtdMetrics ? number(metric.current_percentage) : number(metric.current_percentage ?? alignedValue(fallback.currentPct)) : undefined,
      secondaryPrevPct: "showPercentage" in definition && definition.showPercentage
        ? exactGlobalMtdMetrics ? number(metric.previous_percentage) : number(metric.previous_percentage ?? alignedValue(fallback.previousPct)) : undefined,
      secondaryIsAbsolute: "absolute" in definition && definition.absolute,
    } satisfies StatCardData;
  });

  const netSales = metrics.net_sales ?? {};
  const currentPoints = pointsFor(view, response.liveBi, "current", globalSnapshot)
    .filter((point) => !point.date || point.date <= chartAsOf);
  const previousPoints = pointsFor(view, response.liveBi, "previous", globalSnapshot)
    .filter((point) => !point.date || Number(point.date.slice(8, 10)) <= Number(chartAsOf.slice(8, 10)));
  const todayPoint = [...currentPoints].sort((a, b) => a.date.localeCompare(b.date)).at(-1);
  // Match the web Performance Trend: the final eligible MTD date is zero
  // when its sales or units are missing, but do not fill future dates or gaps.
  const chartCurrentPoints = comparisonPeriod === "mtd" && (currentPoints.length > 0 || previousPoints.length > 0)
    ? withMtdChartEndpoint(currentPoints, chartAsOf)
    : currentPoints;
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
  const ukPreviousFullMonth = targetInDisplayCurrency(previousTargetSummary?.net_sales_total);
  const previousMonthHistory = Array.isArray(response.transactions?.previous_months_skuwise)
    ? response.transactions.previous_months_skuwise.find((entry: Record<string, any>) => Array.isArray(entry?.items) && entry.items.length > 0)
    : null;
  const previousHistoryTotal = skuwiseTotalRow(previousMonthHistory?.items);
  // DashboardClient resolves UK full-month sales from the previous UK target summary first.
  // Keep that order here so a generic history fallback cannot substitute the US/global total.
  const lastMonthTotal = number(view === "uk" && ukPreviousFullMonth > 0
    ? ukPreviousFullMonth
    : netSales.previous_full_month
      ?? aligned.total_previous_net_sales_full_month
      ?? previousDashboardTotals.net_sales
      ?? previousHistoryTotal?.net_sales
      ?? ukPreviousFullMonth);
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
    series: { current_mtd: chartCurrentPoints, previous: previousPoints },
    currency: view === "us" || view === "global" || ukFromGlobalSnapshot ? "USD" : view === "ca" ? "CAD" : "GBP",
    monthLabel: `${period.monthName} '${String(period.year).slice(-2)}`,
    previousMonthLabel: new Intl.DateTimeFormat("en-US", { month: "short" }).format(previousDate) + `'${String(previousDate.getFullYear()).slice(-2)}`,
    asOf: period.asOf,
    warnings: [response.liveBiError, response.targetError].filter((warning): warning is string => Boolean(warning)),
  };
}

/** Matches DashboardClient's Last 30 Days card mapping for the selected scope. */
export function mapLast30SalesDashboard(view: MtdView, response: MtdDashboardApiResponse, scope: MtdView = view): MtdDashboardData {
  const liveBi = response.last30Bi;
  if (!liveBi) return mapMtdDashboard(view, response);
  const alignedSource = liveBi[`aligned_totals_${scope}`] ?? liveBi.aligned_totals ?? {};
  const findTotal = (rows: unknown) => Array.isArray(rows)
    ? rows.find((row: Record<string, any>) => {
      const sku = String(row?.sku ?? "").trim().toUpperCase();
      const name = String(row?.product_name ?? "").trim().toLowerCase();
      return ["TOTAL", "GRAND_TOTAL"].includes(sku) || name === "total" || name === "grand total" || Boolean(row?.isTotal);
    }) as Record<string, any> | undefined
    : undefined;
  const current = findTotal(scope === "global"
    ? liveBi.skuwise_items_global ?? liveBi.skuwise_items
    : liveBi[`skuwise_items_${scope}`] ?? (view === "global" ? undefined : liveBi.skuwise_items));
  const previous = findTotal(scope === "global"
    ? liveBi.previous_skuwise_items_global ?? liveBi.previous_skuwise_items
    : liveBi[`previous_skuwise_items_${scope}`] ?? (view === "global" ? undefined : liveBi.previous_skuwise_items));
  const aligned = { ...alignedSource };
  const n = (value: unknown) => {
    const result = Number(value);
    return Number.isFinite(result) ? result : 0;
  };
  const money = (value: unknown) => n(value);
  const set = (key: string, value: number) => { aligned[key] = value; };
  if (current && scope === "uk") {
    // UK Last 30 Days cards display the UK rows from the saved API response as
    // supplied. Keep current/previous values and per-unit fields as payload data.
    const currentUnits = n(current.total_quantity ?? current.net_quantity ?? current.quantity);
    const previousUnits = n(previous?.total_quantity ?? previous?.net_quantity ?? previous?.quantity);
    const currentAds = n(current.total_advertising_cost ?? current.advertising_total_final ?? current.total_ads ?? current.advertising_fees ?? current.ads_spend);
    const previousAds = n(previous?.total_advertising_cost ?? previous?.advertising_total_final ?? previous?.total_ads ?? previous?.advertising_fees ?? previous?.ads_spend);
    const assignRowValues = (prefix: "current" | "previous", row: Record<string, any> | undefined, units: number, ads: number) => {
      const value = (key: string, fallback?: unknown) => n(row?.[key] ?? fallback);
      set(`total_${prefix}_quantity`, units);
      set(`total_${prefix}_net_sales`, value("net_sales"));
      set(`total_${prefix}_net_sales_per_unit`, value("net_sales_per_unit"));
      set(`total_${prefix}_gross_sales`, value("gross_sales"));
      set(`total_${prefix}_gross_sales_per_unit`, value("gross_sales_per_unit"));
      set(`total_${prefix}_asp`, value("asp"));
      set(`total_${prefix}_advertising`, ads);
      set(`total_${prefix}_cost_of_ads_per_unit`, value("cost_of_ads_per_unit"));
      set(`total_${prefix}_tacos`, value("tacos_total_advertising_cost_of_sale", row?.tacos ?? row?.acos));
      set(`total_${prefix}_profit_cm2`, value("total_cm2_profit", row?.cm2_profit));
      set(`total_${prefix}_profit_percentage`, value("total_cm2_margins", row?.total_cm2_profit_percentage ?? row?.cm2_profit_percentage));
      set(`total_${prefix}_promotional_rebates`, value("promotional_rebates"));
      set(`total_${prefix}_promotional_rebates_percentage`, value("promotional_rebates_percentage"));
    };
    assignRowValues("current", current, currentUnits, currentAds);
    assignRowValues("previous", previous, previousUnits, previousAds);
    const delta = (now: number, before: number) => before ? (now - before) / Math.abs(before) * 100 : 0;
    const currentValues = {
      units: currentUnits,
      asp: n(current.asp),
      gross_sales: n(current.gross_sales),
      net_sales: n(current.net_sales),
      cost_of_ads: currentAds,
      tacos: n(current.tacos_total_advertising_cost_of_sale ?? current.tacos ?? current.acos),
      cm2_profit: n(current.total_cm2_profit ?? current.cm2_profit),
      promotions: Math.abs(n(current.promotional_rebates)),
    };
    const previousValues = {
      units: previousUnits,
      asp: n(previous?.asp),
      gross_sales: n(previous?.gross_sales),
      net_sales: n(previous?.net_sales),
      cost_of_ads: previousAds,
      tacos: n(previous?.tacos_total_advertising_cost_of_sale ?? previous?.tacos ?? previous?.acos),
      cm2_profit: n(previous?.total_cm2_profit ?? previous?.cm2_profit),
      promotions: Math.abs(n(previous?.promotional_rebates)),
    };
    for (const [key, currentValue] of Object.entries(currentValues)) {
      const previousValue = previousValues[key as keyof typeof previousValues];
      const deltaKey = key === "cost_of_ads" ? "advertising_change_percentage"
        : key === "cm2_profit" ? "cm2_profit_change_percentage"
          : key === "promotions" ? "promotions_change_percentage"
            : `${key}_change_percentage`;
      set(deltaKey, delta(currentValue, previousValue));
    }
  } else if (current) {
    const previousOrAligned = (rowValue: unknown, alignedValue: unknown) => rowValue != null ? rowValue : alignedValue;
    const units = n(current.total_quantity ?? current.net_quantity ?? current.quantity);
    const previousUnits = n(previousOrAligned(previous?.total_quantity ?? previous?.net_quantity ?? previous?.quantity, alignedSource.total_previous_quantity));
    const netSales = money(current.net_sales);
    const previousNet = money(previousOrAligned(previous?.net_sales, alignedSource.total_previous_net_sales));
    const grossSales = money(current.gross_sales);
    const previousGross = money(previousOrAligned(previous?.gross_sales, alignedSource.total_previous_gross_sales));
    const asp = money(current.asp ?? (units ? n(current.net_sales) / units : 0));
    const previousAsp = money(previousOrAligned(previous?.asp, alignedSource.total_previous_asp));
    const advertisingValue = scope === "global"
      ? current.total_advertising_cost ?? current.advertising_total_final ?? current.total_ads ?? current.advertising_total ?? current.ads_spend
      : current.total_advertising_cost ?? current.advertising_total_final ?? current.total_ads ?? current.advertising_fees ?? current.ads_spend;
    const previousAdvertisingValue = scope === "global"
      ? previous?.total_advertising_cost ?? previous?.advertising_total_final ?? previous?.total_ads ?? previous?.advertising_total ?? previous?.ads_spend
      : previous?.total_advertising_cost ?? previous?.advertising_total_final ?? previous?.total_ads ?? previous?.advertising_fees ?? previous?.ads_spend;
    const advertising = money(advertisingValue);
    const previousAdvertising = money(previousOrAligned(
      previousAdvertisingValue,
      alignedSource.total_previous_advertising,
    ));
    const currentCm2Source = scope === "global" ? liveBi.last30_totals?.total_cm2_profit : undefined;
    const previousCm2Source = scope === "global" ? liveBi.previous_last30_totals?.total_cm2_profit : undefined;
    const cm2Profit = money(currentCm2Source ?? current.total_cm2_profit ?? current.cm2_profit ?? alignedSource.total_current_profit_cm2);
    const previousCm2 = money(previousCm2Source ?? previous?.total_cm2_profit ?? previous?.cm2_profit ?? alignedSource.total_previous_profit_cm2);
    const cm2Pct = netSales ? cm2Profit / netSales * 100 : n(current.total_cm2_margins ?? alignedSource.total_current_profit_percentage);
    const previousCm2Pct = previousNet ? previousCm2 / previousNet * 100 : n(previous?.total_cm2_margins ?? alignedSource.total_previous_profit_percentage);
    const tacos = n(current.tacos_total_advertising_cost_of_sale ?? (scope === "global" ? alignedSource.total_current_tacos : current.tacos ?? current.acos) ?? (n(current.net_sales) ? n(advertisingValue) / n(current.net_sales) * 100 : 0));
    const previousTacos = n(previousOrAligned(previous?.tacos_total_advertising_cost_of_sale ?? (scope === "global" ? undefined : previous?.tacos ?? previous?.acos), alignedSource.total_previous_tacos));
    const promotions = Math.abs(money(current.promotional_rebates));
    const previousPromotions = Math.abs(money(previousOrAligned(previous?.promotional_rebates, alignedSource.total_previous_promotional_rebates)));
    const delta = (now: number, before: number) => before ? (now - before) / Math.abs(before) * 100 : 0;

    set("total_current_quantity", units);
    set("total_previous_quantity", previousUnits);
    set("total_current_net_sales", netSales);
    set("total_previous_net_sales", previousNet);
    set("total_current_net_sales_per_unit", money(current.net_sales_per_unit ?? (units ? n(current.net_sales) / units : 0)));
    set("total_previous_net_sales_per_unit", money(previous?.net_sales_per_unit ?? (previousUnits ? n(previous?.net_sales) / previousUnits : 0)));
    set("total_current_gross_sales", grossSales);
    set("total_previous_gross_sales", previousGross);
    set("total_current_gross_sales_per_unit", money(current.gross_sales_per_unit ?? (units ? n(current.gross_sales) / units : 0)));
    set("total_previous_gross_sales_per_unit", money(previous?.gross_sales_per_unit ?? (previousUnits ? n(previous?.gross_sales) / previousUnits : 0)));
    set("total_current_asp", asp);
    set("total_previous_asp", previousAsp);
    set("total_current_advertising", advertising);
    set("total_previous_advertising", previousAdvertising);
    set("total_current_cost_of_ads_per_unit", units ? advertising / units : 0);
    set("total_previous_cost_of_ads_per_unit", previousUnits ? previousAdvertising / previousUnits : 0);
    set("total_current_tacos", tacos);
    set("total_previous_tacos", previousTacos);
    set("total_current_profit_cm2", cm2Profit);
    set("total_previous_profit_cm2", previousCm2);
    set("total_current_profit_percentage", cm2Pct);
    set("total_previous_profit_percentage", previousCm2Pct);
    set("total_current_promotional_rebates", promotions);
    set("total_previous_promotional_rebates", previousPromotions);
    set("total_current_promotional_rebates_percentage", Math.abs(n(current.promotional_rebates_percentage)));
    set("total_previous_promotional_rebates_percentage", Math.abs(n(previous?.promotional_rebates_percentage)));
    set("units_change_percentage", delta(units, previousUnits));
    set("net_sales_change_percentage", delta(netSales, previousNet));
    set("gross_sales_change_percentage", delta(grossSales, previousGross));
    set("asp_change_percentage", delta(asp, previousAsp));
    set("cm2_profit_change_percentage", delta(cm2Profit, previousCm2));
    set("advertising_change_percentage", delta(advertising, previousAdvertising));
    set("tacos_change_percentage", delta(tacos, previousTacos));
    set("promotions_change_percentage", delta(promotions, previousPromotions));
  }
  const mapped = mapMtdDashboard(view, {
    ...response,
    snapshotView: response.snapshotView ?? view,
    transactions: {
      ...response.transactions,
      dashboard_card_metrics: {},
      dashboard_card_metrics_by_country: {},
      skuwise_items: [],
      skuwise_items_global: [],
      skuwise_items_uk: [],
      skuwise_items_us: [],
    },
    liveBi: {
      ...liveBi,
      aligned_totals: aligned,
      [`aligned_totals_${scope}`]: aligned,
    },
  }, "last30");
  const dailySeries = liveBi.daily_series ?? {};
  const alignedDailySeries = liveBi.daily_series_aligned ?? dailySeries;
  const currentDailyRows = alignedDailySeries[`current_mtd_${scope}`]
    ?? dailySeries[`current_mtd_${scope}`]
    ?? alignedDailySeries.current_mtd
    ?? dailySeries.current_mtd;
  const previousDailyRows = alignedDailySeries[`previous_${scope}`]
    ?? dailySeries[`previous_${scope}`]
    ?? alignedDailySeries.previous
    ?? dailySeries.previous;
  const ordinalize = (rows: unknown, fallback: DailyPoint[]) => {
    if (!Array.isArray(rows) || !rows.length) return fallback;
    return [...rows]
      .filter((point: any) => point?.date)
      .sort((a: any, b: any) => String(a.date).localeCompare(String(b.date)))
      .map((point: any, index: number) => ({
        ...point,
        period_date: String(point.date),
        date: `2001-01-${String(index + 1).padStart(2, "0")}`,
      })) as DailyPoint[];
  };
  return {
    ...mapped,
    currency: scope === "uk" ? "GBP" : mapped.currency,
    previousMonthLabel: "Previous 30 days",
    series: {
      current_mtd: ordinalize(currentDailyRows, mapped.series.current_mtd),
      previous: ordinalize(previousDailyRows, mapped.series.previous),
    },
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
