import type { MtdDashboardApiResponse, MtdView } from "./dashboardApi";

export type PnlRow = {
  sku: string;
  product_name: string;
  quantity: number;
  return_quantity: number;
  total_quantity: number;
  asp: number;
  gross_sales: number;
  refund_sales: number;
  net_sales: number;
  promotional_rebates: number;
  promotional_rebates_percentage: number;
  cogs: number;
  fba_fees: number;
  selling_fees: number;
  marketplace_fees: number;
  tax: number;
  credits: number;
  tax_and_credits: number;
  other_transactions: number;
  misc_transaction: number;
  product_spend: number;
  display_spend: number;
  brand_spend: number;
  ads_spend: number;
  acos: number;
  profit: number;
  cm1_profit_per: number;
  cm1_profit_per_unit: number;
  cm2_profit: number;
  cm2_profit_per: number;
  cm2_profit_per_unit: number;
  platform_fee: number;
  platform_fee_inventory_storage: number;
  lost_total: number;
  debt_payment: number;
  disbursement: number;
  isTotal?: boolean;
  isOthers?: boolean;
  previous_net_sales?: number;
  previous_profit?: number;
  previous_cm2_profit?: number;
  net_sales_delta_percentage?: number | null;
};

export type PnlDashboardData = {
  rows: PnlRow[];
  previousRows: PnlRow[];
  pieRowsByMode?: Partial<Record<"net_sales" | "cm1" | "cm2", PnlRow[]>>;
  chartCurrentValues?: Record<string, number>;
  chartPreviousValues?: Record<string, number>;
  currency: "USD" | "GBP" | "CAD";
  monthLabel: string;
  comparisonPeriod: "mtd" | "last30";
};

function num(value: unknown) {
  if (typeof value === "number") return Number.isFinite(value) ? value : 0;
  const parsed = Number(String(value ?? "").replace(/[$£€,\s]/g, "").replace(/\((.*)\)/, "-$1"));
  return Number.isFinite(parsed) ? parsed : 0;
}

function totalRow(rows: any[]) {
  return rows.find((row) => {
    const sku = String(row?.sku ?? "").trim().toUpperCase();
    const name = String(row?.product_name ?? "").trim().toLowerCase();
    return row?.isTotal || sku === "TOTAL" || sku === "GRAND_TOTAL" || name === "total" || name === "grand total";
  });
}

function rawRows(response: MtdDashboardApiResponse, view: MtdView, scope: MtdView, comparisonPeriod: "mtd" | "last30", previous = false) {
  const transactions = response.transactions ?? {};
  const liveBi = (comparisonPeriod === "last30" ? response.last30Bi ?? response.liveBi : response.liveBi) ?? {};
  if (previous) {
    if (comparisonPeriod === "last30") {
      if (scope === "global") return liveBi.previous_skuwise_items_global ?? liveBi.previous_skuwise_items ?? [];
      return liveBi[`previous_skuwise_items_${scope}`]
        ?? (view === "global" ? [] : liveBi.previous_skuwise_items ?? []);
    }
    const previousData = response.previousSkuwiseGlobalData ?? {};
    const transactionPrevious = transactions.previous_period?.sku_metrics;
    if (view !== "global") {
      return transactionPrevious
        ?? previousData[`skuwise_items_${view}`]
        ?? liveBi[`previous_skuwise_items_${view}`]
        ?? [];
    }
    return scope === "global"
      ? previousData.skuwise_items_global ?? liveBi.previous_skuwise_items_global ?? []
      : scope === "uk" || scope === "us"
        ? previousData[`skuwise_items_${scope}`]
          ?? liveBi[`previous_skuwise_items_${scope}`]
          ?? (view === "global" ? [] : transactionPrevious ?? [])
        : transactionPrevious ?? [];
  }
  if (comparisonPeriod === "last30") {
    if (scope === "global") return liveBi.skuwise_items_global ?? liveBi.skuwise_items ?? [];
    return liveBi[`skuwise_items_${scope}`]
      ?? (view === "global" ? [] : liveBi.skuwise_items ?? []);
  }
  if (view === "global") {
    return transactions[`skuwise_items_${scope}`]
      ?? liveBi[`skuwise_items_${scope}`]
      ?? (scope === "global" ? transactions.skuwise_items ?? liveBi.skuwise_items : []);
  }
  return transactions[`skuwise_items_${view}`]
    ?? transactions.skuwise_items
    ?? liveBi[`skuwise_items_${view}`]
    ?? liveBi.skuwise_items
    ?? [];
}

function normalizeRow(raw: any, multiplier: number, uk = false): PnlRow {
  const money = (value: unknown) => num(value) * multiplier;
  const taxRaw = num(raw?.net_taxes ?? raw?.tax);
  const credits = num(raw?.credits ?? raw?.net_credits);
  const tax = uk ? Math.abs(taxRaw) : taxRaw;
  const taxAndCredits = money(raw?.tax_and_credits ?? raw?.taxes_and_credits ?? raw?.tex_and_credits ?? tax + credits);
  const quantity = num(raw?.quantity);
  const returns = num(raw?.return_quantity ?? raw?.returns_quantity ?? raw?.return_qty ?? raw?.refund_quantity);
  const netSales = money(raw?.current_net_sales ?? raw?.net_sales_curr ?? raw?.net_sales ?? raw?.sales);
  const productSpend = money(raw?.product_spend ?? raw?.sponsored_product ?? raw?.Sponsored_Product);
  const displaySpend = money(raw?.display_spend ?? raw?.sponsored_display ?? raw?.Sponsored_Display);
  const brandSpend = money(raw?.brand_spend ?? raw?.sponsored_brand ?? raw?.display_brand ?? raw?.Sponsored_Brand ?? raw?.Display_brand);
  const directAds = money(raw?.total_ads ?? raw?.advertising_total ?? raw?.advertising_fees ?? raw?.ads_spend);
  const adsSpend = directAds || productSpend + displaySpend + brandSpend;
  const fbaFees = money(raw?.fba_fees);
  const sellingFees = money(raw?.selling_fees);
  const marketplaceFees = Math.abs(money(raw?.amazon_fees ?? raw?.marketplace_fees ?? (num(raw?.fba_fees) + num(raw?.selling_fees))));
  const profit = money(raw?.profit ?? raw?.cm1_profit ?? raw?.profit_curr);
  const cm2 = money(raw?.cm2_profit_curr ?? raw?.cm2_profit ?? raw?.total_cm2_profit);
  return {
    sku: String(raw?.sku ?? "").trim(),
    product_name: String(raw?.product_name ?? raw?.product ?? raw?.name ?? raw?.sku ?? "Product").trim(),
    quantity,
    return_quantity: returns,
    total_quantity: num(raw?.total_quantity ?? raw?.net_quantity ?? quantity - returns),
    asp: money(raw?.asp),
    gross_sales: money(raw?.gross_sales),
    refund_sales: money(raw?.refund_sales ?? raw?.refunded_sales),
    net_sales: netSales,
    promotional_rebates: money(raw?.promotional_rebates ?? raw?.promotion_rebates),
    promotional_rebates_percentage: num(raw?.promotional_rebates_percentage),
    cogs: money(raw?.cogs ?? raw?.cost_of_unit_sold),
    fba_fees: fbaFees,
    selling_fees: sellingFees,
    marketplace_fees: marketplaceFees,
    tax: tax * multiplier,
    credits: credits * multiplier,
    tax_and_credits: taxAndCredits,
    other_transactions: money(raw?.other_transactions ?? raw?.other_transaction_fees ?? raw?.platform_fee ?? raw?.other),
    misc_transaction: money(raw?.misc_transaction ?? raw?.misc_transactions),
    product_spend: productSpend,
    display_spend: displaySpend,
    brand_spend: brandSpend,
    ads_spend: adsSpend,
    acos: num(raw?.acos ?? raw?.tacos_total_advertising_cost_of_sale),
    profit,
    cm1_profit_per: num(raw?.cm1_profit_per ?? raw?.profit_percentage ?? (netSales ? profit / netSales * 100 : 0)),
    cm1_profit_per_unit: money(raw?.cm1_profit_per_unit ?? raw?.unit_wise_profitability ?? (num(raw?.total_quantity) ? profit / num(raw?.total_quantity) : 0)),
    cm2_profit: cm2,
    cm2_profit_per: num(raw?.cm2_profit_per ?? raw?.total_cm2_margins ?? (netSales ? cm2 / netSales * 100 : 0)),
    cm2_profit_per_unit: money(raw?.cm2_profit_per_unit ?? (num(raw?.total_quantity) ? cm2 / num(raw?.total_quantity) : 0)),
    platform_fee: money(raw?.platform_fee ?? raw?.platformfeenew ?? raw?.other),
    platform_fee_inventory_storage: money(raw?.platform_fee_inventory_storage ?? raw?.storage_fee),
    lost_total: money(raw?.lost_total ?? raw?.reimbursement_lost_inventory_amount),
    debt_payment: money(raw?.debt_payment),
    disbursement: money(raw?.disbursement),
    isTotal: raw?.isTotal || ["TOTAL", "GRAND_TOTAL"].includes(String(raw?.sku ?? "").trim().toUpperCase()),
    previous_net_sales: raw?.previous_net_sales != null || raw?.net_sales_prev != null
      ? money(raw?.previous_net_sales ?? raw?.net_sales_prev)
      : undefined,
    previous_profit: raw?.profit_prev != null || raw?.cm1_profit_prev != null
      ? money(raw?.profit_prev ?? raw?.cm1_profit_prev)
      : undefined,
    previous_cm2_profit: raw?.cm2_profit_prev != null || raw?.previous_cm2_profit != null
      ? money(raw?.cm2_profit_prev ?? raw?.previous_cm2_profit)
      : undefined,
    net_sales_delta_percentage: raw?.net_sales_delta_percentage != null || raw?.deltaPct != null || raw?.delta_pct != null
      ? num(raw?.net_sales_delta_percentage ?? raw?.deltaPct ?? raw?.delta_pct)
      : null,
  };
}

export function mapPnlDashboard(response: MtdDashboardApiResponse, view: MtdView, scope: MtdView, comparisonPeriod: "mtd" | "last30" = "mtd"): PnlDashboardData {
  // The saved MTD snapshot already stores Global-tab marketplace values in USD.
  // The standalone Last 30 Days endpoint returns UK values in GBP, as in DashboardClient.
  const isUkGlobalLast30 = view === "global" && scope === "uk" && comparisonPeriod === "last30";
  const exchangeRate = num(response.transactions?.conversion?.rate ?? response.transactions?.skuwise_tables?.uk?.conversion_rate);
  const multiplier = isUkGlobalLast30 && exchangeRate > 0 ? exchangeRate : 1;
  const source = rawRows(response, view, scope, comparisonPeriod);
  const previous = rawRows(response, view, scope, comparisonPeriod, true);
  const safeSource = Array.isArray(source) ? source : [];
  const safePrevious = Array.isArray(previous) ? previous : [];
  const normalizedPrevious = safePrevious.map((row: any) => normalizeRow(row, multiplier, scope === "uk"));
  const nameKey = (name: string) => name.trim().toLowerCase().replace(/\s+/g, " ");
  const previousProfitBySku = new Map(normalizedPrevious
    .filter((row) => row.sku)
    .map((row) => [row.sku.trim().toUpperCase(), row.profit] as const));
  const previousProfitByName = new Map(normalizedPrevious
    .filter((row) => row.product_name)
    .map((row) => [nameKey(row.product_name), row.profit] as const));
  const normalizeCurrentRow = (raw: any): PnlRow => {
    const row = normalizeRow(raw, multiplier, scope === "uk");
    const sku = row.sku.trim().toUpperCase();
    const name = nameKey(row.product_name);
    let previousProfit: number;
    if (view === "global" && scope === "global") {
      // DashboardClient's Global CM1 pie uses the previous-SKU map by product name.
      previousProfit = previousProfitByName.get(name) ?? 0;
    } else if (view === "global") {
      // The Global page's UK/US selector builds marketplace P&L pies by SKU.
      previousProfit = previousProfitBySku.get(sku) ?? 0;
    } else {
      // A standalone country page maps previous_period.sku_metrics by SKU, then name,
      // and only then falls back to profit_prev on the current row.
      previousProfit = previousProfitBySku.get(sku)
        ?? previousProfitByName.get(name)
        ?? row.previous_profit
        ?? 0;
    }
    return { ...row, previous_profit: previousProfit };
  };
  const normalized = safeSource.map(normalizeCurrentRow);
  const globalNetSalesRows = comparisonPeriod === "mtd" && Array.isArray(response.liveBi?.compare_top5_net_sales)
    ? response.liveBi.compare_top5_net_sales.map((row: any) => normalizeRow(row, multiplier, scope === "uk"))
    : [];
  const globalCm2RawRows = comparisonPeriod === "mtd"
    ? (Array.isArray(response.liveBi?.all_action_rows) && response.liveBi.all_action_rows.length
      ? response.liveBi.all_action_rows
      : Array.isArray(response.liveBi?.focus_sku_rows) && response.liveBi.focus_sku_rows.length
        ? response.liveBi.focus_sku_rows
        : [])
    : [];
  const standaloneCountryCm1Rows = view !== "global" && comparisonPeriod === "mtd" && Array.isArray(response.transactions?.skuwise_items)
    ? response.transactions.skuwise_items.map(normalizeCurrentRow)
    : normalized;
  const pieRowsByMode = comparisonPeriod === "mtd" && (view !== "global" || scope === "global")
    ? {
      ...(globalNetSalesRows.length ? { net_sales: globalNetSalesRows } : {}),
      cm1: view !== "global" ? standaloneCountryCm1Rows : normalized,
      ...(globalCm2RawRows.length ? { cm2: globalCm2RawRows.map((row: any) => normalizeRow(row, multiplier, scope === "uk")) } : {}),
    }
    : undefined;
  const currentTotalsRow = totalRow(safeSource) ?? safeSource[safeSource.length - 1] ?? {};
  const previousTotals = response.transactions?.previous_period?.totals;
  const summaryTotals = response.transactions?.totals ?? {};
  const rawAdsSpend = num(
    currentTotalsRow.ads_spend ?? currentTotalsRow.total_ads ?? currentTotalsRow.advertising_total
      ?? currentTotalsRow.advertising_fees ?? summaryTotals.advertising_total,
  );
  const rawAdsPrimary = num(
    currentTotalsRow.total_ads ?? currentTotalsRow.advertising_total ?? currentTotalsRow.advertising_fees
      ?? summaryTotals.advertising_total,
  );
  const adsCostAdjustments = Math.abs(num(currentTotalsRow.brand_spend)) + Math.abs(num(currentTotalsRow.dealsvouchar_ads));
  const rawAdsSpendTotal = Math.abs(rawAdsPrimary || rawAdsSpend + adsCostAdjustments);
  const rawPlatformFee = num(
    currentTotalsRow.platform_fee ?? currentTotalsRow.platformfeenew ?? summaryTotals.platform_fee,
  );
  const rawProfit = num(currentTotalsRow.profit ?? summaryTotals.profit);
  const rawCm2Profit = num(
    currentTotalsRow.total_cm2_profit ?? currentTotalsRow.cm2_profit ?? summaryTotals.total_cm2_profit ?? summaryTotals.cm2_profit,
  ) || (rawProfit - rawAdsSpendTotal - Math.abs(rawPlatformFee));
  // DashboardClient patches these chart metrics from the selected grand-total
  // row and its P&L totals before passing them to SimpleBarChart.
  const chartCurrentValues = view !== "global" && comparisonPeriod === "mtd"
    ? {
      "Net Sales": num(currentTotalsRow.net_sales) * multiplier,
      COGS: Math.abs(num(currentTotalsRow.cogs)) * multiplier,
      "Tax & Credits": Math.abs(num(
        currentTotalsRow.other_transactions ?? currentTotalsRow.other_transaction_fees
          ?? currentTotalsRow.tax_and_credits ?? currentTotalsRow.taxes_and_credits
          ?? (num(currentTotalsRow.net_taxes ?? currentTotalsRow.tax) + num(currentTotalsRow.credits ?? currentTotalsRow.net_credits)),
      )) * multiplier,
      Advertisements: rawAdsSpendTotal * multiplier,
      Others: Math.abs(rawPlatformFee) * multiplier,
      "CM1 Profit": rawProfit * multiplier,
      "CM2 Profit": rawCm2Profit * multiplier,
    }
    : undefined;
  // Match DashboardClient's country chart mapping: previous MTD bars come from
  // data.previous_period.totals rather than totals rebuilt from SKU rows.
  const chartPreviousValues = view !== "global" && comparisonPeriod === "mtd" && previousTotals
    ? {
      "Net Sales": num(previousTotals.net_sales) * multiplier,
      COGS: num(previousTotals.cogs) * multiplier,
      "Marketplace Fees": num(previousTotals.amazon_fees) * multiplier,
      "Tax & Credits": num(previousTotals.tax_and_credits) * multiplier,
      Advertisements: num(previousTotals.advertising_fees) * multiplier,
      Others: num(previousTotals.platform_fee) * multiplier,
      "CM1 Profit": num(previousTotals.profit) * multiplier,
      "CM2 Profit": num(previousTotals.cm2_profit) * multiplier,
    }
    : undefined;
  const prevBySku = new Map(normalizedPrevious.filter((row) => row.sku).map((row) => [row.sku.toUpperCase(), row]));
  normalized.forEach((row) => {
    const prev = prevBySku.get(row.sku.toUpperCase());
    if (prev) row.previous_net_sales = prev.net_sales;
  });
  const currentTotal = totalRow(normalized as any[]) ?? null;
  const bodyRows = normalized.filter((row) => !row.isTotal && !["total", "grand total"].includes(row.product_name.toLowerCase()));
  if (currentTotal) currentTotal.product_name = "Total";
  return {
    rows: currentTotal ? [...bodyRows, currentTotal] : bodyRows,
    previousRows: normalizedPrevious,
    pieRowsByMode,
    chartCurrentValues,
    chartPreviousValues,
    currency: view === "global" ? "USD" : view === "ca" ? "CAD" : view === "us" ? "USD" : "GBP",
    monthLabel: comparisonPeriod === "last30" ? "Last 30 days" : response.countryPeriods?.[scope]?.monthName
      ? `${response.countryPeriods[scope].monthName} '${String(response.countryPeriods[scope].year).slice(-2)}`
      : `${response.monthName} '${String(response.year).slice(-2)}`,
    comparisonPeriod,
  };
}
