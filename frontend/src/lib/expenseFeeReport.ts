export type FeeSummaryRow = {
  label: string;
  units: number;
  sales: number;
  refFeesApplicable: number;
  refFeesCharged: number;
  overcharged: number;
};

export const toNumberSafe = (v: any): number => {
  if (v === null || v === undefined) return 0;
  if (typeof v === "number") return v;
  const num = Number(String(v).replace(/[, ]+/g, ""));
  return Number.isNaN(num) ? 0 : num;
};

export const getNetSales = (r: any): number => {
  const net = toNumberSafe(r?.net_sales_total_value);
  if (net) return net;
  const skuNet = toNumberSafe(r?.net_sales);
  if (skuNet) return skuNet;
  return toNumberSafe(r?.product_sales ?? r?.sales);
};

const hasNumericValue = (v: any): boolean => {
  if (v === null || v === undefined) return false;
  if (typeof v === "string" && v.trim() === "") return false;
  return !Number.isNaN(Number(String(v).replace(/[, ]+/g, "")));
};

export const getDisplayUnits = (r: any): number => {
  if (hasNumericValue(r?.total_quantity)) return toNumberSafe(r.total_quantity);
  const quantity = toNumberSafe(r?.quantity);
  if (hasNumericValue(r?.return_quantity)) {
    return Math.max(quantity - toNumberSafe(r.return_quantity), 0);
  }
  return quantity;
};

export const getChargedReferralFees = (r: any): number => {
  // Amazon stores selling/referral fees as negative ledger entries. The UI
  // compares fee magnitudes, matching the backend reconciliation calculation.
  return Math.abs(toNumberSafe(r?.selling_fees));
};

export const isGrandTotalLabel = (label: any): boolean =>
  String(label ?? "").trim().toLowerCase() === "grand total";

export const scaleIntegerBreakdown = (values: number[], target: number): number[] => {
  const roundedTarget = Math.round(toNumberSafe(target));
  const sourceTotal = values.reduce((sum, value) => sum + toNumberSafe(value), 0);

  if (!roundedTarget || !sourceTotal || Math.round(sourceTotal) === roundedTarget) {
    return values.map((value) => Math.round(toNumberSafe(value)));
  }

  const scaled = values.map((value) => (toNumberSafe(value) * roundedTarget) / sourceTotal);
  const floors = scaled.map((value) => Math.floor(value));
  let remainder = roundedTarget - floors.reduce((sum, value) => sum + value, 0);

  const order = scaled
    .map((value, index) => ({ index, fraction: value - Math.floor(value) }))
    .sort((a, b) => b.fraction - a.fraction);

  for (const item of order) {
    if (remainder <= 0) break;
    floors[item.index] += 1;
    remainder -= 1;
  }

  return floors;
};

const scaleMoneyBreakdown = (values: number[], target: number): number[] => {
  const sourceTotal = values.reduce((sum, value) => sum + toNumberSafe(value), 0);
  const targetValue = toNumberSafe(target);

  if (!targetValue || !sourceTotal || Math.abs(sourceTotal - targetValue) < 0.005) {
    return values.map((value) => Number(toNumberSafe(value).toFixed(2)));
  }

  const ratio = targetValue / sourceTotal;
  const scaled = values.map((value) => Number((toNumberSafe(value) * ratio).toFixed(2)));
  const residual = Number((targetValue - scaled.reduce((sum, value) => sum + value, 0)).toFixed(2));
  const adjustIndex = scaled.reduce(
    (bestIndex, value, index) => Math.abs(value) >= Math.abs(scaled[bestIndex] ?? 0) ? index : bestIndex,
    0
  );

  if (scaled.length) {
    scaled[adjustIndex] = Number((scaled[adjustIndex] + residual).toFixed(2));
  }

  return scaled;
};

type FeeRow = { [key: string]: any };

export type ExpenseFeeReport<Row extends FeeRow = FeeRow> = {
  table?: Row[];
  sku_monthly_rows?: Row[];
  sku_monthly_summary?: Row | null;
  accurate_data?: FeeRow[];
  overcharged_data?: FeeRow[];
  undercharged_data?: FeeRow[];
  no_ref_fee_data?: FeeRow[];
  fba_data?: FeeRow[];
  fee_variance_threshold_percent?: number;
  verified_fee_variance_checks?: string[];
};

export function getExpenseFeeReportInputs<Row extends FeeRow>(report: ExpenseFeeReport<Row>) {
  const netFeeRows = Array.isArray(report.table) ? report.table : [];
  const monthlyRows = Array.isArray(report.sku_monthly_rows) ? report.sku_monthly_rows : [];
  const monthlySummary = report.sku_monthly_summary && Object.keys(report.sku_monthly_summary).length
    ? report.sku_monthly_summary
    : null;
  const accurate = Array.isArray(report.accurate_data) ? report.accurate_data : [];
  const overcharged = Array.isArray(report.overcharged_data) ? report.overcharged_data : [];
  const undercharged = Array.isArray(report.undercharged_data) ? report.undercharged_data : [];
  const ordersByStatus = [
    { Category: "Overcharged" },
    ...overcharged.map((row) => ({ Category: "Overcharged", ...row })),
    {},
    { Category: "Undercharged" },
    ...undercharged.map((row) => ({ Category: "Undercharged", ...row })),
    {},
    { Category: "Accurate" },
    ...accurate.map((row) => ({ Category: "Accurate", ...row })),
  ];
  const fbaOrders = Array.isArray(report.fba_data) ? report.fba_data : [
    ...overcharged, ...undercharged, ...accurate,
    ...(Array.isArray(report.no_ref_fee_data) ? report.no_ref_fee_data : []),
  ];

  const summarySource = netFeeRows.filter((row) => {
    const sku = String(row.sku ?? "");
    return sku.startsWith("Charge -") || sku === "Grand Total";
  });
  const order = [
    "Charge - Accurate",
    "Charge - Undercharged",
    "Charge - Overcharged",
    "Charge - noreferallfee",
    "Grand Total",
  ];

  summarySource.sort((a, b) => {
    const aSku = String(a.sku ?? "");
    const bSku = String(b.sku ?? "");
    const ai = order.indexOf(aSku);
    const bi = order.indexOf(bSku);
    if (ai === -1 && bi === -1) return 0;
    if (ai === -1) return 1;
    if (bi === -1) return -1;
    return ai - bi;
  });

  const mappedSummaryRaw: FeeSummaryRow[] = summarySource.map((r) => ({
    label: String(r.sku ?? ""),
    units: Math.round(getDisplayUnits(r)),
    sales: getNetSales(r),
    refFeesApplicable: toNumberSafe(r.answer),
    refFeesCharged: getChargedReferralFees(r),
    overcharged: toNumberSafe(r.difference),
  }));

  const mappedSummary: FeeSummaryRow[] = (() => {
    if (!monthlySummary) return mappedSummaryRaw;

    const targetUnits = Math.round(getDisplayUnits(monthlySummary));
    const targetNetSales = getNetSales(monthlySummary);
    const detailRows = mappedSummaryRaw.filter((r) => !isGrandTotalLabel(r.label));
    const scaledUnits = scaleIntegerBreakdown(detailRows.map((r) => r.units), targetUnits);
    const scaledSales = scaleMoneyBreakdown(detailRows.map((r) => r.sales), targetNetSales);
    let detailIndex = 0;

    return mappedSummaryRaw.map((r) => {
      if (isGrandTotalLabel(r.label)) {
        return {
          ...r,
          units: targetUnits || r.units,
          sales: targetNetSales || r.sales,
        };
      }

      const adjusted = {
        ...r,
        units: scaledUnits[detailIndex] ?? r.units,
        sales: scaledSales[detailIndex] ?? r.sales,
      };
      detailIndex += 1;
      return adjusted;
    });
  })();
  return { netFeeRows, monthlyRows, monthlySummary, ordersByStatus, fbaOrders, feeSummaryRows: mappedSummary };
}
