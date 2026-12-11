import type { DashboardActionItem } from "@/components/dashboard/DashboardActionItemsTab";
import { buildReferralFeeDetails } from "../excel/exportCurrentInventoryExcel";
import { getExpenseFeeReportInputs, isGrandTotalLabel, type ExpenseFeeReport } from "../expenseFeeReport";
import { DEFAULT_ACTION_THRESHOLDS, type ThresholdObservations } from "./actionThresholds";

const CURRENCY_SYMBOLS: Record<string, string> = { USD: "$", GBP: "£", CAD: "CA$", EUR: "€", INR: "₹" };

function amountInCents(value: unknown) {
  if (value == null || String(value).trim() === "") return null;
  const amount = Number(String(value).replace(/[, ]+/g, ""));
  return Number.isFinite(amount) ? Math.round(amount * 100) : null;
}

export function buildReconciledFeeAction(report: ExpenseFeeReport, currency: string, configuredThreshold?: number) {
  const inputs = getExpenseFeeReportInputs(report);
  const grandTotal = inputs.netFeeRows.find((row) => isGrandTotalLabel(row.sku));
  const details = buildReferralFeeDetails(inputs);
  const hasCompleteFbaDetails = details.exportedOrderRows.length > 0 && details.exportedOrderRows.every(
    (row) => typeof row[15] === "number" && typeof row[16] === "number"
  ) && (!Array.isArray(report.verified_fee_variance_checks) ||
    report.verified_fee_variance_checks.includes("fee-variance:FBA fees variance"));

  const fees = [
    {
      label: "Referral fees",
      charged: amountInCents(grandTotal?.selling_fees),
      applicable: amountInCents(details.hasNetFees ? details.referralTotal.applicable : grandTotal?.answer),
    },
    {
      label: "FBA fees",
      charged: hasCompleteFbaDetails ? amountInCents(details.total.charged) : null,
      applicable: hasCompleteFbaDetails ? amountInCents(details.total.applicable) : null,
    },
  ];
  const threshold = configuredThreshold ?? report.fee_variance_threshold_percent ?? DEFAULT_ACTION_THRESHOLDS.fee_variance_percent;
  const code = currency.toUpperCase();
  const symbol = CURRENCY_SYMBOLS[code] ?? `${code} `;
  const formatMoney = (cents: number) => `${symbol}${(cents / 100).toLocaleString("en-US", { maximumFractionDigits: 0 })}`;
  const metrics: DashboardActionItem["metrics"] = [];
  const affectedFees: string[] = [];
  const amountMetrics: DashboardActionItem["metrics"] = [];
  const checks: string[] = [];
  const observations: ThresholdObservations = {};
  const triggerThresholds: Record<string, number> = {};
  for (const { label, charged, applicable } of fees) {
    if (charged === null || applicable === null || applicable <= 0) continue;
    const key = `fee-variance:${label} variance`;
    checks.push(key);

    const chargedMagnitude = Math.abs(charged);
    const difference = chargedMagnitude - applicable;
    observations[key] = Math.abs(difference) * 100 / applicable;
    if (difference === 0 || Math.abs(difference) * 100 < applicable * threshold) continue;
    triggerThresholds[key] = threshold;

    const percent = (Math.abs(difference) * 100 / applicable).toFixed(2);
    metrics.push({ label: `${label} variance`, value: `${difference > 0 ? "+" : "-"}${percent}%` });
    if (label === "FBA fees") {
      amountMetrics.push({ label: "FBA Charged", value: formatMoney(charged) });
      amountMetrics.push({ label: "FBA Applicable", value: formatMoney(applicable) });
    }
    affectedFees.push(label);
  }
  const item: DashboardActionItem | null = affectedFees.length ? {
    id: "fee-variance",
    category: "Finance",
    priority: "Medium",
    title: "Review referral and FBA fee variance",
    reason: `Review why ${affectedFees.join(" and ")} met the ${threshold}% variance threshold.`,
    metrics: [...metrics, ...amountMetrics],
    action: "Review fees",
    triggerThresholds,
  } : null;
  return { item, checks, observations };
}
