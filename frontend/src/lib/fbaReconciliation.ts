/** Read an estimate without treating missing pricing or non-sale fees as zero. */
export function expectedFbaFee(row: Record<string, any>): number | null {
  const raw = row.fbaanswer;
  if (raw == null || String(raw).trim() === "" || !Number.isFinite(Number(raw))) return null;
  const status = String(row.fba_estimate_status ?? "");
  if (Number(row.fba_unavailable_count) > 0 ||
      /missing_|invalid_|unsupported_|unrecognized_|dangerous_goods|non_sale_fba_charge_not_comparable/.test(status)) return null;
  const amount = Number(raw);
  const charged = Number(row.fba_fees);
  // Standard is a minimum when the MCF delivery speed was not supplied.
  // A charge above it needs its service level, rather than an overcharge claim.
  if (status.includes("mcf_2026_standard_minimum_rate_estimate") &&
      Number.isFinite(charged) && Math.round((charged - amount) * 100) >
        Math.max(Math.round(Math.abs(Number(row.fba_quantity ?? row.quantity ?? 1))), 1)) return null;
  if (amount === 0 && Number.isFinite(charged) && charged !== 0 &&
      (status === "not_fulfillment_sale" ||
       (!status && row.product_sales != null && Number(row.product_sales) === 0))) return null;
  return amount;
}

/** Apply report rounding and accept lower FBA charges as discounts.
 * Source ledger amounts and independent rate-card estimates remain unchanged.
 */
export function reconcileFbaAmounts(
  applicable: number | null,
  charged: number | null,
  units = 1,
) {
  if (applicable === null || charged === null ||
      !Number.isFinite(applicable) || !Number.isFinite(charged)) {
    return { applicable, charged, difference: null };
  }
  const differenceCents = Math.round(charged * 100) - Math.round(applicable * 100);
  const toleranceCents = Math.max(Math.round(Math.abs(units)), 1);
  const roundingMatch = Math.abs(differenceCents) <= toleranceCents;
  if (!roundingMatch && differenceCents < 0) {
    return { applicable: charged, charged, difference: 0 };
  }
  return {
    applicable,
    charged: roundingMatch ? applicable : charged,
    difference: roundingMatch ? 0 : differenceCents / 100,
  };
}
