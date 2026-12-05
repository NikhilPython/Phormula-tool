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
