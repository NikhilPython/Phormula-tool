/** Apply report rounding and accept lower FBA charges as discounts.
 * Source ledger amounts and independent rate-card estimates remain unchanged.
 */
export function reconcileFbaAmounts(
  applicable: number | null,
  charged: number | null,
  units = 1,
) {
  // A zero applicable fee is outside the FBA comparison. Do not count a
  // ledger charge for that row as a fee or a recoverable overcharge.
  if (applicable === 0) {
    return { applicable: 0, charged: 0, difference: 0 };
  }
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
    applicable: roundingMatch ? charged : applicable,
    charged,
    difference: roundingMatch ? 0 : differenceCents / 100,
  };
}
