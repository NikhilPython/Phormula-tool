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

type FbaUnitInsight = {
  status: "clear" | "low" | "review" | "action";
  overcharged_amount: number;
  units_to_review: number;
  total_units: number;
  accurate_units: number;
  undercharged_units: number;
  needs_data_units: number;
  accurate_unit_variance: number;
  overcharged_unit_variance: number;
  undercharged_unit_variance: number;
  overcharge_rate_pct: number;
  affected_units_pct: number;
  accurate_units_pct: number;
  net_variance: number;
};

/** Summarize the same reconciled unit rows used by every report sheet.
 * Columns 15–18 contain net applicable, charged, difference, and FBA status.
 * Do not re-read gross ledger fees here or turn signed credits into charges.
 */
export function summarizeFbaUnitRows(rows: readonly (readonly unknown[])[]): FbaUnitInsight {
  const isNumber = (value: unknown): value is number =>
    typeof value === "number" && Number.isFinite(value);
  let totalUnits = 0, accurateUnits = 0, overchargedUnits = 0, underchargedUnits = 0, missingUnits = 0;
  let applicableCents = 0, overchargedCents = 0, underchargedCents = 0;
  let comparableRows = 0;
  for (const row of rows) {
    const units = isNumber(row[4]) ? Math.max(0, Math.round(row[4])) : 0;
    totalUnits += units;
    if (!isNumber(row[15]) || !isNumber(row[16]) || !isNumber(row[17])) {
      missingUnits += units;
      continue;
    }
    comparableRows++;
    applicableCents += Math.round(row[15] * 100);
    const differenceCents = Math.round(row[17] * 100);
    if (differenceCents > 0) {
      overchargedUnits += units;
      overchargedCents += differenceCents;
    } else if (differenceCents < 0) {
      underchargedUnits += units;
      underchargedCents += differenceCents;
    } else {
      accurateUnits += units;
    }
  }
  const overchargeRate = applicableCents > 0 ? overchargedCents / applicableCents * 100
    : overchargedCents > 0 ? 100 : 0;
  const percent = (units: number) => comparableRows && totalUnits
    ? Math.round(units / totalUnits * 10000) / 100 : Number.NaN;
  return {
    status: overchargedCents <= 1 ? "clear" : overchargeRate <= 2 ? "low"
      : overchargeRate <= 5 ? "review" : "action",
    overcharged_amount: comparableRows ? overchargedCents / 100 : Number.NaN,
    units_to_review: comparableRows ? overchargedUnits : Number.NaN,
    total_units: totalUnits,
    accurate_units: accurateUnits,
    undercharged_units: underchargedUnits,
    needs_data_units: missingUnits,
    accurate_unit_variance: 0,
    overcharged_unit_variance: overchargedCents / 100,
    undercharged_unit_variance: underchargedCents / 100,
    overcharge_rate_pct: comparableRows ? Math.round(overchargeRate * 100) / 100 : Number.NaN,
    affected_units_pct: percent(overchargedUnits),
    accurate_units_pct: percent(accurateUnits),
    net_variance: comparableRows ? (overchargedCents + underchargedCents) / 100 : Number.NaN,
  };
}
