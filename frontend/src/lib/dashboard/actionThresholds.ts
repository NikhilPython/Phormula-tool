import { API_BASE } from "@/config/env";

export const CHARGE_BASELINE_OPTIONS = {
  current_year: "Current year average",
  last_12_months: "Last 12 months average",
  last_6_months: "Last 6 months average",
} as const;
export type ChargeBaseline = keyof typeof CHARGE_BASELINE_OPTIONS;

export const DEFAULT_ACTION_THRESHOLDS = {
  tacos_percent: 20,
  promotional_rebate_percent: 5,
  fee_variance_percent: 5,
  return_rate_percent: 2,
  cm2_margin_percent: 0,
  charge_baseline: "current_year" as ChargeBaseline,
};

export type ActionThresholds = typeof DEFAULT_ACTION_THRESHOLDS;
export type ThresholdObservations = Record<string, number>;
export const CM2_MARGIN_ACTION_ID = "negative-profit-skus";

export function getCm2MarginThreshold(value: number | string | null | undefined) {
  const percent = Number(value);
  return Number.isFinite(percent) && percent >= 0 && percent <= 100
    ? percent : DEFAULT_ACTION_THRESHOLDS.cm2_margin_percent;
}

export const ACTION_THRESHOLD_MARKETS = {
  us: { name: "United States", flag: "US" },
  uk: { name: "United Kingdom", flag: "GB" },
  ca: { name: "Canada", flag: "CA" },
  global: { name: "Global", flag: null },
};
export type ActionThresholdMarket = keyof typeof ACTION_THRESHOLD_MARKETS;

export function normalizeActionThresholdMarket(country: string): ActionThresholdMarket | null {
  const key = country.toLowerCase() === "canada" ? "ca" : country.toLowerCase();
  return Object.hasOwn(ACTION_THRESHOLD_MARKETS, key) ? key as ActionThresholdMarket : null;
}

export function getActionThresholdsHref(country: string, month: string, year: string, edit: boolean) {
  const displayMonth = month.charAt(0).toUpperCase() + month.slice(1).toLowerCase();
  const query = new URLSearchParams({ tab: "settings_configuration" });
  if (edit) query.set("edit", "thresholds");
  return `/objectives-targets/${encodeURIComponent(country)}/${encodeURIComponent(displayMonth)}/${encodeURIComponent(year)}?${query}#action-item-thresholds`;
}

export async function requestActionThresholds(country: ActionThresholdMarket, signal: AbortSignal, thresholds?: ActionThresholds) {
  const token = localStorage.getItem("jwtToken");
  const response = await fetch(`${API_BASE}/dashboard/action-item-thresholds/${country}`, {
    method: thresholds ? "PUT" : "GET",
    headers: {
      Authorization: `Bearer ${token ?? ""}`,
      ...(thresholds ? { "Content-Type": "application/json" } : {}),
    },
    body: thresholds ? JSON.stringify({ thresholds }) : undefined,
    cache: "no-store",
    signal,
  });
  const data = await response.json().catch(() => null);
  if (!response.ok || !data?.thresholds || !data?.defaults) {
    throw new Error(data?.error || "Could not load or save alert thresholds.");
  }
  return {
    thresholds: { ...DEFAULT_ACTION_THRESHOLDS, ...data.thresholds } as ActionThresholds,
    defaults: { ...DEFAULT_ACTION_THRESHOLDS, ...data.defaults } as ActionThresholds,
  };
}
