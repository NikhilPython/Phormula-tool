import { API_BASE } from "@/config/env";

export const DEFAULT_ACTION_THRESHOLDS = {
  tacos_percent: 20,
  promotional_rebate_percent: 5,
  fee_variance_percent: 5,
  return_rate_percent: 2,
};

export type ActionThresholds = typeof DEFAULT_ACTION_THRESHOLDS;
export type ThresholdObservations = Record<string, number>;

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

export function getActionThresholdsHref(country: string, month: string, year: string) {
  const displayMonth = month.charAt(0).toUpperCase() + month.slice(1).toLowerCase();
  return `/objectives-targets/${encodeURIComponent(country)}/${encodeURIComponent(displayMonth)}/${encodeURIComponent(year)}?tab=settings_configuration#action-item-thresholds`;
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
  return data as { thresholds: ActionThresholds; defaults: ActionThresholds };
}
