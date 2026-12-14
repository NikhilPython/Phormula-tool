import { API_BASE } from "@/config/env";
import type { DashboardActionItem } from "@/components/dashboard/DashboardActionItemsTab";
import type { ActionThresholds, ThresholdObservations } from "./actionThresholds";
import { assignmentRequest } from "./teamAssignments";

const MONTH_NAMES = [
  "January", "February", "March", "April", "May", "June",
  "July", "August", "September", "October", "November", "December",
];
const MARKETPLACE_CURRENCIES: Record<string, string> = { uk: "GBP", ca: "CAD", canada: "CAD" };

function decodeActionItemsToken(jwt: string): { user_id?: number; member_id?: number; is_member?: boolean } | null {
  try {
    const payloadPart = jwt.split(".")[1];
    if (!payloadPart) return null;
    const base64 = payloadPart.replace(/-/g, "+").replace(/_/g, "/");
    const json = decodeURIComponent(
      atob(base64)
        .split("")
        .map((character) => "%" + character.charCodeAt(0).toString(16).padStart(2, "0"))
        .join("")
    );
    return JSON.parse(json);
  } catch {
    return null;
  }
}

export function decodeJwtUserId(jwt: string): string | null {
  const userId = decodeActionItemsToken(jwt)?.user_id;
  return userId == null ? null : String(userId);
}

export function getActionItemsCacheKey(token: string | null, scope: (string | number | null)[]) {
  const identity = token ? decodeActionItemsToken(token) : null;
  if (identity?.user_id == null || (identity.is_member && identity.member_id == null)) return null;
  return `dashboard-action-items:v1:${JSON.stringify([identity.user_id, identity.member_id ?? "owner", ...scope])}`;
}

export function readCachedActionItems(key: string): DashboardActionItem[] | null {
  try {
    const cached = JSON.parse(sessionStorage.getItem(key) ?? "null");
    return Array.isArray(cached) && cached.every((item) => typeof item?.id === "string" && Array.isArray(item.metrics))
      ? cached : null;
  } catch {
    return null;
  }
}

export function writeCachedActionItems(key: string, items: DashboardActionItem[] | null) {
  try {
    if (items === null) sessionStorage.removeItem(key);
    else sessionStorage.setItem(key, JSON.stringify(items));
  } catch {
    // The current dashboard still has its in-memory snapshot if storage is unavailable.
  }
}

export function getActionItemsHref(country: string, month: string, year: string) {
  const displayMonth = month.charAt(0).toUpperCase() + month.slice(1).toLowerCase();
  return `/live-dashboard/${encodeURIComponent(country)}/${encodeURIComponent(displayMonth)}/${encodeURIComponent(year)}#business-scenario`;
}

export function openActionItemsOnCurrentPage(event: {
  defaultPrevented: boolean;
  button: number;
  metaKey: boolean;
  ctrlKey: boolean;
  shiftKey: boolean;
  altKey: boolean;
  preventDefault(): void;
}, href: string) {
  if (event.defaultPrevented || event.button !== 0 || event.metaKey || event.ctrlKey || event.shiftKey || event.altKey) return;
  const url = new URL(href, window.location.origin);
  if (url.pathname.toLowerCase() !== window.location.pathname.toLowerCase()) return;

  event.preventDefault();
  window.history.pushState(null, "", `${window.location.pathname}${window.location.search}${url.hash}`);
  window.dispatchEvent(new CustomEvent("page-hash-navigate", {
    detail: { hash: url.hash.slice(1) },
  }));
}

type ActionItemsPayload<Inventory> = {
  items: DashboardActionItem[];
  verified_action_ids: string[];
  threshold_observations: ThresholdObservations;
  action_item_thresholds?: ActionThresholds;
  inventory_summary_overview?: Inventory;
  source_metrics?: { tacos?: unknown; ads_spend?: unknown; net_sales?: unknown };
};

export class ActionItemsRequestError extends Error {
  constructor(message: string, readonly status: number) {
    super(message);
  }
}

export async function loadDashboardActionItems<Inventory = unknown>({
  params,
  token,
  signal,
  homeCurrency = "USD",
}: {
  params: URLSearchParams;
  token: string;
  signal: AbortSignal;
  homeCurrency?: string;
}): Promise<ActionItemsPayload<Inventory>> {
  const checkedAt = Date.now();
  const headers = { Accept: "application/json", Authorization: `Bearer ${token}` };
  const options = { headers, signal, cache: "no-store" as const };
  const response = await fetch(`${API_BASE}/dashboard/action-items?${params}`, options);
  const payload = await response.json().catch(() => null);
  if (!response.ok || payload?.success === false || !Array.isArray(payload?.items)) {
    throw new ActionItemsRequestError(payload?.message || payload?.error || `Action items failed: ${response.status}`, response.status);
  }

  const items: DashboardActionItem[] = payload.items.filter((item: DashboardActionItem) =>
    item.id !== "referral-fee-variance" && item.id !== "fee-variance"
  );
  const verified = Array.isArray(payload.verified_action_ids) ? [...payload.verified_action_ids] : [];
  const observations: ThresholdObservations = { ...payload.threshold_observations };
  const identity = decodeActionItemsToken(token);
  const userId = identity?.user_id;
  const country = params.get("country_key");
  const month = params.get("month_name")?.toLowerCase();
  const year = params.get("year");
  const monthIndex = MONTH_NAMES.findIndex((name) => name.toLowerCase() === month);
  if (userId && country && year && /^\d{4}$/.test(year) && monthIndex >= 0) {
    const previousPeriod = new Date(Number(year), monthIndex - 1, 1);
    const previousMonthName = MONTH_NAMES[previousPeriod.getMonth()];
    const previousMonth = previousMonthName.toLowerCase();
    const previousYear = String(previousPeriod.getFullYear());
    const feeParams = new URLSearchParams({ country, month: previousMonth, year: previousYear });
    if (country === "global") feeParams.set("homeCurrency", homeCurrency.toLowerCase());
    const filename = `user_${userId}_${country}_${previousMonth}${previousYear}_data`.toLowerCase();
    try {
      const result = await fetch(`${API_BASE}/get_table_data/${filename}?${feeParams}`, options);
      const report = result.ok ? await result.json() : null;
      if (report && report.success !== false) {
        const { buildReconciledFeeAction } = await import("./reconciledFeeAction");
        if (signal.aborted) return { ...payload, items, verified_action_ids: verified, threshold_observations: observations };
        const currency = country === "global" ? homeCurrency : MARKETPLACE_CURRENCIES[country] ?? "USD";
        const { item, checks, observations: fees } = buildReconciledFeeAction(
          report, currency, payload.action_item_thresholds?.fee_variance_percent
        );
        verified.push(...checks);
        Object.assign(observations, fees);
        if (item) {
          items.push({
            ...item,
            reconciliationObservations: fees,
            reason: `${previousMonthName} ${previousYear}. ${item.reason}`,
            actionHref: `/expense-reconciliation/${encodeURIComponent(country)}/${MONTH_NAMES[monthIndex]}/${year}`,
          });
        }
        if (checks.length && !identity?.member_id && !identity?.is_member && (params.get("start_day") ?? "1") === "1") {
          await assignmentRequest("/fee-check", {
            method: "POST", signal,
            body: JSON.stringify({
              country, month, year, start_day: 1, end_day: params.get("end_day"),
              observations: fees, checked_at: checkedAt,
            }),
          }, token).catch(() => {});
        }
      }
    } catch {
      // The reconciliation comparison is optional when the previous report is unavailable.
    }
  }
  return { ...payload, items, verified_action_ids: verified, threshold_observations: observations };
}
