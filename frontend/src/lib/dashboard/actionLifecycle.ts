import type { DashboardActionItem } from "@/components/dashboard/DashboardActionItemsTab";
import { CM2_MARGIN_ACTION_ID, DEFAULT_ACTION_THRESHOLDS, getCm2MarginThreshold, type ThresholdObservations } from "./actionThresholds";

export type ActionStatus = "Action Taken" | "Action Resolved";
export type ActionStatusEntry = { item: DashboardActionItem; status: ActionStatus; updatedAt: number };
export type ActionHistory = Record<string, ActionStatusEntry>;

function matchesAction(previous: DashboardActionItem, current: DashboardActionItem) {
  if (previous.id === current.id) return true;
  const previousGroup = previous.id.match(/^new-skus-(uk|us|ca)-/)?.[0];
  return Boolean(previousGroup && current.id.startsWith(previousGroup) &&
    previous.affected_skus?.some((sku) => current.affected_skus?.includes(sku)));
}

const ORIGINAL_DEFAULTS: Record<string, number> = {
  "ads-efficiency": DEFAULT_ACTION_THRESHOLDS.tacos_percent,
  "promotional-rebates": DEFAULT_ACTION_THRESHOLDS.promotional_rebate_percent,
  "high-return-rate": DEFAULT_ACTION_THRESHOLDS.return_rate_percent,
};

function canVerify(item: DashboardActionItem, checks: Set<string>, observations: ThresholdObservations) {
  if (item.id === CM2_MARGIN_ACTION_ID) {
    const margin = observations[item.id];
    const threshold = getCm2MarginThreshold(item.triggerThresholds?.[item.id]);
    return checks.has(item.id) && Number.isFinite(margin) && margin >= threshold;
  }
  const cleared = (key: string, defaultThreshold?: number, exclusive = false) => {
    if (!checks.has(key)) return false;
    const savedThreshold = item.triggerThresholds?.[key];
    const original = savedThreshold ?? defaultThreshold;
    const reading = observations[key];
    if (original === undefined || !Number.isFinite(reading)) return savedThreshold === undefined;
    return reading === 0 || (exclusive ? reading <= original : reading < original);
  };
  if (item.id === "fee-variance") {
    const varianceMetrics = item.metrics.filter(({ label }) => label.endsWith(" variance"));
    return varianceMetrics.length > 0 && varianceMetrics.every(({ label }) =>
      cleared(`fee-variance:${label}`, DEFAULT_ACTION_THRESHOLDS.fee_variance_percent)
    );
  }
  const skuGroup = item.id.match(/^new-skus-(uk|us|ca)-/)?.[0];
  return cleared(skuGroup ? skuGroup.slice(0, -1) : item.id, ORIGINAL_DEFAULTS[item.id], item.id === "high-return-rate");
}

export function reconcileActionHistory(history: ActionHistory, items: DashboardActionItem[], verified: string[], checkedAt: number, now: number, observations: ThresholdObservations = {}) {
  let next = history;
  const checks = new Set(verified);
  for (const [id, entry] of Object.entries(history)) {
    if (entry.updatedAt > checkedAt) continue;
    const active = items.some((item) => matchesAction(entry.item, item));
    if (entry.status === "Action Taken" && !active && canVerify(entry.item, checks, observations)) {
      if (next === history) next = { ...history };
      next[id] = { ...entry, status: "Action Resolved", updatedAt: now };
    } else if (entry.status === "Action Resolved" && active) {
      if (next === history) next = { ...history };
      delete next[id];
    }
  }
  return next;
}

export function markActionTaken(history: ActionHistory, item: DashboardActionItem, taken: boolean, now: number) {
  const next = { ...history };
  for (const [id, entry] of Object.entries(history)) {
    if (matchesAction(entry.item, item)) delete next[id];
  }
  if (taken) next[item.id] = { item, status: "Action Taken", updatedAt: now };
  return next;
}

export function displayActionHistory(items: DashboardActionItem[], history: ActionHistory) {
  const entries = Object.values(history).sort((a, b) => b.updatedAt - a.updatedAt);
  const taken = entries.filter((entry) => entry.status === "Action Taken");
  const resolvedItems = entries.filter((entry) => entry.status === "Action Resolved")
    .map(({ item, status, updatedAt }) => ({ ...item, status, statusUpdatedAt: updatedAt }));
  const activeItems = items.filter((item) => !resolvedItems.some((resolved) => matchesAction(resolved, item))).map((item) => {
    const matching = taken.find((entry) => matchesAction(entry.item, item));
    return matching ? { ...item, status: matching.status, statusUpdatedAt: matching.updatedAt } : item;
  });
  for (const entry of taken) {
    if (!items.some((item) => matchesAction(entry.item, item))) {
      activeItems.push({ ...entry.item, status: entry.status, statusUpdatedAt: entry.updatedAt });
    }
  }
  return { items: activeItems, resolvedItems };
}
