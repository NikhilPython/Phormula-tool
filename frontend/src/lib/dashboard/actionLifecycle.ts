import type { DashboardActionItem } from "@/components/dashboard/DashboardActionItemsTab";

export type ActionStatus = "Action Taken" | "Action Resolved";
export type ActionStatusEntry = { item: DashboardActionItem; status: ActionStatus; updatedAt: number };
export type ActionHistory = Record<string, ActionStatusEntry>;

function matchesAction(previous: DashboardActionItem, current: DashboardActionItem) {
  if (previous.id === current.id) return true;
  const previousGroup = previous.id.match(/^new-skus-(uk|us|ca)-/)?.[0];
  return Boolean(previousGroup && current.id.startsWith(previousGroup) &&
    previous.affected_skus?.some((sku) => current.affected_skus?.includes(sku)));
}

function canVerify(item: DashboardActionItem, checks: Set<string>) {
  if (item.id === "fee-variance") {
    const varianceMetrics = item.metrics.filter(({ label }) => label.endsWith(" variance"));
    return varianceMetrics.length > 0 && varianceMetrics.every(({ label }) => checks.has(`fee-variance:${label}`));
  }
  const skuGroup = item.id.match(/^new-skus-(uk|us|ca)-/)?.[0];
  return checks.has(skuGroup ? skuGroup.slice(0, -1) : item.id);
}

export function reconcileActionHistory(history: ActionHistory, items: DashboardActionItem[], verified: string[], checkedAt: number, now: number) {
  let next = history;
  const checks = new Set(verified);
  for (const [id, entry] of Object.entries(history)) {
    if (entry.updatedAt > checkedAt) continue;
    const active = items.some((item) => matchesAction(entry.item, item));
    if (entry.status === "Action Taken" && !active && canVerify(entry.item, checks)) {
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
