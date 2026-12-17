import { API_BASE } from "@/config/env";
import type { DashboardActionItem } from "@/components/dashboard/DashboardActionItemsTab";
import { CM2_MARGIN_ACTION_ID, getCm2MarginThreshold } from "./actionThresholds";

export type AssignmentStatus = "Pending" | "Action Taken" | "Resolved";
export type AssignmentScope = { country: string; month: string; year: string | number; start_day?: number; end_day?: number };
export type AssignmentCommentNotification = { id: string; at: string; author_name: string; preview: string; count: number };
export type TeamAssignment = {
  id: string;
  member_id: number;
  member_name: string;
  can_act: boolean;
  can_reassign: boolean;
  can_comment: boolean;
  can_retry_email: boolean;
  assigned_by_name?: string;
  activity_updated_at: string | null;
  unread_comment: AssignmentCommentNotification | null;
  comment_updated_at: string | null;
  country: string;
  month: string;
  year: number;
  item: DashboardActionItem;
  status: AssignmentStatus;
  assigned_at: string;
  taken_at: string | null;
  resolved_at: string | null;
  seen_at: string | null;
  email_sent_at: string | null;
};
export type AssignmentMember = { id: number; name: string; email: string | null };
export type AssignmentList = { role: "owner" | "member"; assignments: TeamAssignment[] };
export type AssignmentEvent = { at: string; actor_name: string } & (
  | { type: "assigned" | "reassigned"; assignee_name: string }
  | { type: "comment"; id: string; comment: string }
  | { type: "taken" | "resolved" }
);

export function getAssignmentId(search: string) {
  const id = new URLSearchParams(search).get("assignment");
  return id && /^[a-f\d]{8}(?:-[a-f\d]{4}){3}-[a-f\d]{12}$/i.test(id) ? id : null;
}

export function getAssignmentSignInRedirect(destination: string | null) {
  if (!destination) return null;
  const [path, search] = destination.split("?", 2);
  if (!/^\/live-dashboard\/(us|uk|ca|global)\/[a-z]+\/\d{4}$/i.test(path)) return null;
  const id = getAssignmentId(search?.split("#", 1)[0] ?? "");
  return id ? `${path}?assignment=${id}#business-scenario` : null;
}

export function formatAssignmentDate(value: string) {
  return new Intl.DateTimeFormat("en-GB", { dateStyle: "medium", timeStyle: "short" }).format(new Date(value));
}
export const assignmentStatusStyle: Record<AssignmentStatus, string> = {
  Pending: "bg-amber-50 text-amber-800 dark:bg-amber-950 dark:text-amber-200",
  "Action Taken": "bg-sky-50 text-sky-800 dark:bg-sky-950 dark:text-sky-200",
  Resolved: "bg-emerald-50 text-emerald-800 dark:bg-emerald-950 dark:text-emerald-200",
};

export async function assignmentRequest<T>(path = "", options: RequestInit = {}, token?: string): Promise<T> {
  const auth = token ?? localStorage.getItem("jwtToken");
  if (!auth) throw new Error("Sign in to access assigned action items.");
  const headers = new Headers(options.headers);
  headers.set("Authorization", `Bearer ${auth}`);
  if (options.body) headers.set("Content-Type", "application/json");
  const response = await fetch(`${API_BASE}/dashboard/action-assignments${path}`, { ...options, headers, cache: "no-store" });
  if (response.status === 204) return undefined as T;
  const body = await response.json().catch(() => null);
  if (!response.ok || !body) throw new Error(body?.error || "Could not access assigned action items.");
  return body as T;
}

export function updateMemberAssignment(id: string, operation: "seen" | "take", signal?: AbortSignal) {
  return assignmentRequest<{ assignment: TeamAssignment }>(`/${id}`, {
    method: "PATCH", signal, keepalive: operation === "seen", body: JSON.stringify({ operation }),
  });
}

export function matchesAssignment(assignment: TeamAssignment, item: DashboardActionItem, scope: AssignmentScope) {
  if (!isAssignmentInScope(assignment, scope)) return false;
  if (assignment.item.id === item.id) return true;
  const skuGroup = assignment.item.id.match(/^new-skus-(uk|us|ca)-/)?.[0];
  return Boolean(skuGroup && item.id.startsWith(skuGroup) &&
    assignment.item.affected_skus?.some((sku) => item.affected_skus?.includes(sku)));
}

export function isAssignmentInScope(assignment: TeamAssignment, scope: AssignmentScope) {
  return assignment.country === scope.country.toLowerCase() && assignment.month === scope.month.toLowerCase() && assignment.year === Number(scope.year);
}

export function isAssignmentVisibleInDashboard(assignment: TeamAssignment, scope: AssignmentScope) {
  if (scope.country.toLowerCase() === "global" && assignment.item.category === "Custom") {
    return assignment.month === scope.month.toLowerCase() && assignment.year === Number(scope.year);
  }
  return isAssignmentInScope(assignment, scope);
}

export function addCm2ThresholdParam(params: URLSearchParams, item: DashboardActionItem) {
  if (item.id === CM2_MARGIN_ACTION_ID) {
    params.set("cm2MarginThreshold", String(getCm2MarginThreshold(item.triggerThresholds?.[item.id])));
  }
}

export function assignedActionDestination(item: DashboardActionItem, scope: AssignmentScope) {
  if (item.actionHref?.startsWith("/") && !item.actionHref.startsWith("//")) return item.actionHref;
  const country = encodeURIComponent(scope.country);
  const month = encodeURIComponent(scope.month.charAt(0).toUpperCase() + scope.month.slice(1).toLowerCase());
  const route = `${country}/${month}/${encodeURIComponent(scope.year)}`;
  const params = new URLSearchParams({ actionItem: item.id });
  addCm2ThresholdParam(params, item);
  if (item.affected_skus?.length) params.set("skus", Array.from(new Set(item.affected_skus)).join(","));
  if (item.affected_products?.length) params.set("products", Array.from(new Set(item.affected_products)).join("|"));
  if (item.id === "dispatch-required") return `/inventory-forecast/${route}?${params}#dispatch`;
  const section = item.category === "Inventory & Dispatch" ? "inventory-insights" : "pnl-mtd";
  return `/live-dashboard/${route}?${params}#${section}`;
}
