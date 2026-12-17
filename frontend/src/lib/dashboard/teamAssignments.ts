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

export function actionItemDestination(item: DashboardActionItem, scope: AssignmentScope) {
  const country = encodeURIComponent(scope.country);
  const month = encodeURIComponent(scope.month.charAt(0).toUpperCase() + scope.month.slice(1).toLowerCase());
  const route = [country, month, encodeURIComponent(scope.year)].join("/");
  const origin = "https://dashboard.invalid";
  const explicit = item.actionHref?.startsWith("/") && !item.actionHref.startsWith("//")
    ? new URL(item.actionHref, origin)
    : null;
  let destination = explicit?.origin === origin ? explicit : null;

  if (!destination) {
    if (!country || !month || !scope.year) return null;
    if (item.id === "dispatch-required") {
      destination = new URL("/inventory-forecast/" + route + "#dispatch", origin);
    } else if (item.id === "fee-variance" || item.id === "referral-fee-variance") {
      destination = new URL("/expense-reconciliation/" + route, origin);
    } else if (item.id.startsWith("new-skus-")) {
      destination = new URL("/objectives-targets/" + route + "?tab=settings_configuration", origin);
    } else if (item.category === "Inventory & Dispatch") {
      destination = new URL("/live-dashboard/" + route + "#inventory-insights", origin);
    } else if (item.category !== "Custom") {
      destination = new URL("/live-dashboard/" + route + "#pnl-mtd", origin);
    } else {
      return null;
    }
  }

  const params = destination.searchParams;
  params.set("actionItem", item.id);
  if (item.id === CM2_MARGIN_ACTION_ID) {
    params.set("cm2MarginThreshold", String(getCm2MarginThreshold(item.triggerThresholds?.[item.id])));
  }
  const skus = Array.from(new Set(item.affected_skus?.map((sku) => sku.trim()).filter(Boolean)));
  const products = Array.from(new Set(item.affected_products?.map((product) => product.trim()).filter(Boolean)));
  if (skus.length) params.set("skus", skus.join(","));
  if (products.length) params.set("products", products.join("|"));
  return destination.pathname + destination.search + destination.hash;
}
