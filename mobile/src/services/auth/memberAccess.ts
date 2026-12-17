import type { MtdView } from "../dashboard/dashboardApi";
import type { User } from "./AuthContext";

const countryViews: Record<string, MtdView> = { UK: "uk", US: "us", CA: "ca" };

export function memberCountryAccess(user: User | null): Record<string, string[]> {
  if (!user?.is_member) return {};
  const access = user.country_access;
  const stored = access && typeof access === "object" && !Array.isArray(access) ? Object.entries(access) : [];
  const entries = stored.length ? stored : (user.countries ?? []).map((country) => [country, user.modules ?? []] as const);
  return Object.fromEntries(entries
    .filter(([country, modules]) => countryViews[String(country).toUpperCase()] && Array.isArray(modules) && modules.length > 0)
    .map(([country, modules]) => [String(country).toUpperCase(), modules.map(String)]));
}

export function memberDashboardViews(user: User | null): MtdView[] {
  const allowed = memberCountryAccess(user);
  return (["uk", "us", "ca"] as MtdView[]).filter((view) => Boolean(allowed[view.toUpperCase()]?.length));
}
