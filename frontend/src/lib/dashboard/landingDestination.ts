import { jwtDecode, type JwtPayload } from "jwt-decode";
import { ALL_PLATFORM_DEFS, platformToCountryName } from "@/lib/utils/platforms";

const LIVE_DASHBOARD_PATH = /^\/live-dashboard\/(?:global|us|uk|ca|de)\/(?:[a-z]+\/\d{4}|NA\/NA)$/i;

function getSessionRouteKey(token: string | null) {
  if (!token) return null;
  try {
    const { user_id, member_id, exp } = jwtDecode<JwtPayload & { user_id?: number; member_id?: number }>(token);
    if (!user_id || !exp || exp * 1000 <= Date.now()) return null;
    return `landing-dashboard:${user_id}:${member_id ?? "owner"}`;
  } catch {
    return null;
  }
}

export function rememberLandingDashboard(pathname: string, token: string | null) {
  if (!LIVE_DASHBOARD_PATH.test(pathname)) return;
  const key = getSessionRouteKey(token);
  if (!key) return;
  try {
    sessionStorage.setItem(key, pathname);
  } catch {
    // The landing link can use the current marketplace when session storage is unavailable.
  }
}

export function getLandingDestination(token: string | null) {
  const key = getSessionRouteKey(token);
  if (!key) return "/signin";

  let country = "global";
  try {
    const dashboard = sessionStorage.getItem(key);
    if (dashboard && LIVE_DASHBOARD_PATH.test(dashboard)) return dashboard;
  } catch {
    // Fall back to the current reporting period.
  }
  try {
    const selectedPlatform = localStorage.getItem("selectedPlatform");
    const platform = ALL_PLATFORM_DEFS.find(({ id }) => id === selectedPlatform);
    if (platform) country = platformToCountryName(platform.id);
  } catch {
    // Use the global dashboard when the marketplace is unavailable.
  }
  const now = new Date();
  return `/live-dashboard/${country}/${now.toLocaleString("en-US", { month: "long" })}/${now.getFullYear()}`;
}
