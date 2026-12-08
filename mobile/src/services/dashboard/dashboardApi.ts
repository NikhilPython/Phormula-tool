import { API_BASE_URL } from "../../constants/config";

export type MtdView = "global" | "uk" | "us" | "ca";

export type MtdDashboardApiResponse = {
  transactions: Record<string, any>;
  liveBi: Record<string, any> | null;
  previousSkuwiseGlobalData?: Record<string, any> | null;
  targetSummary: Record<string, any> | null;
  liveBiError: string | null;
  targetError: string | null;
  asOf: string;
  monthName: string;
  year: number;
};

type SavedDashboardResult = {
  response: MtdDashboardApiResponse;
  payload: Record<string, any>;
  updatedAt: string | null;
};

function datePartsFor(timeZone: string) {
  const parts = new Intl.DateTimeFormat("en-GB", {
    timeZone,
    year: "numeric",
    month: "2-digit",
    day: "2-digit",
  }).formatToParts(new Date());
  const get = (type: string) => parts.find((part) => part.type === type)?.value ?? "0";
  const year = Number(get("year"));
  const month = Number(get("month"));
  const day = Number(get("day"));

  return {
    year,
    month,
    day,
    asOf: `${year}-${String(month).padStart(2, "0")}-${String(day).padStart(2, "0")}`,
    monthName: new Intl.DateTimeFormat("en-US", { timeZone, month: "long" }).format(new Date()),
  };
}

async function getJson(url: URL, token: string, signal?: AbortSignal) {
  const response = await fetch(url.toString(), {
    method: "GET",
    headers: {
      Accept: "application/json",
      Authorization: `Bearer ${token}`,
    },
    signal,
  });
  const payload = await response.json().catch(() => null);

  if (!response.ok || payload?.success === false) {
    throw new Error(payload?.error || `Dashboard request failed (${response.status})`);
  }

  return payload ?? {};
}

function dashboardScope(view: MtdView) {
  const region = view === "us" ? "US" : view === "uk" ? "UK" : view === "ca" ? "CA" : "Global";
  const period = datePartsFor(
    view === "us" ? "America/Los_Angeles" : view === "uk" ? "Europe/London" : view === "ca" ? "America/Toronto" : "Asia/Kolkata",
  );
  return {
    region,
    period,
    params: {
      country: view,
      platform: view === "us" ? "amazon-us" : view === "uk" ? "amazon-uk" : view === "ca" ? "amazon-ca" : "global",
      region,
      month: String(period.month),
      year: String(period.year),
    },
  };
}

/** Mirrors the web sidebar: Global is always available; Amazon countries require a connection. */
export async function fetchAvailableMtdViews(token: string, signal?: AbortSignal): Promise<MtdView[]> {
  const result = await getJson(new URL(`${API_BASE_URL}/amazon_api/connections`), token, signal);
  const marketplaceIds = new Set(
    (Array.isArray(result?.connections) ? result.connections : [])
      .map((connection: Record<string, any>) => String(connection?.marketplace_id ?? "")),
  );
  const views: MtdView[] = ["global"];
  if (marketplaceIds.has("A1F83G8C2ARO7P")) views.push("uk");
  if (marketplaceIds.has("ATVPDKIKX0DER")) views.push("us");
  if (marketplaceIds.has("A2EUQ1WTGCTBG2")) views.push("ca");
  return views;
}

async function fetchSavedSnapshot(
  view: MtdView,
  token: string,
  signal?: AbortSignal,
): Promise<SavedDashboardResult> {
  const { period, params } = dashboardScope(view);
  const url = new URL(`${API_BASE_URL}/amazon_api/live-dashboard/save`);
  Object.entries(params).forEach(([key, value]) => url.searchParams.set(key, value));
  const result = await getJson(url, token, signal);
  const payload = result?.data?.payload;
  if (!result?.found || !payload || typeof payload !== "object") {
    throw new Error("No saved dashboard snapshot is available yet. Open the web dashboard once to create it, then refresh here.");
  }

  const transactions = payload.data && typeof payload.data === "object" ? payload.data : {};
  const liveBi = payload.liveBiPayload && typeof payload.liveBiPayload === "object"
    ? payload.liveBiPayload
    : null;
  const targetSummary = payload.targetSummaries?.[view] ?? null;

  return {
    payload,
    updatedAt: result?.data?.updated_at ?? result?.data?.created_at ?? null,
    response: {
      transactions,
      liveBi,
      previousSkuwiseGlobalData: payload.previousSkuwiseGlobalData ?? null,
      targetSummary: targetSummary ? { data: targetSummary } : null,
      liveBiError: liveBi ? null : "Saved dashboard has no MTD trend data.",
      targetError: targetSummary ? null : "Saved dashboard has no sales target data.",
      asOf: period.asOf,
      monthName: period.monthName,
      year: period.year,
    },
  };
}

async function postJson(url: URL, token: string, body: Record<string, unknown>, signal?: AbortSignal) {
  const response = await fetch(url.toString(), {
    method: "POST",
    headers: {
      Accept: "application/json",
      "Content-Type": "application/json",
      Authorization: `Bearer ${token}`,
    },
    body: JSON.stringify(body),
    signal,
  });
  const payload = await response.json().catch(() => null);
  if (!response.ok && !(response.status === 409 && payload?.refresh_id)) {
    throw new Error(payload?.error || `Dashboard refresh failed (${response.status})`);
  }
  return payload ?? {};
}

function wait(ms: number, signal?: AbortSignal) {
  return new Promise<void>((resolve, reject) => {
    if (signal?.aborted) return reject(new Error("Refresh cancelled."));
    const onAbort = () => {
      clearTimeout(timer);
      reject(new Error("Refresh cancelled."));
    };
    const timer = setTimeout(() => {
      signal?.removeEventListener("abort", onAbort);
      resolve();
    }, ms);
    signal?.addEventListener("abort", onAbort, { once: true });
  });
}

/** Uses the same durable country refresh worker as DashboardClient, then reloads its saved snapshot. */
export async function refreshSavedMtdDashboard(
  view: MtdView,
  token: string,
  signal?: AbortSignal,
): Promise<SavedDashboardResult> {
  if (view === "global" || view === "ca") {
    // DashboardClient builds Global and CA snapshots in the browser. Mobile
    // reloads their published snapshots through the same /save contract.
    return fetchSavedSnapshot(view, token, signal);
  }

  const { params } = dashboardScope(view);
  const startUrl = new URL(`${API_BASE_URL}/amazon_api/live-dashboard/refresh/background`);
  const started = await postJson(startUrl, token, params, signal);
  const refreshId = String(started?.refresh_id ?? "");
  if (!refreshId) throw new Error("Dashboard refresh did not return a run ID.");

  const statusUrl = new URL(`${API_BASE_URL}/amazon_api/live-dashboard/refresh`);
  Object.entries(params).forEach(([key, value]) => statusUrl.searchParams.set(key, value));
  const startedAt = Date.now();
  while (Date.now() - startedAt < 90 * 60 * 1000) {
    if (signal?.aborted) throw new Error("Refresh cancelled.");
    await wait(3000, signal);
    const status = await getJson(statusUrl, token, signal);
    if (String(status?.refresh_id ?? "") !== refreshId) continue;
    if (status.status === "failed") {
      throw new Error(status.error || "Dashboard refresh failed.");
    }
    if (status.status === "completed") {
      const saved = await fetchSavedSnapshot(view, token, signal);
      if (saved.payload.refreshRunId && saved.payload.refreshRunId !== refreshId) {
        throw new Error("A newer dashboard snapshot replaced this refresh. Pull to refresh again.");
      }
      return saved;
    }
  }
  throw new Error("Dashboard refresh is taking longer than expected. Pull to refresh again in a few minutes.");
}

export async function fetchSavedMtdDashboard(
  view: MtdView,
  token: string,
  signal?: AbortSignal,
) {
  return fetchSavedSnapshot(view, token, signal);
}
