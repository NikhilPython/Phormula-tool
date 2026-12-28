import { API_BASE_URL } from "../../constants/config";

export type MtdView = "global" | "uk" | "us" | "ca";

export type MtdDashboardApiResponse = {
  snapshotView?: MtdView;
  mtdAdsSources?: {
    promotionsStage: string;
    actionTacos?: number;
    savedAdsSpendTotal?: number;
  };
  lastUpdatedAt?: string | null;
  transactions: Record<string, any>;
  liveBi: Record<string, any> | null;
  last30Bi?: Record<string, any> | null;
  previousSkuwiseGlobalData?: Record<string, any> | null;
  targetSummary: Record<string, any> | null;
  liveBiError: string | null;
  targetError: string | null;
  targetSummaries?: Record<string, Record<string, any> | null>;
  prevTargetSummaries?: Record<string, Record<string, any> | null>;
  countryPeriods?: Record<string, { asOf: string; monthName: string; year: number }>;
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
  const timeZone = view === "us" ? "America/Los_Angeles" : view === "uk" ? "Europe/London" : view === "ca" ? "America/Toronto" : "Asia/Kolkata";
  const period = datePartsFor(timeZone);
  if (view === "global") {
    // DashboardClient gets its Global month/year from the UK country clock,
    // while its Global MTD cutoff remains India time. Keep both parts aligned.
    const cachePeriod = datePartsFor("Europe/London");
    period.month = cachePeriod.month;
    period.monthName = cachePeriod.monthName;
    period.year = cachePeriod.year;
  }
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
  // The web MTD cards use the shared P&L placement and DB-backed Action Items TACoS.
  // Read only the supporting metrics; inventory_summary_only avoids resolving assignments.
  let mtdAdsSources: MtdDashboardApiResponse["mtdAdsSources"];
  if (view !== "global") {
    const layoutUrl = new URL(`${API_BASE_URL}/pnl/column-layout`);
    layoutUrl.searchParams.set("surface", "shared");
    layoutUrl.searchParams.set("country", view);
    const actionsUrl = new URL(`${API_BASE_URL}/dashboard/action-items`);
    actionsUrl.search = new URLSearchParams({
      country_key: view, month_name: period.monthName.toLowerCase(), year: String(period.year),
      start_day: "1", end_day: String(period.day), inventory_summary_only: "true",
    }).toString();
    const [layout, actions] = await Promise.all([
      getJson(layoutUrl, token, signal).catch(() => null),
      getJson(actionsUrl, token, signal).catch(() => null),
    ]);
    if (signal?.aborted) throw new Error("Dashboard request cancelled.");
    const optionalNumber = (value: unknown): number | undefined => {
      if (value == null || value === "") return undefined;
      const parsed = Number(value);
      return Number.isFinite(parsed) ? parsed : undefined;
    };
    const actionTacos = actions?.source_status?.live_mtd_bi === false
      ? undefined : optionalNumber(actions?.source_metrics?.tacos);
    mtdAdsSources = {
      promotionsStage: layout?.layout?.promotions?.stage ?? "in_net_sales",
      actionTacos: actionTacos ?? optionalNumber(payload.dashboardActionSourceMetrics?.tacos),
      savedAdsSpendTotal: optionalNumber(payload.adsSpendTotal),
    };
  }
  const targetSummary = payload.targetSummaries?.[view] ?? null;
  const refreshTimestamp = [
    // Match DashboardClient's timestamp precedence exactly.
    payload.lastUpdatedAt,
    payload.lastRefreshAt,
    payload.savedAt,
    result?.data?.updated_at,
  ].map((value) => {
    if (value === undefined || value === null || value === "") return null;
    const numeric = Number(value);
    const milliseconds = Number.isFinite(numeric) && numeric > 0
      ? numeric < 10_000_000_000 ? numeric * 1000 : numeric
      : new Date(value).getTime();
    return Number.isFinite(milliseconds) && milliseconds > 0
      ? new Date(milliseconds).toISOString()
      : null;
  }).find((value): value is string => value !== null) ?? result?.data?.created_at ?? null;

  return {
    payload,
    updatedAt: refreshTimestamp,
    response: {
      snapshotView: view,
      mtdAdsSources,
      lastUpdatedAt: refreshTimestamp,
      transactions,
      liveBi,
      last30Bi: payload.last30BiPayload ?? null,
      previousSkuwiseGlobalData: payload.previousSkuwiseGlobalData ?? null,
      targetSummary: targetSummary ? { data: targetSummary } : null,
      liveBiError: liveBi ? null : "Saved dashboard has no MTD trend data.",
      targetError: targetSummary ? null : "Saved dashboard has no sales target data.",
      targetSummaries: payload.targetSummaries ?? {},
      prevTargetSummaries: payload.prevTargetSummaries ?? {},
      countryPeriods: {
        uk: datePartsFor("Europe/London"),
        us: datePartsFor("America/Los_Angeles"),
        ca: datePartsFor("America/Toronto"),
        global: period,
      },
      asOf: period.asOf,
      monthName: period.monthName,
      year: period.year,
    },
  };
}

/** Fetches the same current/previous target summaries the web Global country toggle loads. */
export async function fetchMtdCountryTargetSummaries(view: "uk" | "us", token: string, signal?: AbortSignal) {
  const period = dashboardScope(view).period;
  const previousDate = new Date(Date.UTC(period.year, period.month - 2, 1));
  const previousMonth = new Intl.DateTimeFormat("en-US", { month: "long", timeZone: "UTC" }).format(previousDate).toLowerCase();
  const previousYear = previousDate.getUTCFullYear();
  const request = async (month: string, year: number) => {
    const url = new URL(`${API_BASE_URL}/target-summary`);
    url.searchParams.set("month", month);
    url.searchParams.set("year", String(year));
    url.searchParams.set("country", view);
    return getJson(url, token, signal);
  };
  const [current, previous] = await Promise.all([
    request(period.monthName.toLowerCase(), period.year),
    request(previousMonth, previousYear),
  ]);
  return { current: current?.data ?? null, previous: previous?.data ?? null };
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

async function postJsonWithStatus(url: URL, token: string, body: Record<string, unknown>, signal?: AbortSignal) {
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
  return { status: response.status, payload: payload ?? {} };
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

async function fetchRefreshStatus(view: MtdView, token: string, signal?: AbortSignal) {
  const { params } = dashboardScope(view);
  const url = new URL(`${API_BASE_URL}/amazon_api/live-dashboard/refresh`);
  Object.entries(params).forEach(([key, value]) => url.searchParams.set(key, value));
  return getJson(url, token, signal);
}

async function pollRefreshToCompletion(
  view: MtdView,
  token: string,
  expectedRefreshId?: string,
  signal?: AbortSignal,
  onPublishedSnapshot?: (snapshot: SavedDashboardResult) => void,
) {
  const initialStatus = await fetchRefreshStatus(view, token, signal);
  const refreshId = String(expectedRefreshId ?? initialStatus?.refresh_id ?? "");
  if (!refreshId) return null;
  const startedAt = Date.now();
  let publishedCoreRefreshId: string | null = null;
  while (Date.now() - startedAt < 90 * 60 * 1000) {
    if (signal?.aborted) throw new Error("Refresh cancelled.");
    const status = await fetchRefreshStatus(view, token, signal);
    if (String(status?.refresh_id ?? "") !== refreshId) {
      await wait(3000, signal);
      continue;
    }
    if (status.status === "failed") throw new Error(status.error || "Dashboard refresh failed.");
    if (status.status === "completed") return fetchSavedSnapshot(view, token, signal);
    if (status.published_phase === "core" && publishedCoreRefreshId !== refreshId) {
      try {
        const published = await fetchSavedSnapshot(view, token, signal);
        if (published.payload.refreshRunId === refreshId && published.payload.refreshPhase === "core") {
          publishedCoreRefreshId = refreshId;
          onPublishedSnapshot?.(published);
        }
      } catch {
        // Keep polling; the core cache may be publishing while status flips to core.
      }
    }
    await wait(3000, signal);
  }
  throw new Error("Dashboard refresh is taking longer than expected. Please try again in a few minutes.");
}

/** Reconciles an already-running web/mobile refresh without starting a new one. */
export async function reconcileMtdDashboardRefresh(
  view: MtdView,
  token: string,
  signal?: AbortSignal,
  onPublishedSnapshot?: (snapshot: SavedDashboardResult) => void,
) {
  const status = await fetchRefreshStatus(view, token, signal);
  if (status.status !== "running" && status.status !== "saving") return null;
  return pollRefreshToCompletion(view, token, String(status.refresh_id ?? ""), signal, onPublishedSnapshot);
}

/** Reads shared refresh state so other clients can mirror the web refresh button. */
export async function isMtdDashboardRefreshActive(view: MtdView, token: string, signal?: AbortSignal) {
  const status = await fetchRefreshStatus(view, token, signal);
  return status.status === "running" || status.status === "saving";
}

async function trackBrowserRefreshStep(
  token: string,
  refreshId: string,
  step: string,
  state: "running" | "completed" | "failed",
  error?: string,
  signal?: AbortSignal,
) {
  const url = new URL(`${API_BASE_URL}/amazon_api/live-dashboard/refresh`);
  const response = await fetch(url.toString(), {
    method: "PATCH",
    headers: {
      Accept: "application/json",
      "Content-Type": "application/json",
      Authorization: `Bearer ${token}`,
    },
    body: JSON.stringify({ refresh_id: refreshId, step, state, ...(error ? { error } : {}) }),
    signal,
  });
  const payload = await response.json().catch(() => null);
  if (!response.ok || payload?.success !== true) {
    throw new Error(payload?.error || `Could not update refresh step (${response.status}).`);
  }
  return payload;
}

async function getOptionalJson(url: URL, token: string, signal?: AbortSignal) {
  const response = await fetch(url.toString(), {
    method: "GET",
    headers: { Accept: "application/json", Authorization: `Bearer ${token}` },
    signal,
  });
  const payload = await response.json().catch(() => null);
  if (!response.ok || payload?.success === false) {
    throw new Error(payload?.error || `Dashboard request failed (${response.status})`);
  }
  return payload ?? {};
}

async function runBrowserOwnedRefresh(
  view: MtdView,
  token: string,
  signal?: AbortSignal,
  onPublishedSnapshot?: (snapshot: SavedDashboardResult) => void,
) {
  const { period, params } = dashboardScope(view);
  const trackerUrl = new URL(`${API_BASE_URL}/amazon_api/live-dashboard/refresh`);
  const steps = ["mtd_transactions", "inventory_current", "live_mtd_bi"];
  const started = await postJsonWithStatus(trackerUrl, token, { ...params, steps }, signal);
  const refreshId = String(started.payload?.refresh_id ?? "");
  if (!refreshId) throw new Error("Dashboard refresh did not return a run ID.");
  if (started.status === 409) {
    const alreadyRunning = await pollRefreshToCompletion(view, token, refreshId, signal, onPublishedSnapshot);
    if (alreadyRunning) return alreadyRunning;
    throw new Error("An existing dashboard refresh ended before its saved snapshot was available.");
  }

  let activeStep: string | null = null;
  try {
    const dashboardMonth = period.monthName.toLowerCase();
    const previousMonthDate = new Date(Date.UTC(period.year, period.month - 2, 1));
    const previousMonth = new Intl.DateTimeFormat("en-US", { month: "long", timeZone: "UTC" }).format(previousMonthDate).toLowerCase();
    const previousYear = previousMonthDate.getUTCFullYear();
    const targetCountry = view === "global" ? "global" : view;

    const [currentTarget, previousTarget] = await Promise.all([
      getOptionalJson(new URL(`${API_BASE_URL}/target-summary?${new URLSearchParams({ month: dashboardMonth, year: String(period.year), country: targetCountry })}`), token, signal),
      getOptionalJson(new URL(`${API_BASE_URL}/target-summary?${new URLSearchParams({ month: previousMonth, year: String(previousYear), country: targetCountry })}`), token, signal),
    ]);
    let pnlLayout: Record<string, any> = {};
    try {
      const layoutUrl = new URL(`${API_BASE_URL}/pnl/column-layout`);
      layoutUrl.searchParams.set("surface", "shared");
      layoutUrl.searchParams.set("country", targetCountry);
      const layoutResult = await getOptionalJson(layoutUrl, token, signal);
      pnlLayout = layoutResult.layout ?? {};
    } catch {
      // DashboardClient falls back to these defaults if the shared layout is unavailable.
    }

    activeStep = "mtd_transactions";
    await trackBrowserRefreshStep(token, refreshId, activeStep, "running", undefined, signal);
    const transactionParams = view === "global"
      ? new URLSearchParams({ country: "global", store_in_db: "true" })
      : new URLSearchParams({
        country: view,
        marketplace_id: view === "uk" ? "A1F83G8C2ARO7P" : view === "us" ? "ATVPDKIKX0DER" : "A2EUQ1WTGCTBG2",
        store_in_db: "true",
        format: "json",
      });
    const validPromotionStages = ["in_net_sales", "before_cm1", "after_cm1", "in_ads_spend"];
    const promotionsPlacement = validPromotionStages.includes(pnlLayout.promotions?.stage)
      ? pnlLayout.promotions.stage
      : "in_net_sales";
    const amazonFeesPlacement = pnlLayout.amazonFees?.stage === "in_net_sales" ? "in_net_sales" : "before_cm1";
    transactionParams.set("promotions_placement", promotionsPlacement);
    transactionParams.set("amazon_fees_placement", amazonFeesPlacement);
    transactionParams.set("placement_only", "false");
    transactionParams.set("as_of", period.asOf);
    transactionParams.set("start_day", "1");
    transactionParams.set("end_day", String(period.day));
    if (view === "global") {
      transactionParams.set("end_day_uk", String(datePartsFor("Europe/London").day));
      transactionParams.set("end_day_us", String(datePartsFor("America/Los_Angeles").day));
    }
    const transactions = await getOptionalJson(
      new URL(`${API_BASE_URL}/amazon_api/finances/mtd_transactions?${transactionParams}`),
      token,
      signal,
    );
    await trackBrowserRefreshStep(token, refreshId, activeStep, "completed", undefined, signal);
    activeStep = null;

    activeStep = "inventory_current";
    await trackBrowserRefreshStep(token, refreshId, activeStep, "running", undefined, signal);
    {
      const marketplaceIds = view === "global"
        ? ["A1F83G8C2ARO7P", "ATVPDKIKX0DER"]
        : [view === "uk" ? "A1F83G8C2ARO7P" : view === "us" ? "ATVPDKIKX0DER" : "A2EUQ1WTGCTBG2"];
      const inventoryReports = marketplaceIds.flatMap((marketplaceId) => [
        new URL(`${API_BASE_URL}/amazon_api/inventory/aged?marketplace_id=${marketplaceId}`),
        ...(marketplaceId === "ATVPDKIKX0DER"
          ? [new URL(`${API_BASE_URL}/amazon_api/inventory/awd?marketplace_id=${marketplaceId}&store_in_db=true`)]
          : []),
      ]);
      for (const inventoryUrl of inventoryReports) {
        try {
          await getOptionalJson(inventoryUrl, token, signal);
        } catch (inventoryError) {
          if (inventoryError instanceof Error && /401|unauthorized/i.test(inventoryError.message)) throw inventoryError;
          // Web keeps the prior saved inventory if an Amazon inventory report is unavailable.
        }
      }
    }
    const inventoryResponse = await fetch(`${API_BASE_URL}/current_inventory`, {
      method: "POST",
      headers: { Accept: "application/json", "Content-Type": "application/json", Authorization: `Bearer ${token}` },
      body: JSON.stringify({ month: dashboardMonth, year: String(period.year), country: view }),
      signal,
    });
    const inventory = await inventoryResponse.json().catch(() => null);
    if (!inventoryResponse.ok || inventory?.success === false) {
      throw new Error(inventory?.error || `Inventory refresh failed (${inventoryResponse.status}).`);
    }
    await trackBrowserRefreshStep(token, refreshId, activeStep, "completed", undefined, signal);
    activeStep = null;

    activeStep = "live_mtd_bi";
    await trackBrowserRefreshStep(token, refreshId, activeStep, "running", undefined, signal);
    const biParams = new URLSearchParams({
      countryName: view,
      ranged: "MTD",
      month: dashboardMonth,
      year: String(period.year),
      generate_ai_insights: "false",
      manual_ai_refresh: "false",
      data_only_refresh: "true",
      as_of: period.asOf,
      start_day: "1",
      end_day: String(period.day),
    });
    if (view === "global") {
      biParams.set("end_day_uk", String(datePartsFor("Europe/London").day));
      biParams.set("end_day_us", String(datePartsFor("America/Los_Angeles").day));
    }
    const liveBi = await getOptionalJson(new URL(`${API_BASE_URL}/live_mtd_bi?${biParams}`), token, signal);
    // Match DashboardClient: refresh Last 30 Days from its own endpoint and
    // persist that exact response in the dashboard save snapshot.
    const last30Params = new URLSearchParams({
      countryName: view.toLowerCase(),
      as_of: period.asOf,
      promotions_placement: promotionsPlacement,
      amazon_fees_placement: amazonFeesPlacement,
    });
    if (view === "global") last30Params.set("data_only_refresh", "true");
    const last30Url = new URL(`${API_BASE_URL}/live_last_30_days?${last30Params}`);
    const last30Response = await fetch(last30Url.toString(), {
      method: "GET",
      headers: { Accept: "application/json", Authorization: `Bearer ${token}` },
      cache: "no-store",
      signal,
    });
    const last30BiPayload = await last30Response.json().catch(() => null);
    if (!last30Response.ok || last30BiPayload?.success === false) {
      throw new Error(last30BiPayload?.error || `Last 30 days comparison failed (${last30Response.status}).`);
    }
    if (!last30BiPayload?.aligned_totals) {
      throw new Error("Last 30 days response is missing aligned_totals.");
    }
    await trackBrowserRefreshStep(token, refreshId, activeStep, "completed", undefined, signal);
    activeStep = null;

    const saved = await fetchSavedSnapshot(view, token, signal);
    let previousSkuwiseGlobalData = saved.payload.previousSkuwiseGlobalData ?? null;
    if (view === "global") {
      const previousParams = new URLSearchParams({
        as_of: period.asOf,
        start_day: "1",
        end_day: String(period.day),
        end_day_uk: String(datePartsFor("Europe/London").day),
        end_day_us: String(datePartsFor("America/Los_Angeles").day),
      });
      try {
        previousSkuwiseGlobalData = await getOptionalJson(
          new URL(`${API_BASE_URL}/live_mtd_bi/previous_skuwise_global?${previousParams}`),
          token,
          signal,
        );
      } catch {
        // This supporting historical comparison is best-effort in DashboardClient.
      }
    }

    const now = Date.now();
    const countryTargets = { ...(saved.payload.targetSummaries ?? {}), [targetCountry]: currentTarget.data ?? null };
    const previousTargets = { ...(saved.payload.prevTargetSummaries ?? {}), [targetCountry]: previousTarget.data ?? null };
    const inventoryRawRows = view === "global"
      ? [
        ...(Array.isArray(inventory?.skuwise_items_uk) ? inventory.skuwise_items_uk.map((row: any) => ({ ...row, Country: "UK", country: "uk" })) : []),
        ...(Array.isArray(inventory?.skuwise_items_us) ? inventory.skuwise_items_us.map((row: any) => ({ ...row, Country: "US", country: "us" })) : []),
      ]
      : inventory?.skuwise_items ?? inventory?.data?.skuwise_items ?? inventory?.rows ?? inventory?.items ?? inventory?.data?.rows ?? [];
    const inventoryNumber = (value: unknown) => Number(String(value ?? 0).replace(/,/g, "")) || 0;
    const inventoryRows = inventoryRawRows.length
      ? inventoryRawRows.map((row: any, index: number) => {
        const currentInventory = row?.["Current Inventory"] ?? row?.["Inventory at the end of the month"] ?? row?.available ?? row?.available_quantity ?? row?.fulfillable_quantity ?? row?.total_quantity ?? 0;
        return {
          ...row,
          "S.No": row?.["S.No"] ?? row?.["Sno."] ?? row?.sno ?? index + 1,
          SKU: String(row?.SKU ?? row?.sku ?? "").trim().toUpperCase(),
          "Product Name": row?.["Product Name"] ?? row?.product_name ?? "",
          "MTD Sales": inventoryNumber(row?.["MTD Sales"] ?? row?.current_month_units_sold),
          "Sales Last 30 Days": inventoryNumber(row?.["Sales Last 30 Days"] ?? row?.last_30_days_units),
          "Sales Rank": inventoryNumber(row?.["Sales Rank"] ?? row?.["Sales rank"] ?? row?.["sales-rank"] ?? row?.sales_rank),
          "Current Inventory": inventoryNumber(currentInventory),
          "Inventory 180+ Days": inventoryNumber(row?.["Inventory 180+ Days"]) ||
            inventoryNumber(row?.["inv-age-181-to-270-days"]) +
            inventoryNumber(row?.["inv-age-271-to-365-days"]) +
            inventoryNumber(row?.["inv-age-365-plus-days"]),
          "Estimated Storage Cost ($)": inventoryNumber(row?.["Estimated Storage Cost ($)"] ?? row?.["Estimated Storage Cost"] ?? row?.["estimated-storage-cost-next-month"] ?? row?.estimated_storage_cost),
          "Coverage Ratio (In Months)": inventoryNumber(row?.["Coverage Ratio (In Months)"] ?? row?.["Coverage Ratio"] ?? row?.coverage_ratio),
          "Inventory Alerts": String(row?.["Inventory Alerts"] ?? row?.inventory_alert ?? ""),
        };
      })
      : saved.payload.invRows ?? [];
    const inventoryAlerts = view === "global"
      ? {
        ...Object.fromEntries(Object.entries(inventory?.inventory_alerts_uk ?? {}).map(([sku, alert]) => [`UK-${String(sku).trim().toUpperCase()}`, alert])),
        ...Object.fromEntries(Object.entries(inventory?.inventory_alerts_us ?? {}).map(([sku, alert]) => [`US-${String(sku).trim().toUpperCase()}`, alert])),
      }
      : Object.fromEntries(Object.entries(inventory?.inventory_alerts ?? {}).map(([sku, alert]) => [String(sku).trim().toUpperCase(), alert]));
    const snapshot = {
      ...saved.payload,
      data: transactions,
      previousSkuwiseGlobalData,
      liveBiPayload: liveBi,
      last30BiPayload,
      biPeriods: liveBi?.periods ?? null,
      biDailySeries: liveBi?.daily_series ?? null,
      biAlignedTotals: liveBi?.aligned_totals ?? null,
      liveBiReady: true,
      biStatus: "ready",
      invRows: inventoryRows,
      inventoryAlerts: Object.keys(inventoryAlerts).length ? inventoryAlerts : saved.payload.inventoryAlerts ?? {},
      targetSummaries: countryTargets,
      prevTargetSummaries: previousTargets,
      lastRefreshAt: now,
      savedAt: now,
      refreshRunId: refreshId,
      refreshPhase: "final",
    };
    const saveUrl = new URL(`${API_BASE_URL}/amazon_api/live-dashboard/save`);
    const savedResponse = await fetch(saveUrl.toString(), {
      method: "POST",
      headers: { Accept: "application/json", "Content-Type": "application/json", Authorization: `Bearer ${token}` },
      body: JSON.stringify({ ...params, startDay: null, endDay: null, savedAt: now, refreshId, refreshPhase: "final", cachePayload: snapshot }),
      signal,
    });
    const saveResult = await savedResponse.json().catch(() => null);
    if (!savedResponse.ok || saveResult?.success !== true || saveResult?.stale_ignored) {
      throw new Error(saveResult?.error || `Could not save dashboard refresh (${savedResponse.status}).`);
    }
    return fetchSavedSnapshot(view, token, signal);
  } catch (error) {
    try {
      await trackBrowserRefreshStep(
        token,
        refreshId,
        activeStep ?? "mtd_transactions",
        "failed",
        error instanceof Error ? error.message : "Dashboard refresh failed.",
        signal,
      );
    } catch {
      // Keep the original refresh error for the user.
    }
    throw error;
  }
}

/** Uses the same durable country refresh worker as DashboardClient, then reloads its saved snapshot. */
export async function refreshSavedMtdDashboard(
  view: MtdView,
  token: string,
  signal?: AbortSignal,
  onPublishedSnapshot?: (snapshot: SavedDashboardResult) => void,
): Promise<SavedDashboardResult> {
  if (view === "global" || view === "ca") {
    return runBrowserOwnedRefresh(view, token, signal, onPublishedSnapshot);
  }

  const { params } = dashboardScope(view);
  const startUrl = new URL(`${API_BASE_URL}/amazon_api/live-dashboard/refresh/background`);
  const started = await postJson(startUrl, token, params, signal);
  const refreshId = String(started?.refresh_id ?? "");
  if (!refreshId) throw new Error("Dashboard refresh did not return a run ID.");

  const saved = await pollRefreshToCompletion(view, token, refreshId, signal, onPublishedSnapshot);
  if (!saved) throw new Error("Dashboard refresh ended before a saved snapshot was available.");
  if (saved.payload.refreshRunId && saved.payload.refreshRunId !== refreshId) {
    throw new Error("A newer dashboard snapshot replaced this refresh. Pull to refresh again.");
  }
  return saved;
}

export async function fetchSavedMtdDashboard(
  view: MtdView,
  token: string,
  signal?: AbortSignal,
) {
  return fetchSavedSnapshot(view, token, signal);
}
