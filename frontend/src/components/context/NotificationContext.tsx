"use client";

import { createContext, useCallback, useContext, useEffect, useMemo, useRef, useState } from "react";
import type { ReactNode } from "react";
import { usePathname } from "next/navigation";
import type { DashboardActionItem } from "@/components/dashboard/DashboardActionItemsTab";
import { decodeJwtUserId, getActionItemsHref, loadDashboardActionItems } from "@/lib/dashboard/actionItems";
import { displayActionHistory, markActionTaken, reconcileActionHistory, type ActionHistory } from "@/lib/dashboard/actionLifecycle";
import type { ThresholdObservations } from "@/lib/dashboard/actionThresholds";

type ActionSnapshot = {
  items: DashboardActionItem[];
  viewAllHref: string;
  loading: boolean;
  error?: string | null;
  cacheKey?: string | null;
};

type NotificationContextType = Omit<ActionSnapshot, "viewAllHref"> & {
  viewAllHref: string | null;
  resolvedItems: DashboardActionItem[];
  setActionTaken: (item: DashboardActionItem, taken: boolean) => void;
  verifyDashboardActions: (href: string, items: DashboardActionItem[], checks: string[], checkedAt: number, observations: ThresholdObservations) => void;
  publishDashboardActions: (snapshot: ActionSnapshot) => void;
  refreshNotifications: () => Promise<void>;
};

const NotificationContext = createContext<NotificationContextType | undefined>(undefined);
const EMPTY_ITEMS: DashboardActionItem[] = [];
const EMPTY_HISTORY: ActionHistory = {};

function actionHistoryKey(href: string) {
  const userId = decodeJwtUserId(localStorage.getItem("jwtToken") ?? "");
  return userId ? `dashboard-action-status:v1:${userId}:${href.toLowerCase()}` : null;
}
const MARKETPLACES: Record<string, { country: string; timeZone: string }> = {
  uk: { country: "uk", timeZone: "Europe/London" },
  us: { country: "us", timeZone: "America/Los_Angeles" },
  ca: { country: "ca", timeZone: "America/Toronto" },
  canada: { country: "ca", timeZone: "America/Toronto" },
  global: { country: "global", timeZone: "Asia/Kolkata" },
};

export function NotificationProvider({
  children,
  countryName,
  month: routeMonth,
  year: routeYear,
  homeCurrency,
}: {
  children: ReactNode;
  countryName?: string;
  month?: string;
  year?: string;
  homeCurrency?: string;
}) {
  const pathname = usePathname();
  const isDashboard = pathname === "/dashboard" || pathname?.startsWith("/live-dashboard/");
  const isPreview = routeMonth?.toUpperCase() === "NA" || routeYear?.toUpperCase() === "NA";
  const [dashboard, setDashboard] = useState<(ActionSnapshot & { pathname: string }) | null>(null);
  const [standalone, setStandalone] = useState<(ActionSnapshot & { scope: string }) | null>(null);
  const requestRef = useRef<AbortController | null>(null);
  const historyCache = useRef<Record<string, ActionHistory>>({});
  const [storedHistory, setStoredHistory] = useState<{ href: string; history: ActionHistory } | null>(null);
  const { country, timeZone } = MARKETPLACES[countryName?.toLowerCase() ?? ""] ?? MARKETPLACES.uk;
  const currentDate = useMemo(() => new Intl.DateTimeFormat("en-US", {
    timeZone, month: "long", day: "numeric", year: "numeric",
  }).formatToParts(new Date()), [timeZone]);
  const month = currentDate.find((part) => part.type === "month")?.value.toLowerCase() ?? "";
  const year = currentDate.find((part) => part.type === "year")?.value ?? "";
  const currentDay = currentDate.find((part) => part.type === "day")?.value ?? "";
  const scope = `${country}:${month}:${year}:${homeCurrency ?? "USD"}`;
  const viewAllHref = getActionItemsHref(country, month, year);

  const updateHistory = useCallback((href: string, update?: (history: ActionHistory) => ActionHistory) => {
    const key = actionHistoryKey(href);
    if (!key) return;
    let history = historyCache.current[key] ?? EMPTY_HISTORY;
    try {
      const saved = localStorage.getItem(key);
      if (saved) history = JSON.parse(saved) ?? EMPTY_HISTORY;
    } catch {
      // Keep the current browser session usable when storage is unavailable.
    }
    const next = update ? update(history) : history;
    historyCache.current[key] = next;
    if (next !== history) {
      try { localStorage.setItem(key, JSON.stringify(next)); } catch { /* use the session copy */ }
    }
    setStoredHistory({ href, history: next });
  }, []);

  const verifyDashboardActions = useCallback((href: string, items: DashboardActionItem[], checks: string[], checkedAt: number, observations: ThresholdObservations) => {
    updateHistory(href, (history) => reconcileActionHistory(history, items, checks, checkedAt, Date.now(), observations));
  }, [updateHistory]);

  const publishDashboardActions = useCallback((snapshot: ActionSnapshot) => {
    if (pathname) setDashboard({ ...snapshot, pathname });
  }, [pathname]);

  const refreshNotifications = useCallback(async () => {
    if (isDashboard || isPreview) return;
    const token = localStorage.getItem("jwtToken");
    if (!token) return;

    requestRef.current?.abort();
    const controller = new AbortController();
    requestRef.current = controller;
    setStandalone((previous) => ({
      scope, viewAllHref, loading: true,
      items: previous?.scope === scope ? previous.items : EMPTY_ITEMS,
    }));
    const params = new URLSearchParams({ country_key: country, month_name: month, year, start_day: "1", end_day: currentDay });
    const checkedAt = Date.now();
    try {
      const { items, verified_action_ids, threshold_observations } = await loadDashboardActionItems({ params, token, signal: controller.signal, homeCurrency });
      if (!controller.signal.aborted) {
        verifyDashboardActions(viewAllHref, items, verified_action_ids, checkedAt, threshold_observations);
        setStandalone({ scope, items, viewAllHref, loading: false });
      }
    } catch {
      if (!controller.signal.aborted) {
        setStandalone((previous) => ({
          scope, viewAllHref, loading: false,
          items: previous?.scope === scope ? previous.items : EMPTY_ITEMS,
          error: "Could not load action items.",
        }));
      }
    }
  }, [isDashboard, isPreview, country, month, year, currentDay, scope, viewAllHref, homeCurrency, verifyDashboardActions]);

  useEffect(() => {
    void refreshNotifications();
    return () => requestRef.current?.abort();
  }, [refreshNotifications]);

  const snapshot = isPreview
    ? null
    : isDashboard
      ? dashboard?.pathname === pathname ? dashboard : null
      : standalone?.scope === scope ? standalone : null;
  const activeHref = snapshot?.viewAllHref ?? viewAllHref;
  useEffect(() => {
    if (!isPreview) updateHistory(activeHref);
  }, [activeHref, isPreview, updateHistory]);

  const history = !isPreview && storedHistory?.href === activeHref ? storedHistory.history : EMPTY_HISTORY;
  const setActionTaken = useCallback((item: DashboardActionItem, taken: boolean) => {
    updateHistory(activeHref, (previous) => markActionTaken(previous, item, taken, Date.now()));
  }, [activeHref, updateHistory]);

  const value = useMemo(() => ({
    ...displayActionHistory(snapshot?.items ?? EMPTY_ITEMS, history),
    viewAllHref: isPreview ? null : activeHref,
    loading: snapshot?.loading ?? false,
    error: snapshot?.error,
    cacheKey: snapshot?.cacheKey,
    publishDashboardActions,
    verifyDashboardActions,
    setActionTaken,
    refreshNotifications,
  }), [snapshot, history, activeHref, isPreview, publishDashboardActions, verifyDashboardActions, setActionTaken, refreshNotifications]);

  return <NotificationContext.Provider value={value}>{children}</NotificationContext.Provider>;
}

export function useHeaderNotifications() {
  const context = useContext(NotificationContext);
  if (!context) throw new Error("useHeaderNotifications must be used within NotificationProvider");
  return context;
}
