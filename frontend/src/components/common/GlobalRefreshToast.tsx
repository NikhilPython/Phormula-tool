
"use client";

import { useEffect } from "react";
import { usePathname } from "next/navigation";
import { toast } from "sonner";

const baseURL =
  process.env.NEXT_PUBLIC_API_BASE_URL || "http://127.0.0.1:5000";

const REFRESH_SCOPE_KEY = "live-dashboard-refresh-scope";
const NOTIFIED_REFRESH_KEY = "live-dashboard-refresh-notified";

type RefreshScope = {
  country: string;
  platform: string;
  region: string;
  month: number;
  year: number;
  startDay?: number;
  endDay?: number;
};

type RefreshStatus = {
  success?: boolean;
  status?: "idle" | "running" | "saving" | "completed" | "failed";
  refresh_id?: string | null;
  error?: string;
};

export default function GlobalRefreshToast() {
  const pathname = usePathname();

  useEffect(() => {
    let cancelled = false;
    let timer: ReturnType<typeof setTimeout> | undefined;
    let requestInFlight = false;
    let pollDelay = 10000;
    const controller = new AbortController();

    if (pathname?.startsWith("/live-dashboard/")) return;

    const scheduleNextCheck = () => {
      if (cancelled || timer) return;
      timer = setTimeout(() => {
        timer = undefined;
        void checkRefreshStatus();
      }, pollDelay);
    };

    const checkRefreshStatus = async () => {
      if (cancelled || requestInFlight || document.hidden) return;
      requestInFlight = true;
      try {
        const token = localStorage.getItem("jwtToken");
        const savedScope = localStorage.getItem(REFRESH_SCOPE_KEY);

        if (!token || !savedScope) return;

        const scope = JSON.parse(savedScope) as RefreshScope;

        const params = new URLSearchParams();

        Object.entries(scope).forEach(([key, value]) => {
          if (value !== undefined && value !== null) {
            params.set(key, String(value));
          }
        });

        const response = await fetch(
          `${baseURL}/amazon_api/live-dashboard/refresh?${params}`,
          {
            method: "GET",
            headers: {
              Authorization: `Bearer ${token}`,
              Accept: "application/json",
            },
            cache: "no-store",
            signal: controller.signal,
          }
        );

        if (!response.ok) {
          if (response.status === 401 || response.status === 403) return;
          pollDelay = Math.min(pollDelay * 2, 60000);
          scheduleNextCheck();
          return;
        }

        const result = (await response.json()) as RefreshStatus;

        if (cancelled) return;
        if (result.success !== true) {
          pollDelay = Math.min(pollDelay * 2, 60000);
          scheduleNextCheck();
          return;
        }
        if (localStorage.getItem(REFRESH_SCOPE_KEY) !== savedScope) {
          scheduleNextCheck();
          return;
        }
        pollDelay = 10000;

        const refreshId = String(result.refresh_id || "");

        if (result.status === "running" || result.status === "saving") {
          scheduleNextCheck();
          return;
        }

        if (refreshId) {
          const notifiedId = localStorage.getItem(NOTIFIED_REFRESH_KEY);

          if (result.status === "completed" && notifiedId !== refreshId) {
            localStorage.setItem(NOTIFIED_REFRESH_KEY, refreshId);

            toast.success("All data updated successfully", {
              duration: 5000,
            });
          }

          if (result.status === "failed" && notifiedId !== refreshId) {
            localStorage.setItem(NOTIFIED_REFRESH_KEY, refreshId);

            toast.error(
              result.error || "Refresh failed. Please try again.",
              { duration: 7000 }
            );
          }
        }

        if (localStorage.getItem(REFRESH_SCOPE_KEY) === savedScope) {
          localStorage.removeItem(REFRESH_SCOPE_KEY);
        }
      } catch (error) {
        if (cancelled) return;
        console.error("Global refresh status check failed:", error);
        pollDelay = Math.min(pollDelay * 2, 60000);
        scheduleNextCheck();
      } finally {
        requestInFlight = false;
      }
    };

    void checkRefreshStatus();

    const handleRefreshScopeChange = (event: StorageEvent) => {
      if (event.key !== REFRESH_SCOPE_KEY || !event.newValue) return;
      if (timer) clearTimeout(timer);
      timer = undefined;
      void checkRefreshStatus();
    };
    window.addEventListener("storage", handleRefreshScopeChange);
    const handleVisibilityChange = () => {
      if (timer) clearTimeout(timer);
      timer = undefined;
      if (!document.hidden) void checkRefreshStatus();
    };
    document.addEventListener("visibilitychange", handleVisibilityChange);

    return () => {
      cancelled = true;
      controller.abort();

      if (timer) {
        clearTimeout(timer);
      }
      window.removeEventListener("storage", handleRefreshScopeChange);
      document.removeEventListener("visibilitychange", handleVisibilityChange);
    };
  }, [pathname]);

  return null;
}
