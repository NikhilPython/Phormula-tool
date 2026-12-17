import { useCallback, useState } from "react";
import { useFocusEffect } from "expo-router";
import { useAuth } from "../services/auth/AuthContext";
import { fetchAvailableMtdViews } from "../services/dashboard/dashboardApi";

export function useMarketplacePreview() {
  const { token } = useAuth();
  const [previewMode, setPreviewMode] = useState(false);

  useFocusEffect(useCallback(() => {
    if (!token) return;
    const controller = new AbortController();
    void fetchAvailableMtdViews(token, controller.signal).then((views) => {
      if (!controller.signal.aborted) setPreviewMode(views.every((view) => view === "global"));
    }).catch(() => {
      // Retain the last known state if the connection check fails.
    });
    return () => controller.abort();
  }, [token]));

  return previewMode;
}
