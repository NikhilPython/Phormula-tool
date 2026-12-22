import React, { createContext, useCallback, useContext, useMemo, useState } from "react";
import { PanResponder, useWindowDimensions, View } from "react-native";
import type { MtdView } from "../../services/dashboard/dashboardApi";
import type { ActionItemNavigationTarget } from "../dashboard/ActionItems";

export type DashboardTab = "Business Analysis" | "MTD Sales" | "P&L Breakdown" | "Inventory Insights";

type SidebarDrawerContextValue = {
  isOpen: boolean;
  open: () => void;
  close: () => void;
  selectedCountry: MtdView;
  setSelectedCountry: (country: MtdView) => void;
  notificationTarget: ActionItemNavigationTarget | null;
  setNotificationTarget: (target: ActionItemNavigationTarget | null) => void;
  dashboardTabTarget: DashboardTab | null;
  setDashboardTabTarget: (target: DashboardTab | null) => void;
};

const SidebarDrawerContext = createContext<SidebarDrawerContextValue | null>(null);
const BACK_GESTURE_GUARD = 40;
const SIDEBAR_SWIPE_ZONE_WIDTH = 128;

export function SidebarDrawerProvider({ children }: { children: React.ReactNode }) {
  const [isOpen, setIsOpen] = useState(false);
  const [selectedCountry, setSelectedCountry] = useState<MtdView>("uk");
  const [notificationTarget, setNotificationTarget] = useState<ActionItemNavigationTarget | null>(null);
  const [dashboardTabTarget, setDashboardTabTarget] = useState<DashboardTab | null>(null);
  const { width } = useWindowDimensions();
  const open = useCallback(() => setIsOpen(true), []);
  const close = useCallback(() => setIsOpen(false), []);
  const swipeResponder = useMemo(() => PanResponder.create({
    onMoveShouldSetPanResponderCapture: (_event, gesture) => {
      const startX = gesture.x0;
      const swipeZoneStart = width - BACK_GESTURE_GUARD - SIDEBAR_SWIPE_ZONE_WIDTH;
      const swipeZoneEnd = width - BACK_GESTURE_GUARD;
      const startsInSwipeZone = startX >= swipeZoneStart && startX <= swipeZoneEnd;
      const isHorizontalLeftSwipe = gesture.dx < -14 && Math.abs(gesture.dx) > Math.abs(gesture.dy) * 1.25;
      return startsInSwipeZone && isHorizontalLeftSwipe;
    },
    onPanResponderRelease: (_event, gesture) => {
      const isHorizontalLeftSwipe = gesture.dx < -64 && Math.abs(gesture.dx) > Math.abs(gesture.dy) * 1.25;
      if (isHorizontalLeftSwipe) open();
    },
    onPanResponderTerminationRequest: () => false,
  }), [width, open]);

  return (
    <SidebarDrawerContext.Provider value={{ isOpen, open, close, selectedCountry, setSelectedCountry, notificationTarget, setNotificationTarget, dashboardTabTarget, setDashboardTabTarget }}>
      <View style={{ flex: 1 }} {...swipeResponder.panHandlers}>
        {children}
      </View>
    </SidebarDrawerContext.Provider>
  );
}

export function useSidebarDrawer() {
  const context = useContext(SidebarDrawerContext);
  if (!context) throw new Error("useSidebarDrawer must be used inside SidebarDrawerProvider");
  return context;
}
