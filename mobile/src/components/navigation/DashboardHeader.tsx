import React, { useCallback, useState } from "react";
import { StyleSheet, TouchableOpacity, View } from "react-native";
import { Ionicons } from "@expo/vector-icons";
import { Text } from "../typography";
import { COLORS } from "../../constants/colors";
import AppSidebar from "./AppSidebar";
import NotificationCenter from "./NotificationCenter";
import type { MtdView } from "../../services/dashboard/dashboardApi";
import type { ActionItemNavigationTarget } from "../dashboard/ActionItems";

type DashboardHeaderProps = {
  selectedCountry: MtdView;
  onCountryChange: (country: MtdView) => void;
  userName: string;
  onAvatarPress?: () => void;
  activeItem?: string;
  activeSection?: string;
  onDashboardTabChange?: (tab: "Business Analysis" | "MTD Sales" | "P&L Breakdown" | "Inventory Insights") => void;
  onActionItemOpen?: (target: ActionItemNavigationTarget) => void;
  previewMode?: boolean;
};

export default function DashboardHeader({
  selectedCountry,
  onCountryChange,
  userName,
  onAvatarPress,
  activeItem = "MTD Sales",
  activeSection = "LIVE DASHBOARD",
  onDashboardTabChange,
  onActionItemOpen,
  previewMode = false,
}: DashboardHeaderProps) {
  const [notificationsOpen, setNotificationsOpen] = useState(false);
  const [notificationCount, setNotificationCount] = useState(0);
  const updateNotificationCount = useCallback((count: number) => setNotificationCount(count), []);
  const displayName = userName.trim() || "there";
  const initials = displayName
    .split(/\s+/)
    .filter(Boolean)
    .slice(0, 2)
    .map((part) => part[0])
    .join("")
    .toUpperCase() || "U";
  return (
    <View style={styles.container}>
      <View style={styles.topRow}>
        <View style={styles.welcomeGroup}>
          <TouchableOpacity accessibilityRole="button" accessibilityLabel="Open Account Settings" onPress={onAvatarPress} style={styles.avatar}>
            <Text style={styles.avatarText}>{initials}</Text>
          </TouchableOpacity>
          <View style={styles.welcomeTextGroup}>
            <Text style={styles.welcomeText} numberOfLines={1}>
              Welcome, <Text style={styles.userName}>{displayName}</Text>
            </Text>
          </View>
        </View>

        <View style={styles.actions}>
          <TouchableOpacity accessibilityRole="button" accessibilityLabel={`Notifications${notificationCount ? `, ${notificationCount} updates` : ""}`} onPress={() => setNotificationsOpen(true)} style={styles.notificationButton}>
            <Ionicons name="notifications" size={18} color={COLORS.lightYellow} />
            {notificationCount > 0 && <View style={styles.notificationBadge}><Text style={styles.notificationBadgeText}>{notificationCount > 99 ? "99+" : notificationCount}</Text></View>}
          </TouchableOpacity>
          <AppSidebar
            selectedCountry={selectedCountry}
            onCountryChange={onCountryChange}
            activeItem={activeItem}
            activeSection={activeSection}
            onDashboardTabChange={onDashboardTabChange}
          />
        </View>
      </View>
      <NotificationCenter visible={notificationsOpen} country={selectedCountry} previewMode={previewMode} onClose={() => setNotificationsOpen(false)} onCountChange={updateNotificationCount} onActionItemOpen={onActionItemOpen} />
    </View>
  );
}

const styles = StyleSheet.create({
  container: {
    marginBottom: 10,
  },
  topRow: {
    minHeight: 44,
    flexDirection: "row",
    alignItems: "center",
    justifyContent: "space-between",
    gap: 8,
    marginBottom: 0,
  },
  welcomeGroup: { flex: 1, minWidth: 0, flexDirection: "row", alignItems: "center", gap: 9 },
  avatar: { width: 36, height: 36, flexShrink: 0, alignItems: "center", justifyContent: "center", borderRadius: 18, backgroundColor: "#37455F" },
  avatarText: { color: COLORS.lightYellow, fontSize: 12, fontWeight: "700", letterSpacing: 0.2 },
  welcomeTextGroup: { flex: 1, minWidth: 0 },
  welcomeText: { color: COLORS.charcoal, fontSize: 14, fontWeight: "400" },
  userName: { color: COLORS.darkText, fontSize: 14, fontWeight: "700" },
  actions: { flexDirection: "row", alignItems: "center", gap: 8 },
  notificationButton: {
    width: 34,
    height: 34,
    alignItems: "center",
    justifyContent: "center",
    borderRadius: 17,
    backgroundColor: "#37455F",
  },
  notificationBadge: { position: "absolute", top: -5, right: -6, minWidth: 17, height: 17, paddingHorizontal: 3, borderRadius: 9, backgroundColor: COLORS.red, borderWidth: 1, borderColor: COLORS.white, alignItems: "center", justifyContent: "center" },
  notificationBadgeText: { color: COLORS.white, fontSize: 9, fontWeight: "800" },
});
