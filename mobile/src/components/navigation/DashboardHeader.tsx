import React from "react";
import { StyleSheet, View } from "react-native";
import { Ionicons } from "@expo/vector-icons";
import { Text } from "../typography";
import { COLORS } from "../../constants/colors";
import AppSidebar from "./AppSidebar";
import type { MtdView } from "../../services/dashboard/dashboardApi";

type DashboardHeaderProps = {
  selectedCountry: MtdView;
  onCountryChange: (country: MtdView) => void;
  userName: string;
  activeItem?: string;
  activeSection?: string;
  onDashboardTabChange?: (tab: "Business Analysis" | "MTD Sales" | "P&L Breakdown" | "Inventory Insights") => void;
};

export default function DashboardHeader({
  selectedCountry,
  onCountryChange,
  userName,
  activeItem = "MTD Sales",
  activeSection = "LIVE DASHBOARD",
  onDashboardTabChange,
}: DashboardHeaderProps) {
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
          <View style={styles.avatar}>
            <Text style={styles.avatarText}>{initials}</Text>
          </View>
          <View style={styles.welcomeTextGroup}>
            <Text style={styles.welcomeText} numberOfLines={1}>
              Welcome, <Text style={styles.userName}>{displayName}</Text>
            </Text>
          </View>
        </View>

        <View style={styles.actions}>
          <View accessibilityRole="image" accessibilityLabel="Notifications" style={styles.notificationButton}>
            <Ionicons name="notifications" size={18} color={COLORS.lightYellow} />
            <View style={styles.notificationDot} />
          </View>
          <AppSidebar
            selectedCountry={selectedCountry}
            onCountryChange={onCountryChange}
            activeItem={activeItem}
            activeSection={activeSection}
            onDashboardTabChange={onDashboardTabChange}
          />
        </View>
      </View>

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
  notificationDot: { position: "absolute", top: 3, right: 3, width: 8, height: 8, borderRadius: 4, backgroundColor: COLORS.red, borderWidth: 1, borderColor: COLORS.white },
});
