import React, { useEffect, useState } from "react";
import { ActivityIndicator, StyleSheet, View } from "react-native";
import { Ionicons } from "@expo/vector-icons";
import { Text } from "../typography";
import { COLORS } from "../../constants/colors";
import { API_BASE_URL } from "../../constants/config";
import { useAuth } from "../../services/auth/AuthContext";
import AppSidebar from "./AppSidebar";
import type { MtdView } from "../../services/dashboard/dashboardApi";

type DashboardHeaderProps = {
  selectedCountry: MtdView;
  onCountryChange: (country: MtdView) => void;
  activeItem?: string;
  activeSection?: string;
};

export default function DashboardHeader({
  selectedCountry,
  onCountryChange,
  activeItem = "MTD Sales",
  activeSection = "LIVE DASHBOARD",
}: DashboardHeaderProps) {
  const { token, user } = useAuth();
  const [profile, setProfile] = useState(user);
  const [profileLoading, setProfileLoading] = useState(false);

  useEffect(() => {
    setProfile(user);
  }, [user]);

  useEffect(() => {
    if (!token) return;
    const controller = new AbortController();
    setProfileLoading(true);
    void fetch(`${API_BASE_URL}/get_user_data`, {
      method: "GET",
      headers: { Accept: "application/json", Authorization: `Bearer ${token}` },
      signal: controller.signal,
    })
      .then(async (response) => {
        const result = await response.json().catch(() => null);
        if (!response.ok) throw new Error(result?.error || "Could not load profile details.");
        if (!controller.signal.aborted && result) setProfile((current) => ({ ...(current ?? {}), ...result }));
      })
      .catch(() => undefined)
      .finally(() => {
        if (!controller.signal.aborted) setProfileLoading(false);
      });
    return () => controller.abort();
  }, [token]);

  const displayName = String(profile?.name || profile?.member_name || profile?.email?.split("@")[0] || "there").trim();
  const brandName = String(profile?.brand_name || profile?.company_name || "your brand").trim();
  const initials = displayName
    .split(/\s+/)
    .filter(Boolean)
    .slice(0, 2)
    .map((part) => part[0])
    .join("")
    .toUpperCase() || "U";

  return (
    <View style={styles.container}>
      <View style={styles.welcomeGroup}>
        <View style={styles.avatar}>
          {profileLoading && displayName === "there" ? (
            <ActivityIndicator size="small" color={COLORS.lightYellow} />
          ) : (
            <Text style={styles.avatarText}>{initials}</Text>
          )}
        </View>
        <View style={styles.welcomeTextGroup}>
          <Text style={styles.welcomeText} numberOfLines={1}>
            Welcome, <Text style={styles.userName}>{displayName}</Text>
          </Text>
          <Text style={styles.brandGreeting} numberOfLines={1}>
            Let's get started, <Text style={styles.brandName}>{brandName}</Text>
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
        />
      </View>
    </View>
  );
}

const styles = StyleSheet.create({
  container: {
    minHeight: 48,
    flexDirection: "row",
    alignItems: "center",
    justifyContent: "space-between",
    gap: 8,
    marginBottom: 17,
  },
  welcomeGroup: { flex: 1, minWidth: 0, flexDirection: "row", alignItems: "center", gap: 9 },
  avatar: { width: 36, height: 36, flexShrink: 0, alignItems: "center", justifyContent: "center", borderRadius: 18, backgroundColor: "#1D4ED8" },
  avatarText: { color: COLORS.lightYellow, fontSize: 12, fontWeight: "700", letterSpacing: 0.2 },
  welcomeTextGroup: { flex: 1, minWidth: 0, gap: 3 },
  welcomeText: { color: COLORS.charcoal, fontSize: 13, fontWeight: "400" },
  userName: { color: COLORS.darkText, fontSize: 13, fontWeight: "700" },
  brandGreeting: { color: COLORS.mutedText, fontSize: 11 },
  brandName: { color: COLORS.green, fontSize: 11, fontWeight: "600" },
  actions: { flexDirection: "row", alignItems: "center", gap: 8 },
  notificationButton: {
    width: 34,
    height: 34,
    alignItems: "center",
    justifyContent: "center",
    borderRadius: 17,
    backgroundColor: "#1D4ED8",
  },
  notificationDot: { position: "absolute", top: 3, right: 3, width: 8, height: 8, borderRadius: 4, backgroundColor: COLORS.red, borderWidth: 1, borderColor: COLORS.white },
});
