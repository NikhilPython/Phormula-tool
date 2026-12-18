import React, { useState } from "react";
import { StyleSheet, View } from "react-native";
import { router } from "expo-router";
import { Text } from "../typography";
import Heading from "../ui/Heading";
import { COLORS } from "../../constants/colors";
import { useUserProfile } from "../../services/auth/useUserProfile";
import type { MtdView } from "../../services/dashboard/dashboardApi";
import DashboardHeader from "./DashboardHeader";

type Props = {
  title: string;
  subtitle: string;
  activeItem: string;
  activeSection: string;
  previewMode: boolean;
};

export default function OverviewPageHeader({ title, subtitle, activeItem, activeSection, previewMode }: Props) {
  const profile = useUserProfile();
  const [country, setCountry] = useState<MtdView>("uk");
  const userName = profile?.member_name || profile?.name || profile?.email?.split("@")[0] || "there";

  return (
    <View>
      <DashboardHeader
        selectedCountry={country}
        onCountryChange={previewMode ? () => setCountry("global") : setCountry}
        userName={userName}
        onAvatarPress={() => router.push("/account-settings" as any)}
        activeItem={activeItem}
        activeSection={activeSection}
        previewMode={previewMode}
      />
      <View style={styles.heading}>
        <Heading variant="dashboard">
          {title} - Amazon <Text style={styles.accent}>{country === "global" ? "Global" : country.toUpperCase()}</Text>
        </Heading>
        <Text style={styles.subtitle}>{subtitle}</Text>
      </View>
    </View>
  );
}

const styles = StyleSheet.create({
  heading: { marginBottom: 16, gap: 4 },
  accent: { color: COLORS.green },
  subtitle: { color: "#7B8580" },
});
