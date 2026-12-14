import { View, StyleSheet, TouchableOpacity } from "react-native";
import { Ionicons } from "@expo/vector-icons";
import { Text } from "../../components/typography";
import Heading from "../../components/ui/Heading";
import { useAuth } from "../../services/auth/AuthContext";
import { useUserProfile } from "../../services/auth/useUserProfile";
import { useRouter } from "expo-router";
import { COLORS } from "../../constants/colors";

export default function AccountScreen() {
  const { user, signOut } = useAuth();
  const profile = useUserProfile();
  const router = useRouter();
  const isMember = Boolean((profile as any)?.is_member);

  const handleLogout = async () => {
    await signOut();
    router.replace("/(auth)/signin");
  };

  return (
    <View style={styles.container}>
      <Heading variant="title" style={styles.title}>Account</Heading>

      <TouchableOpacity
        accessibilityRole="button"
        style={styles.settingsCard}
        onPress={() => router.push("/business-overview" as any)}
        activeOpacity={0.8}
      >
        <View style={styles.settingsIcon}><Ionicons name="bar-chart-outline" size={22} color={COLORS.green} /></View>
        <View style={styles.settingsCopy}>
          <Text style={styles.settingsTitle}>Business Overview</Text>
          <Text style={styles.settingsSubtitle}>View your business summary, journey and performance insights</Text>
        </View>
        <Ionicons name="chevron-forward" size={20} color={COLORS.mutedText} />
      </TouchableOpacity>

      {!isMember ? <TouchableOpacity
        accessibilityRole="button"
        style={[styles.settingsCard, styles.cardSpacing]}
        onPress={() => router.push("/team-members" as any)}
        activeOpacity={0.8}
      >
        <View style={styles.settingsIcon}><Ionicons name="people-outline" size={22} color={COLORS.green} /></View>
        <View style={styles.settingsCopy}>
          <Text style={styles.settingsTitle}>Team Members</Text>
          <Text style={styles.settingsSubtitle}>View the people who have access to your workspace</Text>
        </View>
        <Ionicons name="chevron-forward" size={20} color={COLORS.mutedText} />
      </TouchableOpacity> : null}

      <TouchableOpacity
        accessibilityRole="button"
        style={[styles.settingsCard, styles.cardSpacing]}
        onPress={() => router.push("/account-settings" as any)}
        activeOpacity={0.8}
      >
        <View style={styles.settingsIcon}><Ionicons name="person-outline" size={22} color={COLORS.green} /></View>
        <View style={styles.settingsCopy}>
          <Text style={styles.settingsTitle}>Account Settings</Text>
          <Text style={styles.settingsSubtitle}>Manage your profile, company, subscription and integrations</Text>
        </View>
        <Ionicons name="chevron-forward" size={20} color={COLORS.mutedText} />
      </TouchableOpacity>

      <TouchableOpacity style={styles.logoutBtn} onPress={handleLogout}>
        <Text style={styles.logoutText}>Sign Out</Text>
      </TouchableOpacity>
    </View>
  );
}

const styles = StyleSheet.create({
  container: { flex: 1, padding: 20, backgroundColor: COLORS.bgApp },
  title: { marginTop: 24, marginBottom: 8 },
  subtitle: { fontSize: 16, color: COLORS.mutedText, marginBottom: 24 },
  settingsCard: { flexDirection: "row", alignItems: "center", gap: 14, padding: 16, borderRadius: 16, borderWidth: 1, borderColor: COLORS.lightGray, backgroundColor: COLORS.bgCard },
  cardSpacing: { marginTop: 12 },
  settingsIcon: { width: 46, height: 46, borderRadius: 14, alignItems: "center", justifyContent: "center", backgroundColor: "#EAF5F0" },
  settingsCopy: { flex: 1, gap: 4 },
  settingsTitle: { color: COLORS.darkText, fontSize: 16, fontWeight: "700" },
  settingsSubtitle: { color: COLORS.mutedText, fontSize: 12, lineHeight: 17 },
  logoutBtn: { marginTop: 24, padding: 15, borderRadius: 12, borderWidth: 1, borderColor: COLORS.green, alignItems: "center", backgroundColor: COLORS.bgCard },
  logoutText: { color: COLORS.green, fontWeight: "700" },
});
