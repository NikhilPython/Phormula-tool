import { ActivityIndicator, Alert, View, StyleSheet, TouchableOpacity, Pressable } from "react-native";
import { useState } from "react";
import { Ionicons } from "@expo/vector-icons";
import { Text } from "../../components/typography";
import Heading from "../../components/ui/Heading";
import { useAuth } from "../../services/auth/AuthContext";
import { useUserProfile } from "../../services/auth/useUserProfile";
import { useRouter } from "expo-router";
import { useSafeAreaInsets } from "react-native-safe-area-context";
import { COLORS } from "../../constants/colors";

export default function AccountScreen() {
  const { signOut } = useAuth();
  const profile = useUserProfile();
  const router = useRouter();
  const insets = useSafeAreaInsets();
  const [signingOut, setSigningOut] = useState(false);
  const isMember = Boolean((profile as any)?.is_member);

  const handleLogout = async () => {
    try {
      setSigningOut(true);
      await signOut();
      router.replace("/(auth)/signin");
    } catch {
      setSigningOut(false);
      Alert.alert("Could not sign out", "Please try again.");
    }
  };

  return (
    <View style={styles.container}>
      <Heading variant="title" style={styles.title}>Account</Heading>
      <Text style={styles.tagline}>Manage your Business, Team, and Account Settings.</Text>

      <TouchableOpacity
        accessibilityRole="button"
        style={styles.settingsCard}
        onPress={() => router.push("/business-overview" as any)}
        activeOpacity={0.8}
      >
        <View style={styles.settingsIcon}><Ionicons name="bar-chart-outline" size={22} color={COLORS.green} /></View>
        <View style={styles.settingsCopy}>
          <Text style={styles.settingsTitle}>Business Overview</Text>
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
        </View>
        <Ionicons name="chevron-forward" size={20} color={COLORS.mutedText} />
      </TouchableOpacity>

      <Pressable accessibilityRole="button" accessibilityLabel="Sign out" accessibilityState={{ disabled: signingOut, busy: signingOut }} disabled={signingOut} style={({ pressed }) => [styles.logoutBtn, { marginBottom: Math.max(insets.bottom, 16) + 48 }, pressed && styles.logoutBtnPressed, signingOut && styles.logoutBtnBusy]} onPress={() => void handleLogout()}>
        {({ pressed }) => signingOut
          ? <View style={styles.logoutBusyContent}><ActivityIndicator size="small" color={pressed ? COLORS.white : COLORS.red} /><Text style={[styles.logoutText, pressed && styles.logoutTextPressed]}>Signing out…</Text></View>
          : <View style={styles.logoutBusyContent}><Ionicons name="log-out-outline" size={19} color={pressed ? COLORS.white : COLORS.red} /><Text style={[styles.logoutText, pressed && styles.logoutTextPressed]}>Sign Out</Text></View>}
      </Pressable>
    </View>
  );
}

const styles = StyleSheet.create({
  container: { flex: 1, padding: 20, backgroundColor: COLORS.bgApp },
  title: { marginTop: 24, marginBottom: 4 },
  tagline: { fontSize: 14, color: COLORS.mutedText, marginBottom: 22 },
  settingsCard: { flexDirection: "row", alignItems: "center", gap: 14, padding: 16, borderRadius: 16, borderWidth: 1, borderColor: COLORS.lightGray, backgroundColor: COLORS.bgCard },
  cardSpacing: { marginTop: 12 },
  settingsIcon: { width: 46, height: 46, borderRadius: 14, alignItems: "center", justifyContent: "center", backgroundColor: "#EAF5F0" },
  settingsCopy: { flex: 1, gap: 4 },
  settingsTitle: { color: COLORS.darkText, fontSize: 16, fontWeight: "700" },
  logoutBtn: { marginTop: "auto", minHeight: 50, padding: 14, borderRadius: 12, borderWidth: 1, borderColor: COLORS.red, alignItems: "center", justifyContent: "center", backgroundColor: COLORS.bgCard },
  logoutBtnPressed: { backgroundColor: COLORS.red },
  logoutText: { color: COLORS.red, fontWeight: "700" },
  logoutTextPressed: { color: COLORS.white },
  logoutBtnBusy: { opacity: 0.75 },
  logoutBusyContent: { flexDirection: "row", alignItems: "center", gap: 9 },
});
