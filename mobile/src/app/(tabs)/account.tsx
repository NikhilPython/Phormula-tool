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

function AccountMenuRow({ icon, label, onPress, last = false }: { icon: keyof typeof Ionicons.glyphMap; label: string; onPress: () => void; last?: boolean }) {
  return <View>
    <Pressable accessibilityRole="button" style={({ pressed }) => [styles.menuRow, pressed && styles.menuRowSelected]} onPress={onPress}>
      {({ pressed }) => {
        const active = pressed;
        return <>
          <Ionicons name={icon} size={18} color={active ? COLORS.lightYellow : COLORS.mutedText} />
          <Text style={[styles.menuLabel, active && styles.menuLabelSelected]}>{label}</Text>
          <Ionicons name="chevron-forward" size={16} color={active ? COLORS.lightYellow : COLORS.mutedText} />
        </>;
      }}
    </Pressable>
    {!last ? <View style={styles.menuDivider} /> : null}
  </View>;
}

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

      <View style={styles.menuCard}>
        <AccountMenuRow icon="bar-chart-outline" label="Business Overview" onPress={() => router.push("/business-overview" as any)} last={isMember} />
        {!isMember ? <AccountMenuRow icon="people-outline" label="Team Members" onPress={() => router.push("/team-members" as any)} /> : null}
        <AccountMenuRow icon="person-outline" label="Account Settings" onPress={() => router.push("/account-settings" as any)} last />
      </View>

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
  menuCard: { overflow: "hidden", borderRadius: 14, borderWidth: 1, borderColor: COLORS.lightGray, backgroundColor: COLORS.bgCard },
  menuRow: { minHeight: 56, flexDirection: "row", alignItems: "center", gap: 13, paddingHorizontal: 16, paddingVertical: 10, backgroundColor: COLORS.bgCard },
  menuRowSelected: { backgroundColor: COLORS.green },
  menuLabel: { flex: 1, color: COLORS.darkText, fontSize: 14, fontWeight: "600" },
  menuLabelSelected: { color: COLORS.lightYellow },
  menuDivider: { height: StyleSheet.hairlineWidth, marginLeft: 46, backgroundColor: COLORS.borderLine },
  logoutBtn: { marginTop: "auto", minHeight: 50, padding: 14, borderRadius: 12, borderWidth: 1, borderColor: COLORS.red, alignItems: "center", justifyContent: "center", backgroundColor: COLORS.bgCard },
  logoutBtnPressed: { backgroundColor: COLORS.red },
  logoutText: { color: COLORS.red, fontWeight: "700" },
  logoutTextPressed: { color: COLORS.white },
  logoutBtnBusy: { opacity: 0.75 },
  logoutBusyContent: { flexDirection: "row", alignItems: "center", gap: 9 },
});
