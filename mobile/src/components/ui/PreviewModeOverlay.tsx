import { useRouter } from "expo-router";
import { Ionicons } from "@expo/vector-icons";
import { StyleSheet, TouchableOpacity, View } from "react-native";
import { Text } from "../typography";
import { COLORS } from "../../constants/colors";

export default function PreviewModeOverlay({
  visible,
  allowBackgroundInteraction = false,
}: {
  visible: boolean;
  allowBackgroundInteraction?: boolean;
}) {
  const router = useRouter();
  if (!visible) return null;

  return (
    <View pointerEvents="box-none" style={styles.overlay}>
      <View
        pointerEvents={allowBackgroundInteraction ? "none" : "auto"}
        style={styles.scrim}
        onStartShouldSetResponder={allowBackgroundInteraction ? undefined : () => true}
      />
      <View pointerEvents="box-none" style={styles.center}>
        <View style={styles.card}>
          <View style={styles.icon}>
            <Ionicons name="lock-closed" size={19} color="#F8EDCE" />
          </View>
          <Text style={styles.title}>Preview Mode</Text>
          <Text style={styles.description}>
            Complete your profile and connect your Amazon account to unlock your business data and insights.
          </Text>
          <TouchableOpacity
            accessibilityRole="button"
            onPress={() => router.push("/account-settings")}
            style={styles.button}
          >
            <Text style={styles.buttonText}>Complete Setup</Text>
          </TouchableOpacity>
        </View>
      </View>
    </View>
  );
}

const styles = StyleSheet.create({
  overlay: { position: "absolute", top: 0, right: 0, bottom: 0, left: 0, zIndex: 20, elevation: 20 },
  scrim: { position: "absolute", top: 0, right: 0, bottom: 0, left: 0, backgroundColor: "rgba(16,24,20,0.38)" },
  center: { flex: 1, alignItems: "center", justifyContent: "center", paddingHorizontal: 24 },
  card: { width: "100%", maxWidth: 420, backgroundColor: COLORS.white, borderRadius: 16, padding: 24, alignItems: "center", borderWidth: 1, borderColor: "#E5E7EB", shadowColor: COLORS.shadow, shadowOffset: { width: 0, height: 5 }, shadowOpacity: 0.18, shadowRadius: 12, elevation: 8 },
  icon: { width: 48, height: 48, borderRadius: 24, backgroundColor: "#37455F", alignItems: "center", justifyContent: "center", marginBottom: 12 },
  title: { color: COLORS.darkText, fontSize: 18, fontWeight: "700", marginBottom: 6 },
  description: { color: COLORS.mutedText, fontSize: 13, lineHeight: 19, textAlign: "center" },
  button: { marginTop: 14, backgroundColor: "#37455F", borderRadius: 9, paddingHorizontal: 18, paddingVertical: 11 },
  buttonText: { color: "#F8EDCE", fontSize: 14, fontWeight: "700" },
});
