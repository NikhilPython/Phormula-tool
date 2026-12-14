import { useCallback, useEffect, useState } from "react";
import { ActivityIndicator, ScrollView, StyleSheet, TouchableOpacity, View } from "react-native";
import { Ionicons } from "@expo/vector-icons";
import { useSafeAreaInsets } from "react-native-safe-area-context";
import { Text } from "../components/typography";
import Heading from "../components/ui/Heading";
import { COLORS } from "../constants/colors";
import { API_BASE_URL } from "../constants/config";
import { useAuth } from "../services/auth/AuthContext";

type Member = Record<string, any>;

export default function TeamMembersScreen() {
  const insets = useSafeAreaInsets();
  const { token } = useAuth();
  const [members, setMembers] = useState<Member[]>([]);
  const [expandedMemberId, setExpandedMemberId] = useState<string | null>(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState("");

  const loadMembers = useCallback(async () => {
    if (!token) { setLoading(false); setError("Authentication token is missing."); return; }
    try {
      setLoading(true);
      setError("");
      const response = await fetch(`${API_BASE_URL}/get_user_data`, { headers: { Accept: "application/json", Authorization: `Bearer ${token}` } });
      const result = await response.json().catch(() => ({}));
      if (!response.ok) throw new Error(result?.error || result?.message || "Failed to load team members.");
      setMembers(Array.isArray(result?.members) ? result.members : []);
    } catch (cause) {
      setError(cause instanceof Error ? cause.message : "Failed to load team members.");
    } finally { setLoading(false); }
  }, [token]);

  useEffect(() => { void loadMembers(); }, [loadMembers]);

  return <View style={styles.screen}>
    <ScrollView contentContainerStyle={[styles.content, { paddingTop: Math.max(insets.top + 12, 24) }]}>
      <Heading variant="screen">Team Members</Heading>
      <Text style={styles.subtitle}>People who have access to your workspace.</Text>
      {loading ? <View style={styles.center}><ActivityIndicator color={COLORS.green} /><Text style={styles.helper}>Loading team members…</Text></View>
        : error ? <View style={styles.messageBox}><Text style={styles.errorText}>{error}</Text><TouchableOpacity accessibilityRole="button" onPress={() => void loadMembers()}><Text style={styles.retry}>Try again</Text></TouchableOpacity></View>
          : members.length === 0 ? <View style={styles.messageBox}><Text style={styles.helper}>No team members have been added yet.</Text></View>
            : <View style={styles.list}>{members.map((member, index) => {
              const memberId = String(member.id || member.member_id || index);
              const expanded = expandedMemberId === memberId;
              const countryAccess: Record<string, string[]> = member.country_access && typeof member.country_access === "object" ? member.country_access : {};
              const memberCountries = Object.keys(countryAccess).length ? Object.keys(countryAccess) : (Array.isArray(member.countries) ? member.countries.map(String) : []);
              const memberModules = Array.isArray(member.modules) ? member.modules.map(String) : [];
              const addedOn = member.created_at ? new Date(member.created_at).toLocaleDateString() : "—";
              return <View key={memberId} style={styles.memberCard}>
                <TouchableOpacity accessibilityRole="button" accessibilityState={{ expanded }} onPress={() => setExpandedMemberId(expanded ? null : memberId)} style={styles.memberRow}>
                  <View style={styles.avatar}><Text style={styles.avatarText}>{String(member.member_name || member.name || "T").slice(0, 1).toUpperCase()}</Text></View>
                  <View style={styles.memberInfo}><Text style={styles.memberName}>{member.member_name || member.name || "Team member"}</Text><Text style={styles.memberEmail}>{member.email || ""}</Text></View>
                  <Text style={styles.role}>{member.role || member.member_role || "Member"}</Text>
                  <Ionicons name={expanded ? "chevron-up" : "chevron-down"} size={18} color={COLORS.mutedText} />
                </TouchableOpacity>
                {expanded ? <View style={styles.memberDetails}>
                  <Detail label="Role" value={member.role || member.member_role || "Member"} />
                  <Detail label="Countries" value={memberCountries.length ? memberCountries.join(", ") : "—"} />
                  {Object.keys(countryAccess).length ? Object.entries(countryAccess).map(([country, modules]) => <Detail key={country} label={`${country} access`} value={modules.map((module) => module.toLowerCase().replace(/_/g, " ")).join(", ") || "No sections selected"} />)
                    : <Detail label="Sections" value={memberModules.length ? memberModules.map((module) => module.toLowerCase().replace(/_/g, " ")).join(", ") : "—"} />}
                  <Detail label="Added on" value={addedOn} />
                </View> : null}
              </View>;
            })}</View>}
      <View style={styles.bottomSpace} />
    </ScrollView>
  </View>;
}

function Detail({ label, value }: { label: string; value: string }) {
  return <View style={styles.detailRow}><Text style={styles.detailLabel}>{label}</Text><Text style={styles.detailValue}>{value}</Text></View>;
}

const styles = StyleSheet.create({
  screen: { flex: 1, backgroundColor: COLORS.bgApp },
  content: { padding: 16, paddingBottom: 20 },
  subtitle: { color: COLORS.mutedText, fontSize: 14, lineHeight: 20, marginTop: 5, marginBottom: 18 },
  list: { gap: 12 },
  memberCard: { overflow: "hidden", borderRadius: 14, borderWidth: 1, borderColor: COLORS.borderLine, backgroundColor: COLORS.bgCard },
  memberRow: { minHeight: 66, flexDirection: "row", alignItems: "center", gap: 10, padding: 12 },
  avatar: { width: 40, height: 40, borderRadius: 20, alignItems: "center", justifyContent: "center", backgroundColor: "#EAF7F1" },
  avatarText: { color: COLORS.green, fontWeight: "700" },
  memberInfo: { flex: 1, minWidth: 0 },
  memberName: { color: COLORS.darkText, fontSize: 14, fontWeight: "700" },
  memberEmail: { color: COLORS.mutedText, fontSize: 12, marginTop: 3 },
  role: { color: COLORS.mutedText, fontSize: 11 },
  memberDetails: { gap: 10, paddingHorizontal: 14, paddingTop: 12, paddingBottom: 14, borderTopWidth: 1, borderTopColor: COLORS.borderLine, backgroundColor: "#FBFDFC" },
  detailRow: { flexDirection: "row", alignItems: "flex-start", gap: 10 },
  detailLabel: { width: 94, color: COLORS.mutedText, fontSize: 11, fontWeight: "700" },
  detailValue: { flex: 1, color: COLORS.darkText, fontSize: 12, lineHeight: 17, textTransform: "capitalize" },
  center: { padding: 40, alignItems: "center", gap: 12 },
  helper: { color: COLORS.mutedText, fontSize: 13, lineHeight: 19 },
  messageBox: { padding: 16, gap: 12, borderWidth: 1, borderColor: COLORS.lightGray, borderRadius: 14, backgroundColor: COLORS.bgCard },
  errorText: { color: COLORS.red, fontSize: 13 },
  retry: { color: COLORS.green, fontWeight: "700" },
  bottomSpace: { height: 32 },
});
