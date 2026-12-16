import { useCallback, useEffect, useState } from "react";
import { ActivityIndicator, ScrollView, StyleSheet, TouchableOpacity, View } from "react-native";
import { Ionicons } from "@expo/vector-icons";
import { useSafeAreaInsets } from "react-native-safe-area-context";
import { Text } from "../components/typography";
import Heading from "../components/ui/Heading";
import AmazonStatCard from "../components/dashboard/AmazonStatCard";
import { COLORS } from "../constants/colors";
import { API_BASE_URL } from "../constants/config";
import { useAuth } from "../services/auth/AuthContext";

type Member = Record<string, any>;

// Edit these color values to customize each section badge.
const SECTION_BADGE_COLORS: Record<string, { backgroundColor: string; color: string; borderColor: string }> = {
  LIVE_DASHBOARD: { backgroundColor: "##5EA68E26", color: "#5EA68E", borderColor: "#5EA68E" },
  FINANCE_DASHBOARDS: { backgroundColor: "#B75A5A26", color: "#B75A5A", borderColor: "#B75A5A" },
  BUSINESS_INTELLIGENCE: { backgroundColor: "#ED9F5026", color: "#ED9F50", borderColor: "#ED9F50" },
  INVENTORY_PLANNING: { backgroundColor: "#3A8EA426", color: "#3A8EA4", borderColor: "#3A8EA4" },
};

const COUNTRY_CARD_BORDER_COLORS: Record<string, string> = {
  UK: COLORS.green,
  US: COLORS.green,
};

function getSectionBadgePalette(section: string) {
  const key = section.trim().replace(/[\s-]+/g, "_").toUpperCase();
  return SECTION_BADGE_COLORS[key] ?? { backgroundColor: "#F3F6F4", color: COLORS.mutedText, borderColor: COLORS.lightGray };
}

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
              const countryEntries: [string, string[]][] = Object.keys(countryAccess).length
                ? Object.entries(countryAccess)
                : memberCountries.map((country) => [country, memberModules]);
              const singleCountry = countryEntries.length === 1;
              return <View key={memberId} style={styles.memberCard}>
                <TouchableOpacity accessibilityRole="button" accessibilityState={{ expanded }} onPress={() => setExpandedMemberId(expanded ? null : memberId)} style={[styles.memberRow, expanded && styles.memberRowExpanded]}>
                  <View style={styles.avatar}><Text style={styles.avatarText}>{String(member.member_name || member.name || "T").slice(0, 1).toUpperCase()}</Text></View>
                  <View style={styles.memberInfo}><Text style={styles.memberName}>{member.member_name || member.name || "Team member"}</Text><Text style={styles.memberEmail}>{member.email || ""}</Text></View>
                  <View style={styles.rowActions}><View style={[styles.chevron, expanded && styles.chevronExpanded]}><Ionicons name={expanded ? "chevron-up" : "chevron-down"} size={15} color={expanded ? COLORS.green : COLORS.mutedText} /></View></View>
                </TouchableOpacity>
                {expanded ? <View style={styles.memberDetails}>
                  <View style={styles.detailsHeading}><View><Text style={styles.detailsTitle}>Workspace access</Text></View></View>

                  <AmazonStatCard label="Role" current={0} displayValue={member.role || member.member_role || "Member"} compact previous={null} loading={false} formatter={(value) => value} bottomLabel="Previous" deltaPct={null} hidePrevious borderColor={COLORS.yellow} style={styles.roleStat} />
                  <View style={styles.accessSection}>
                    <Text style={styles.sectionLabel}>COUNTRY PERMISSIONS</Text>
                    <View style={styles.countryGrid}>
                      {countryEntries.map(([country, modules]) => (
                        <AmazonStatCard
                          key={country}
                          label={country}
                          current={modules.length}
                          displayValue={(
                            <View style={[styles.sectionBadges, singleCountry && styles.sectionBadgesGrid]}>
                              {modules.length ? modules.map((module) => {
                                const palette = getSectionBadgePalette(module);
                                return (
                                  <View key={module} style={[styles.sectionBadge, singleCountry && styles.sectionBadgeGrid, { backgroundColor: palette.backgroundColor }]}>
                                    <Text style={[styles.sectionBadgeText, { color: palette.color }]}>
                                      {module.toLowerCase().replace(/_/g, " ")}
                                    </Text>
                                  </View>
                                );
                              }) : <Text style={styles.noAccess}>No sections selected</Text>}borderColor={COLORS.green}
                            </View>
                          )}
                          compact
                          labelColor={COLORS.green}
                          previous={null}
                          loading={false}
                          formatter={(value) => value}
                          bottomLabel="Previous"
                          deltaPct={null}
                          hidePrevious
                          borderColor={COUNTRY_CARD_BORDER_COLORS[country.trim().toUpperCase()] ?? COLORS.green}
                          style={styles.countryStat}
                        />
                      ))}
                    </View>
                  </View>
                </View> : null}
              </View>;
            })}</View>}
      <View style={styles.bottomSpace} />
    </ScrollView>
  </View>;
}

const styles = StyleSheet.create({
  screen: { flex: 1, backgroundColor: COLORS.bgApp },
  content: { padding: 16, paddingBottom: 20 },
  subtitle: { color: COLORS.mutedText, fontSize: 14, lineHeight: 20, marginTop: 5, marginBottom: 18 },
  list: { gap: 12 },
  memberCard: { overflow: "hidden", borderRadius: 14, borderWidth: 1, borderColor: COLORS.borderLine, backgroundColor: COLORS.bgCard },
  memberRow: { minHeight: 72, flexDirection: "row", alignItems: "center", gap: 10, padding: 12 },
  memberRowExpanded: { backgroundColor: "#FBFDFC" },
  avatar: { width: 40, height: 40, borderRadius: 20, alignItems: "center", justifyContent: "center", backgroundColor: COLORS.darkBlue },
  avatarText: { color: COLORS.lightYellow, fontWeight: "700" },
  memberInfo: { flex: 1, minWidth: 0 },
  memberName: { color: COLORS.darkText, fontSize: 14, fontWeight: "700" },
  memberEmail: { color: COLORS.mutedText, fontSize: 12, marginTop: 3 },
  rowActions: { alignItems: "flex-end", gap: 6 },
  role: { color: COLORS.green, fontSize: 10, fontWeight: "700", textTransform: "capitalize" },
  chevron: { width: 26, height: 26, borderRadius: 13, alignItems: "center", justifyContent: "center", backgroundColor: "#F3F6F4" },
  chevronExpanded: { backgroundColor: "#EAF7F1" },
  memberDetails: { gap: 14, paddingHorizontal: 14, paddingTop: 15, paddingBottom: 16, borderTopWidth: 1, borderTopColor: COLORS.borderLine, backgroundColor: "#FBFDFC" },
  detailsHeading: { flexDirection: "row", alignItems: "center", justifyContent: "space-between" },
  detailsTitle: { color: COLORS.darkText, fontSize: 12, fontWeight: "700" },
  detailsHint: { color: COLORS.mutedText, fontSize: 10, marginTop: 3 },
  roleStat: { width: "100%" },
  accessSection: { gap: 8 },
  sectionLabel: { color: COLORS.mutedText, fontSize: 9, fontWeight: "700", letterSpacing: 0.7, marginTop: 2 },
  countryGrid: { flexDirection: "row", flexWrap: "wrap", gap: 8 },
  countryStat: { flexBasis: "48%", flexGrow: 1, minWidth: 0, paddingHorizontal: 9, paddingVertical: 9 },
  sectionBadges: { alignItems: "flex-start", gap: 5, marginTop: 2 },
  sectionBadgesGrid: { width: "100%", flexDirection: "row", flexWrap: "wrap", alignItems: "stretch" },
  sectionBadge: { alignSelf: "flex-start", alignItems: "center", justifyContent: "center", maxWidth: "100%", paddingHorizontal: 7, paddingVertical: 4, borderRadius: 12, backgroundColor: "#EAF7F1" },
  sectionBadgeGrid: { width: "48%", alignSelf: "auto" },
  sectionBadgeText: { color: COLORS.green, fontSize: 9, lineHeight: 12, fontWeight: "600", textAlign: "center", textTransform: "capitalize" },
  noAccess: { color: COLORS.mutedText, fontSize: 9, fontStyle: "italic" },
  center: { padding: 40, alignItems: "center", gap: 12 },
  helper: { color: COLORS.mutedText, fontSize: 13, lineHeight: 19 },
  messageBox: { padding: 16, gap: 12, borderWidth: 1, borderColor: COLORS.lightGray, borderRadius: 14, backgroundColor: COLORS.bgCard },
  errorText: { color: COLORS.red, fontSize: 13 },
  retry: { color: COLORS.green, fontWeight: "700" },
  bottomSpace: { height: 32 },
});
