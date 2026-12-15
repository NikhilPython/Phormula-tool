import React, { useCallback, useEffect, useMemo, useState } from "react";
import { ActivityIndicator, Modal, Pressable, ScrollView, StyleSheet, TouchableOpacity, View } from "react-native";
import { Ionicons } from "@expo/vector-icons";
import { Text } from "../typography";
import { COLORS } from "../../constants/colors";
import { API_BASE_URL } from "../../constants/config";
import { useAuth } from "../../services/auth/AuthContext";

type Item = { id: string; title: string; reason?: string; priority?: string; status?: string; statusUpdatedAt?: number };
type Assignment = {
  id: string; item: Item; status: string; member_name: string; can_act: boolean; seen_at?: string | null;
  country: string; month: string; year: number; assigned_at: string; assigned_by_name?: string | null;
  unread_comment?: { id: string; at: string; author_name: string; preview: string; count: number } | null;
};

export default function NotificationCenter({ visible, country, onClose, onCountChange }: { visible: boolean; country: string; onClose: () => void; onCountChange: (count: number) => void }) {
  const { token } = useAuth();
  const [items, setItems] = useState<Item[]>([]);
  const [assignments, setAssignments] = useState<Assignment[]>([]);
  const [role, setRole] = useState<string | null>(null);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState("");

  const refresh = useCallback(async (signal?: AbortSignal) => {
    if (!token) return;
    setLoading(true); setError("");
    const now = new Date();
    const month = new Intl.DateTimeFormat("en-US", { month: "long" }).format(now).toLowerCase();
    const year = now.getFullYear();
    const params = new URLSearchParams({ country_key: country, month_name: month, year: String(year), start_day: "1", end_day: String(now.getDate()) });
    const headers = { Accept: "application/json", Authorization: `Bearer ${token}` };
    try {
      const [actionResponse, assignmentResponse] = await Promise.all([
        fetch(`${API_BASE_URL}/dashboard/action-items?${params}`, { headers, signal }),
        fetch(`${API_BASE_URL}/dashboard/action-assignments`, { headers, signal }),
      ]);
      const [actionData, assignmentData] = await Promise.all([actionResponse.json(), assignmentResponse.json()]);
      if (!actionResponse.ok || !Array.isArray(actionData.items)) throw new Error(actionData.error || "Could not load action items.");
      if (!assignmentResponse.ok) throw new Error(assignmentData.error || "Could not load team assignments.");
      if (signal?.aborted) return;
      setItems(actionData.items.filter((item: Item) => !["referral-fee-variance", "fee-variance"].includes(item.id)));
      setAssignments((assignmentData.assignments || []).filter((row: Assignment) => row.month === month && row.year === year && (country === "global" || row.country === country)));
      setRole(assignmentData.role || null);
    } catch (cause) {
      if (!signal?.aborted) setError(cause instanceof Error ? cause.message : "Could not load notifications.");
    } finally { if (!signal?.aborted) setLoading(false); }
  }, [token, country]);

  useEffect(() => {
    const controller = new AbortController();
    // Load for the header badge, then refresh each time the sheet is reopened.
    // eslint-disable-next-line react-hooks/set-state-in-effect
    void refresh(controller.signal);
    return () => controller.abort();
  }, [visible, refresh]);

  const comments = useMemo(() => assignments.filter(row => row.unread_comment).sort((a, b) => Date.parse(b.unread_comment?.at || "") - Date.parse(a.unread_comment?.at || "")), [assignments]);
  const memberUnread = role === "member" ? assignments.filter(row => row.can_act && !row.seen_at) : [];
  const count = items.length + memberUnread.length + comments.reduce((sum, row) => sum + (row.unread_comment?.count || 0), 0);
  useEffect(() => { onCountChange(count); }, [count, onCountChange]);

  const markSeen = async (assignment: Assignment, commentId?: string) => {
    if (!token) return;
    try {
      const response = await fetch(`${API_BASE_URL}/dashboard/action-assignments/${assignment.id}${commentId ? "/activity/seen" : ""}`, {
        method: commentId ? "POST" : "PATCH",
        headers: { Accept: "application/json", "Content-Type": "application/json", Authorization: `Bearer ${token}` },
        body: JSON.stringify(commentId ? { comment_id: commentId } : { operation: "seen" }),
      });
      if (!response.ok) throw new Error("Could not update notification status.");
      await refresh();
    } catch (cause) { setError(cause instanceof Error ? cause.message : "Could not update notification status."); }
  };

  return <Modal visible={visible} transparent animationType="slide" onRequestClose={onClose}>
    <View style={styles.scrim}>
      <Pressable style={StyleSheet.absoluteFill} onPress={onClose} accessibilityLabel="Close notifications" />
      <View style={styles.sheet}>
        <View style={styles.header}>
          <View><Text style={styles.heading}>Notifications</Text><Text style={styles.subheading}>{count} new or active updates</Text></View>
          <View style={styles.headerActions}>
            <TouchableOpacity accessibilityRole="button" accessibilityLabel="Refresh notifications" onPress={() => void refresh()} style={styles.iconButton}><Ionicons name="refresh" size={20} color={COLORS.charcoal} /></TouchableOpacity>
            <TouchableOpacity accessibilityRole="button" accessibilityLabel="Close notifications" onPress={onClose} style={styles.iconButton}><Ionicons name="close" size={22} color={COLORS.charcoal} /></TouchableOpacity>
          </View>
        </View>
        {loading && <View style={styles.loading}><ActivityIndicator color={COLORS.green} /><Text style={styles.muted}>Loading notifications…</Text></View>}
        {!!error && <Text accessibilityRole="alert" style={styles.error}>{error}</Text>}
        <ScrollView contentContainerStyle={styles.content}>
          {comments.length > 0 && <Text style={styles.section}>NEW COMMENTS</Text>}
          {comments.map(row => <TouchableOpacity key={`comment-${row.id}`} style={styles.row} onPress={() => row.unread_comment && void markSeen(row, row.unread_comment.id)}>
            <View style={styles.rowIcon}><Ionicons name="chatbubble-ellipses-outline" size={18} color={COLORS.green} /></View><View style={styles.rowText}>
              <Text style={styles.kicker}>{row.unread_comment?.count === 1 ? "New comment" : `${row.unread_comment?.count} new comments`}</Text>
              <Text style={styles.title}>{row.item.title}</Text><Text style={styles.body} numberOfLines={2}>{row.unread_comment?.author_name} · {row.unread_comment?.preview}</Text>
            </View><Ionicons name="chevron-forward" size={17} color={COLORS.mutedText} />
          </TouchableOpacity>)}
          {assignments.length > 0 && <Text style={styles.section}>TEAM ASSIGNMENTS</Text>}
          {assignments.map(row => <TouchableOpacity key={`assignment-${row.id}`} style={styles.row} onPress={() => void markSeen(row)}>
            <View style={styles.rowIcon}><Ionicons name="people-outline" size={18} color={COLORS.green} /></View><View style={styles.rowText}>
              <Text style={styles.kicker}>{row.status}{role === "member" && row.can_act && !row.seen_at ? " · NEW" : ""}</Text>
              <Text style={styles.title}>{row.item.title}</Text><Text style={styles.body}>{row.country.toUpperCase()} · {row.month} {row.year} · {role === "member" && row.can_act ? "Assigned to you" : row.member_name}</Text>
            </View><Ionicons name="chevron-forward" size={17} color={COLORS.mutedText} />
          </TouchableOpacity>)}
          {items.length > 0 && <Text style={styles.section}>ACTION ITEMS</Text>}
          {items.map(item => <View key={`item-${item.id}`} style={styles.row}>
            <View style={styles.rowIcon}><Ionicons name="alert-circle-outline" size={19} color={item.priority === "Critical" ? COLORS.red : COLORS.green} /></View><View style={styles.rowText}>
              <Text style={styles.kicker}>{item.status || item.priority || "Action item"}</Text><Text style={styles.title}>{item.title}</Text><Text style={styles.body} numberOfLines={2}>{item.reason}</Text>
            </View>
          </View>)}
          {!loading && !error && !comments.length && !assignments.length && !items.length && <Text style={styles.empty}>No notifications for this period.</Text>}
        </ScrollView>
        <TouchableOpacity accessibilityRole="button" style={styles.doneButton} onPress={onClose}><Text style={styles.doneText}>Done</Text></TouchableOpacity>
      </View>
    </View>
  </Modal>;
}

const styles = StyleSheet.create({
  scrim: { flex: 1, justifyContent: "flex-end", backgroundColor: "rgba(16,24,20,0.42)" },
  sheet: { maxHeight: "88%", minHeight: "55%", backgroundColor: COLORS.bgCard, borderTopLeftRadius: 22, borderTopRightRadius: 22, paddingTop: 20, paddingBottom: 20 },
  header: { paddingHorizontal: 20, paddingBottom: 14, borderBottomWidth: 1, borderBottomColor: COLORS.borderLine, flexDirection: "row", alignItems: "center", justifyContent: "space-between" },
  heading: { color: COLORS.darkText, fontSize: 20, fontWeight: "700" }, subheading: { marginTop: 3, color: COLORS.mutedText, fontSize: 12 },
  headerActions: { flexDirection: "row", gap: 8 }, iconButton: { width: 36, height: 36, borderRadius: 18, backgroundColor: COLORS.bgPill, alignItems: "center", justifyContent: "center" },
  loading: { flexDirection: "row", alignItems: "center", gap: 9, padding: 14 }, muted: { color: COLORS.mutedText, fontSize: 13 }, error: { color: COLORS.red, paddingHorizontal: 20, paddingVertical: 8, fontSize: 13 },
  content: { paddingBottom: 16 }, section: { color: COLORS.green, fontSize: 10, fontWeight: "800", letterSpacing: 1, paddingHorizontal: 20, paddingTop: 16, paddingBottom: 5 },
  row: { flexDirection: "row", alignItems: "center", gap: 11, paddingHorizontal: 18, paddingVertical: 13, borderBottomWidth: StyleSheet.hairlineWidth, borderBottomColor: COLORS.borderLine },
  rowIcon: { width: 34, height: 34, borderRadius: 17, backgroundColor: "#EAF4EF", alignItems: "center", justifyContent: "center" }, rowText: { flex: 1, gap: 3 },
  kicker: { color: COLORS.green, fontSize: 10, fontWeight: "700" }, title: { color: COLORS.darkText, fontSize: 13, fontWeight: "700" }, body: { color: COLORS.mutedText, fontSize: 11 }, empty: { color: COLORS.mutedText, textAlign: "center", padding: 32, fontSize: 14 },
  doneButton: { marginHorizontal: 20, marginTop: 10, minHeight: 44, borderRadius: 10, backgroundColor: COLORS.green, alignItems: "center", justifyContent: "center" }, doneText: { color: COLORS.white, fontWeight: "700", fontSize: 14 },
});
