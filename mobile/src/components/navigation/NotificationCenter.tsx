import React, { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { Animated, Modal, Pressable, ScrollView, StyleSheet, TouchableOpacity, useWindowDimensions, View } from "react-native";
import { Ionicons } from "@expo/vector-icons";
import { GestureHandlerRootView, PanGestureHandler, State as GestureState, type PanGestureHandlerStateChangeEvent } from "react-native-gesture-handler";
import { Text } from "../typography";
import { COLORS } from "../../constants/colors";
import { API_BASE_URL } from "../../constants/config";
import { useAuth } from "../../services/auth/AuthContext";
import type { ActionItemNavigationTarget, Assignment } from "../dashboard/ActionItems";
import Loader from "../ui/Loader";

type Item = Assignment["item"] & { statusUpdatedAt?: number };
type NotificationAssignment = Assignment & {
  seen_at?: string | null;
  assigned_by_name?: string | null;
  unread_comment?: { id: string; at: string; author_name: string; preview: string; count: number } | null;
};

const PRIORITY_COLORS: Record<
  string,
  { text: string; background: string }
> = {
  Critical: {
    text: "#B75A5A",
    background: "#B75A5A26",
  },
  High: {
    text: "#D97706",
    background: "#ED9F5026",
  },
  Medium: {
    text: "#ED9F50",
    background: "#FEF3C7",
  },
  Opportunity: {
    text: "#77BCDA",
    background: "#77BCDA26",
  },
};

const DEFAULT_PRIORITY_COLOR = {
  text: COLORS.green,
  background: "#EAF4EF",
};

export default function NotificationCenter({ visible, country, previewMode = false, onClose, onCountChange, onActionItemOpen }: { visible: boolean; country: string; previewMode?: boolean; onClose: () => void; onCountChange: (count: number) => void; onActionItemOpen?: (target: ActionItemNavigationTarget) => void }) {
  const { token } = useAuth();
  const { height: viewportHeight } = useWindowDimensions();
  const sheetTranslateY = useRef(new Animated.Value(viewportHeight)).current;
  const backdropOpacity = useRef(new Animated.Value(0)).current;
  const [items, setItems] = useState<Item[]>([]);
  const [assignments, setAssignments] = useState<NotificationAssignment[]>([]);
  const [role, setRole] = useState<string | null>(null);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState("");

  useEffect(() => {
    if (!visible) return;
    sheetTranslateY.setValue(viewportHeight);
    backdropOpacity.setValue(0);
    const slide = Animated.timing(sheetTranslateY, { toValue: 0, duration: 260, useNativeDriver: true });
    const backdrop = Animated.sequence([
      Animated.delay(260),
      Animated.timing(backdropOpacity, { toValue: 1, duration: 1, useNativeDriver: true }),
    ]);
    slide.start();
    backdrop.start();
    return () => { slide.stop(); backdrop.stop(); };
  }, [visible, viewportHeight, sheetTranslateY, backdropOpacity]);

  const dismiss = useCallback((afterClose?: () => void) => {
    Animated.parallel([
      Animated.timing(sheetTranslateY, { toValue: viewportHeight, duration: 180, useNativeDriver: true }),
      Animated.timing(backdropOpacity, { toValue: 0, duration: 150, useNativeDriver: true }),
    ]).start(({ finished }) => { if (finished) { onClose(); afterClose?.(); } });
  }, [onClose, sheetTranslateY, backdropOpacity, viewportHeight]);
  const sheetDragEvent = useMemo(() => Animated.event(
    [{ nativeEvent: { translationY: sheetTranslateY } }],
    { useNativeDriver: true }
  ), [sheetTranslateY]);
  const handleSheetGestureState = useCallback((event: PanGestureHandlerStateChangeEvent) => {
    const { state, translationY, velocityY } = event.nativeEvent;
    if (state === GestureState.END) {
      if (translationY > 100 || velocityY > 700) dismiss();
      else Animated.spring(sheetTranslateY, { toValue: 0, useNativeDriver: true, bounciness: 0 }).start();
    } else if (state === GestureState.CANCELLED || state === GestureState.FAILED) {
      Animated.spring(sheetTranslateY, { toValue: 0, useNativeDriver: true, bounciness: 0 }).start();
    }
  }, [dismiss, sheetTranslateY]);

  const refresh = useCallback(async (signal?: AbortSignal) => {
    if (previewMode) {
      setItems([]); setAssignments([]); setError(""); setLoading(false);
      return;
    }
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
      setAssignments((assignmentData.assignments || []).filter((row: NotificationAssignment) => row.month === month && row.year === year && (country === "global" || row.country === country)));
      setRole(assignmentData.role || null);
    } catch (cause) {
      if (!signal?.aborted) setError(cause instanceof Error ? cause.message : "Could not load notifications.");
    } finally { if (!signal?.aborted) setLoading(false); }
  }, [token, country, previewMode]);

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
  const initialLoading = loading && !comments.length && !assignments.length && !items.length;
  useEffect(() => { onCountChange(count); }, [count, onCountChange]);

  const markSeen = async (assignment: NotificationAssignment, commentId?: string) => {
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

  return <Modal visible={visible} transparent animationType="none" presentationStyle="overFullScreen" statusBarTranslucent navigationBarTranslucent onRequestClose={() => dismiss()}>
    <GestureHandlerRootView style={{ flex: 1 }}>
      <View style={styles.scrim}>
        <Animated.View pointerEvents="none" style={[StyleSheet.absoluteFill, styles.backdrop, { opacity: backdropOpacity }]} />
        <Pressable style={StyleSheet.absoluteFill} onPress={() => dismiss()} accessibilityLabel="Close notifications" />
        <Animated.View style={[styles.sheet, { transform: [{ translateY: sheetTranslateY }] }]}>
          <PanGestureHandler enabled activeOffsetY={8} failOffsetX={[-30, 30]} onGestureEvent={sheetDragEvent} onHandlerStateChange={handleSheetGestureState}>
            <Animated.View>
              <View style={styles.handleWrap}><View style={styles.handle} /></View>
              <View style={styles.header}>
                <View><Text style={styles.heading}>Notifications</Text></View>
                {/* <View style={styles.headerActions}>
            <TouchableOpacity accessibilityRole="button" accessibilityLabel="Refresh notifications" onPress={() => void refresh()} style={styles.iconButton}><Ionicons name="refresh" size={20} color={COLORS.charcoal} /></TouchableOpacity>
            <TouchableOpacity accessibilityRole="button" accessibilityLabel="Close notifications" onPress={() => dismiss()} style={styles.iconButton}><Ionicons name="close" size={22} color={COLORS.charcoal} /></TouchableOpacity>
          </View> */}
              </View>
            </Animated.View>
          </PanGestureHandler>
          {!previewMode && !!error && <Text accessibilityRole="alert" style={styles.error}>{error}</Text>}
          <ScrollView style={styles.notificationList} contentContainerStyle={initialLoading && !previewMode ? styles.loadingContent : styles.content}>
            {!previewMode && initialLoading ? <Loader size={100} label="" /> : previewMode ? null : <>
              {comments.length > 0 && <Text style={styles.section}>NEW COMMENTS</Text>}
              {comments.map(row => <TouchableOpacity key={`comment-${row.id}`} style={styles.row} onPress={() => {
                if (!row.unread_comment) return;
                void markSeen(row, row.unread_comment.id);
                dismiss(() => onActionItemOpen?.({ item: row.item, assignment: row, commentId: row.unread_comment?.id }));
              }}>
                <View style={styles.rowIcon}><Ionicons name="chatbubble-ellipses-outline" size={18} color={COLORS.green} /></View><View style={styles.rowText}>
                  <Text style={styles.kicker}>{row.unread_comment?.count === 1 ? "New comment" : `${row.unread_comment?.count} new comments`}</Text>
                  <Text style={styles.title}>{row.item.title}</Text><Text style={styles.body} numberOfLines={2}>{row.unread_comment?.author_name} · {row.unread_comment?.preview}</Text>
                </View><Ionicons name="chevron-forward" size={17} color={COLORS.mutedText} />
              </TouchableOpacity>)}
              {assignments.length > 0 && <Text style={styles.section}>TEAM ASSIGNMENTS</Text>}
              {assignments.map(row => <TouchableOpacity key={`assignment-${row.id}`} style={styles.row} onPress={() => {
                void markSeen(row);
                dismiss(() => onActionItemOpen?.({ item: row.item, assignment: row }));
              }}>
                <View style={styles.rowIcon}><Ionicons name="people-outline" size={18} color={COLORS.green} /></View><View style={styles.rowText}>
                  <View style={styles.assignmentTitleRow}>
                    <Text style={styles.title}>{row.item.title}</Text>
                    <View style={[styles.assignmentBadge, row.status === "Pending" ? styles.assignmentPending : row.status === "Action Taken" ? styles.assignmentTaken : styles.assignmentResolved]}>
                      <Text style={[styles.assignmentBadgeText, row.status === "Pending" ? styles.assignmentPendingText : row.status === "Action Taken" ? styles.assignmentTakenText : styles.assignmentResolvedText]} numberOfLines={1}>Assigned to {row.member_name} · {row.status}</Text>
                    </View>
                  </View>
                  <Text style={styles.body}>{row.country.toUpperCase()} · {row.month.slice(0, 1).toUpperCase()}{row.month.slice(1, 3).toLowerCase()}'{String(row.year).slice(-2)}</Text>
                </View><Ionicons name="chevron-forward" size={17} color={COLORS.mutedText} />
              </TouchableOpacity>)}
              {items.length > 0 && <Text style={styles.section}>ACTION ITEMS</Text>}

              {items.map(item => {
                const priority = item.priority?.trim() || "";
                const priorityColor =
                  PRIORITY_COLORS[priority] || DEFAULT_PRIORITY_COLOR;

                return (
                  <TouchableOpacity
                    key={`item-${item.id}`}
                    style={styles.row}
                    onPress={() => dismiss(() => onActionItemOpen?.({ item }))}
                  >
                    <View
                      style={[
                        styles.rowIcon,
                        { backgroundColor: priorityColor.background },
                      ]}
                    >
                      <Ionicons
                        name="alert-circle-outline"
                        size={19}
                        color={priorityColor.text}
                      />
                    </View>

                    <View style={styles.rowText}>
                      <Text
                        style={[
                          styles.kicker,
                          { color: priorityColor.text },
                        ]}
                      >
                        {item.status || item.priority || "Action item"}
                      </Text>

                      <Text style={styles.title}>{item.title}</Text>

                      <Text style={styles.body} numberOfLines={2}>
                        {item.reason}
                      </Text>
                    </View>
                  </TouchableOpacity>
                );
              })}

              {!loading && !error && !comments.length && !assignments.length && !items.length && <Text style={styles.empty}>No notifications for this period.</Text>}
            </>}
          </ScrollView>
          <TouchableOpacity accessibilityRole="button" style={styles.doneButton} onPress={() => dismiss()}><Text style={styles.doneText}>Done</Text></TouchableOpacity>
        </Animated.View>
      </View>
    </GestureHandlerRootView>
  </Modal>;
}

const styles = StyleSheet.create({
  scrim: { flex: 1, justifyContent: "flex-end" }, backdrop: { backgroundColor: "rgba(16,24,20,0.42)" },
  sheet: { height: "80%", maxHeight: "88%", minHeight: "55%", backgroundColor: COLORS.bgCard, borderTopLeftRadius: 22, borderTopRightRadius: 22, paddingBottom: 16, overflow: "hidden" },
  handleWrap: { alignItems: "center", paddingTop: 10, paddingBottom: 6 }, handle: { width: 42, height: 4, borderRadius: 3, backgroundColor: "#C7CDD4" },
  header: { paddingHorizontal: 20, paddingBottom: 14, borderBottomWidth: 1, borderBottomColor: COLORS.borderLine, flexDirection: "row", alignItems: "center", justifyContent: "space-between" },
  heading: { color: COLORS.darkText, fontSize: 20, fontWeight: "700" }, subheading: { marginTop: 3, color: COLORS.mutedText, fontSize: 12 },
  headerActions: { flexDirection: "row", gap: 8 }, iconButton: { width: 36, height: 36, borderRadius: 18, backgroundColor: COLORS.bgPill, alignItems: "center", justifyContent: "center" },
  error: { color: COLORS.red, paddingHorizontal: 20, paddingVertical: 8, fontSize: 13 },
  notificationList: { flex: 1 }, content: { flexGrow: 1, paddingBottom: 0 }, loadingContent: { flexGrow: 1, alignItems: "center", justifyContent: "center" }, section: { color: COLORS.green, fontSize: 10, fontWeight: "800", letterSpacing: 1, paddingHorizontal: 20, paddingTop: 16, paddingBottom: 5 },
  row: { flexDirection: "row", alignItems: "center", gap: 11, paddingHorizontal: 18, paddingVertical: 13, borderBottomWidth: StyleSheet.hairlineWidth, borderBottomColor: COLORS.borderLine },
  rowIcon: { width: 34, height: 34, borderRadius: 17, backgroundColor: "#EAF4EF", alignItems: "center", justifyContent: "center" }, rowText: { flex: 1, gap: 3 },
  kicker: { color: COLORS.green, fontSize: 10, fontWeight: "700" }, assignmentTitleRow: { flexDirection: "row", alignItems: "center", flexWrap: "wrap", gap: 6 }, title: { color: COLORS.darkText, fontSize: 13, fontWeight: "700", flexShrink: 1 }, assignmentBadge: { minHeight: 24, justifyContent: "center", borderWidth: 1, borderRadius: 999, paddingHorizontal: 8, maxWidth: "100%" }, assignmentPending: { borderColor: "#FDE68A", backgroundColor: "#FFFBEB" }, assignmentTaken: { borderColor: "#BAE6FD", backgroundColor: "#F0F9FF" }, assignmentResolved: { borderColor: "#A7F3D0", backgroundColor: "#ECFDF5" }, assignmentBadgeText: { fontSize: 9, fontWeight: "700" }, assignmentPendingText: { color: "#B45309" }, assignmentTakenText: { color: "#0369A1" }, assignmentResolvedText: { color: "#047857" }, body: { color: COLORS.mutedText, fontSize: 11 }, empty: { color: COLORS.mutedText, textAlign: "center", padding: 32, fontSize: 14 },
  doneButton: { marginHorizontal: 20, marginTop: 10, minHeight: 44, borderRadius: 10, backgroundColor: COLORS.green, alignItems: "center", justifyContent: "center" }, doneText: { color: COLORS.white, fontWeight: "700", fontSize: 14 },
});
