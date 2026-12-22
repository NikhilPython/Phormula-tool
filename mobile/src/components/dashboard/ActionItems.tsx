import React, { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { ActivityIndicator, Animated, Modal, Pressable, ScrollView, StyleSheet, TextInput, TouchableOpacity, useWindowDimensions, View } from "react-native";
import * as SecureStore from "expo-secure-store";
import { Ionicons } from "@expo/vector-icons";
import { useRouter } from "expo-router";
import { GestureHandlerRootView, PanGestureHandler, State as GestureState, type PanGestureHandlerStateChangeEvent } from "react-native-gesture-handler";
import { Text } from "../typography";
import Heading from "../ui/Heading";
import SegmentedToggle from "../ui/SegmentedToggle";
import { API_BASE_URL } from "../../constants/config";
import { COLORS } from "../../constants/colors";
import { useAuth } from "../../services/auth/AuthContext";

export type Item = { id: string; title: string; reason: string; priority: string; action: string; category: string; metrics: { label: string; value: string }[]; status?: string };
export type Assignment = { id: string; item: Item; status: "Pending" | "Action Taken" | "Resolved"; member_name: string; member_id: number; can_act: boolean; can_reassign: boolean; can_comment: boolean; can_retry_email: boolean; email_sent_at: string | null; assigned_at: string; taken_at: string | null; resolved_at: string | null; activity_updated_at: string | null; unread_comment?: { id: string } | null; country: string; month: string; year: number };
export type ActionItemNavigationTarget = { item: Item; assignment?: Assignment; commentId?: string };
type Activity = { id?: string; type: string; at: string; actor_name: string; assignee_name?: string; comment?: string; is_mine?: boolean };
const views = ["Action Items", "Action Taken", "Action Resolved", "Action Assigned"] as const;
const metricDisplayOrder = new Map([["Products", 0], ["SKUs", 0], ["Affected SKUs", 0], ["New SKUs", 0], ["Sea dispatch", 1], ["Air dispatch", 2]]);
const priorityStyles = StyleSheet.create({
  badge: { minWidth: 68, minHeight: 28, alignItems: "center", justifyContent: "center", borderWidth: 1, borderRadius: 6, paddingHorizontal: 9 },
  critical: { borderColor: "#FFB8B8", backgroundColor: "#FFF2F2" },
  high: { borderColor: "#FFD0B5", backgroundColor: "#FFF6EF" },
  medium: { borderColor: "#F3D99B", backgroundColor: "#FFF9EA" },
  opportunity: { borderColor: "#A9DDCF", backgroundColor: "#EFFAF6" },
  custom: { borderColor: "#E2E8F0", backgroundColor: "#F8FAFC" },
  criticalText: { color: "#E83D3D", fontSize: 10, fontWeight: "700" as const },
  highText: { color: "#E56A25", fontSize: 10, fontWeight: "700" as const },
  mediumText: { color: "#D59000", fontSize: 10, fontWeight: "700" as const },
  opportunityText: { color: "#168A70", fontSize: 10, fontWeight: "700" as const },
  customText: { color: "#64748B", fontSize: 10, fontWeight: "700" as const },
});
const lifecycleStyles = StyleSheet.create({
  titleRow: { flexDirection: "row", alignItems: "center", flexWrap: "wrap", gap: 6 },
  title: { flex: 1, minWidth: 0 },
  badge: { minHeight: 28, justifyContent: "center", borderWidth: 1, borderRadius: 999, paddingHorizontal: 8 },
  assigneeBadge: { minHeight: 28, justifyContent: "center", borderWidth: 1, borderColor: "#9FD1C6", borderRadius: 999, backgroundColor: "#E8F7F3", paddingHorizontal: 8 },
  pending: { borderColor: "#FDE68A", backgroundColor: "#FFFBEB" },
  assignedTaken: { borderColor: "#BAE6FD", backgroundColor: "#F0F9FF" },
  assignee: { color: "#087D68", fontSize: 9, fontWeight: "700" as const },
  pendingText: { color: "#B45309", fontSize: 9, fontWeight: "700" as const },
  assignedTakenText: { color: "#0369A1", fontSize: 9, fontWeight: "700" as const },
  taken: { borderColor: "#BAE6FD", backgroundColor: "#F0F9FF" },
  resolved: { borderColor: "#A7F3D0", backgroundColor: "#ECFDF5" },
  takenText: { color: "#0369A1", fontSize: 9, fontWeight: "700" as const },
  resolvedText: { color: "#047857", fontSize: 9, fontWeight: "700" as const },
});
const modalStatusStyles = StyleSheet.create({
  row: { flexDirection: "row", alignItems: "center", justifyContent: "space-between", gap: 8 },
  title: { flex: 1, minWidth: 0 },
  badge: { minHeight: 28, maxWidth: "58%", justifyContent: "center", borderWidth: 1, borderRadius: 999, paddingHorizontal: 9 },
  pending: { borderColor: "#FDE68A", backgroundColor: "#FFFBEB" },
  taken: { borderColor: "#BAE6FD", backgroundColor: "#F0F9FF" },
  resolved: { borderColor: "#A7F3D0", backgroundColor: "#ECFDF5" },
  pendingText: { color: "#B45309", fontSize: 10, fontWeight: "700" as const, flexShrink: 1 },
  takenText: { color: "#0369A1", fontSize: 10, fontWeight: "700" as const, flexShrink: 1 },
  resolvedText: { color: "#047857", fontSize: 10, fontWeight: "700" as const, flexShrink: 1 },
});
const actionButtonStyles = StyleSheet.create({
  assign: { minHeight: 36, justifyContent: "center", borderWidth: 1, borderColor: "#9FD1C6", borderRadius: 8, paddingHorizontal: 10, paddingVertical: 9 },
  assignText: { color: "#087D68", fontSize: 10, fontWeight: "600" as const },
  markTaken: { minHeight: 28, justifyContent: "center", borderWidth: 1, borderColor: COLORS.green, borderRadius: 8, backgroundColor: COLORS.green, paddingHorizontal: 10, paddingVertical: 7 },
  markTakenText: { color: COLORS.lightYellow, fontSize: 10, fontWeight: "700" as const },
  centered: { alignItems: "center", justifyContent: "center" },
  sheetSubmit: { minHeight: 44, alignSelf: "stretch", alignItems: "center", justifyContent: "center", paddingVertical: 8 },
  sheetSubmitText: { fontSize: 14 },
});
const modalSheetStyles = StyleSheet.create({
  overlay: { flex: 1, justifyContent: "flex-end" },
  backdrop: { backgroundColor: "rgba(15, 23, 42, 0.42)" },
  content: { flex: 1, backgroundColor: "white" },
  bottom: { flex: 0, width: "100%", maxHeight: "90%", borderTopLeftRadius: 22, borderTopRightRadius: 22, paddingBottom: 8, overflow: "hidden" },
  compactBody: { paddingBottom: 8 },
  handleWrap: { alignItems: "center", paddingTop: 10, paddingBottom: 6 },
  handle: { width: 42, height: 4, borderRadius: 3, backgroundColor: "#C7CDD4" },
});
const makeId = () => "xxxxxxxx-xxxx-4xxx-yxxx-xxxxxxxxxxxx".replace(/[xy]/g, (character) => {
  const random = Math.floor(Math.random() * 16);
  return (character === "x" ? random : (random & 0x3) | 0x8).toString(16);
});
const textOf = (e: unknown) => e instanceof Error ? e.message : "Something went wrong. Please try again.";
const COMMENT_MONTHS = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
function formatCommentTimestamp(value: string) {
  const date = new Date(value);
  if (Number.isNaN(date.getTime())) return "";
  const day = date.getDate();
  const month = COMMENT_MONTHS[date.getMonth()];
  const year = String(date.getFullYear()).slice(-2);
  const hour = date.getHours() % 12 || 12;
  const minute = String(date.getMinutes()).padStart(2, "0");
  const period = date.getHours() < 12 ? "am" : "pm";
  return `${day} ${month} ${year}, ${hour}:${minute} ${period}`;
}

export default function ActionItems({ token, country, month, year, previewMode = false, pendingTarget, dashboardScrollRef, dashboardScrollOffsetRef, onTargetHandled }: { token: string | null; country: string; month: string; year: number; previewMode?: boolean; pendingTarget?: ActionItemNavigationTarget | null; dashboardScrollRef?: React.RefObject<React.ComponentRef<typeof ScrollView> | null>; dashboardScrollOffsetRef?: React.MutableRefObject<number>; onTargetHandled?: () => void }) {
  const { user } = useAuth();
  const readOnly = user?.is_member === true;
  const router = useRouter();
  const { height: viewportHeight, width: viewportWidth } = useWindowDimensions();
  const sheetTranslateY = useRef(new Animated.Value(viewportHeight)).current;
  const backdropOpacity = useRef(new Animated.Value(0)).current;
  const [items, setItems] = useState<Item[]>([]); const [assignments, setAssignments] = useState<Assignment[]>([]); const [taken, setTaken] = useState<Record<string, boolean>>({}); const [resolved, setResolved] = useState<Record<string, boolean>>({}); const [role, setRole] = useState<"owner" | "member" | null>(null); const [historyReady, setHistoryReady] = useState(false);
  const [tab, setTab] = useState<typeof views[number]>("Action Items"); const [loading, setLoading] = useState(false); const [error, setError] = useState(""); const [dialog, setDialog] = useState<"create" | "assign" | "details" | null>(null); const [selected, setSelected] = useState<Item | null>(null); const [selectedAssignment, setSelectedAssignment] = useState<Assignment | null>(null);
  const [members, setMembers] = useState<{ id: number; name: string; email: string | null }[]>([]); const [memberId, setMemberId] = useState(""); const [customCountry, setCustomCountry] = useState(country === "global" ? "" : country); const [title, setTitle] = useState(""); const [description, setDescription] = useState(""); const [saving, setSaving] = useState(false); const [feedback, setFeedback] = useState("");
  const [activity, setActivity] = useState<Activity[]>([]); const [comment, setComment] = useState(""); const [retry, setRetry] = useState(0);
  const [highlightedItemId, setHighlightedItemId] = useState<string | null>(null);
  const [loadedScope, setLoadedScope] = useState<string | null>(null);
  const shimmerTranslateX = useRef(new Animated.Value(-viewportWidth * 0.7)).current;
  const shimmerOpacity = useRef(new Animated.Value(0)).current;
  const shimmerSurfaceProgress = useRef(new Animated.Value(0)).current;
  const actionCardRefs = useRef(new Map<string, React.ComponentRef<typeof View>>());
  const headers = useMemo(() => ({ Accept: "application/json", Authorization: `Bearer ${token}` }), [token]);
  const request = useCallback(async (path: string, init: RequestInit = {}) => { const h = { ...headers, ...(init.body ? { "Content-Type": "application/json" } : {}) }; const res = await fetch(`${API_BASE_URL}/dashboard/action-assignments${path}`, { ...init, headers: h }); const data = await res.json().catch(() => null); if (!res.ok) throw new Error(data?.error || data?.message || "Request failed."); return data; }, [headers]);
  const historyKey = `action-state:${country}:${month.toLowerCase()}:${year}`;
  useEffect(() => { let active = true; setHistoryReady(false); void SecureStore.getItemAsync(historyKey).then(raw => { if (!active) return; if (raw) { const value = JSON.parse(raw); setTaken(value.taken || {}); setResolved(value.resolved || {}); } setHistoryReady(true); }).catch(() => { if (active) setHistoryReady(true); }); return () => { active = false }; }, [historyKey]);
  useEffect(() => { if (historyReady) void SecureStore.setItemAsync(historyKey, JSON.stringify({ taken, resolved })).catch(() => { }); }, [historyKey, taken, resolved, historyReady]);
  const load = useCallback(async (signal?: AbortSignal) => { if (!token) return; setLoading(true); setError(""); try { const url = new URL(`${API_BASE_URL}/dashboard/action-items`); url.searchParams.set("country_key", country); url.searchParams.set("month_name", month.toLowerCase()); url.searchParams.set("year", String(year)); url.searchParams.set("start_day", "1"); url.searchParams.set("end_day", String(new Date().getDate())); const [a, b] = await Promise.all([fetch(url.toString(), { headers, signal }), request("", { signal })]); const x = await a.json(); if (!a.ok || !Array.isArray(x.items)) throw new Error(x.error || "Could not load action items."); if (signal?.aborted) return; setRole(b.role || null); setItems(x.items.filter((i: Item) => !(["referral-fee-variance", "fee-variance"].includes(i.id)))); setAssignments(Array.isArray(b.assignments) ? b.assignments.filter((v: Assignment) => v.month === month.toLowerCase() && v.year === year && (country === "global" || v.country === country)) : []); setLoadedScope(historyKey); } catch (e) { if (!signal?.aborted) setError(textOf(e)); } finally { if (!signal?.aborted) setLoading(false); } }, [token, country, month, year, headers, request, historyKey]);
  useEffect(() => { if (previewMode) { setItems([]); setAssignments([]); setError(""); setLoading(false); return; } const c = new AbortController(); void load(c.signal); return () => c.abort(); }, [load, previewMode]);
  const refresh = () => { setRetry(v => v + 1); };
  useEffect(() => { if (retry) void load(); }, [retry, load]);
  const rows = useMemo(() => { const result = items.map(item => ({ item, status: resolved[item.id] ? "Resolved" : taken[item.id] ? "Action Taken" : item.status || "Pending", assignment: undefined as Assignment | undefined })); for (const a of assignments) { const index = result.findIndex(r => r.item.id === a.item.id); if (index >= 0) result[index] = { item: a.item, status: a.status, assignment: a }; else result.push({ item: a.item, status: a.status, assignment: a }); } return result; }, [items, assignments, taken, resolved]);
  const visible = rows.filter(r => tab === "Action Items" ? r.status !== "Resolved" : tab === "Action Taken" ? r.status === "Action Taken" : tab === "Action Resolved" ? r.status === "Resolved" : Boolean(r.assignment));
  const saveAssignment = (updated: Assignment) => setAssignments(prev => prev.map(a => a.id === updated.id ? updated : a));
  const startAssign = (item?: Item, assignment?: Assignment) => { setSelected(item || null); setSelectedAssignment(assignment || null); setDialog(item || assignment ? "assign" : "create"); setFeedback(""); setMemberId(""); setCustomCountry(country === "global" ? "" : country); setTitle(""); setDescription(""); };
  const openThresholds = () => router.push({ pathname: "/business-overview", params: { tab: "planning_setup", section: "thresholds", edit: "1", country } } as any);
  useEffect(() => { if (dialog !== "assign" && dialog !== "create") return; const c = dialog === "create" ? customCountry : (selectedAssignment?.country || country); if (!c || c === "global") return; const ctrl = new AbortController(); void request(`/members?country=${encodeURIComponent(c)}`, { signal: ctrl.signal }).then(d => setMembers(d.members || [])).catch(e => setFeedback(textOf(e))); return () => ctrl.abort(); }, [dialog, customCountry, country, selectedAssignment, request]);
  const send = async () => { if (!token || (readOnly && (!selectedAssignment || !selectedAssignment.can_reassign))) return; setSaving(true); setFeedback(""); try { let data; if (dialog === "create") { if (!title.trim() || !description.trim() || !memberId || !customCountry) throw new Error("Complete all fields and choose a teammate."); data = await request("/custom", { method: "POST", body: JSON.stringify({ country: customCountry, month: month.toLowerCase(), year, title: title.trim(), description: description.trim(), member_id: Number(memberId), request_id: makeId() }) }); } else { if (!selected || !memberId) throw new Error("Choose a teammate."); data = await request("", { method: "POST", body: JSON.stringify({ country: selectedAssignment?.country || country, month: month.toLowerCase(), year, start_day: 1, end_day: new Date().getDate(), signal_id: selectedAssignment?.item.id || selected.id, member_id: Number(memberId), assignment_id: selectedAssignment?.id, expected_assignee_id: selectedAssignment?.member_id }) }); } saveAssignment(data.assignment); setDialog(null); await load(); } catch (e) { setFeedback(textOf(e)); } finally { setSaving(false); } };
  const openDetails = useCallback(async (item: Item, assignment?: Assignment) => { setSelected(item); setSelectedAssignment(assignment || null); setDialog("details"); setActivity([]); setFeedback(""); if (assignment) try { const d = await request(`/${assignment.id}/activity`); setActivity(d.activity || []); } catch (e) { setFeedback(textOf(e)); } }, [request]);
  useEffect(() => {
    if (!pendingTarget || loadedScope !== historyKey || loading) return;
    const { item, assignment } = pendingTarget;
    setItems(current => current.some(row => row.id === item.id) ? current.map(row => row.id === item.id ? item : row) : [item, ...current]);
    if (assignment) setAssignments(current => current.some(row => row.id === assignment.id) ? current.map(row => row.id === assignment.id ? assignment : row) : [...current, assignment]);
    setTab(assignment?.status === "Resolved" || item.status === "Resolved" ? "Action Resolved" : "Action Items");
    setHighlightedItemId(item.id);
    shimmerTranslateX.setValue(-viewportWidth * 0.7);
    shimmerOpacity.setValue(0);
    shimmerSurfaceProgress.setValue(0);
    Animated.parallel([
      Animated.timing(shimmerTranslateX, { toValue: viewportWidth * 0.9, duration: 1500, useNativeDriver: true }),
      Animated.sequence([
        Animated.timing(shimmerOpacity, { toValue: 0.72, duration: 180, useNativeDriver: true }),
        Animated.delay(950),
        Animated.timing(shimmerOpacity, { toValue: 0, duration: 370, useNativeDriver: true }),
      ]),
      Animated.sequence([
        Animated.timing(shimmerSurfaceProgress, { toValue: 1, duration: 220, useNativeDriver: false }),
        Animated.delay(900),
        Animated.timing(shimmerSurfaceProgress, { toValue: 0, duration: 380, useNativeDriver: false }),
      ]),
    ]).start(({ finished }) => { if (finished) setHighlightedItemId(null); });
    const scrollTimer = setTimeout(() => {
      const card = actionCardRefs.current.get(item.id);
      const scrollView = dashboardScrollRef?.current;
      if (card && scrollView) card.measureInWindow((_x: number, cardY: number) => {
        scrollView.measureInWindow((_scrollX: number, scrollY: number) => {
          const offset = dashboardScrollOffsetRef?.current || 0;
          scrollView.scrollTo({ y: Math.max(0, offset + cardY - scrollY - 100), animated: true });
        });
      });
    }, 120);
    const detailsTimer = assignment ? setTimeout(() => void openDetails(item, assignment), 1600) : undefined;
    const handledTimer = setTimeout(() => onTargetHandled?.(), assignment ? 1800 : 250);
    return () => { clearTimeout(scrollTimer); if (detailsTimer) clearTimeout(detailsTimer); clearTimeout(handledTimer); };
  }, [pendingTarget, loadedScope, historyKey, loading, dashboardScrollRef, dashboardScrollOffsetRef, openDetails, onTargetHandled, shimmerTranslateX, shimmerOpacity, shimmerSurfaceProgress, viewportWidth]);
  const postComment = async () => { if (!selectedAssignment?.can_comment || !comment.trim()) return; setSaving(true); try { const d = await request(`/${selectedAssignment.id}/comments`, { method: "POST", body: JSON.stringify({ comment: comment.trim(), request_id: makeId() }) }); setActivity(d.activity || []); setComment(""); } catch (e) { setFeedback(textOf(e)); } finally { setSaving(false); } };
  const updateAssignment = async (operation: "take" | "resolve" | "email") => { if (!selectedAssignment || readOnly) return; setSaving(true); try { const d = operation === "take" ? await request(`/${selectedAssignment.id}`, { method: "PATCH", body: JSON.stringify({ operation }) }) : await request(`/${selectedAssignment.id}/${operation}`, { method: "POST" }); saveAssignment(d.assignment); setSelectedAssignment(d.assignment); if (operation === "email") setFeedback(d.assignment.email_sent_at ? "Assignment email sent." : "Email could not be sent. The action remains assigned."); if (operation !== "email") { const a = await request(`/${selectedAssignment.id}/activity`); setActivity(a.activity || []); } } catch (e) { setFeedback(textOf(e)); } finally { setSaving(false); } };
  const toggleTaken = async (item: Item, assignment?: Assignment) => { if (readOnly) return; if (assignment) { setSelectedAssignment(assignment); await updateAssignment("take"); return; } setTaken(p => ({ ...p, [item.id]: !p[item.id] })); };
  const isBottomSheet = Boolean(dialog);
  useEffect(() => {
    if (!isBottomSheet) {
      sheetTranslateY.setValue(viewportHeight);
      backdropOpacity.setValue(0);
      return;
    }
    sheetTranslateY.setValue(viewportHeight);
    backdropOpacity.setValue(0);
    const slide = Animated.timing(sheetTranslateY, { toValue: 0, duration: 260, useNativeDriver: true });
    const shade = Animated.sequence([
      Animated.delay(260),
      Animated.timing(backdropOpacity, { toValue: 1, duration: 1, useNativeDriver: true }),
    ]);
    slide.start();
    shade.start();
    return () => { slide.stop(); shade.stop(); };
  }, [isBottomSheet, viewportHeight, sheetTranslateY, backdropOpacity]);
  const sheetDragEvent = useMemo(() => Animated.event(
    [{ nativeEvent: { translationY: sheetTranslateY } }],
    { useNativeDriver: true }
  ), [sheetTranslateY]);
  const handleSheetGestureState = useCallback((event: PanGestureHandlerStateChangeEvent) => {
    const { state, translationY, velocityY } = event.nativeEvent;
    if (state === GestureState.END) {
      if (translationY > 100 || velocityY > 700) {
        Animated.parallel([
          Animated.timing(sheetTranslateY, { toValue: viewportHeight, duration: 180, useNativeDriver: true }),
          Animated.timing(backdropOpacity, { toValue: 0, duration: 150, useNativeDriver: true }),
        ]).start(({ finished }) => { if (finished) setDialog(null); });
      } else {
        Animated.spring(sheetTranslateY, { toValue: 0, useNativeDriver: true, bounciness: 0 }).start();
      }
    } else if (state === GestureState.CANCELLED || state === GestureState.FAILED) {
      Animated.spring(sheetTranslateY, { toValue: 0, useNativeDriver: true, bounciness: 0 }).start();
    }
  }, [sheetTranslateY, backdropOpacity, viewportHeight]);

  return <View style={s.wrap}>
    <View style={s.head}><View style={{ flex: 1, minWidth: 0 }}><Heading variant="section">Action Items</Heading></View>{loading ? <ActivityIndicator color={COLORS.green} /> : null}{role === "owner" && !readOnly && <><TouchableOpacity accessibilityRole="button" accessibilityLabel="Edit alert thresholds" style={s.editButton} onPress={openThresholds}><Ionicons name="create-outline" size={18} color={COLORS.darkText} /></TouchableOpacity><TouchableOpacity accessibilityRole="button" accessibilityLabel="Add a new action item" style={s.addButton} onPress={() => startAssign()}><Ionicons name="add" size={23} color={COLORS.lightYellow} /></TouchableOpacity></>}</View>
    <ScrollView horizontal showsHorizontalScrollIndicator={false} contentContainerStyle={s.tabs}><SegmentedToggle value={tab} options={views.map(value => ({ value, label: value }))} onChange={setTab} compact /></ScrollView>
    {country === "global" && tab !== "Action Assigned" && <Text style={s.hint}>Choose a country dashboard to assign work.</Text>}
    {!!error && <View style={s.errorBox}><Text style={s.error}>{error}</Text><TouchableOpacity onPress={refresh}><Text style={s.link}>Retry</Text></TouchableOpacity></View>}
    {visible.length === 0 && !loading ? <Text style={s.empty}>No Action Items in this view.</Text> : visible.map(({ item, status, assignment }) => <Animated.View key={assignment?.id || item.id} ref={node => { if (node) actionCardRefs.current.set(item.id, node); else actionCardRefs.current.delete(item.id); }} style={s.card}>
      <View style={lifecycleStyles.titleRow}><Text style={[s.title, lifecycleStyles.title]}>{item.title}</Text>{assignment ? <TouchableOpacity style={[lifecycleStyles.assigneeBadge, assignment.status === "Pending" ? lifecycleStyles.pending : assignment.status === "Action Taken" ? lifecycleStyles.assignedTaken : lifecycleStyles.resolved]} onPress={() => void openDetails(item, assignment)}><Text style={assignment.status === "Pending" ? lifecycleStyles.pendingText : assignment.status === "Action Taken" ? lifecycleStyles.assignedTakenText : lifecycleStyles.resolvedText} numberOfLines={1}>Assigned to {assignment.member_name} · {assignment.status}</Text></TouchableOpacity> : null}{!assignment && status === "Action Taken" ? <View style={[lifecycleStyles.badge, lifecycleStyles.taken]}><Text style={lifecycleStyles.takenText}>Action Taken</Text></View> : !assignment && status === "Resolved" ? <View style={[lifecycleStyles.badge, lifecycleStyles.resolved]}><Text style={lifecycleStyles.resolvedText}>Resolved</Text></View> : null}</View><Text style={s.reason}>{item.reason}</Text>
      {item.metrics?.length > 0 && status !== "Resolved" ? <View style={s.metrics}>{[...item.metrics].map((metric, index) => ({ metric, index })).sort((a, b) => (metricDisplayOrder.get(a.metric.label) ?? 3) - (metricDisplayOrder.get(b.metric.label) ?? 3) || a.index - b.index).slice(0, 3).map(({ metric }) => <View key={metric.label} style={s.metric}><Text style={s.metricValue}>{metric.value}</Text><Text style={s.metricLabel}>{metric.label}</Text></View>)}</View> : null}
      <View style={s.row}><View style={[priorityStyles.badge, item.category === "Custom" ? priorityStyles.custom : item.priority === "Critical" ? priorityStyles.critical : item.priority === "High" ? priorityStyles.high : item.priority === "Medium" ? priorityStyles.medium : item.priority === "Opportunity" ? priorityStyles.opportunity : priorityStyles.custom]}><Text style={item.category === "Custom" ? priorityStyles.customText : item.priority === "Critical" ? priorityStyles.criticalText : item.priority === "High" ? priorityStyles.highText : item.priority === "Medium" ? priorityStyles.mediumText : item.priority === "Opportunity" ? priorityStyles.opportunityText : priorityStyles.customText}>{item.category === "Custom" ? "Custom" : item.priority || "Custom"}</Text></View><View style={s.actions}>{!readOnly && !assignment && role === "owner" && country !== "global" && status !== "Resolved" && <TouchableOpacity style={actionButtonStyles.assign} onPress={() => startAssign(item)}><Text style={actionButtonStyles.assignText}>Assign</Text></TouchableOpacity>}{assignment?.can_reassign && assignment.status !== "Resolved" && <TouchableOpacity style={actionButtonStyles.assign} onPress={() => startAssign(item, assignment)}><Text style={actionButtonStyles.assignText}>Reassign</Text></TouchableOpacity>}{!readOnly && status !== "Resolved" && (assignment?.can_act || !assignment) && <TouchableOpacity style={[status === "Action Taken" ? s.outline : actionButtonStyles.markTaken, actionButtonStyles.centered]} onPress={() => void toggleTaken(item, assignment)}><Text style={status === "Action Taken" ? s.buttonText : actionButtonStyles.markTakenText}>{status === "Action Taken" ? "Undo taken" : "Mark as taken"}</Text></TouchableOpacity>}</View></View>
      {highlightedItemId === item.id ? <>
        <Animated.View pointerEvents="none" style={[s.shimmerSurface, { opacity: shimmerSurfaceProgress.interpolate({ inputRange: [0, 1], outputRange: [0, 0.42] }) }]} />
        <Animated.View pointerEvents="none" style={[s.shimmer, { width: viewportWidth * 0.34, opacity: shimmerOpacity, transform: [{ translateX: shimmerTranslateX }, { rotate: "18deg" }] }]} />
        <Animated.View pointerEvents="none" style={[s.shimmerCore, { width: viewportWidth * 0.07, opacity: shimmerOpacity, transform: [{ translateX: shimmerTranslateX }, { rotate: "18deg" }] }]} />
      </> : null}
    </Animated.View>)}

    <Modal key="action-item-bottom-sheet" visible={Boolean(dialog)} transparent={isBottomSheet} animationType="none" presentationStyle="overFullScreen" statusBarTranslucent navigationBarTranslucent onRequestClose={() => { if (!saving) setDialog(null); }}>
      <GestureHandlerRootView style={{ flex: 1 }}>
        <View style={modalSheetStyles.overlay}>
          <Animated.View pointerEvents="none" style={[StyleSheet.absoluteFill, modalSheetStyles.backdrop, { opacity: backdropOpacity }]} />
          <Pressable accessibilityRole="button" accessibilityLabel="Dismiss action item sheet" onPress={() => { if (!saving) setDialog(null); }} style={StyleSheet.absoluteFill} />
          <Animated.View style={[modalSheetStyles.content, modalSheetStyles.bottom, { transform: [{ translateY: sheetTranslateY }] }]}>
            <PanGestureHandler enabled activeOffsetY={8} failOffsetX={[-30, 30]} onGestureEvent={sheetDragEvent} onHandlerStateChange={handleSheetGestureState}><Animated.View>
              <View style={modalSheetStyles.handleWrap}><View style={modalSheetStyles.handle} /></View>
              <View style={s.modalHead}>
                <Text style={s.modalTitle}>{dialog === "create" ? "New Action Item" : dialog === "assign" ? selectedAssignment ? "Reassign Action Item" : "Assign Action Item" : selected?.title || "Action Details"}</Text>
                {dialog === "details" && selectedAssignment ? (() => {
                  const item = selectedAssignment.item;
                  const badgeStyle = item.category === "Custom" ? priorityStyles.custom : item.priority === "Critical" ? priorityStyles.critical : item.priority === "High" ? priorityStyles.high : item.priority === "Medium" ? priorityStyles.medium : item.priority === "Opportunity" ? priorityStyles.opportunity : priorityStyles.custom;
                  const textStyle = item.category === "Custom" ? priorityStyles.customText : item.priority === "Critical" ? priorityStyles.criticalText : item.priority === "High" ? priorityStyles.highText : item.priority === "Medium" ? priorityStyles.mediumText : item.priority === "Opportunity" ? priorityStyles.opportunityText : priorityStyles.customText;
                  return <View style={[priorityStyles.badge, badgeStyle]}><Text style={textStyle}>{item.category === "Custom" ? "Custom" : item.priority || "Custom"}</Text></View>;
                })() : null}
              </View>
            </Animated.View></PanGestureHandler>
            <ScrollView contentContainerStyle={[s.modalBody, dialog === "details" && modalSheetStyles.compactBody]} keyboardShouldPersistTaps="handled">
              {(dialog === "create" || dialog === "assign") ? <>
                {selected ? <><View style={modalStatusStyles.row}><Text style={[s.title, modalStatusStyles.title]}>{selected.title}</Text>{(() => { const currentStatus = selectedAssignment?.status || "Pending"; const statusStyle = currentStatus === "Pending" ? modalStatusStyles.pending : currentStatus === "Action Taken" ? modalStatusStyles.taken : modalStatusStyles.resolved; const statusTextStyle = currentStatus === "Pending" ? modalStatusStyles.pendingText : currentStatus === "Action Taken" ? modalStatusStyles.takenText : modalStatusStyles.resolvedText; return <View style={[modalStatusStyles.badge, statusStyle]}><Text style={statusTextStyle}>{currentStatus}</Text></View>; })()}</View><Text style={s.reason}>{selected.reason}</Text></> : <>
                  <Text style={s.label}>Title</Text><TextInput value={title} onChangeText={setTitle} maxLength={120} style={s.input} placeholder="Action title" />
                  <Text style={s.label}>Description</Text><TextInput value={description} onChangeText={setDescription} maxLength={2000} multiline style={[s.input, s.textarea]} placeholder="What needs to be done?" />
                  {country === "global" && <><Text style={s.label}>Country</Text><View style={s.actions}>{["us", "uk", "ca"].map(c => <TouchableOpacity key={c} onPress={() => { setCustomCountry(c); setMemberId("") }} style={[s.outline, customCountry === c && s.selected]}><Text style={s.buttonText}>{c.toUpperCase()}</Text></TouchableOpacity>)}</View></>}
                </>}
                <Text style={s.label}>Team member</Text>{members.length === 0 ? <Text style={s.reason}>No eligible teammates available for this country.</Text> : members.map(m => <TouchableOpacity key={m.id} onPress={() => setMemberId(String(m.id))} style={[s.member, memberId === String(m.id) && s.memberSelected]}><Text style={s.memberText}>{m.name}{m.email ? ` · ${m.email}` : ""}</Text>{memberId === String(m.id) && <Text style={s.link}>Selected</Text>}</TouchableOpacity>)}
                <TouchableOpacity disabled={saving || !memberId || (dialog === "create" && (!title.trim() || !description.trim()))} onPress={() => void send()} style={[s.primary, s.wide, actionButtonStyles.sheetSubmit, selectedAssignment && threadActionStyles.postComment]}><Text style={[s.primaryText, selectedAssignment && threadActionStyles.postCommentText, actionButtonStyles.sheetSubmitText]}>{saving ? "Saving…" : dialog === "create" ? "Create and Assign" : selectedAssignment ? "Reassign" : "Assign"}</Text></TouchableOpacity>
              </> : dialog === "details" && selectedAssignment ? <>
                {/* <Text style={s.sectionTitle}>Chat Thread</Text> */}
                <View style={threadStyles.list}>{activity.map((event, i) => {
                  const key = event.id || `${event.at}-${i}`;
                  if (event.type !== "comment") {
                    const label = event.type === "assigned" ? `Assigned to ${event.assignee_name || "a team member"}`
                      : event.type === "reassigned" ? `Reassigned to ${event.assignee_name || "a team member"}`
                        : event.type === "taken" ? "Action marked as taken"
                          : event.type === "resolved" ? "Action resolved" : "Action updated";
                    return <View key={key} style={threadStyles.systemRow}>
                      <View style={threadStyles.systemBadge}><Text style={threadStyles.systemText}>{label}</Text></View>
                    </View>;
                  }
                  const date = formatCommentTimestamp(event.at);
                  return <View key={key} style={[threadStyles.commentRow, event.is_mine && threadStyles.ownRow]}>
                    <View style={[threadStyles.commentBubble, event.is_mine && threadStyles.ownBubble]}>
                      <View style={threadStyles.commentMeta}>
                        <Text style={threadStyles.commentAuthor}>{event.is_mine ? "You" : event.actor_name}</Text>
                        <Text style={threadStyles.commentDate}>{date}</Text>
                      </View>
                      <Text style={threadStyles.commentText}>{event.comment || "Comment added"}</Text>
                    </View>
                  </View>;
                })}</View>
                {selectedAssignment.can_comment && <><TextInput value={comment} onChangeText={setComment} maxLength={2000} multiline style={[s.input, s.textarea]} placeholder="Write a comment..." /></>}
                {(selectedAssignment.can_comment || (selectedAssignment.can_reassign && selectedAssignment.status !== "Resolved")) && <View style={s.detailActionRow}>
                  {selectedAssignment.can_reassign && selectedAssignment.status !== "Resolved" && <TouchableOpacity style={[s.detailActionButton, threadActionStyles.reassign]} onPress={() => startAssign(selected || undefined, selectedAssignment)}><Text style={threadActionStyles.reassignText}>Reassign</Text></TouchableOpacity>}
                  {selectedAssignment.can_comment && <TouchableOpacity disabled={saving || !comment.trim()} onPress={() => void postComment()} style={[s.detailActionButton, threadActionStyles.postComment, (saving || !comment.trim()) && threadActionStyles.disabled]}><Text style={threadActionStyles.postCommentText}>{saving ? "Posting…" : "Post Comment"}</Text></TouchableOpacity>}
                </View>}
                <View style={s.actions}>{!readOnly && selectedAssignment.can_act && selectedAssignment.status === "Pending" && <TouchableOpacity style={s.primary} onPress={() => void updateAssignment("take")}><Text style={s.primaryText}>Mark action taken</Text></TouchableOpacity>}{!readOnly && selectedAssignment.can_retry_email && !selectedAssignment.email_sent_at && <TouchableOpacity style={s.outline} onPress={() => void updateAssignment("email")}><Text style={s.buttonText}>Retry email</Text></TouchableOpacity>}{!readOnly && selectedAssignment.item.category === "Custom" && selectedAssignment.status === "Action Taken" && <TouchableOpacity style={s.primary} onPress={() => void updateAssignment("resolve")}><Text style={s.primaryText}>Mark resolved</Text></TouchableOpacity>}</View>
              </> : null}
              {!!feedback && <Text style={s.error}>{feedback}</Text>}
            </ScrollView>
          </Animated.View>
        </View>
      </GestureHandlerRootView>
    </Modal>
  </View>;
}

const threadStyles = StyleSheet.create({
  list: { gap: 12, marginTop: 4, marginBottom: 12 },
  systemRow: { alignItems: "center", paddingVertical: 3 },
  systemBadge: { maxWidth: "90%", paddingHorizontal: 14, paddingVertical: 8, borderRadius: 20, backgroundColor: "#EEF2F5", borderWidth: 1, borderColor: "#DCE4E9", },
  systemText: { color: "#526579", fontSize: 11, fontWeight: "600", textAlign: "center" },
  commentRow: { flexDirection: "row", justifyContent: "flex-start" },
  ownRow: { justifyContent: "flex-end" },
  commentBubble: { maxWidth: "88%", minWidth: "55%", paddingHorizontal: 13, paddingVertical: 11, borderRadius: 14, backgroundColor: "#FFFFFF", borderWidth: 1, borderTopWidth: 4, borderColor: COLORS.lightGreen },
  ownBubble: { backgroundColor: "#FFFFFF", borderColor: COLORS.darkGreen, borderTopWidth: 4 },
  commentMeta: { flexDirection: "row", alignItems: "center", justifyContent: "space-between", gap: 10, marginBottom: 6 },
  commentAuthor: { flexShrink: 1, color: "#263750", fontSize: 11, fontWeight: "700" },
  commentDate: { color: "#738299", fontSize: 9 },
  commentText: { color: "#334155", fontSize: 12, lineHeight: 18 },
});

const threadActionStyles = StyleSheet.create({
  reassign: { borderWidth: 1, borderColor: COLORS.green, borderRadius: 8, backgroundColor: COLORS.white, paddingHorizontal: 10, paddingVertical: 7 },
  reassignText: { color: COLORS.green, fontSize: 11, fontWeight: "700" },
  postComment: { borderRadius: 8, backgroundColor: COLORS.green, paddingHorizontal: 11, paddingVertical: 8 },
  postCommentText: { color: COLORS.lightYellow, fontSize: 11, fontWeight: "700" },
  disabled: { opacity: 0.5 },
});

const s = StyleSheet.create({ wrap: { marginTop: 20, gap: 10 }, head: { flexDirection: "row", alignItems: "center", justifyContent: "space-between", gap: 8 }, sub: { fontSize: 11, color: "#536781", marginTop: 3 }, editButton: { width: 34, height: 34, borderWidth: 1, borderColor: COLORS.lightGray, borderRadius: 8, alignItems: "center", justifyContent: "center" }, addButton: { width: 34, height: 34, borderRadius: 8, alignItems: "center", justifyContent: "center", backgroundColor: COLORS.green }, tabs: { gap: 7, paddingVertical: 3 }, tab: { borderWidth: 1, borderColor: "#DDE5E8", borderRadius: 9, paddingHorizontal: 10, paddingVertical: 8, backgroundColor: "white" }, selected: { borderColor: "#7ABFB2", backgroundColor: "#E8F7F3" }, tabText: { fontSize: 11, color: "#263750" }, selectedText: { color: "#087D68", fontWeight: "700" }, toolbar: { flexDirection: "row", alignItems: "center", justifyContent: "space-between", gap: 8, flexWrap: "wrap" }, count: { fontSize: 11, color: "#65758B" }, hint: { fontSize: 10, color: "#65758B", flex: 1 }, card: { position: "relative", overflow: "hidden", borderWidth: 1, borderColor: "#DDE5E8", borderRadius: 12, backgroundColor: "white", padding: 12, gap: 5 }, shimmerSurface: { position: "absolute", top: 0, right: 0, bottom: 0, left: 0, backgroundColor: "rgba(255,255,255,0.38)" }, shimmer: { position: "absolute", top: -22, bottom: -22, left: 0, backgroundColor: "rgba(255,255,255,0.72)" }, shimmerCore: { position: "absolute", top: -22, bottom: -22, left: 0, backgroundColor: "rgba(255,255,255,0.98)" }, row: { flexDirection: "row", alignItems: "center", justifyContent: "space-between", gap: 8 }, priority: { fontSize: 10, fontWeight: "700" }, status: { fontSize: 10, color: "#2878B8" }, title: { fontSize: 13, fontWeight: "700", color: "#17304F" }, reason: { fontSize: 11, lineHeight: 16, color: "#536781" }, metrics: { flexDirection: "row", justifyContent: "space-around", backgroundColor: "#F5F7F9", borderRadius: 9, padding: 8, marginVertical: 4 }, metric: { alignItems: "center", flex: 1 }, metricValue: { fontSize: 12, fontWeight: "700", color: "#17304F" }, metricLabel: { fontSize: 9, color: "#536781", textAlign: "center" }, action: { fontSize: 10, color: "#087D68", paddingVertical: 5 }, actions: { flexDirection: "row", gap: 6, flexWrap: "wrap", justifyContent: "flex-end" }, detailActionRow: { flexDirection: "row", gap: 8, marginTop: 2 }, detailActionButton: { flex: 1, minHeight: 44, alignItems: "center", justifyContent: "center" }, outline: { borderWidth: 1, borderColor: "#9FD1C6", borderRadius: 8, paddingHorizontal: 10, paddingVertical: 7 }, buttonText: { fontSize: 10, color: "#087D68", fontWeight: "600" }, primary: { borderRadius: 8, backgroundColor: "#087D68", paddingHorizontal: 11, paddingVertical: 8 }, primaryText: { fontSize: 11, color: "white", fontWeight: "700" }, empty: { padding: 20, textAlign: "center", color: "#536781" }, error: { color: "#C33", fontSize: 11 }, errorBox: { gap: 5, padding: 9, backgroundColor: "#FFF5F5", borderRadius: 8 }, link: { fontSize: 12, color: "#087D68", fontWeight: "700" }, modal: { flex: 1, backgroundColor: "white" }, modalHead: { padding: 16, borderBottomWidth: 1, borderColor: "#E5E7EB", flexDirection: "row", justifyContent: "space-between", alignItems: "center" }, modalTitle: { fontSize: 17, fontWeight: "700", color: "#17304F", flex: 1 }, modalBody: { padding: 16, gap: 11, paddingBottom: 36 }, label: { fontSize: 12, fontWeight: "700", color: "#354760", marginTop: 4 }, input: { borderWidth: 1, borderColor: "#DDE5E8", borderRadius: 9, padding: 11, fontSize: 13, color: "#17304F", backgroundColor: "white" }, textarea: { minHeight: 90, textAlignVertical: "top" }, member: { padding: 11, borderWidth: 1, borderColor: "#DDE5E8", borderRadius: 9, flexDirection: "row", justifyContent: "space-between", alignItems: "center", gap: 8 }, memberSelected: { borderColor: "#7ABFB2", backgroundColor: "#E8F7F3" }, memberText: { fontSize: 12, color: "#263750", flex: 1 }, wide: { alignItems: "center", marginTop: 4 }, thresholdField: { gap: 4 }, sectionTitle: { fontSize: 14, fontWeight: "700", color: "#17304F", marginTop: 8 }, threadList: { gap: 2 }, threadRow: { flexDirection: "row", alignItems: "stretch", gap: 9, minHeight: 55 }, threadRail: { width: 18, alignItems: "center", position: "relative" }, threadDot: { zIndex: 1, marginTop: 13, width: 10, height: 10, borderRadius: 5, backgroundColor: "#94A3B8", borderWidth: 2, borderColor: "#E2E8F0" }, threadCommentDot: { backgroundColor: "#087D68", borderColor: "#CDEBE3" }, threadLine: { position: "absolute", top: 22, bottom: -4, width: 2, backgroundColor: "#E2E8F0" }, threadBubble: { flex: 1, borderRadius: 12, paddingHorizontal: 12, paddingVertical: 9, marginBottom: 7, gap: 5 }, commentBubble: { backgroundColor: "#EFF8F5", borderWidth: 1, borderColor: "#D6EEE7" }, systemBubble: { backgroundColor: "#F6F8FA", borderWidth: 1, borderColor: "#E8EDF1" }, threadMeta: { flexDirection: "row", alignItems: "center", justifyContent: "space-between", gap: 8 }, threadActor: { flex: 1, color: "#263750", fontSize: 11, fontWeight: "700" }, threadDate: { color: "#738299", fontSize: 9 }, threadMessage: { color: "#536781", fontSize: 11, lineHeight: 16 }, threadComment: { color: "#334155", fontSize: 12, lineHeight: 18 }, event: { paddingVertical: 9, borderBottomWidth: 1, borderColor: "#EEF1F3", gap: 3 }, eventText: { fontSize: 12, color: "#263750", lineHeight: 17 }, eventDate: { fontSize: 10, color: "#738299" } });
