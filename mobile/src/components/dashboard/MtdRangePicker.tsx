import React, { useEffect, useMemo, useRef, useState } from "react";
import { Modal, PanResponder, Pressable, StyleSheet, TouchableOpacity, View } from "react-native";
import { Ionicons } from "@expo/vector-icons";
import { Text } from "../typography";
import { COLORS } from "../../constants/colors";

type MtdRangePickerProps = {
  asOf: string;
  maxDay: number;
  startDay: number | null;
  endDay: number | null;
  onApply: (start: number, end: number) => void;
  onClear: () => void;
};

const WEEKDAYS = ["S", "M", "T", "W", "T", "F", "S"];
const WEEKDAY_ROW_HEIGHT = 30;
const DAY_CELL_HEIGHT = 38;

export default function MtdRangePicker({
  asOf,
  maxDay,
  startDay,
  endDay,
  onApply,
  onClear,
}: MtdRangePickerProps) {
  const [visible, setVisible] = useState(false);
  const [pendingStart, setPendingStart] = useState<number | null>(startDay);
  const [pendingEnd, setPendingEnd] = useState<number | null>(endDay);
  const gridWidth = useRef(0);
  const gestureRange = useRef<{ start: number; end: number } | null>(null);
  const [year, month] = useMemo(() => {
    const [dateYear, dateMonth] = asOf.split("-").map(Number);
    return [dateYear || new Date().getUTCFullYear(), dateMonth || new Date().getUTCMonth() + 1];
  }, [asOf]);
  const daysInMonth = new Date(Date.UTC(year, month, 0)).getUTCDate();
  const firstWeekday = new Date(Date.UTC(year, month - 1, 1)).getUTCDay();
  const safeMaxDay = Math.min(Math.max(maxDay, 1), daysInMonth);
  const monthTitle = new Intl.DateTimeFormat("en-US", { month: "long", timeZone: "UTC" })
    .format(new Date(Date.UTC(year, month - 1, 1)));
  const appliedLabel = startDay != null && endDay != null
    ? `${monthTitle.slice(0, 3)} ${Math.min(startDay, endDay)}-${Math.max(startDay, endDay)}`
    : "Select Date Range";

  useEffect(() => {
    if (visible) {
      setPendingStart(startDay);
      setPendingEnd(endDay);
    }
  }, [visible, startDay, endDay]);

  const dayAtPosition = (x: number, y: number) => {
    if (gridWidth.current <= 0 || y < WEEKDAY_ROW_HEIGHT || x < 0 || x > gridWidth.current) return null;
    const column = Math.min(6, Math.floor(x / (gridWidth.current / 7)));
    const row = Math.floor((y - WEEKDAY_ROW_HEIGHT) / DAY_CELL_HEIGHT);
    const day = row * 7 + column - firstWeekday + 1;
    return day >= 1 && day <= safeMaxDay ? day : null;
  };

  const panResponder = useMemo(() => PanResponder.create({
    onStartShouldSetPanResponder: (event) => dayAtPosition(event.nativeEvent.locationX, event.nativeEvent.locationY) != null,
    onMoveShouldSetPanResponder: () => true,
    onPanResponderGrant: (event) => {
      const day = dayAtPosition(event.nativeEvent.locationX, event.nativeEvent.locationY);
      if (day == null) return;
      gestureRange.current = { start: day, end: day };
      setPendingStart(day);
      setPendingEnd(day);
    },
    onPanResponderMove: (event) => {
      const day = dayAtPosition(event.nativeEvent.locationX, event.nativeEvent.locationY);
      if (day == null || !gestureRange.current) return;
      gestureRange.current = { ...gestureRange.current, end: day };
      const { start, end } = gestureRange.current;
      setPendingStart(Math.min(start, end));
      setPendingEnd(Math.max(start, end));
    },
    onPanResponderRelease: () => {
      const range = gestureRange.current;
      gestureRange.current = null;
      if (!range) return;
      onApply(Math.min(range.start, range.end), Math.max(range.start, range.end));
      setVisible(false);
    },
    onPanResponderTerminate: () => {
      gestureRange.current = null;
    },
  }), [firstWeekday, onApply, safeMaxDay]);

  const clear = () => {
    setPendingStart(null);
    setPendingEnd(null);
    onClear();
    setVisible(false);
  };

  return (
    <>
      <TouchableOpacity
        accessibilityRole="button"
        accessibilityLabel={appliedLabel}
        onPress={() => setVisible(true)}
        style={styles.trigger}
      >
        <Ionicons name="calendar-outline" size={14} color={COLORS.charcoal} />
        <Text style={styles.triggerText}>{appliedLabel}</Text>
      </TouchableOpacity>

      <Modal visible={visible} transparent animationType="fade" onRequestClose={() => setVisible(false)}>
        <Pressable style={styles.backdrop} onPress={() => setVisible(false)}>
          <Pressable style={styles.dialog} onPress={(event) => event.stopPropagation()}>
            <View style={styles.header}>
              <Text style={styles.title}>Select Date Range</Text>
              <TouchableOpacity accessibilityRole="button" accessibilityLabel="Close date range" onPress={() => setVisible(false)}>
                <Ionicons name="close" size={20} color={COLORS.charcoal} />
              </TouchableOpacity>
            </View>
            <Text style={styles.month}>{monthTitle} {year}</Text>
            <View
              style={styles.calendarGrid}
              onLayout={(event) => { gridWidth.current = event.nativeEvent.layout.width; }}
              {...panResponder.panHandlers}
            >
              {WEEKDAYS.map((weekday, index) => (
                <Text key={`weekday-${index}`} style={styles.weekday}>{weekday}</Text>
              ))}
              {Array.from({ length: firstWeekday }, (_, index) => (
                <View key={`empty-${index}`} style={styles.dayCell} />
              ))}
              {Array.from({ length: daysInMonth }, (_, index) => {
                const day = index + 1;
                const disabled = day > safeMaxDay;
                const selected = day === pendingStart || day === pendingEnd;
                const inRange = pendingStart != null && pendingEnd != null
                  && day > pendingStart && day < pendingEnd;
                return (
                  <View key={`day-${day}`} style={[styles.dayCell, inRange && styles.dayInRange, selected && styles.daySelected, disabled && styles.dayDisabled]}>
                    <Text style={[styles.dayText, selected && styles.dayTextSelected, disabled && styles.dayTextDisabled]}>{day}</Text>
                  </View>
                );
              })}
            </View>
            <Text style={styles.hint}>
              {pendingStart != null && pendingEnd != null
                ? `${monthTitle.slice(0, 3)} ${pendingStart}-${pendingEnd} selected`
                : "Tap one date or drag across dates to select a range."}
            </Text>
            <View style={styles.actions}>
              <TouchableOpacity accessibilityRole="button" onPress={clear} style={styles.clearButton}>
                <Text style={styles.clearText}>Clear</Text>
              </TouchableOpacity>
              <View style={styles.actionRight}>
                <TouchableOpacity accessibilityRole="button" onPress={() => setVisible(false)} style={styles.cancelButton}>
                  <Text style={styles.cancelText}>Cancel</Text>
                </TouchableOpacity>
              </View>
            </View>
          </Pressable>
        </Pressable>
      </Modal>
    </>
  );
}

const styles = StyleSheet.create({
  trigger: {
    minHeight: 34,
    flexDirection: "row",
    alignItems: "center",
    justifyContent: "center",
    gap: 6,
    paddingHorizontal: 10,
    borderWidth: 1,
    borderColor: COLORS.lightGray,
    borderRadius: 8,
    backgroundColor: COLORS.white,
  },
  triggerText: { color: COLORS.darkText, fontSize: 10 },
  backdrop: { flex: 1, justifyContent: "center", alignItems: "center", padding: 18, backgroundColor: "rgba(0,0,0,0.38)" },
  dialog: { width: "100%", maxWidth: 360, padding: 16, borderRadius: 14, backgroundColor: COLORS.white, elevation: 8 },
  header: { flexDirection: "row", alignItems: "center", justifyContent: "space-between" },
  title: { color: COLORS.darkText, fontSize: 16, fontWeight: "700" },
  month: { color: COLORS.charcoal, fontSize: 13, fontWeight: "600", textAlign: "center", marginTop: 12, marginBottom: 10 },
  calendarGrid: { flexDirection: "row", flexWrap: "wrap" },
  weekday: { width: "14.2857%", height: WEEKDAY_ROW_HEIGHT, textAlign: "center", textAlignVertical: "center", color: COLORS.mutedText, fontSize: 11, fontWeight: "600" },
  dayCell: { width: "14.2857%", height: 38, alignItems: "center", justifyContent: "center", borderRadius: 19 },
  dayInRange: { backgroundColor: "#E7F2EE", borderRadius: 0 },
  daySelected: { backgroundColor: COLORS.green, borderRadius: 19 },
  dayDisabled: { opacity: 0.35 },
  dayText: { color: COLORS.darkText, fontSize: 12 },
  dayTextSelected: { color: COLORS.white, fontWeight: "700" },
  dayTextDisabled: { color: COLORS.mutedText },
  hint: { minHeight: 18, color: COLORS.mutedText, fontSize: 11, marginTop: 10 },
  actions: { flexDirection: "row", alignItems: "center", justifyContent: "space-between", marginTop: 14 },
  actionRight: { flexDirection: "row", alignItems: "center", gap: 8 },
  clearButton: { paddingVertical: 9, paddingHorizontal: 4 },
  clearText: { color: COLORS.charcoal, fontSize: 12 },
  cancelButton: { paddingVertical: 9, paddingHorizontal: 10, borderRadius: 7, borderWidth: 1, borderColor: COLORS.lightGray },
  cancelText: { color: COLORS.darkText, fontSize: 12 },
});
