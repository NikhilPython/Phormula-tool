import React from "react";
import { ActivityIndicator, StyleSheet, View, type StyleProp, type ViewStyle } from "react-native";
import { Text } from "../typography";
import { COLORS } from "../../constants/colors";

export type AmazonStatCardProps = {
  label: string;
  current: number | null | undefined;
  displayValue?: React.ReactNode;
  compact?: boolean;
  labelColor?: string;
  previous: number | null | undefined;
  loading: boolean;
  formatter: (value: number) => React.ReactNode;
  previousFormatter?: (value: number) => React.ReactNode;
  bottomLabel: string;
  deltaPct: number | null;
  inverseDelta?: boolean;
  currentPerUnit?: number | null;
  previousPerUnit?: number | null;
  perUnitFormatter?: (value: number) => React.ReactNode;
  hidePrevious?: boolean;
  hidePreviousValue?: boolean;
  borderColor: string;
  currentSecondaryPct?: number;
  previousSecondaryPct?: number;
  secondaryIsAbsolute?: boolean;
  style?: StyleProp<ViewStyle>;
};

function safeNumber(value: number | null | undefined) {
  const parsed = Number(value);
  return Number.isFinite(parsed) ? parsed : 0;
}

export default function AmazonStatCard({
  label,
  current,
  displayValue,
  compact = false,
  labelColor,
  previous,
  loading,
  formatter,
  previousFormatter = formatter,
  bottomLabel,
  deltaPct,
  inverseDelta = false,
  currentPerUnit,
  previousPerUnit,
  perUnitFormatter = formatter,
  hidePrevious = false,
  hidePreviousValue = false,
  borderColor,
  currentSecondaryPct,
  previousSecondaryPct,
  secondaryIsAbsolute = false,
  style,
}: AmazonStatCardProps) {
  const currVal = safeNumber(current);
  const prevVal = safeNumber(previous);
  const change = deltaPct == null ? null : Number(deltaPct);
  const normalizedLabel = label.trim().toLowerCase();
  const inverseMetric = inverseDelta || ["marketplace fees", "amazon fees", "tacos", "cost of ads", "cost of advertisement"].includes(normalizedLabel);
  const isIncrease = change != null && change >= 0;
  const isGood = change != null && (inverseMetric ? change < 0 : change >= 0);
  const deltaColor = change == null ? COLORS.mutedText : isGood ? COLORS.green : COLORS.red;
  const delta = change == null ? "—" : `${isIncrease ? "▲" : "▼"} ${Math.abs(change).toFixed(2)}%`;
  const currentSecondary = currentSecondaryPct == null
    ? null
    : `${(secondaryIsAbsolute ? Math.abs(currentSecondaryPct) : currentSecondaryPct).toFixed(2)}%`;
  const previousSecondary = previousSecondaryPct == null
    ? null
    : `${(secondaryIsAbsolute ? Math.abs(previousSecondaryPct) : previousSecondaryPct).toFixed(2)}%`;
  const showPreviousRow = !hidePrevious && !hidePreviousValue;
  const showInlineDelta = !hidePrevious && hidePreviousValue;

  return (
    <View style={[styles.card, compact && styles.compactCard, { borderColor, borderTopColor: borderColor }, style]}>
      <Text style={[styles.label, compact && styles.compactLabel, labelColor ? { color: labelColor } : null]} numberOfLines={1}>{label}</Text>

      <View style={[styles.currentRow, compact && styles.compactCurrentRow]}>
        {loading ? (
          <ActivityIndicator size="small" color={COLORS.green} />
        ) : (
          <View style={styles.currentValueGroup}>
            {displayValue == null ? (
              <Text style={[styles.currentValue, compact && styles.compactCurrentValue]} numberOfLines={1}>{formatter(currVal)}</Text>
            ) : typeof displayValue === "string" || typeof displayValue === "number" ? (
              <Text style={[styles.currentValue, compact && styles.compactCurrentValue]} numberOfLines={1}>{displayValue}</Text>
            ) : (
              <View style={styles.customDisplayValue}>{displayValue}</View>
            )}
            {currentPerUnit != null && (
              <Text style={styles.perUnit} numberOfLines={1}>
                ({perUnitFormatter(safeNumber(currentPerUnit))}/unit)
              </Text>
            )}
            {currentSecondary != null && (
              <Text style={styles.secondary} numberOfLines={1}>({currentSecondary})</Text>
            )}
          </View>
        )}
        {showInlineDelta && <Text style={[styles.inlineDelta, { color: deltaColor }]}>{delta}</Text>}
      </View>

      {showPreviousRow && (
        <View style={styles.previousRow}>
          <View style={styles.previousValueGroup}>
            <Text style={styles.previousLabel} numberOfLines={1}>{bottomLabel}:</Text>
            <View style={styles.previousInline}>
              <Text style={styles.previousValue} numberOfLines={1}>
                {previous == null ? "—" : previousFormatter(prevVal)}
              </Text>
              {previous != null && previousPerUnit != null && (
                <Text style={styles.previousPerUnit} numberOfLines={1}>
                  ({perUnitFormatter(safeNumber(previousPerUnit))}/unit)
                </Text>
              )}
              {previous != null && previousSecondary != null && (
                <Text style={styles.previousPerUnit} numberOfLines={1}>({previousSecondary})</Text>
              )}
            </View>
          </View>
          <Text style={[styles.delta, { color: deltaColor }]}>{delta}</Text>
        </View>
      )}
    </View>
  );
}

const styles = StyleSheet.create({
  card: {
    width: "48%",
    minHeight: 108,
    justifyContent: "space-between",
    paddingVertical: 12,
    paddingHorizontal: 12,
    backgroundColor: COLORS.bgCard,
    borderWidth: 1,
    borderTopWidth: 4,
    borderColor: COLORS.lightGray,
    borderRadius: 12,
  },
  label: { color: COLORS.mutedText, fontSize: 11, fontWeight: "700", letterSpacing: 0.4 },
  currentRow: { minWidth: 0, flexDirection: "row", alignItems: "baseline", justifyContent: "space-between", gap: 4, marginTop: 6 },
  compactCurrentRow: { marginTop: 5 },
  currentValueGroup: { minWidth: 0, flex: 1, flexDirection: "row", alignItems: "baseline", flexWrap: "wrap", columnGap: 3 },
  currentValue: { flexShrink: 1, color: COLORS.darkText, fontSize: 16, fontWeight: "700" },
  compactLabel: { fontSize: 11 },
  compactCurrentValue: { fontSize: 11 },
  compactCard: { minHeight: 0, justifyContent: "flex-start" },
  customDisplayValue: { width: "100%", flexShrink: 1, minWidth: 0 },
  perUnit: { color: COLORS.mutedText, fontSize: 9, fontWeight: "500" },
  secondary: { color: COLORS.mutedText, fontSize: 9, fontWeight: "600" },
  inlineDelta: { flexShrink: 0, fontSize: 10, fontWeight: "700" },
  previousRow: { flexDirection: "row", alignItems: "flex-end", justifyContent: "space-between", gap: 4, marginTop: 8 },
  previousValueGroup: { minWidth: 0, flex: 1 },
  previousLabel: { color: COLORS.charcoal, fontSize: 10, lineHeight: 12 },
  previousInline: { minWidth: 0, flexDirection: "row", alignItems: "baseline", flexWrap: "wrap", columnGap: 3 },
  previousValue: { flexShrink: 1, color: COLORS.charcoal, fontSize: 10, fontWeight: "500" },
  previousPerUnit: { color: COLORS.mutedText, fontSize: 9 },
  delta: { flexShrink: 0, fontSize: 10, fontWeight: "700" },
});
