import React, { useEffect, useRef, useState } from "react";
import { PanResponder, StyleSheet, TouchableOpacity, View, useWindowDimensions } from "react-native";
import { Ionicons } from "@expo/vector-icons";
import Svg, { Circle, ClipPath, Defs, G, Line, Path, Rect, Text as SvgText } from "react-native-svg";
import { Text } from "../typography";
import Heading from "../ui/Heading";
import { COLORS } from "../../constants/colors";
import type { PeriodRange } from "./PeriodSelector";

export const PNL_METRICS = [
  { key: "sales", label: "Net Sales", short: "Sales", color: "#75BBDA" },
  { key: "cogs", label: "COGS", short: "COGS", color: "#FDD36F" },
  { key: "fees", label: "Amazon Fees", short: "Fees", color: "#B75A5A" },
  { key: "tax", label: "Taxes & Credits", short: "Tax", color: "#ED9F50" },
  { key: "cm1", label: "CM1 Profit", short: "CM1", color: "#7B9A6D" },
  { key: "ads", label: "Advertising Cost", short: "Ads", color: "#C49466" },
  { key: "other", label: "Other", short: "Other", color: "#3A8EA4" },
  { key: "cm2", label: "CM2 Profit", short: "CM2", color: "#B8C78C" },
] as const;

export type PnlMetricKey = typeof PNL_METRICS[number]["key"];
export type PnlChartPoint = { label: string; values: Record<PnlMetricKey, number> };

const defaults: PnlMetricKey[] = ["sales", "fees", "cm1", "ads", "cm2"];
const formatAmount = (value: number, currency: string) => `${value < 0 ? "-" : ""}${currency}${Math.round(Math.abs(value)).toLocaleString("en-GB")}`;
const formatTick = (value: number) => value.toLocaleString("en-GB", { maximumFractionDigits: 2 });
const touchDistance = (touches: readonly { pageX: number; pageY: number }[]) => touches.length < 2
  ? 0 : Math.hypot(touches[0].pageX - touches[1].pageX, touches[0].pageY - touches[1].pageY);

export default function PnlChart({ points, range, currency }: { points: PnlChartPoint[]; range: PeriodRange; currency: string }) {
  const monthly = range === "monthly";
  const { width: screenWidth } = useWindowDimensions();
  const width = Math.max(250, screenWidth - 64);
  const height = 242;
  const padding = { left: 58, right: 10, top: 15, bottom: 30 };
  const innerW = width - padding.left - padding.right;
  const innerH = height - padding.top - padding.bottom;
  const [selectedMetrics, setSelectedMetrics] = useState<PnlMetricKey[]>(monthly ? PNL_METRICS.map((item) => item.key) : defaults);
  const chosen = PNL_METRICS.filter((item) => selectedMetrics.includes(item.key));
  const count = monthly ? chosen.length : points.length;
  const [selectedIndex, setSelectedIndex] = useState<number | null>(null);
  const [zoom, setZoom] = useState(1);
  const [start, setStart] = useState(0);
  const zoomRef = useRef(zoom);
  const startRef = useRef(start);
  const countRef = useRef(count);
  const widthRef = useRef(innerW);
  const gestureRef = useRef({ distance: 0, zoom: 1, start: 0 });
  zoomRef.current = zoom;
  startRef.current = start;
  countRef.current = count;
  widthRef.current = innerW;

  useEffect(() => {
    setSelectedMetrics(monthly ? PNL_METRICS.map((item) => item.key) : defaults);
    setSelectedIndex(null);
  }, [monthly]);

  useEffect(() => {
    const visible = Math.min(6, Math.max(1, count));
    const initialZoom = !monthly && visible > 1 ? (count - 1) / (visible - 1) : 1;
    const initialStart = Math.max(0, count - visible);
    zoomRef.current = initialZoom;
    startRef.current = initialStart;
    setZoom(initialZoom);
    setStart(initialStart);
    setSelectedIndex(null);
  }, [monthly, count]);

  const responder = useRef(PanResponder.create({
    onMoveShouldSetPanResponderCapture: (event, gesture) => !monthly && (
      event.nativeEvent.touches.length > 1 || (zoomRef.current > 1 && Math.abs(gesture.dx) > 3 && Math.abs(gesture.dx) > Math.abs(gesture.dy))
    ),
    onPanResponderGrant: (event) => {
      gestureRef.current = { distance: touchDistance(event.nativeEvent.touches), zoom: zoomRef.current, start: startRef.current };
    },
    onPanResponderMove: (event, gesture) => {
      if (monthly) return;
      const beginning = gestureRef.current;
      const total = countRef.current;
      if (event.nativeEvent.touches.length > 1 && beginning.distance > 0) {
        const nextZoom = Math.max(1, Math.min(Math.max(1, total - 1), beginning.zoom * touchDistance(event.nativeEvent.touches) / beginning.distance));
        const span = (total - 1) / nextZoom + 1;
        const nextStart = Math.max(0, Math.min(total - span, beginning.start));
        zoomRef.current = nextZoom;
        startRef.current = nextStart;
        setZoom(nextZoom);
        setStart(nextStart);
      } else if (zoomRef.current > 1) {
        const span = (total - 1) / zoomRef.current + 1;
        const nextStart = Math.max(0, Math.min(total - span, beginning.start - gesture.dx / Math.max(1, widthRef.current) * span));
        startRef.current = nextStart;
        setStart(nextStart);
      }
      setSelectedIndex(null);
    },
  })).current;

  const toggle = (key: PnlMetricKey) => {
    setSelectedMetrics((current) => current.includes(key)
      ? current.length > (monthly ? 2 : 1) ? current.filter((item) => item !== key) : current
      : PNL_METRICS.filter((item) => current.includes(item.key) || item.key === key).map((item) => item.key));
    setSelectedIndex(null);
  };
  const values = monthly
    ? chosen.map((item) => points[0]?.values[item.key] ?? 0)
    : chosen.flatMap((item) => points.map((point) => point.values[item.key]));
  const minValue = Math.min(0, ...values);
  const maxValue = Math.max(0, ...values);
  const magnitude = Math.max(Math.abs(minValue), Math.abs(maxValue), 1);
  const rawStep = magnitude / 10;
  const base = 10 ** Math.floor(Math.log10(rawStep));
  const factor = rawStep / base;
  const step = base * (factor <= 1 ? 1 : factor <= 2 ? 2 : factor <= 5 ? 5 : 10);
  const minY = Math.min(0, Math.floor(minValue / step) * step);
  const maxY = Math.max(step, Math.ceil(maxValue / step) * step);
  const y = (value: number) => padding.top + (maxY - value) / (maxY - minY) * innerH;
  const ticks = Array.from({ length: Math.round((maxY - minY) / step) + 1 }, (_, index) => minY + index * step);
  const visibleSpan = monthly || count <= 1 ? Math.max(1, count) : (count - 1) / zoom + 1;
  const viewStart = monthly ? 0 : Math.max(0, Math.min(Math.max(0, count - visibleSpan), start));
  const x = (index: number) => padding.left + (monthly ? (index + 0.5) / count * innerW
    : count <= 1 ? innerW / 2 : (index - viewStart) / Math.max(1, visibleSpan - 1) * innerW);
  const visibleIndices = Array.from({ length: count }, (_, index) => index).filter((index) => {
    const xx = x(index);
    return xx >= padding.left - 10 && xx <= width - padding.right + 10;
  });
  const labelStep = Math.max(1, Math.ceil(visibleSpan / 6));
  const labeledIndices = visibleIndices.filter((index) => monthly || labelStep === 1 || index === visibleIndices[0]
    || index === visibleIndices[visibleIndices.length - 1] || (index - visibleIndices[0]) % labelStep === 0);
  const linePath = (key: PnlMetricKey) => {
    if (!points.length) return "";
    const coordinates = points.map((point, index) => ({ x: x(index), y: y(point.values[key]) }));
    let path = `M ${coordinates[0].x} ${coordinates[0].y}`;
    for (let index = 0; index < coordinates.length - 1; index += 1) {
      const before = coordinates[Math.max(0, index - 1)];
      const current = coordinates[index];
      const next = coordinates[index + 1];
      const after = coordinates[Math.min(coordinates.length - 1, index + 2)];
      path += ` C ${current.x + (next.x - before.x) / 6} ${current.y + (next.y - before.y) / 6}, ${next.x - (after.x - current.x) / 6} ${next.y - (after.y - current.y) / 6}, ${next.x} ${next.y}`;
    }
    return path;
  };
  const selectedMetric = monthly && selectedIndex !== null ? chosen[selectedIndex] : null;
  const tooltipWidth = Math.min(width - 12, monthly ? 150 : 176);
  const tooltipHeight = monthly ? 42 : 18 + chosen.length * 15;
  const selectedX = selectedIndex === null ? 0 : x(selectedIndex);
  const selectedY = selectedIndex === null ? 0 : monthly ? y(points[0]?.values[selectedMetric?.key ?? "sales"] ?? 0)
    : y(points[selectedIndex]?.values[chosen[0]?.key ?? "sales"] ?? 0);
  const tooltipLeft = Math.max(4, Math.min(width - tooltipWidth - 4, selectedX > width - tooltipWidth - 12 ? selectedX - tooltipWidth - 8 : selectedX + 8));
  const tooltipTop = Math.max(4, Math.min(height - tooltipHeight - 4, selectedY - tooltipHeight - 8));

  return <View style={styles.card}>
    <Heading variant="section">P&L</Heading>
    {!monthly && <View style={styles.legend}>
      {PNL_METRICS.map((item) => {
        const selected = selectedMetrics.includes(item.key);
        return <TouchableOpacity key={item.key} accessibilityRole="button" accessibilityState={{ selected }} onPress={() => toggle(item.key)} style={styles.legendItem}>
          <View style={[styles.legendBox, { borderColor: item.color, backgroundColor: selected ? item.color : COLORS.white }]}>
            {selected && <Ionicons name="checkmark" size={9} color={COLORS.white} />}
          </View>
          <Text style={[styles.legendText, !selected && styles.inactive]}>{item.short}</Text>
        </TouchableOpacity>;
      })}
    </View>}
    <View style={{ width, height }} {...responder.panHandlers}>
      <Svg width={width} height={height}>
        <Defs><ClipPath id="pnl-mobile-plot"><Rect x={padding.left} y={padding.top} width={innerW} height={innerH} /></ClipPath></Defs>
        {ticks.map((tick) => <G key={tick}>
          <Line x1={padding.left} y1={y(tick)} x2={width - padding.right} y2={y(tick)} stroke="#E5E7EB" strokeWidth={1} />
          <SvgText x={padding.left - 6} y={y(tick) + 3} textAnchor="end" fontSize={9} fill="#6B7280">{formatTick(tick)}</SvgText>
        </G>)}
        <SvgText x={11} y={padding.top + innerH / 2} fontSize={9} fill="#6B7280" textAnchor="middle" transform={`rotate(-90 11 ${padding.top + innerH / 2})`}>
          {monthly ? `Amount (${currency})` : `(${currency})`}
        </SvgText>
        <G clipPath="url(#pnl-mobile-plot)">
          {monthly ? chosen.map((item, index) => {
            const value = points[0]?.values[item.key] ?? 0;
            const barWidth = Math.min(23, innerW / count * 0.68);
            return <Rect key={item.key} x={x(index) - barWidth / 2} y={Math.min(y(value), y(0))} width={barWidth} height={Math.max(1, Math.abs(y(value) - y(0)))} fill={item.color} />;
          }) : chosen.map((item) => <G key={item.key}>
            <Path d={linePath(item.key)} fill="none" stroke={item.color} strokeWidth={2.2} />
            {points.map((point, index) => <Circle key={index} cx={x(index)} cy={y(point.values[item.key])} r={3} fill={item.color} />)}
          </G>)}
        </G>
        {labeledIndices.map((index) => <SvgText key={index} x={Math.max(padding.left, Math.min(width - padding.right, x(index)))} y={height - 9}
          textAnchor={index === labeledIndices[labeledIndices.length - 1] && !monthly ? "end" : "middle"} fontSize={8.5} fill="#6B7280">
          {monthly ? chosen[index].short : points[index]?.label.slice(0, 3)}
        </SvgText>)}
        {visibleIndices.map((index) => {
          const hitWidth = monthly ? innerW / count : visibleSpan <= 1 ? innerW : innerW / Math.max(1, visibleSpan - 1);
          const left = Math.max(padding.left, x(index) - hitWidth / 2);
          const right = Math.min(width - padding.right, x(index) + hitWidth / 2);
          return <Rect key={`hit-${index}`} x={left} y={padding.top} width={Math.max(1, right - left)} height={innerH} fill="rgba(0,0,0,0.01)"
            onPress={() => setSelectedIndex((current) => current === index ? null : index)} />;
        })}
      </Svg>
      {selectedIndex !== null && (monthly ? selectedMetric : points[selectedIndex]) && <View pointerEvents="none" style={[styles.tooltip, { width: tooltipWidth, minHeight: tooltipHeight, left: tooltipLeft, top: tooltipTop }]}>
        <Text style={styles.tooltipTitle}>{monthly ? selectedMetric?.label : points[selectedIndex]?.label}</Text>
        {monthly ? selectedMetric && <Text style={styles.tooltipText}>
          {formatAmount(points[0]?.values[selectedMetric.key] ?? 0, currency)} ({((points[0]?.values[selectedMetric.key] ?? 0) / (points[0]?.values.sales || 1) * 100).toFixed(2)}%)
        </Text> : chosen.map((item) => <View key={item.key} style={styles.tooltipRow}>
          <View style={[styles.tooltipDot, { backgroundColor: item.color }]} />
          <Text style={styles.tooltipText} numberOfLines={1}>{item.label}: {formatAmount(points[selectedIndex]?.values[item.key] ?? 0, currency)}</Text>
        </View>)}
      </View>}
    </View>
  </View>;
}

const styles = StyleSheet.create({
  card: { backgroundColor: COLORS.bgCard, borderRadius: 14, borderWidth: 1, borderColor: COLORS.lightGray, padding: 12, gap: 8 },
  legend: { flexDirection: "row", flexWrap: "wrap", alignItems: "center", justifyContent: "center", columnGap: 12, rowGap: 8, marginVertical: 4 },
  legendItem: { flexDirection: "row", alignItems: "center", gap: 4 },
  legendBox: { width: 13, height: 13, borderWidth: 1, borderRadius: 3, alignItems: "center", justifyContent: "center" },
  legendText: { color: COLORS.charcoal, fontSize: 10, fontWeight: "600" },
  inactive: { opacity: 0.45 },
  tooltip: { position: "absolute", zIndex: 5, borderWidth: 1, borderColor: "#D9D9D9", borderRadius: 6, backgroundColor: COLORS.white, paddingHorizontal: 6, paddingVertical: 4, shadowColor: COLORS.black, shadowOpacity: 0.16, shadowRadius: 5, shadowOffset: { width: 0, height: 2 }, elevation: 5 },
  tooltipTitle: { color: COLORS.mutedText, fontSize: 9, marginBottom: 2 },
  tooltipRow: { flexDirection: "row", alignItems: "center", gap: 4, minHeight: 15 },
  tooltipDot: { width: 6, height: 6, borderRadius: 3 },
  tooltipText: { color: COLORS.darkText, fontSize: 9, fontWeight: "600", flexShrink: 1 },
});
