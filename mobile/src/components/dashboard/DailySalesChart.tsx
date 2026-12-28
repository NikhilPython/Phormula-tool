import React, { useEffect, useRef, useState } from "react";
import { PanResponder, StyleSheet, TouchableOpacity, View, useWindowDimensions } from "react-native";
import { Ionicons } from "@expo/vector-icons";
import Svg, { Circle, ClipPath, Defs, G, Line, Path, Rect, Text as SvgText } from "react-native-svg";
import { Text } from "../typography";
import Heading from "../ui/Heading";
import SegmentedToggle from "../ui/SegmentedToggle";
import { COLORS } from "../../constants/colors";
import type { BiSeries, CurrencyCode, DailyPoint } from "../../services/dashboard/dashboardMapping";

type ChartPoint = DailyPoint & { asp?: number };

const CURRENCY_SYMBOL: Record<CurrencyCode, string> = { GBP: "£", USD: "$", CAD: "CA$" };
const formatInt = (value: number | null | undefined) => Math.round(Number(value ?? 0)).toLocaleString("en-GB");
const formatMoney = (value: number | null | undefined, currency: CurrencyCode, decimals = 2) =>
    `${CURRENCY_SYMBOL[currency]}${Number(value ?? 0).toLocaleString("en-GB", { minimumFractionDigits: decimals, maximumFractionDigits: decimals })}`;

export default function DailySalesChart({
    series,
    currency,
    previousMonthLabel,
    currentMonthLabel,
    comparisonPeriod,
    axisLabels,
    additionalSeries,
    additionalLabel,
    showAsp = false,
    fixedPeriodLabels = false,
    defaultVisiblePoints = 7,
}: {
    series: BiSeries;
    currency: CurrencyCode;
    previousMonthLabel: string;
    currentMonthLabel: string;
    comparisonPeriod: "mtd" | "last30";
    axisLabels?: string[];
    additionalSeries?: ChartPoint[];
    additionalLabel?: string;
    showAsp?: boolean;
    fixedPeriodLabels?: boolean;
    defaultVisiblePoints?: number;
}) {
    const { width: screenWidth } = useWindowDimensions();
    const width = Math.max(250, screenWidth - 64);
    const height = 220;
    const padding = { top: 16, right: 8, bottom: 28, left: 48 };
    const innerW = width - padding.left - padding.right;
    const innerH = height - padding.top - padding.bottom;
    const [metric, setMetric] = useState<"net_sales" | "quantity" | "asp">("net_sales");
    const [showPrevious, setShowPrevious] = useState(true);
    const [showCurrent, setShowCurrent] = useState(true);
    const [showAdditional, setShowAdditional] = useState(true);
    const [zoomScale, setZoomScale] = useState(1);
    const [visibleStartDay, setVisibleStartDay] = useState(1);
    const [selectedPoint, setSelectedPoint] = useState<{ day: number; x: number; y: number } | null>(null);
    const valueFor = (point: ChartPoint) => {
        const value = metric === "quantity" ? point.quantity : metric === "asp" ? point.asp : point.net_sales;
        return value == null ? null : Number(value);
    };
    const dayFor = (point: DailyPoint) => Number(point.date?.slice(8, 10) ?? 0);
    const hasMetricValue = (point: DailyPoint) => valueFor(point) != null && Number.isFinite(valueFor(point));
    const currentPoints = series.current_mtd.filter((point) => point.date && hasMetricValue(point));
    const previousPoints = series.previous.filter((point) => point.date && hasMetricValue(point));
    const additionalPoints = (additionalSeries ?? []).filter((point) => point.date && hasMetricValue(point));
    const maxDay = Math.max(1, ...currentPoints.map(dayFor), ...previousPoints.map(dayFor), ...additionalPoints.map(dayFor));
    const zoomRef = useRef(zoomScale);
    const startDayRef = useRef(visibleStartDay);
    const maxDayRef = useRef(maxDay);
    const innerWRef = useRef(innerW);
    const gestureRef = useRef({ startDistance: 0, startZoom: 1, startDay: 1 });
    zoomRef.current = zoomScale;
    startDayRef.current = visibleStartDay;
    maxDayRef.current = maxDay;
    innerWRef.current = innerW;
    useEffect(() => {
        const initialSpan = Math.min(defaultVisiblePoints, maxDay);
        const initialZoom = initialSpan > 1 ? (maxDay - 1) / (initialSpan - 1) : 1;
        const initialStart = Math.max(1, maxDay - initialSpan + 1);
        zoomRef.current = initialZoom;
        startDayRef.current = initialStart;
        setZoomScale(initialZoom);
        setVisibleStartDay(initialStart);
        setSelectedPoint(null);
    }, [comparisonPeriod, maxDay, defaultVisiblePoints]);
    const distanceBetweenTouches = (touches: readonly { pageX: number; pageY: number }[]) => {
        if (touches.length < 2) return 0;
        return Math.hypot(touches[0].pageX - touches[1].pageX, touches[0].pageY - touches[1].pageY);
    };
    const chartPanResponder = useRef(PanResponder.create({
        onMoveShouldSetPanResponderCapture: (event, gesture) =>
            event.nativeEvent.touches.length > 1 || (zoomRef.current > 1 && Math.abs(gesture.dx) > 3 && Math.abs(gesture.dx) > Math.abs(gesture.dy)),
        onPanResponderGrant: (event) => {
            const touches = event.nativeEvent.touches;
            gestureRef.current = {
                startDistance: distanceBetweenTouches(touches),
                startZoom: zoomRef.current,
                startDay: startDayRef.current,
            };
        },
        onPanResponderMove: (event, gesture) => {
            const touches = event.nativeEvent.touches;
            const start = gestureRef.current;
            if (touches.length > 1 && start.startDistance > 0) {
                const nextZoom = Math.max(1, Math.min(Math.max(1, maxDayRef.current - 1), start.startZoom * distanceBetweenTouches(touches) / start.startDistance));
                const span = (maxDayRef.current - 1) / nextZoom + 1;
                const nextStart = Math.min(Math.max(start.startDay, 1), Math.max(1, maxDayRef.current - span + 1));
                zoomRef.current = nextZoom;
                startDayRef.current = nextStart;
                setZoomScale(nextZoom);
                setVisibleStartDay(nextStart);
                setSelectedPoint(null);
                return;
            }
            if (zoomRef.current > 1) {
                const span = (maxDayRef.current - 1) / zoomRef.current + 1;
                const maxStart = Math.max(1, maxDayRef.current - span + 1);
                const nextStart = Math.min(maxStart, Math.max(1, start.startDay - (gesture.dx / Math.max(1, innerWRef.current)) * span));
                startDayRef.current = nextStart;
                setVisibleStartDay(nextStart);
                setSelectedPoint(null);
            }
        },
    })).current;
    const visibleDaySpan = (maxDay - 1) / zoomScale + 1;
    const maxStartDay = Math.max(1, maxDay - visibleDaySpan + 1);
    const clampedStartDay = Math.min(maxStartDay, Math.max(1, visibleStartDay));
    const days = Array.from({ length: maxDay }, (_, index) => index + 1);
    const visibleValues = [
        ...(showCurrent ? currentPoints.map((point) => valueFor(point) ?? 0) : []),
        ...(showPrevious ? previousPoints.map((point) => valueFor(point) ?? 0) : []),
        ...(showAdditional ? additionalPoints.map((point) => valueFor(point) ?? 0) : []),
    ];
    const maxVal = Math.max(...visibleValues.map((value) => Math.max(value, 0)), 1);
    const rawTickStep = maxVal / 4;
    const tickMagnitude = 10 ** Math.floor(Math.log10(rawTickStep));
    const normalizedTickStep = rawTickStep / tickMagnitude;
    const tickStep = tickMagnitude * (
        normalizedTickStep <= 1 ? 1
            : normalizedTickStep <= 2 ? 2
                : normalizedTickStep <= 2.5 ? 2.5
                    : normalizedTickStep <= 5 ? 5
                        : 10
    );
    const axisMax = Math.max(tickStep, Math.ceil(maxVal / tickStep) * tickStep);
    const tickCount = Math.round(axisMax / tickStep);
    const yTicks = Array.from({ length: tickCount + 1 }, (_, index) => index * tickStep);
    const xForDay = (day: number) => padding.left + (maxDay <= 1 ? innerW / 2 : ((day - clampedStartDay) / Math.max(1, visibleDaySpan - 1)) * innerW);
    const yFor = (value: number) => padding.top + innerH - (Math.max(value, 0) / axisMax) * innerH;
    const isVisibleDot = (point: DailyPoint) => {
        const x = xForDay(dayFor(point));
        // Allow for floating-point rounding at the left and right plot edges.
        return x >= padding.left - 0.001 && x <= width - padding.right + 0.001;
    };
    const pathFor = (points: DailyPoint[]) => {
        const plotted = points
            .map((point) => ({ x: xForDay(dayFor(point)), y: yFor(valueFor(point) ?? 0) }))
            .sort((a, b) => a.x - b.x);
        if (!plotted.length) return "";
        let path = `M ${plotted[0].x} ${plotted[0].y}`;
        for (let index = 0; index < plotted.length - 1; index += 1) {
            const before = plotted[Math.max(0, index - 1)];
            const start = plotted[index];
            const end = plotted[index + 1];
            const after = plotted[Math.min(plotted.length - 1, index + 2)];
            // Keep the smoothed curve inside the segment's actual Y range.
            // This prevents a zero-value trough from dipping below the X-axis.
            const minY = Math.min(start.y, end.y);
            const maxY = Math.max(start.y, end.y);
            const clampY = (y: number) => Math.max(minY, Math.min(maxY, y));
            const control1X = start.x + (end.x - before.x) / 6;
            const control1Y = clampY(start.y + (end.y - before.y) / 6);
            const control2X = end.x - (after.x - start.x) / 6;
            const control2Y = clampY(end.y - (after.y - start.y) / 6);
            path += ` C ${control1X} ${control1Y}, ${control2X} ${control2Y}, ${end.x} ${end.y}`;
        }
        return path;
    };
    const currentPath = showCurrent ? pathFor(currentPoints) : "";
    const prevPath = showPrevious ? pathFor(previousPoints) : "";
    const additionalPath = showAdditional ? pathFor(additionalPoints) : "";
    const currentEndDay = Math.max(1, ...currentPoints.map(dayFor));
    const currentStartDay = Math.min(currentEndDay, ...currentPoints.map(dayFor));
    const previousLabel = fixedPeriodLabels ? previousMonthLabel : comparisonPeriod === "last30" ? "Previous 30 days" : `${previousMonthLabel} ${currentStartDay}-${currentEndDay}`;
    const currentLabel = fixedPeriodLabels ? currentMonthLabel : comparisonPeriod === "last30" ? "Last 30 days" : `${currentMonthLabel} ${currentStartDay}-${currentEndDay}`;
    const labelStep = Math.max(1, Math.ceil(visibleDaySpan / defaultVisiblePoints));
    const edgeAllowance = axisLabels ? 12 : 1;
    const visibleDays = days.filter((day) => {
        const x = xForDay(day);
        return x >= padding.left - edgeAllowance && x <= width - padding.right + edgeAllowance;
    });
    const xLabels = labelStep === 1
        ? visibleDays
        : visibleDays.filter((day) => day === visibleDays[0] || (day - Math.ceil(clampedStartDay)) % labelStep === 0 || day === visibleDays[visibleDays.length - 1]);
    const dateLabelForDay = (day: number) => {
        if (axisLabels) return axisLabels[day - 1] ?? String(day);
        const point = currentPoints.find((candidate) => dayFor(candidate) === day);
        const iso = point?.period_date;
        if (comparisonPeriod !== "last30" || !iso) return String(day);
        const [year, month, date] = iso.split("-").map(Number);
        return new Intl.DateTimeFormat("en-US", { month: "short", day: "numeric", timeZone: "UTC" })
            .format(new Date(Date.UTC(year, month - 1, date)));
    };
    const formatAxisValue = (value: number) => formatInt(value);
    const valueAtDay = (points: DailyPoint[], day: number) => {
        const point = points.find((candidate) => dayFor(candidate) === day);
        return point ? valueFor(point) : null;
    };
    const setPointTooltip = (day: number, x: number, y: number) => {
        setSelectedPoint((current) => current?.day === day ? null : { day, x, y });
    };
    const setDayTooltip = (day: number) => {
        const value = (showCurrent ? valueAtDay(currentPoints, day) : null)
            ?? (showPrevious ? valueAtDay(previousPoints, day) : null)
            ?? (showAdditional ? valueAtDay(additionalPoints, day) : null)
            ?? 0;
        setPointTooltip(day, xForDay(day), yFor(value));
    };
    const tooltipWidth = fixedPeriodLabels ? Math.min(width - 16, 176) : comparisonPeriod === "last30" ? Math.min(width - 16, 200) : 148;
    const tooltipHeight = fixedPeriodLabels ? (additionalSeries ? 70 : 58) : comparisonPeriod === "last30" ? 66 : 72;
    const formatValue = (value: number | null) => {
        if (metric === "quantity") {
            return formatInt(value);
        }

        if (metric === "net_sales") {
            return formatMoney(value, currency, 0);
        }

        // ASP remains at 2 decimal places
        return formatMoney(value, currency, 2);
    };
    const tooltipLeft = selectedPoint
        ? Math.max(4, Math.min(width - tooltipWidth - 4, selectedPoint.x > width - tooltipWidth - 12 ? selectedPoint.x - tooltipWidth - 8 : selectedPoint.x + 8))
        : 0;
    const tooltipTop = selectedPoint
        ? Math.max(3, Math.min(height - tooltipHeight - 3, selectedPoint.y - tooltipHeight - 8))
        : 0;

    return (
        <View style={styles.chartCard}>
            <View style={styles.chartHeader}>
                <Heading variant="section" style={styles.chartTitle}>Performance Trend</Heading>
                <SegmentedToggle
                    value={metric}
                    options={[
                        { value: "net_sales", label: "Net Sales" },
                        { value: "quantity", label: "Units" },
                        ...(showAsp ? [{ value: "asp" as const, label: "ASP" }] : []),
                    ]}
                    onChange={setMetric}
                />
            </View>

            <View style={styles.chartLegend}>
                <PeriodToggle label={currentLabel} color={COLORS.orange} selected={showCurrent} onPress={() => setShowCurrent((value) => !value)} />
                <PeriodToggle label={previousLabel} color={COLORS.chartPrevLine} selected={showPrevious} onPress={() => setShowPrevious((value) => !value)} />
                {additionalSeries && additionalLabel && <PeriodToggle label={additionalLabel} color="#97A95F" selected={showAdditional} onPress={() => setShowAdditional((value) => !value)} />}
            </View>

            <View style={{ width, height, position: "relative" }} {...chartPanResponder.panHandlers}>
                <Svg width={width} height={height}>
                    <Defs>
                        <ClipPath id="performance-trend-plot-clip">
                            <Rect x={padding.left} y={padding.top} width={innerW} height={innerH} />
                        </ClipPath>
                    </Defs>
                    {yTicks.map((v, i) => (
                        <G key={`yt-${i}`}>
                            <Line
                                x1={padding.left}
                                y1={yFor(v)}
                                x2={width - padding.right}
                                y2={yFor(v)}
                                stroke={COLORS.borderLine}
                                strokeWidth={1}
                            />
                            <SvgText
                                x={padding.left - 8}
                                y={yFor(v) + 4}
                                fontSize={10}
                                fontFamily="Lato"
                                fill={COLORS.mutedText}
                                textAnchor="end"
                            >
                                {formatAxisValue(v)}
                            </SvgText>
                        </G>
                    ))}

                    <Line
                        x1={padding.left}
                        y1={height - padding.bottom}
                        x2={width - padding.right}
                        y2={height - padding.bottom}
                        stroke="#D1D5DB"
                        strokeWidth={1}
                    />
                    <Line
                        x1={padding.left}
                        y1={padding.top}
                        x2={padding.left}
                        y2={height - padding.bottom}
                        stroke="#D1D5DB"
                        strokeWidth={1}
                    />

                    <SvgText
                        x={12}
                        y={padding.top + innerH / 2}
                        fontSize={9}
                        fontFamily="Lato"
                        fill={COLORS.mutedText}
                        textAnchor="middle"
                        transform={`rotate(-90 12 ${padding.top + innerH / 2})`}
                    >
                        {metric === "quantity" ? "Units" : `(${CURRENCY_SYMBOL[currency]})`}
                    </SvgText>

                    <G clipPath="url(#performance-trend-plot-clip)">
                        {prevPath ? (
                            <Path
                                d={prevPath}
                                stroke={COLORS.chartPrevLine}
                                strokeWidth={2}
                                fill="none"
                            />
                        ) : null}

                        {currentPath ? (
                            <Path
                                d={currentPath}
                                stroke={COLORS.orange}
                                strokeWidth={2.5}
                                fill="none"
                            />
                        ) : null}

                        {additionalPath ? <Path d={additionalPath} stroke="#97A95F" strokeWidth={2} fill="none" /> : null}
                    </G>

                    {/* Keep point markers above the axes, while the lines remain clipped. */}
                    <G>
                        {showPrevious && previousPoints.filter(isVisibleDot).map((point, index) => (
                            <Circle
                                key={`previous-dot-${index}`}
                                cx={xForDay(dayFor(point))}
                                cy={yFor(valueFor(point) ?? 0)}
                                r={2.5}
                                fill={COLORS.chartPrevLine}
                            />
                        ))}

                        {showCurrent && currentPoints.filter(isVisibleDot).map((p, i) => (
                            <Circle
                                key={`current-dot-${i}`}
                                cx={xForDay(dayFor(p))}
                                cy={yFor(valueFor(p) ?? 0)}
                                r={3.5}
                                fill={COLORS.orange}
                            />
                        ))}
                        {showAdditional && additionalPoints.filter(isVisibleDot).map((point, index) => (
                            <Circle key={`additional-dot-${index}`} cx={xForDay(dayFor(point))} cy={yFor(valueFor(point) ?? 0)} r={2.5} fill="#97A95F" />
                        ))}
                    </G>

                    {days.filter((day) => day >= clampedStartDay && day <= clampedStartDay + visibleDaySpan - 1).map((day) => {
                        const touchWidth = visibleDaySpan <= 1 ? innerW : innerW / (visibleDaySpan - 1);
                        const touchLeft = Math.max(padding.left, xForDay(day) - touchWidth / 2);
                        const touchRight = Math.min(width - padding.right, xForDay(day) + touchWidth / 2);
                        return (
                            <Rect
                                key={`point-hit-${day}`}
                                x={touchLeft}
                                y={padding.top}
                                width={Math.max(1, touchRight - touchLeft)}
                                height={innerH}
                                fill="rgba(0,0,0,0.01)"
                                onPress={() => setDayTooltip(day)}
                            />
                        );
                    })}

                    {xLabels.map((day) => (
                        <SvgText
                            key={`x-label-${day}`}
                            x={Math.max(padding.left, Math.min(width - padding.right, xForDay(day)))}
                            y={height - 8}
                            fontSize={comparisonPeriod === "last30" ? 8 : axisLabels ? 9 : 10}
                            fontFamily="Lato"
                            fill={COLORS.mutedText}
                            textAnchor={axisLabels && day === xLabels[xLabels.length - 1] ? "end" : comparisonPeriod === "last30"
                                ? day === xLabels[0] ? "start" : day === xLabels[xLabels.length - 1] ? "end" : "middle"
                                : "middle"}
                        >
                            {dateLabelForDay(day)}
                        </SvgText>
                    ))}
                </Svg>
                {selectedPoint && (
                    <View pointerEvents="none" style={[styles.chartTooltip, fixedPeriodLabels && styles.chartTooltipCompact, { width: tooltipWidth, minHeight: tooltipHeight, left: tooltipLeft, top: tooltipTop }]}>
                        <Text style={styles.chartTooltipTitle}>{axisLabels ? dateLabelForDay(selectedPoint.day) : comparisonPeriod === "last30" ? dateLabelForDay(selectedPoint.day) : `Day ${selectedPoint.day}`}</Text>
                        {showCurrent && valueAtDay(currentPoints, selectedPoint.day) != null && (
                            <View style={styles.chartTooltipRow}>
                                <View style={[styles.chartTooltipDot, { backgroundColor: COLORS.orange }]} />
                                <Text style={styles.chartTooltipText} numberOfLines={1}>
                                    {currentLabel} <Text style={styles.chartTooltipValue}>{formatValue(valueAtDay(currentPoints, selectedPoint.day))}</Text>
                                </Text>
                            </View>
                        )}
                        {showPrevious && valueAtDay(previousPoints, selectedPoint.day) != null && (
                            <View style={styles.chartTooltipRow}>
                                <View style={[styles.chartTooltipDot, { backgroundColor: COLORS.chartPrevLine }]} />
                                <Text style={styles.chartTooltipText} numberOfLines={1}>
                                    {previousLabel} <Text style={styles.chartTooltipValue}>{formatValue(valueAtDay(previousPoints, selectedPoint.day))}</Text>
                                </Text>
                            </View>
                        )}
                        {showAdditional && additionalLabel && valueAtDay(additionalPoints, selectedPoint.day) != null && (
                            <View style={styles.chartTooltipRow}>
                                <View style={[styles.chartTooltipDot, { backgroundColor: "#97A95F" }]} />
                                <Text style={styles.chartTooltipText} numberOfLines={1}>{additionalLabel} <Text style={styles.chartTooltipValue}>{formatValue(valueAtDay(additionalPoints, selectedPoint.day))}</Text></Text>
                            </View>
                        )}
                    </View>
                )}
            </View>
        </View>
    );
}

function PeriodToggle({ label, color, selected, onPress }: { label: string; color: string; selected: boolean; onPress: () => void }) {
    return (
        <TouchableOpacity accessibilityRole="button" accessibilityState={{ selected }} onPress={onPress} style={styles.chartLegendOption}>
            <View style={[styles.chartLegendBox, { borderColor: color, backgroundColor: selected ? color : COLORS.white }]}>
                {selected && <Ionicons name="checkmark" size={10} color={COLORS.white} />}
            </View>
            <Text style={styles.chartLegendText} numberOfLines={1}>{label}</Text>
        </TouchableOpacity>
    );
}

const styles = StyleSheet.create({
    chartCard: {
        backgroundColor: COLORS.bgCard,
        borderRadius: 14,
        borderWidth: 1,
        borderColor: COLORS.lightGray,
        padding: 12,
    },
    chartHeader: {
        flexDirection: "row",
        justifyContent: "space-between",
        alignItems: "center",
        gap: 8,
        marginBottom: 7,
    },
    chartTitle: { flexShrink: 1 },
    chartLegend: { flexDirection: "row", flexWrap: "wrap", justifyContent: "center", alignItems: "center", gap: 12, marginBottom: 4 },
    chartLegendOption: { flexDirection: "row", alignItems: "center", gap: 4 },
    chartLegendBox: { width: 13, height: 13, alignItems: "center", justifyContent: "center", borderWidth: 1, borderRadius: 4 },
    chartLegendText: { flexShrink: 1, color: COLORS.mutedText, fontSize: 9 },
    chartTooltip: {
        position: "absolute",
        zIndex: 5,
        width: 148,
        minHeight: 58,
        paddingHorizontal: 10,
        paddingVertical: 7,
        borderWidth: 1,
        borderColor: "#D9D9D9",
        borderRadius: 7,
        backgroundColor: COLORS.white,
        shadowColor: COLORS.black,
        shadowOpacity: 0.16,
        shadowRadius: 5,
        shadowOffset: { width: 0, height: 2 },
        elevation: 5,
    },
    chartTooltipCompact: { paddingHorizontal: 8, paddingVertical: 5 },
    chartTooltipTitle: { color: COLORS.mutedText, fontSize: 10, marginBottom: 3 },
    chartTooltipRow: { flexDirection: "row", alignItems: "center", gap: 5 },
    chartTooltipDot: { width: 7, height: 7, borderRadius: 4 },
    chartTooltipText: { flex: 1, color: COLORS.mutedText, fontSize: 10 },
    chartTooltipValue: { color: COLORS.darkText, fontWeight: "700" },
});
