// src/app/(tabs)/dashboard.tsx
import React, { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { useFocusEffect, useRouter } from "expo-router";
import { useSafeAreaInsets } from "react-native-safe-area-context";
import {
    Animated,
    Easing,
    View,
    StyleSheet,
    TouchableOpacity,
    ScrollView,
    useWindowDimensions,
    PanResponder,
} from "react-native";
import { Text } from "../../components/typography";
import Heading from "../../components/ui/Heading";
import Loader from "../../components/ui/Loader";
import PreviewModeOverlay from "../../components/ui/PreviewModeOverlay";
import AmazonStatCard from "../../components/dashboard/AmazonStatCard";
import PnlBreakdown from "../../components/dashboard/PnlBreakdown";
import InventoryInsights from "../../components/dashboard/InventoryInsights";
import BusinessAnalysis from "../../components/dashboard/BusinessAnalysis";
import type { ActionItemNavigationTarget } from "../../components/dashboard/ActionItems";
import SegmentedToggle from "../../components/ui/SegmentedToggle";
import { Ionicons } from "@expo/vector-icons";
import DashboardHeader from "../../components/navigation/DashboardHeader";
import { useSidebarDrawer } from "../../components/navigation/SidebarDrawerContext";
import { useBottomTabBarVisibility } from "../../components/navigation/BottomTabBarVisibilityContext";
import MtdRangePicker from "../../components/dashboard/MtdRangePicker";
import Svg, {
    Defs,
    LinearGradient,
    Stop,
    ClipPath,
    Path,
    Line,
    Circle,
    Rect,
    Text as SvgText,
    G,
} from "react-native-svg";
import { useAuth } from "../../services/auth/AuthContext";
import { useUserProfile } from "../../services/auth/useUserProfile";
import { memberDashboardViews } from "../../services/auth/memberAccess";
import { COLORS } from "../../constants/colors";
import {
    fetchAvailableMtdViews,
    fetchSavedMtdDashboard,
    fetchMtdCountryTargetSummaries,
    isMtdDashboardRefreshActive,
    reconcileMtdDashboardRefresh,
    refreshSavedMtdDashboard,
    type MtdDashboardApiResponse,
    type MtdView,
} from "../../services/dashboard/dashboardApi";
import {
    emptyMtdDashboard,
    mapMtdDashboard,
    mapLast30SalesDashboard,
    mapMtdDashboardRange,
    type BiSeries,
    type CurrencyCode,
    type DailyPoint,
    type MtdDashboardData,
    type TargetData,
} from "../../services/dashboard/dashboardMapping";
import { mapPnlDashboard } from "../../services/dashboard/pnlMapping";

const DASHBOARD_PAGES = ["Business Analysis", "MTD Sales", "P&L Breakdown", "Inventory Insights"] as const;

function createPreviewDashboardResponse(view: MtdView): MtdDashboardApiResponse {
    const now = new Date();
    const monthName = new Intl.DateTimeFormat("en-US", { month: "long" }).format(now);
    const zeroMetrics = Object.fromEntries(["units", "asp", "gross_sales", "net_sales", "cost_of_ads", "tacos", "cm2_profit", "promotions"].map((key) => [key, { current: 0, previous: 0, change_percentage: null, current_per_unit: 0, previous_per_unit: 0 }]));
    const totalRow = { sku: "TOTAL", product_name: "Total", isTotal: true, quantity: 0, total_quantity: 0, asp: 0, gross_sales: 0, refund_sales: 0, net_sales: 0, promotional_rebates: 0, cogs: 0, fba_fees: 0, selling_fees: 0, marketplace_fees: 0, tax: 0, credits: 0, other_transactions: 0, product_spend: 0, display_spend: 0, brand_spend: 0, ads_spend: 0, profit: 0, cm2_profit: 0, platform_fee: 0 };
    return {
        snapshotView: view,
        lastUpdatedAt: null,
        transactions: {
            dashboard_card_metrics: zeroMetrics,
            [`skuwise_items_${view}`]: [totalRow],
            skuwise_items: [totalRow],
            previous_period: { sku_metrics: [totalRow], totals: { net_sales: 0, cogs: 0, amazon_fees: 0, tax_and_credits: 0, advertising_fees: 0, platform_fee: 0, profit: 0, cm2_profit: 0 } },
        },
        liveBi: {
            aligned_totals: Object.fromEntries(["total_current_quantity", "total_previous_quantity", "total_current_asp", "total_previous_asp", "total_current_gross_sales", "total_previous_gross_sales", "total_current_net_sales", "total_previous_net_sales", "total_current_advertising", "total_previous_advertising", "total_current_tacos", "total_previous_tacos", "total_current_profit_cm2", "total_previous_profit_cm2", "total_current_promotional_rebates", "total_previous_promotional_rebates"].map((key) => [key, 0])),
            daily_series: { current_mtd: [], previous: [] },
        },
        last30Bi: null,
        previousSkuwiseGlobalData: { [`skuwise_items_${view}`]: [totalRow] },
        targetSummary: { data: { current_sales: 0, target: 0, previous_sales: 0 } },
        liveBiError: null,
        targetError: null,
        targetSummaries: {},
        prevTargetSummaries: {},
        countryPeriods: { [view]: { asOf: now.toISOString().slice(0, 10), monthName, year: now.getFullYear() } },
        asOf: now.toISOString().slice(0, 10),
        monthName,
        year: now.getFullYear(),
    };
}

/* =========================================================
   FORMATTERS
   ========================================================= */
const CURRENCY_SYMBOL: Record<CurrencyCode, string> = {
    GBP: "£", USD: "$", CAD: "CA$",
};

const formatMoney = (
    value: number | null | undefined,
    currency: CurrencyCode = "GBP",
    decimals = 2
) => {
    const n = Number(value ?? 0);
    const symbol = CURRENCY_SYMBOL[currency];
    return `${symbol}${n.toLocaleString("en-GB", {
        minimumFractionDigits: decimals,
        maximumFractionDigits: decimals,
    })}`;
};

const formatMoneyMetric = (value: number, currency: CurrencyCode) => {
    const symbol = CURRENCY_SYMBOL[currency];
    if (Math.abs(value) >= 1000) return `${symbol}${(value / 1000).toFixed(2)}k`;
    return formatMoney(value, currency, 2);
};

const formatMoneyTarget = (value: number, currency: CurrencyCode) => {
    if (Math.abs(value) < 1000) return formatMoneyMetric(value, currency);
    const symbol = CURRENCY_SYMBOL[currency];
    // Match web target formatting: £9,999 should display as £9.99k, not £10.00k.
    const compactValue = Math.trunc(value / 10) / 100;
    return `${symbol}${compactValue.toFixed(2)}k`;
};

const formatInt = (v: number | null | undefined) =>
    Math.round(Number(v ?? 0)).toLocaleString("en-GB");

const formatPct = (v: number | null | undefined, decimals = 2) =>
    `${Number(v ?? 0).toFixed(decimals)}%`;

const COUNTRY_TIME_ZONES: Record<MtdView, string> = {
    uk: "Europe/London",
    us: "America/Los_Angeles",
    ca: "America/Toronto",
    // Match the web dashboard: Global's shared refresh timestamp is shown in US Pacific time.
    global: "America/Los_Angeles",
};

function formatLastUpdated(value: string | null, view: MtdView) {
    if (!value) return "Last Updated at —";
    const date = new Date(value);
    if (Number.isNaN(date.getTime())) return "Last Updated at —";
    const timeZone = view === "global" ? "America/Los_Angeles" : COUNTRY_TIME_ZONES[view];
    const dateLabel = new Intl.DateTimeFormat("en-GB", {
        day: "numeric",
        month: "short",
        year: "numeric",
        timeZone,
    }).format(date);
    const timeParts = new Intl.DateTimeFormat("en-GB", {
        hour: "numeric",
        minute: "2-digit",
        hour12: true,
        timeZone,
    }).formatToParts(date);
    const getTimePart = (type: string) => timeParts.find((part) => part.type === type)?.value ?? "";
    const rawTimeZoneAbbr = new Intl.DateTimeFormat("en-US", {
        timeZone,
        timeZoneName: "short",
    }).formatToParts(date).find((part) => part.type === "timeZoneName")?.value ?? "";
    let timeZoneAbbr = rawTimeZoneAbbr;
    if (view === "global") {
        // Keep the Global label deterministic on devices whose Intl build emits GMT.
        const year = date.getUTCFullYear();
        const firstSunday = (monthIndex: number) => {
            const firstDay = new Date(Date.UTC(year, monthIndex, 1)).getUTCDay();
            return 1 + ((7 - firstDay) % 7);
        };
        const secondSundayMarch = firstSunday(2) + 7;
        const firstSundayNovember = firstSunday(10);
        const daylightStart = Date.UTC(year, 2, secondSundayMarch, 10);
        const daylightEnd = Date.UTC(year, 10, firstSundayNovember, 9);
        timeZoneAbbr = date.getTime() >= daylightStart && date.getTime() < daylightEnd ? "PDT" : "PST";
    }
    if (!rawTimeZoneAbbr || rawTimeZoneAbbr.startsWith("GMT")) {
        const month = Number(new Intl.DateTimeFormat("en-US", { month: "numeric", timeZone }).format(date));
        if (view !== "global" && timeZone === "America/Los_Angeles") timeZoneAbbr = month >= 3 && month <= 11 ? "PDT" : "PST";
        else if (timeZone === "Europe/London") timeZoneAbbr = month >= 3 && month <= 10 ? "BST" : "GMT";
        else if (timeZone === "America/Toronto") timeZoneAbbr = month >= 3 && month <= 11 ? "EDT" : "EST";
    }
    const timeLabel = `${getTimePart("hour")}:${getTimePart("minute")} ${getTimePart("dayPeriod").toUpperCase()} ${timeZoneAbbr}`;
    return `Last Updated at ${dateLabel}, ${timeLabel}`;
}

/* =========================================================
   SALES METRICS AND TARGET ACHIEVEMENT SECTIONS
   ========================================================= */
function SalesMetricsCard({
    data,
    currency,
    previousMonthLabel,
    showEditIcon,
    onEdit,
    comparisonPeriod,
}: {
    data: TargetData;
    currency: CurrencyCode;
    previousMonthLabel: string;
    showEditIcon: boolean;
    onEdit: () => void;
    comparisonPeriod: "mtd" | "last30";
}) {
    const salesTrend = data.salesTrendPct ?? 0;
    const targetTrend = data.targetTrendPct ?? 0;

    return (
        <View style={styles.metricsCard}>
            <View style={styles.metricsHeader}>
                <Heading variant="section">Sales Metrics</Heading>
                {showEditIcon && (
                    <TouchableOpacity accessibilityRole="button" accessibilityLabel="Edit sales objectives" onPress={onEdit} style={styles.metricsEditButton}>
                        <Ionicons name="create-outline" size={19} color={COLORS.charcoal} />
                    </TouchableOpacity>
                )}
            </View>
            <View style={styles.salesMetricsGrid}>
                <MetricTile label="Today" value={formatMoneyMetric(data.today, currency)} />
                <MetricTile label={comparisonPeriod === "last30" ? "Last 30 days Sales" : "MTD Sales"} value={formatMoneyMetric(data.mtd, currency)} />
                <MetricTile label="Target" value={formatMoneyTarget(data.target, currency)} />
                <MetricTile label={comparisonPeriod === "last30" ? previousMonthLabel : `${previousMonthLabel} MTD`} value={formatMoneyMetric(data.lastMonthToDate, currency)} />
                <MetricTile
                    label="Sales Trend"
                    value={`${salesTrend >= 0 ? "+" : ""}${salesTrend.toFixed(2)}%`}
                    helper={comparisonPeriod === "last30" ? "vs Previous 30 days" : `vs ${previousMonthLabel} MTD`}
                    good={salesTrend >= 0}
                />
                <MetricTile
                    label="Target Trend"
                    value={`${targetTrend >= 0 ? "+" : ""}${targetTrend.toFixed(2)}%`}
                    helper={comparisonPeriod === "last30" ? "Last 30 days vs Target" : "MTD vs Target"}
                    good={targetTrend >= 0}
                />
            </View>
        </View>
    );
}

function MetricTile({ label, value, helper = " ", good }: { label: string; value: string; helper?: string; good?: boolean }) {
    return (
        <View style={styles.metricTile}>
            <Text style={styles.metricLabel} numberOfLines={1}>{label}</Text>
            <Text style={[styles.metricValue, good != null && { color: good ? COLORS.green : COLORS.red }]} numberOfLines={1}>
                {value}
            </Text>
            <Text style={[styles.metricHelper, helper === " " && styles.metricHelperBlank]} numberOfLines={1}>
                {helper}
            </Text>
        </View>
    );
}

function TargetAchievementCard({
    data,
    currency,
    currentMonthLabel,
    previousMonthLabel,
    previousCalendarMonthLabel,
    asOf,
    comparisonPeriod,
}: {
    data: TargetData;
    currency: CurrencyCode;
    currentMonthLabel: string;
    previousMonthLabel: string;
    previousCalendarMonthLabel: string;
    asOf: string;
    comparisonPeriod: "mtd" | "last30";
}) {
    const targetPct = data.target > 0 ? (data.mtd / data.target) * 100 : 0;
    const [showSalesSnapshot, setShowSalesSnapshot] = useState(false);
    const [year = 0, month = 0, day = 0] = asOf.split("-").map(Number);
    const daysInMonth = year && month ? new Date(Date.UTC(year, month, 0)).getUTCDate() : 0;
    const completedPct = daysInMonth ? (Math.max(day - 1, 0) / daysInMonth) * 100 : 0;
    const salesScale = Math.max(data.target, data.lastMonthTotal, data.mtd, 1);
    const targetArc = Math.min(Math.max(data.target / salesScale, 0), 1);
    const previousSalesArc = Math.min(Math.max(data.lastMonthTotal / salesScale, 0), 1);
    const mtdArc = Math.min(Math.max(data.mtd / salesScale, 0), 1);
    const previousMtdArc = Math.min(Math.max(data.lastMonthToDate / salesScale, 0), 1);
    const targetRadius = 92;
    const targetStroke = 5;
    const mtdStroke = 6;
    const previousStroke = 5;
    const mtdRadius = targetRadius - targetStroke / 2 - mtdStroke / 2;
    const previousRadius = mtdRadius - mtdStroke / 2 - 10 - previousStroke / 2;
    const reimbursementScale = Math.max(Math.abs(data.reimbursementCurrent), Math.abs(data.reimbursementPrevious), 1);
    const currentReimbursementPct = Math.abs(data.mtd) > 0 ? (data.reimbursementCurrent / Math.abs(data.mtd)) * 100 : 0;
    const previousReimbursementPct = Math.abs(data.lastMonthTotal) > 0
        ? (data.reimbursementPrevious / Math.abs(data.lastMonthTotal)) * 100
        : 0;

    const arcPath = (radius: number, progress: number) => {
        if (progress <= 0) return "";
        const angle = Math.PI * (1 - progress);
        const endX = 110 + radius * Math.cos(angle);
        const endY = 110 - radius * Math.sin(angle);
        // The progress is always at most one semicircle; keep the short upper arc.
        return `M ${110 - radius} 110 A ${radius} ${radius} 0 0 1 ${endX} ${endY}`;
    };
    const arcEnd = (radius: number, progress: number) => {
        const angle = Math.PI * (1 - progress);
        return { x: 110 + radius * Math.cos(angle), y: 110 - radius * Math.sin(angle) };
    };
    const reimbursementFill = (value: number) => (Math.abs(value) / reimbursementScale) * 50;

    return (
        <View style={styles.targetAchievementCard}>
            {comparisonPeriod === "last30" ? (
                <View style={styles.targetLegendGrid}>
                    <View style={styles.targetLegendRow}>
                        <LegendItem color={COLORS.orange} label="Last 30 days sale" numberOfLines={2} twoColumn />
                        <LegendItem color={COLORS.green} label={`${currentMonthLabel} Target`} numberOfLines={2} twoColumn />
                    </View>
                    <View style={styles.targetLegendRow}>
                        <LegendItem color="#9CA3AF" label={`${previousMonthLabel} Sale`} numberOfLines={2} twoColumn />
                        <LegendItem color={COLORS.red} label={`${previousCalendarMonthLabel} MTD`} numberOfLines={2} twoColumn />
                    </View>
                </View>
            ) : (
                <View style={styles.targetLegendMtd}>
                    <LegendItem color={COLORS.orange} label="MTD Sale" />
                    <LegendItem color={COLORS.green} label={`${currentMonthLabel} Target`} />
                    <LegendItem color="#9CA3AF" label={`${previousMonthLabel} Sale`} />
                    <LegendItem color={COLORS.red} label={`${previousMonthLabel} MTD`} />
                </View>
            )}

            <View style={styles.targetGauge}>
                <View style={styles.gaugeGraphicWrap}>
                    <TouchableOpacity
                        accessibilityRole="button"
                        accessibilityLabel="Show sales snapshot"
                        accessibilityState={{ expanded: showSalesSnapshot }}
                        activeOpacity={1}
                        onPress={() => setShowSalesSnapshot((visible) => !visible)}
                        style={styles.gaugeTouchTarget}
                    >
                        <Svg width={220} height={120} viewBox="0 0 220 120">
                            <Path d={arcPath(targetRadius, targetArc)} fill="none" stroke={COLORS.green} strokeWidth={targetStroke} strokeLinecap="round" />
                            <Path d={arcPath(mtdRadius, mtdArc)} fill="none" stroke={COLORS.orange} strokeWidth={mtdStroke} strokeLinecap="round" />
                            <Path d={arcPath(previousRadius, previousSalesArc)} fill="none" stroke="#9CA3AF" strokeWidth={previousStroke} strokeLinecap="round" />
                            {[{ radius: targetRadius, progress: targetArc, color: COLORS.green }, { radius: mtdRadius, progress: mtdArc, color: COLORS.orange }, { radius: previousRadius, progress: previousSalesArc, color: "#9CA3AF" }].map((marker, index) => {
                                const point = arcEnd(marker.radius, marker.progress);
                                return marker.progress > 0 ? (
                                    <Circle key={index} cx={point.x} cy={point.y} r={4} fill={marker.color} stroke={COLORS.white} strokeWidth={2} />
                                ) : null;
                            })}
                            {previousMtdArc > 0 && (() => {
                                const point = arcEnd(previousRadius, previousMtdArc);
                                return <Circle cx={point.x} cy={point.y} r={3} fill={COLORS.red} stroke={COLORS.white} strokeWidth={1.5} />;
                            })()}
                        </Svg>
                    </TouchableOpacity>
                    {showSalesSnapshot && (
                        <View pointerEvents="none" style={styles.salesSnapshotTooltip}>
                            <Text style={styles.salesSnapshotTitle}>Sales Snapshot</Text>
                            <Text style={styles.salesSnapshotText} numberOfLines={1}>
                                {comparisonPeriod === "last30" ? "Last 30 days sale" : "MTD Sale"}: <Text style={styles.salesSnapshotValue}>{formatMoneyMetric(data.mtd, currency)} ({targetPct.toFixed(2)}%)</Text>
                            </Text>
                            <Text style={styles.salesSnapshotText} numberOfLines={1}>
                                {currentMonthLabel} Target: <Text style={styles.salesSnapshotValue}>{formatMoneyTarget(data.target, currency)}</Text>
                            </Text>
                            <Text style={styles.salesSnapshotText} numberOfLines={1}>
                                {previousMonthLabel} Sale: <Text style={styles.salesSnapshotValue}>{formatMoneyMetric(data.lastMonthTotal, currency)}</Text>
                            </Text>
                            <Text style={styles.salesSnapshotText} numberOfLines={1}>
                                Last month by today: <Text style={styles.salesSnapshotValue}>{formatMoneyMetric(data.lastMonthToDate, currency)}</Text>
                            </Text>
                        </View>
                    )}
                </View>
                <Text style={styles.gaugeValue}>{targetPct.toFixed(2)}%</Text>
                <Text style={styles.gaugeLabel}>Target Achieved</Text>
                <Text style={styles.gaugeComparison}>
                    <Text style={styles.gaugeComparisonAccent}>{completedPct.toFixed(2)}%</Text>
                    {" of Month Completed vs "}
                    <Text style={styles.gaugeComparisonAccent}>{targetPct.toFixed(2)}%</Text>
                    {" of Target Achieved"}
                </Text>
            </View>

            <View style={styles.reimbursementSection}>
                <Text style={styles.reimbursementHeading}>Monthly Reimbursement</Text>
                <ReimbursementRow
                    label={currentMonthLabel}
                    value={data.reimbursementCurrent}
                    percent={currentReimbursementPct}
                    fill={reimbursementFill(data.reimbursementCurrent)}
                    color={COLORS.orange}
                    currency={currency}
                />
                <ReimbursementRow
                    label={previousMonthLabel}
                    value={data.reimbursementPrevious}
                    percent={previousReimbursementPct}
                    fill={reimbursementFill(data.reimbursementPrevious)}
                    color="#9CA3AF"
                    currency={currency}
                />
            </View>
        </View>
    );
}

function LegendItem({ color, label, numberOfLines = 1, twoColumn = false }: { color: string; label: string; numberOfLines?: number; twoColumn?: boolean }) {
    return (
        <View style={[styles.legendItem, twoColumn && styles.legendItemLast30]}>
            <View style={[styles.legendDot, { backgroundColor: color }]} />
            <Text style={[styles.legendLabel, twoColumn && styles.legendLabelLast30]} numberOfLines={numberOfLines}>{label}</Text>
        </View>
    );
}

function ReimbursementRow({ label, value, percent, fill, color, currency }: {
    label: string;
    value: number;
    percent: number;
    fill: number;
    color: string;
    currency: CurrencyCode;
}) {
    const sideWidth = `${Math.min(fill, 50)}%` as `${number}%`;
    const negative = value < 0;
    return (
        <View style={styles.reimbursementRow}>
            <View style={styles.reimbursementValues}>
                <Text style={styles.reimbursementMonth}>{label}</Text>
                <Text style={styles.reimbursementValue}>
                    {formatMoneyMetric(value, currency)} <Text style={styles.reimbursementPercent}>({percent.toFixed(2)}%)</Text>
                </Text>
            </View>
            <View style={styles.reimbursementTrack}>
                <View style={styles.reimbursementCenterLine} />
                <View style={[styles.reimbursementFill, negative ? { right: "50%", width: sideWidth, backgroundColor: color } : { left: "50%", width: sideWidth, backgroundColor: color }]} />
                <View style={[styles.reimbursementMarker, { backgroundColor: color }]} />
            </View>
        </View>
    );
}

/* =========================================================
   DAILY SALES CHART
   ========================================================= */
function DailySalesChart({
    series,
    currency,
    previousMonthLabel,
    currentMonthLabel,
    comparisonPeriod,
}: {
    series: BiSeries;
    currency: CurrencyCode;
    previousMonthLabel: string;
    currentMonthLabel: string;
    comparisonPeriod: "mtd" | "last30";
}) {
    const { width: screenWidth } = useWindowDimensions();
    const width = Math.max(250, screenWidth - 64);
    const height = 220;
    const padding = { top: 16, right: 8, bottom: 28, left: 48 };
    const innerW = width - padding.left - padding.right;
    const innerH = height - padding.top - padding.bottom;
    const [metric, setMetric] = useState<"net_sales" | "quantity">("net_sales");
    const [showPrevious, setShowPrevious] = useState(true);
    const [showCurrent, setShowCurrent] = useState(true);
    const [zoomScale, setZoomScale] = useState(1);
    const [visibleStartDay, setVisibleStartDay] = useState(1);
    const [selectedPoint, setSelectedPoint] = useState<{ day: number; x: number; y: number } | null>(null);
    const valueFor = (point: DailyPoint) => {
        const value = metric === "quantity" ? point.quantity : point.net_sales;
        return value == null ? null : Number(value);
    };
    const dayFor = (point: DailyPoint) => Number(point.date?.slice(8, 10) ?? 0);
    const hasMetricValue = (point: DailyPoint) => valueFor(point) != null && Number.isFinite(valueFor(point));
    const currentPoints = series.current_mtd.filter((point) => point.date && hasMetricValue(point));
    const previousPoints = series.previous.filter((point) => point.date && hasMetricValue(point));
    const maxDay = Math.max(1, ...currentPoints.map(dayFor), ...previousPoints.map(dayFor));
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
        const initialSpan = Math.min(7, maxDay);
        const initialZoom = initialSpan > 1 ? (maxDay - 1) / (initialSpan - 1) : 1;
        const initialStart = Math.max(1, maxDay - initialSpan + 1);
        zoomRef.current = initialZoom;
        startDayRef.current = initialStart;
        setZoomScale(initialZoom);
        setVisibleStartDay(initialStart);
        setSelectedPoint(null);
    }, [comparisonPeriod, maxDay]);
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
    const defaultSpan = Math.min(7, maxDay);
    const defaultZoom = defaultSpan > 1 ? (maxDay - 1) / (defaultSpan - 1) : 1;
    const defaultStart = Math.max(1, maxDay - defaultSpan + 1);
    const isDefaultView = Math.abs(zoomScale - defaultZoom) < 0.01 && Math.abs(clampedStartDay - defaultStart) < 0.1;
    const days = Array.from({ length: maxDay }, (_, index) => index + 1);
    const visibleValues = [
        ...(showCurrent ? currentPoints.map((point) => valueFor(point) ?? 0) : []),
        ...(showPrevious ? previousPoints.map((point) => valueFor(point) ?? 0) : []),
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
            const control1X = start.x + (end.x - before.x) / 6;
            const control1Y = start.y + (end.y - before.y) / 6;
            const control2X = end.x - (after.x - start.x) / 6;
            const control2Y = end.y - (after.y - start.y) / 6;
            path += ` C ${control1X} ${control1Y}, ${control2X} ${control2Y}, ${end.x} ${end.y}`;
        }
        return path;
    };
    const currentPath = showCurrent ? pathFor(currentPoints) : "";
    const prevPath = showPrevious ? pathFor(previousPoints) : "";
    const currentEndDay = Math.max(1, ...currentPoints.map(dayFor));
    const currentStartDay = Math.min(currentEndDay, ...currentPoints.map(dayFor));
    const previousLabel = comparisonPeriod === "last30" ? "Previous 30 days" : `${previousMonthLabel} ${currentStartDay}-${currentEndDay}`;
    const currentLabel = comparisonPeriod === "last30" ? "Last 30 days" : `${currentMonthLabel} ${currentStartDay}-${currentEndDay}`;
    const labelStep = Math.max(1, Math.ceil(visibleDaySpan / 5));
    const visibleDays = days.filter((day) => day >= clampedStartDay && day <= clampedStartDay + visibleDaySpan - 1);
    const xLabels = isDefaultView
        ? visibleDays
        : visibleDays.filter((day) => day === Math.ceil(clampedStartDay) || (day - Math.ceil(clampedStartDay)) % labelStep === 0 || day === Math.floor(clampedStartDay + visibleDaySpan - 1));
    const dateLabelForDay = (day: number) => {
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
            ?? 0;
        setPointTooltip(day, xForDay(day), yFor(value));
    };
    const tooltipWidth = comparisonPeriod === "last30" ? Math.min(width - 16, 200) : 148;
    const tooltipHeight = comparisonPeriod === "last30" ? 66 : 72;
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
                    ]}
                    onChange={setMetric}
                />
            </View>

            <View style={styles.chartLegend}>
                <PeriodToggle label={previousLabel} color={COLORS.chartPrevLine} selected={showPrevious} onPress={() => setShowPrevious((value) => !value)} />
                <PeriodToggle label={currentLabel} color={COLORS.orange} selected={showCurrent} onPress={() => setShowCurrent((value) => !value)} />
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

                {showPrevious && previousPoints.map((point, index) => (
                    <Circle
                        key={`previous-dot-${index}`}
                        cx={xForDay(dayFor(point))}
                        cy={yFor(valueFor(point) ?? 0)}
                        r={2.5}
                        fill={COLORS.chartPrevLine}
                    />
                ))}

                {showCurrent && currentPoints.map((p, i) => (
                    <Circle
                        key={`current-dot-${i}`}
                        cx={xForDay(dayFor(p))}
                        cy={yFor(valueFor(p) ?? 0)}
                        r={3.5}
                        fill={COLORS.orange}
                    />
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
                        x={xForDay(day)}
                        y={height - 8}
                        fontSize={comparisonPeriod === "last30" ? 8 : 10}
                        fontFamily="Lato"
                        fill={COLORS.mutedText}
                        textAnchor={comparisonPeriod === "last30"
                            ? day === xLabels[0] ? "start" : day === xLabels[xLabels.length - 1] ? "end" : "middle"
                            : "middle"}
                    >
                        {dateLabelForDay(day)}
                    </SvgText>
                ))}
            </Svg>
            {selectedPoint && (
                <View pointerEvents="none" style={[styles.chartTooltip, { width: tooltipWidth, minHeight: tooltipHeight, left: tooltipLeft, top: tooltipTop }]}>
                    <Text style={styles.chartTooltipTitle}>{comparisonPeriod === "last30" ? dateLabelForDay(selectedPoint.day) : `Day ${selectedPoint.day}`}</Text>
                    {showCurrent && valueAtDay(currentPoints, selectedPoint.day) != null && (
                        <View style={styles.chartTooltipRow}>
                            <View style={[styles.chartTooltipDot, { backgroundColor: COLORS.orange }]} />
                            <Text style={styles.chartTooltipText} numberOfLines={1}>
                                {currentLabel} <Text style={styles.chartTooltipValue}>{metric === "quantity" ? formatInt(valueAtDay(currentPoints, selectedPoint.day) ?? 0) : formatMoney(valueAtDay(currentPoints, selectedPoint.day), currency, 2)}</Text>
                            </Text>
                        </View>
                    )}
                    {showPrevious && valueAtDay(previousPoints, selectedPoint.day) != null && (
                        <View style={styles.chartTooltipRow}>
                            <View style={[styles.chartTooltipDot, { backgroundColor: COLORS.chartPrevLine }]} />
                            <Text style={styles.chartTooltipText} numberOfLines={1}>
                                {previousLabel} <Text style={styles.chartTooltipValue}>{metric === "quantity" ? formatInt(valueAtDay(previousPoints, selectedPoint.day) ?? 0) : formatMoney(valueAtDay(previousPoints, selectedPoint.day), currency, 2)}</Text>
                            </Text>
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

/* =========================================================
   MAIN SCREEN
   ========================================================= */
export default function DashboardScreen() {
    const router = useRouter();
    const insets = useSafeAreaInsets();
    const { token } = useAuth();
    const profile = useUserProfile();
    const isMember = profile?.is_member === true;
    const { selectedCountry: view, setSelectedCountry: setView, notificationTarget, setNotificationTarget } = useSidebarDrawer();
    const [refreshing, setRefreshing] = useState(false);
    const [remoteRefreshing, setRemoteRefreshing] = useState(false);
    const isRefreshing = refreshing || remoteRefreshing;
    const refreshShimmer = useRef(new Animated.Value(0)).current;
    const refreshGradient = useRef(new Animated.Value(0)).current;
    const [refreshButtonSize, setRefreshButtonSize] = useState({ width: 0, height: 0 });
    const [loading, setLoading] = useState(true);
    const [previewMode, setPreviewMode] = useState(false);

    useEffect(() => {
        if (isRefreshing || previewMode) return;
        refreshShimmer.setValue(0);
        refreshGradient.setValue(0);
        const shimmer = Animated.loop(Animated.timing(refreshShimmer, { toValue: 1, duration: 1500, isInteraction: false, useNativeDriver: true }));
        const gradient = Animated.loop(Animated.timing(refreshGradient, { toValue: 1, duration: 3000, easing: Easing.linear, isInteraction: false, useNativeDriver: true }));
        shimmer.start();
        gradient.start();
        return () => { shimmer.stop(); gradient.stop(); };
    }, [isRefreshing, previewMode, refreshShimmer, refreshGradient]);
    const [error, setError] = useState<string | null>(null);
    const [data, setData] = useState<MtdDashboardData | null>(null);
    const [savedResponse, setSavedResponse] = useState<MtdDashboardApiResponse | null>(null);
    const [dataView, setDataView] = useState<MtdView | null>(null);
    const [lastUpdatedAt, setLastUpdatedAt] = useState<string | null>(null);
    const [selectedStartDay, setSelectedStartDay] = useState<number | null>(null);
    const [selectedEndDay, setSelectedEndDay] = useState<number | null>(null);
    const [globalMtdView, setGlobalMtdView] = useState<"global" | "uk" | "us">("global");
    const [activeDashboardTab, setActiveDashboardTab] = useState<"Business Analysis" | "MTD Sales" | "P&L Breakdown" | "Inventory Insights">("Business Analysis");
    const [pendingActionItem, setPendingActionItem] = useState<ActionItemNavigationTarget | null>(null);
    const dashboardScrollRef = useRef<React.ComponentRef<typeof ScrollView> | null>(null);
    const dashboardScrollOffsetRef = useRef(0);
    const previousDashboardScrollOffsetRef = useRef(0);
    const { setVisible: setBottomTabBarVisible } = useBottomTabBarVisibility();
    const handleDashboardScroll = useCallback((event: { nativeEvent: { contentOffset: { y: number } } }) => {
        const currentOffset = event.nativeEvent.contentOffset.y;
        const previousOffset = previousDashboardScrollOffsetRef.current;
        dashboardScrollOffsetRef.current = currentOffset;
        if (currentOffset > previousOffset + 6) setBottomTabBarVisible(false);
        else if (currentOffset < previousOffset - 6) setBottomTabBarVisible(true);
        previousDashboardScrollOffsetRef.current = currentOffset;
    }, [setBottomTabBarVisible]);
    const handleNotificationActionItem = useCallback((target: ActionItemNavigationTarget) => {
        setPendingActionItem(target);
        if (target.assignment) setView(target.assignment.country as MtdView);
        setActiveDashboardTab("Business Analysis");
    }, []);
    useFocusEffect(useCallback(() => {
        if (!notificationTarget) return;
        handleNotificationActionItem(notificationTarget);
        setNotificationTarget(null);
    }, [notificationTarget, handleNotificationActionItem, setNotificationTarget]));
    const handleActionItemHandled = useCallback(() => setPendingActionItem(null), []);
    const activeDashboardTabRef = useRef(activeDashboardTab);
    activeDashboardTabRef.current = activeDashboardTab;
    const dashboardPageTranslateX = useRef(new Animated.Value(0)).current;
    const { width: screenWidth } = useWindowDimensions();
    const dashboardPageWidth = Math.max(0, screenWidth - 32);
    const dashboardSwipeResponder = useMemo(() => PanResponder.create({
        onMoveShouldSetPanResponder: (_event, gesture) =>
            Math.abs(gesture.dx) > 55 && Math.abs(gesture.dx) > Math.abs(gesture.dy) * 1.35,
        onPanResponderMove: (_event, gesture) => {
            dashboardPageTranslateX.setValue(gesture.dx);
        },
        onPanResponderRelease: (_event, gesture) => {
            if (Math.abs(gesture.dx) < 65) {
                Animated.spring(dashboardPageTranslateX, {
                    toValue: 0,
                    useNativeDriver: true,
                    speed: 22,
                    bounciness: 5,
                }).start();
                return;
            }
            const step = gesture.dx < 0 ? 1 : -1;
            const currentIndex = DASHBOARD_PAGES.indexOf(activeDashboardTabRef.current);
            const nextPage = DASHBOARD_PAGES[currentIndex + step];
            if (!nextPage) {
                Animated.spring(dashboardPageTranslateX, {
                    toValue: 0,
                    useNativeDriver: true,
                    speed: 22,
                    bounciness: 5,
                }).start();
                return;
            }
            Animated.timing(dashboardPageTranslateX, {
                toValue: -step * dashboardPageWidth,
                duration: 150,
                useNativeDriver: true,
            }).start(({ finished }) => {
                if (!finished) return;
                setActiveDashboardTab(nextPage);
                dashboardPageTranslateX.setValue(step * dashboardPageWidth);
                requestAnimationFrame(() => {
                    Animated.spring(dashboardPageTranslateX, {
                        toValue: 0,
                        useNativeDriver: true,
                        speed: 20,
                        bounciness: 3,
                    }).start();
                });
            });
        },
        onPanResponderTerminate: () => {
            Animated.spring(dashboardPageTranslateX, {
                toValue: 0,
                useNativeDriver: true,
                speed: 22,
                bounciness: 5,
            }).start();
        },
    }), [dashboardPageTranslateX, dashboardPageWidth]);
    const [pnlComparisonPeriod, setPnlComparisonPeriod] = useState<"mtd" | "last30">("mtd");
    const [salesComparisonPeriod, setSalesComparisonPeriod] = useState<"mtd" | "last30">("mtd");
    const [businessAnalysisPeriod, setBusinessAnalysisPeriod] = useState<"mtd" | "last30">("mtd");
    const previewResponse = useMemo(() => createPreviewDashboardResponse(view), [view]);
    const activeResponse = previewMode ? previewResponse : savedResponse;

    const loadDashboard = useCallback(async (signal?: AbortSignal) => {
        if (!token) {
            setError("Your session has expired. Please sign in again.");
            setLoading(false);
            return;
        }

        setLoading(true);
        setError(null);
        setLastUpdatedAt(null);
        try {
            const availableViews = isMember ? memberDashboardViews(profile) : await fetchAvailableMtdViews(token, signal);
            if (signal?.aborted) return;
            const hasMarketplace = availableViews.some((availableView) => availableView !== "global");
            if (!hasMarketplace && !isMember) {
                setPreviewMode(true);
                setView("global");
                setActiveDashboardTab("MTD Sales");
                setLoading(false);
                return;
            }
            if (!hasMarketplace) {
                setError("No dashboard country has been assigned to this member.");
                return;
            }
            setPreviewMode(false);
            if (!availableViews.includes(view)) {
                setView(availableViews.find((availableView) => availableView !== "global") ?? "global");
                return;
            }
            // Render the last published snapshot immediately. UK/US background
            // refreshes can keep running through lengthy Ads steps after publishing
            // their core snapshot, so waiting for the final status here would leave
            // the metric cards spinning even though usable data is already saved.
            const saved = await fetchSavedMtdDashboard(view, token, signal);
            if (signal?.aborted) return;
            setSavedResponse(saved.response);
            setData(mapMtdDashboard(view, saved.response));
            setDataView(view);
            setLastUpdatedAt(saved.updatedAt);

            // Match the web app's reload behavior: observe an existing run and
            // replace the snapshot when it finishes, without starting a refresh.
            void reconcileMtdDashboardRefresh(view, token, signal, (published) => {
                if (signal?.aborted) return;
                setSavedResponse(published.response);
                setData(mapMtdDashboard(view, published.response));
                setDataView(view);
                setLastUpdatedAt(published.updatedAt);
            }).then((completed) => {
                if (!completed || signal?.aborted) return;
                setSavedResponse(completed.response);
                setData(mapMtdDashboard(view, completed.response));
                setDataView(view);
                setLastUpdatedAt(completed.updatedAt);
            }).catch(() => {
                // Keep the last published snapshot visible if status polling fails.
            });
        } catch (loadError) {
            if (signal?.aborted) return;
            setError(loadError instanceof Error ? loadError.message : "Could not load MTD sales.");
        } finally {
            if (!signal?.aborted) setLoading(false);
        }
    }, [token, view, profile, isMember]);

    useFocusEffect(useCallback(() => {
        const controller = new AbortController();
        void loadDashboard(controller.signal);
        return () => controller.abort();
    }, [loadDashboard]));

    useEffect(() => {
        setRemoteRefreshing(false);
        if (!token) return;
        const controller = new AbortController();
        let active = true;
        let polling = false;
        const pollRefreshState = async () => {
            if (polling || controller.signal.aborted) return;
            polling = true;
            try {
                const remoteActive = await isMtdDashboardRefreshActive(view, token, controller.signal);
                if (active && !controller.signal.aborted) setRemoteRefreshing(remoteActive);
            } catch {
                if (active && !controller.signal.aborted) setRemoteRefreshing(false);
            } finally {
                polling = false;
            }
        };
        void pollRefreshState();
        const timer = setInterval(() => void pollRefreshState(), 3000);
        return () => {
            active = false;
            controller.abort();
            clearInterval(timer);
        };
    }, [token, view]);

    useEffect(() => {
        setGlobalMtdView("global");
        setSelectedStartDay(null);
        setSelectedEndDay(null);
        setPnlComparisonPeriod("mtd");
        setSalesComparisonPeriod("mtd");
        setBusinessAnalysisPeriod("mtd");
    }, [view]);

    useEffect(() => {
        if (view !== "global" || globalMtdView === "global" || !token || !savedResponse) return;
        const country = globalMtdView;
        const hasCurrent = Object.prototype.hasOwnProperty.call(savedResponse.targetSummaries ?? {}, country);
        const hasPrevious = Object.prototype.hasOwnProperty.call(savedResponse.prevTargetSummaries ?? {}, country);
        if (hasCurrent && hasPrevious) return;

        const controller = new AbortController();
        void fetchMtdCountryTargetSummaries(country, token, controller.signal).then(({ current, previous }) => {
            if (controller.signal.aborted) return;
            setSavedResponse((response) => response ? {
                ...response,
                targetSummaries: { ...response.targetSummaries, [country]: current },
                prevTargetSummaries: { ...response.prevTargetSummaries, [country]: previous },
            } : response);
        }).catch(() => {
            // Keep snapshot sales and trend metrics visible if target summary lookup fails.
        });
        return () => controller.abort();
    }, [view, globalMtdView, token, savedResponse]);

    const fallbackMonthLabel = `${new Intl.DateTimeFormat("en-US", { month: "long" }).format(new Date())} '${String(new Date().getFullYear()).slice(-2)}`;
    const sourceDashboardData = data && dataView === view ? data : emptyMtdDashboard(view, fallbackMonthLabel);
    const countrySelectedData = view === "global" && globalMtdView !== "global" && dataView === "global" && savedResponse
        ? mapMtdDashboard(globalMtdView, savedResponse)
        : null;
    const salesLast30Available = Boolean(savedResponse?.last30Bi?.aligned_totals);
    const salesPeriodScope = view === "global" ? globalMtdView : view;
    const salesPeriodData = !previewMode && savedResponse && dataView === view && salesComparisonPeriod === "last30"
        ? mapLast30SalesDashboard(salesPeriodScope, savedResponse, salesPeriodScope)
        : sourceDashboardData;
    const rangeDashboardData = salesComparisonPeriod === "mtd" && view !== "global" && selectedStartDay != null && selectedEndDay != null
        ? mapMtdDashboardRange(sourceDashboardData, selectedStartDay, selectedEndDay)
        : salesPeriodData;
    const dashboardData = salesComparisonPeriod === "mtd" ? countrySelectedData ?? rangeDashboardData : rangeDashboardData;
    const pnlScope = view === "global" ? globalMtdView : view;
    const pnlLast30Available = Boolean(savedResponse?.last30Bi?.aligned_totals);
    const pnlDashboardData = useMemo(
        () => activeResponse && (previewMode || dataView === view)
            ? mapPnlDashboard(activeResponse, view, pnlScope, previewMode ? "mtd" : pnlComparisonPeriod)
            : null,
        [activeResponse, previewMode, dataView, view, pnlScope, pnlComparisonPeriod],
    );
    const displayedCards = dashboardData.cards;
    const cardsCurrency = dashboardData.currency;
    const asOfDay = Number(sourceDashboardData.asOf.slice(8, 10)) || new Date().getDate();
    const maxSelectableDay = Math.max(1, asOfDay - 1);
    const monthTitle = dashboardData.monthLabel.match(/^([A-Za-z]+)/)?.[1]?.slice(0, 3) ?? "MTD";
    const yearTitle = dashboardData.monthLabel.match(/'(\d+)$/)?.[1] ?? "";
    const countryTitle = view === "global" ? "Global" : view.toUpperCase();
    const periodTitle = `${monthTitle}'${yearTitle}`;
    const previousCardsLabel = selectedStartDay != null && selectedEndDay != null
        ? `${dashboardData.previousMonthLabel} ${selectedStartDay}-${selectedEndDay}`
        : dashboardData.previousMonthLabel;
    const userName = profile?.member_name || profile?.name || profile?.email?.split("@")[0] || "there";
    const brandName = profile?.brand_name || profile?.company_name || "Skin Elements";

    const handleRefresh = useCallback(async () => {
        if (previewMode || isMember) return;
        setRefreshing(true);
        setError(null);
        try {
            if (!token) throw new Error("Your session has expired. Please sign in again.");
            const refreshed = await refreshSavedMtdDashboard(view, token, undefined, (published) => {
                setSavedResponse(published.response);
                setData(mapMtdDashboard(view, published.response));
                setDataView(view);
                setLastUpdatedAt(published.updatedAt);
            });
            setSavedResponse(refreshed.response);
            setData(mapMtdDashboard(view, refreshed.response));
            setDataView(view);
            setLastUpdatedAt(refreshed.updatedAt);
        } catch (refreshError) {
            setError(refreshError instanceof Error ? refreshError.message : "Could not refresh MTD sales.");
        } finally {
            setRefreshing(false);
        }
    }, [token, view, previewMode, isMember]);

    return (
        <View style={[styles.container, { paddingTop: insets.top + 2 }]}>
            <ScrollView ref={dashboardScrollRef}
                onScroll={handleDashboardScroll}
                scrollEventThrottle={16}
                showsVerticalScrollIndicator={false}
                contentContainerStyle={{ paddingBottom: 140 }}
            >
                {/* ---------- Header ---------- */}
                <DashboardHeader
                    selectedCountry={view}
                    onCountryChange={previewMode ? () => setView("global") : setView}
                    userName={userName}
                    onAvatarPress={() => router.push("/account-settings" as any)}
                    activeItem={activeDashboardTab === "Business Analysis" ? "Business Scenario" : activeDashboardTab}
                    activeSection="LIVE DASHBOARD"
                    onDashboardTabChange={setActiveDashboardTab}
                    onActionItemOpen={handleNotificationActionItem}
                    previewMode={previewMode}
                />

                {/* ---------- Dashboard title and refresh ---------- */}
                <View style={styles.pageHeading}>
                    <View style={styles.pageHeadingCopy}>
                        <View style={styles.brandGreetingRow}>
                            <Text style={styles.brandGreeting} numberOfLines={1}>Let’s get started,</Text>
                            <TouchableOpacity accessibilityRole="button" accessibilityLabel={`Open Business Overview for ${brandName}`} onPress={() => router.push("/business-overview" as any)}>
                                <Text style={styles.brandName} numberOfLines={1}>{brandName}!</Text>
                            </TouchableOpacity>
                        </View>
                        <Heading variant="dashboard" numberOfLines={2}>
                            Sales Dashboard - Amazon <Text style={styles.dashboardTitleAccent}>{countryTitle}</Text>
                            {" - "}<Text style={styles.dashboardTitleAccent}>{periodTitle}</Text>
                        </Heading>
                    </View>
                    {!previewMode && <View style={styles.pageHeadingActions}>
                        {!isMember ? (
                        <TouchableOpacity
                            accessibilityRole="button"
                            accessibilityLabel={isRefreshing ? "Refreshing dashboard" : "Refresh dashboard"}
                            onPress={() => void handleRefresh()}
                            onLayout={(event) => {
                                const { width, height } = event.nativeEvent.layout;
                                setRefreshButtonSize((size) => size.width === width && size.height === height ? size : { width, height });
                            }}
                            disabled={isRefreshing}
                            style={styles.refreshButton}
                        >
                            <Svg pointerEvents="none" style={styles.refreshButtonBackground} width="100%" height="100%">
                                <Defs>
                                    <LinearGradient id="refreshBase" x1="0%" y1="0%" x2="100%" y2="0%">
                                        <Stop offset="0%" stopColor="#5EA68E" />
                                        <Stop offset="100%" stopColor="#37455F" />
                                    </LinearGradient>
                                </Defs>
                                <Rect width="100%" height="100%" fill="url(#refreshBase)" />
                            </Svg>
                            {!isRefreshing && refreshButtonSize.width > 0 && refreshButtonSize.height > 0 && (
                                <Animated.View pointerEvents="none" style={[styles.refreshButtonAnimatedBackground, {
                                    width: refreshButtonSize.width * 3.2,
                                    height: refreshButtonSize.height * 3.2,
                                    transform: [
                                        { translateX: refreshGradient.interpolate({ inputRange: [0, 1], outputRange: [0, -refreshButtonSize.width * 2.2] }) },
                                        { translateY: refreshGradient.interpolate({ inputRange: [0, 1], outputRange: [-refreshButtonSize.height * 2.2, 0] }) },
                                    ],
                                }]}>
                                    <Svg width="100%" height="100%">
                                        <Defs>
                                            <LinearGradient id="refreshAnimated" x1="0%" y1="100%" x2="100%" y2="0%">
                                                <Stop offset="0%" stopColor="#5EA68E" />
                                                <Stop offset="22%" stopColor="#4F8F7B" />
                                                <Stop offset="55%" stopColor="#37455F" />
                                                <Stop offset="78%" stopColor="#4F8F7B" />
                                                <Stop offset="100%" stopColor="#5EA68E" />
                                            </LinearGradient>
                                        </Defs>
                                        <Rect width="100%" height="100%" fill="url(#refreshAnimated)" />
                                    </Svg>
                                </Animated.View>
                            )}
                            {!isRefreshing && <Animated.View pointerEvents="none" style={[styles.refreshButtonShimmer, { opacity: refreshShimmer.interpolate({ inputRange: [0, 0.5, 1], outputRange: [0.3, 0.55, 0.3] }), transform: [{ translateX: refreshShimmer.interpolate({ inputRange: [0, 1], outputRange: [-48, 110] }) }, { rotate: "12deg" }] }]} />}
                            <Ionicons name="sparkles" size={15} color="#F8EDCE" />
                            <Text style={styles.refreshButtonText}>{isRefreshing ? "Refreshing…" : "Refresh"}</Text>
                            {isRefreshing && <View pointerEvents="none" style={styles.refreshButtonLoadingOverlay} />}
                        </TouchableOpacity>
                        ) : null}
                        <Text style={styles.lastUpdated} numberOfLines={1}>
                            {formatLastUpdated(lastUpdatedAt, view)}
                        </Text>
                    </View>}
                </View>


                {/* <View style={styles.dashboardTabSelector}>
                    <SegmentedToggle
                        value={activeDashboardTab}
                        options={[
                            { value: "Business Analysis", label: "Business" },
                            { value: "MTD Sales", label: "MTD Sales" },
                            { value: "P&L Breakdown", label: "P&L Breakdown" },
                            { value: "Inventory Insights", label: "Inventory" },
                        ]}
                        onChange={setActiveDashboardTab}
                    />
                </View> */}

                <View style={{ width: "100%", overflow: "hidden" }} {...dashboardSwipeResponder.panHandlers}>
                <Animated.View style={{ width: "100%", transform: [{ translateX: dashboardPageTranslateX }] }}>
                <View style={activeDashboardTab !== "Business Analysis" && styles.hiddenDashboardSection}>
                    <BusinessAnalysis
                        token={token}
                        view={view}
                        response={previewMode ? previewResponse : dataView === view ? savedResponse : null}
                        loading={!previewMode && (loading || dataView !== view)}
                        previewMode={previewMode}
                        comparisonPeriod={businessAnalysisPeriod}
                        onComparisonPeriodChange={(period) => {
                            if (period === "mtd" || savedResponse?.last30Bi) setBusinessAnalysisPeriod(period);
                        }}
                        pendingActionItem={pendingActionItem}
                        dashboardScrollRef={dashboardScrollRef}
                        dashboardScrollOffsetRef={dashboardScrollOffsetRef}
                        onActionItemHandled={handleActionItemHandled}
                    />
                </View>
                {activeDashboardTab === "Inventory Insights" ? (
                    <InventoryInsights
                        token={token}
                        view={view}
                        globalCountry={globalMtdView === "us" ? "us" : "uk"}
                        onGlobalCountryChange={(country) => setGlobalMtdView(country)}
                        month={activeResponse?.monthName ?? new Intl.DateTimeFormat("en-US", { month: "long" }).format(new Date())}
                        year={activeResponse?.year ?? new Date().getFullYear()}
                        previewMode={previewMode}
                    />
                ) : activeDashboardTab === "MTD Sales" ? (
                    <>
                <View style={styles.pnlScopeControls}>
                    <View>
                        {view === "global" ? (
                            <SegmentedToggle
                                value={globalMtdView}
                                options={[
                                    { value: "global", label: "Global" },
                                    { value: "uk", label: "UK" },
                                    { value: "us", label: "US" },
                                ]}
                                onChange={setGlobalMtdView}
                            />
                        ) : null}
                    </View>
                    <SegmentedToggle
                        value={salesComparisonPeriod}
                        options={[{ value: "mtd", label: "MTD" }, { value: "last30", label: "Last 30 days" }]}
                        onChange={(period) => { if (previewMode || period === "mtd" || salesLast30Available) setSalesComparisonPeriod(period); }}
                    />
                </View>
                {/* ---------- MTD Sales card group ---------- */}
                <View style={styles.mtdSalesContainer}>
                    <View style={styles.mtdSalesHeader}>
                        <Heading variant="section">{salesComparisonPeriod === "last30" ? "Last 30 Days Sales" : "MTD Sales"}</Heading>
                        {view !== "global" && salesComparisonPeriod === "mtd" ? (
                            <MtdRangePicker
                                asOf={sourceDashboardData.asOf}
                                maxDay={maxSelectableDay}
                                startDay={selectedStartDay}
                                endDay={selectedEndDay}
                                onApply={(start, end) => {
                                    setSelectedStartDay(start);
                                    setSelectedEndDay(end);
                                }}
                                onClear={() => {
                                    setSelectedStartDay(null);
                                    setSelectedEndDay(null);
                                }}
                            />
                        ) : null}
                    </View>
                    <View style={styles.cardsGrid}>
                        {displayedCards.map((card) => (
                            <AmazonStatCard
                                key={card.label}
                                label={card.label}
                                current={card.current}
                                previous={card.previous}
                                loading={loading}
                                formatter={(value) => card.isUnits
                                    ? formatInt(value)
                                    : card.isPercent
                                        ? formatPct(value)
                                        : formatMoney(value, cardsCurrency, card.label === "ASP" ? 2 : 0)}
                                bottomLabel={previousCardsLabel}
                                deltaPct={card.deltaPct ?? null}
                                inverseDelta={card.inverseDelta}
                                currentPerUnit={card.currentPerUnit}
                                previousPerUnit={card.previousPerUnit}
                                perUnitFormatter={(value) => formatMoney(value, cardsCurrency, 0)}
                                borderColor={card.borderColor}
                                currentSecondaryPct={card.secondaryPct}
                                previousSecondaryPct={card.secondaryPrevPct}
                                secondaryIsAbsolute={card.secondaryIsAbsolute}
                            />
                        ))}
                    </View>
                </View>

                {error ? (
                    <View style={styles.errorCard}>
                        <Text style={styles.errorText}>{error}</Text>
                        <TouchableOpacity onPress={() => void (isMember ? loadDashboard() : handleRefresh())}>
                            <Text style={styles.errorAction}>Try again</Text>
                        </TouchableOpacity>
                    </View>
                ) : null}

                {/* ---------- Separate Sales Metrics and Target Achievement sections ---------- */}
                <SalesMetricsCard
                    data={dashboardData.target}
                    currency={dashboardData.currency}
                    previousMonthLabel={dashboardData.previousMonthLabel}
                    showEditIcon={view !== "global" && !isMember}
                    onEdit={() => router.push({ pathname: "/business-overview", params: { tab: "planning_setup", section: "objectives", edit: "1", country: view } } as any)}
                    comparisonPeriod={salesComparisonPeriod}
                />
                <TargetAchievementCard
                    data={dashboardData.target}
                    currency={dashboardData.currency}
                    currentMonthLabel={periodTitle}
                    previousMonthLabel={dashboardData.previousMonthLabel}
                    previousCalendarMonthLabel={sourceDashboardData.previousMonthLabel}
                    asOf={dashboardData.asOf}
                    comparisonPeriod={salesComparisonPeriod}
                />
                {dashboardData.warnings.map((warning) => (
                    <Text key={warning} style={styles.warningText}>{warning}</Text>
                ))}

                {/* ---------- Daily chart ---------- */}
                <DailySalesChart
                    series={dashboardData.series}
                    currency={dashboardData.currency}
                    previousMonthLabel={dashboardData.previousMonthLabel}
                    currentMonthLabel={periodTitle}
                    comparisonPeriod={salesComparisonPeriod}
                />
                    </>
                ) : activeDashboardTab === "P&L Breakdown" ? (
                    <>
                        <View style={styles.pnlScopeControls}>
                            <View style={styles.pnlScopeLeft}>
                                {view === "global" && (
                                    <SegmentedToggle
                                        value={globalMtdView}
                                        options={[
                                            { value: "global", label: "Global" },
                                            { value: "uk", label: "UK" },
                                            { value: "us", label: "US" },
                                        ]}
                                        onChange={setGlobalMtdView}
                                    />
                                )}
                            </View>
                            {pnlLast30Available && (
                                <SegmentedToggle
                                    value={pnlComparisonPeriod}
                                    options={[
                                        { value: "mtd", label: "MTD" },
                                        { value: "last30", label: "Last 30 days" },
                                    ]}
                                    onChange={setPnlComparisonPeriod}
                                />
                            )}
                        </View>
                        {pnlDashboardData ? (
                            <PnlBreakdown
                                data={pnlDashboardData}
                                loading={loading}
                                countryLabel={pnlScope === "global" ? "Global" : pnlScope.toUpperCase()}
                                companyName={profile?.company_name || ""}
                                brandName={profile?.brand_name || profile?.company_name || brandName}
                            />
                        ) : (
                            <View style={styles.pnlLoadingCard}>
                                {loading ? <Loader size={52} label="Loading P&L data…" /> : <Text style={styles.warningText}>P&L data is unavailable in the saved dashboard.</Text>}
                            </View>
                        )}
                    </>
                ) : null}
                </Animated.View>
                </View>
            </ScrollView>

            <PreviewModeOverlay visible={previewMode} allowBackgroundInteraction />

        </View>
    );
}

/* =========================================================
   STYLES (Updated to use COLORS)
   ========================================================= */
const styles = StyleSheet.create({
    container: { flex: 1, backgroundColor: COLORS.bgApp, paddingHorizontal: 16 },
    hiddenDashboardSection: { display: "none" },

    /* header */
    pageHeading: { marginBottom: 16, gap: 8 },
    pageHeadingCopy: { flex: 1, minWidth: 0 },
    brandGreetingRow: { flexDirection: "row", alignItems: "center", gap: 4 },
    brandGreeting: { color: COLORS.charcoal, fontSize: 14 },
    brandName: { color: COLORS.green, fontSize: 14, fontWeight: "700" },
    dashboardTitleAccent: { color: COLORS.green },
    pageHeadingActions: { flexDirection: "row", alignItems: "center", justifyContent: "space-between", gap: 8 },
    refreshButton: {
        position: "relative",
        overflow: "hidden",
        minHeight: 34,
        flexDirection: "row",
        alignItems: "center",
        justifyContent: "center",
        gap: 5,
        paddingHorizontal: 10,
        borderRadius: 9,
        backgroundColor: "#37455F",
    },
    refreshButtonBackground: { position: "absolute", top: 0, right: 0, bottom: 0, left: 0 },
    refreshButtonAnimatedBackground: { position: "absolute", top: 0, left: 0 },
    refreshButtonShimmer: { position: "absolute", top: -10, bottom: -10, left: 0, width: 28, backgroundColor: "rgba(248,237,206,0.22)" },
    refreshButtonText: { color: "#F8EDCE", fontSize: 12, fontWeight: "700", zIndex: 2 },
    refreshButtonLoadingOverlay: { position: "absolute", top: 0, right: 0, bottom: 0, left: 0, zIndex: 3, backgroundColor: "rgba(255,255,255,0.35)" },
    lastUpdated: { flexShrink: 1, textAlign: "right", color: COLORS.mutedText, fontSize: 10 },
    /* view selector */
    dashboardTabSelector: { marginBottom: 12, alignItems: "flex-start" },
    pnlScopeControls: { flexDirection: "row", alignItems: "center", justifyContent: "space-between", gap: 8, marginBottom: 10 },
    pnlScopeLeft: { flex: 1, alignItems: "flex-start" },
    pnlLoadingCard: { minHeight: 190, alignItems: "center", justifyContent: "center", padding: 16, borderRadius: 14, backgroundColor: COLORS.bgCard, borderWidth: 1, borderColor: COLORS.lightGray },
    /* stat cards grid (2 columns) */
    cardsGrid: {
        flexDirection: "row",
        flexWrap: "wrap",
        justifyContent: "space-between",
        gap: 12,
        marginBottom: 0,
    },
    mtdSalesContainer: {
        padding: 12,
        marginBottom: 16,
        backgroundColor: COLORS.bgCard,
        borderRadius: 14,
        borderWidth: 1,
        borderColor: COLORS.lightGray,
        shadowColor: COLORS.black,
        shadowOpacity: 0.08,
        shadowRadius: 3,
        shadowOffset: { width: 0, height: 1 },
        elevation: 2,
    },
    mtdSalesHeader: { flexDirection: "row", alignItems: "center", justifyContent: "space-between", gap: 8, marginBottom: 12 },
    mtdSalesTitle: { color: COLORS.darkText, fontSize: 18, fontWeight: "700" },
    /* Sales Metrics card */
    metricsCard: {
        backgroundColor: COLORS.bgCard,
        borderRadius: 14,
        borderWidth: 1,
        borderColor: COLORS.lightGray,
        padding: 16,
        marginBottom: 12,
        shadowColor: COLORS.black,
        shadowOpacity: 0.08,
        shadowRadius: 3,
        shadowOffset: { width: 0, height: 1 },
        elevation: 2,
    },
    metricsHeader: {
        position: "relative",
        minHeight: 28,
        justifyContent: "center",
        alignItems: "center",
        marginBottom: 6,
    },
    metricsEditButton: { position: "absolute", right: 2, top: -3, width: 34, height: 34, alignItems: "center", justifyContent: "center", borderWidth: 1, borderColor: COLORS.lightGray, borderRadius: 8 },
    metricsTitle: { fontSize: 21, fontWeight: "700", color: COLORS.darkText },
    salesMetricsGrid: {
        flexDirection: "row",
        flexWrap: "wrap",
        marginHorizontal: -4,
    },
    metricTile: { width: "33.333%", paddingHorizontal: 4, paddingVertical: 12, minHeight: 76, alignItems: "center" },
    metricLabel: { color: COLORS.charcoal, fontSize: 10, textAlign: "center" },
    metricValue: { color: COLORS.black, fontSize: 16, fontWeight: "700", textAlign: "center", marginTop: 7 },
    metricHelper: { color: COLORS.charcoal, fontSize: 9, textAlign: "center", marginTop: 3 },
    metricHelperBlank: { color: "transparent" },

    /* Target achievement card */
    targetAchievementCard: {
        backgroundColor: COLORS.bgCard,
        borderRadius: 14,
        borderWidth: 1,
        borderColor: COLORS.lightGray,
        padding: 14,
        marginBottom: 16,
        minHeight: 390,
        shadowColor: COLORS.black,
        shadowOpacity: 0.08,
        shadowRadius: 3,
        shadowOffset: { width: 0, height: 1 },
        elevation: 2,
    },
    targetLegendGrid: { width: "100%", gap: 8, alignItems: "center" },
    targetLegendRow: { width: "100%", flexDirection: "row", alignItems: "flex-start", justifyContent: "center", gap: 8 },
    targetLegendMtd: { flexDirection: "row", justifyContent: "space-between", alignItems: "flex-start", gap: 4 },
    legendItem: { flex: 1, minWidth: 0, flexDirection: "row", alignItems: "center", gap: 5 },
    legendItemLast30: { flex: 1, width: "50%", justifyContent: "center" },
    legendDot: { width: 8, height: 8, borderRadius: 4, flexShrink: 0 },
    legendLabel: { flex: 1, color: COLORS.charcoal, fontSize: 9 },
    legendLabelLast30: { flex: 0, flexShrink: 1, textAlign: "center" },
    targetGauge: { alignItems: "center", marginTop: 14 },
    gaugeGraphicWrap: { position: "relative", width: 220, height: 120, alignItems: "center" },
    gaugeTouchTarget: { width: 220, height: 120, alignItems: "center" },
    salesSnapshotTooltip: {
        position: "absolute",
        zIndex: 6,
        top: 28,
        left: 25,
        width: 174,
        paddingHorizontal: 10,
        paddingVertical: 7,
        borderWidth: 1,
        borderColor: "#D9D9D9",
        borderRadius: 8,
        backgroundColor: COLORS.white,
        shadowColor: COLORS.black,
        shadowOpacity: 0.16,
        shadowRadius: 5,
        shadowOffset: { width: 0, height: 2 },
        elevation: 6,
    },
    salesSnapshotTitle: { color: COLORS.darkText, fontSize: 10, fontWeight: "700", marginBottom: 3 },
    salesSnapshotText: { color: COLORS.mutedText, fontSize: 9, lineHeight: 14 },
    salesSnapshotValue: { color: COLORS.darkText, fontWeight: "700" },
    gaugeValue: { color: COLORS.black, fontSize: 28, fontWeight: "700", marginTop: -2 },
    gaugeLabel: { color: COLORS.charcoal, fontSize: 10 },
    gaugeComparison: { color: COLORS.charcoal, fontSize: 10, textAlign: "center", marginTop: 12 },
    gaugeComparisonAccent: { color: COLORS.green, fontWeight: "700" },
    reimbursementSection: { marginTop: 28, gap: 9 },
    reimbursementHeading: { color: COLORS.charcoal, fontSize: 10, textAlign: "center", marginBottom: 2 },
    reimbursementRow: { gap: 5 },
    reimbursementValues: { flexDirection: "row", justifyContent: "space-between", alignItems: "center" },
    reimbursementMonth: { color: COLORS.charcoal, fontSize: 10 },
    reimbursementValue: { color: COLORS.black, fontSize: 10, fontWeight: "700" },
    reimbursementPercent: { color: COLORS.charcoal, fontWeight: "400" },
    reimbursementTrack: { position: "relative", height: 8, overflow: "hidden", borderRadius: 5, backgroundColor: "#F1F3F5" },
    reimbursementCenterLine: { position: "absolute", zIndex: 1, left: "50%", top: 0, bottom: 0, width: 1, backgroundColor: "#D1D5DB" },
    reimbursementFill: { position: "absolute", top: 0, bottom: 0 },
    reimbursementMarker: { position: "absolute", zIndex: 2, left: "50%", top: 0, width: 2, height: 8, marginLeft: -1 },
    errorCard: { backgroundColor: "#FFF1F0", borderRadius: 10, padding: 12, marginBottom: 12 },
    errorText: { color: COLORS.red, fontSize: 13 },
    errorAction: { color: COLORS.darkText, fontSize: 13, fontWeight: "700", marginTop: 8 },
    warningText: { color: COLORS.mutedText, fontSize: 12, marginBottom: 8 },

    /* chart */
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
    chartLegend: { flexDirection: "row", justifyContent: "center", alignItems: "center", gap: 12, marginBottom: 4 },
    chartLegendOption: { flexDirection: "row", alignItems: "center", gap: 4, maxWidth: "50%" },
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
    chartTooltipTitle: { color: COLORS.mutedText, fontSize: 10, marginBottom: 3 },
    chartTooltipRow: { flexDirection: "row", alignItems: "center", gap: 5 },
    chartTooltipDot: { width: 7, height: 7, borderRadius: 4 },
    chartTooltipText: { flex: 1, color: COLORS.mutedText, fontSize: 10 },
    chartTooltipValue: { color: COLORS.darkText, fontWeight: "700" },
});
