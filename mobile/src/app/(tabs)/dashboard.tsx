// src/app/(tabs)/dashboard.tsx
import React, { useCallback, useEffect, useState } from "react";
import {
    View,
    StyleSheet,
    TouchableOpacity,
    ScrollView,
    RefreshControl,
    ActivityIndicator,
    Dimensions,
} from "react-native";
import { Text } from "../../components/typography";
import { Ionicons } from "@expo/vector-icons";
import DashboardHeader from "../../components/navigation/DashboardHeader";
import Svg, {
    Path,
    Line,
    Circle,
    Text as SvgText,
    G,
} from "react-native-svg";
import { useAuth } from "../../services/auth/AuthContext";
import { useUserProfile } from "../../services/auth/useUserProfile";
import { COLORS } from "../../constants/colors";
import {
    fetchSavedMtdDashboard,
    refreshSavedMtdDashboard,
    type MtdView,
} from "../../services/dashboard/dashboardApi";
import {
    emptyMtdDashboard,
    mapMtdDashboard,
    type BiSeries,
    type CurrencyCode,
    type DailyPoint,
    type MtdDashboardData,
    type StatCardData,
    type TargetData,
} from "../../services/dashboard/dashboardMapping";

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

const formatMoneyShort = (value: number, currency: CurrencyCode = "GBP") => {
    const symbol = CURRENCY_SYMBOL[currency];
    if (Math.abs(value) >= 1000) return `${symbol}${(value / 1000).toFixed(1)}k`;
    return `${symbol}${Math.round(value)}`;
};

const formatInt = (v: number | null | undefined) =>
    Math.round(Number(v ?? 0)).toLocaleString("en-GB");

const formatPct = (v: number | null | undefined, decimals = 2) =>
    `${Number(v ?? 0).toFixed(decimals)}%`;

const COUNTRY_TIME_ZONES: Record<MtdView, string> = {
    uk: "Europe/London",
    us: "America/Los_Angeles",
    ca: "America/Toronto",
    global: "Asia/Kolkata",
};

function formatLastUpdated(value: string | null, view: MtdView) {
    if (!value) return "Last Updated at —";
    const date = new Date(value);
    if (Number.isNaN(date.getTime())) return "Last Updated at —";
    const timeZone = COUNTRY_TIME_ZONES[view];
    const dateLabel = new Intl.DateTimeFormat("en-GB", {
        day: "numeric",
        month: "short",
        year: "numeric",
        timeZone,
    }).format(date);
    const timeLabel = new Intl.DateTimeFormat("en-US", {
        hour: "numeric",
        minute: "2-digit",
        timeZoneName: "short",
        timeZone,
    }).format(date);
    return `Last Updated at ${dateLabel}, ${timeLabel}`;
}

/* =========================================================
   STAT CARD
   ========================================================= */
function MobileStatCard({
    card,
    currency,
    previousMonthLabel,
    loading,
}: {
    card: StatCardData;
    currency: CurrencyCode;
    previousMonthLabel: string;
    loading?: boolean;
}) {
    const delta = card.deltaPct;
    const isPositive = delta != null ? Number(delta) >= 0 : null;
    const isGood = isPositive == null
        ? null
        : card.inverseDelta
            ? !isPositive
            : isPositive;
            
    // Use COLORS for delta
    const deltaColor = isGood == null ? COLORS.mutedText : isGood ? COLORS.green : COLORS.red;
    const arrow = isPositive == null ? "" : isPositive ? "▲" : "▼";

    const formatMain = (v: number) => card.isUnits
        ? formatInt(v)
        : card.isPercent
            ? formatPct(v)
            : formatMoney(v, currency);

    const formatPerUnit = (v: number) =>
        formatMoney(v, currency, 0);

    return (
        <View style={[styles.statCard, { borderTopColor: card.borderColor }]}>
            <Text style={styles.statLabel}>{card.label}</Text>

            {loading ? (
                <ActivityIndicator size="small" color={COLORS.green} style={{ marginTop: 12 }} />
            ) : (
                <>
                    <View style={styles.statCurrentRow}>
                        <Text style={styles.statCurrent} numberOfLines={1}>
                            {formatMain(card.current)}
                        </Text>
                        {card.secondaryPct != null && (
                            <Text style={styles.statSecondary}>
                                ({formatPct(card.secondaryIsAbsolute ? Math.abs(card.secondaryPct) : card.secondaryPct)})
                            </Text>
                        )}
                    </View>

                    {card.currentPerUnit != null && (
                        <Text style={styles.statPerUnit}>
                            /unit {formatPerUnit(card.currentPerUnit)}
                        </Text>
                    )}

                    <View style={styles.statFooter}>
                        <Text style={styles.statPrev} numberOfLines={1}>
                            {previousMonthLabel}: {formatMain(card.previous)}
                            {card.secondaryPrevPct != null ? ` (${formatPct(card.secondaryIsAbsolute ? Math.abs(card.secondaryPrevPct) : card.secondaryPrevPct)})` : ""}
                        </Text>
                        {delta != null && (
                            <Text style={[styles.statDelta, { color: deltaColor }]}>
                                {arrow} {Math.abs(Number(delta)).toFixed(2)}%
                            </Text>
                        )}
                    </View>
                </>
            )}
        </View>
    );
}

/* =========================================================
   SALES TARGET CARD
   ========================================================= */
function TargetCard({
    data,
    currency,
}: {
    data: TargetData;
    currency: CurrencyCode;
}) {
    const pct = data.target > 0 ? (data.mtd / data.target) * 100 : 0;
    const salesTrend = data.salesTrendPct ?? 0;
    const targetTrend = data.targetTrendPct ?? 0;
    const circumference = 238.76;
    const progressLength = (Math.min(Math.max(pct, 0), 100) / 100) * circumference;

    return (
        <View style={styles.targetCard}>
            <View style={styles.targetHeader}>
                <Text style={styles.targetTitle}>Sales Metrics</Text>
            </View>

            <View style={styles.salesMetricsGrid}>
                <MetricTile label="Today" value={formatMoney(data.today, currency, 0)} />
                <MetricTile label="MTD Sales" value={formatMoneyShort(data.mtd, currency)} />
                <MetricTile label="Target" value={formatMoneyShort(data.target, currency)} />
                <MetricTile label="Previous MTD" value={formatMoneyShort(data.lastMonthToDate, currency)} />
                <MetricTile label="Sales Trend" value={`${salesTrend >= 0 ? "+" : ""}${salesTrend.toFixed(2)}%`} good={salesTrend >= 0} />
                <MetricTile label="Target Trend" value={`${targetTrend >= 0 ? "+" : ""}${targetTrend.toFixed(2)}%`} good={targetTrend >= 0} />
            </View>

            <View style={styles.gaugeWrap}>
                <Svg width={210} height={120} viewBox="0 0 200 112">
                    <Path
                        d="M 24 100 A 76 76 0 0 1 176 100"
                        fill="none"
                        stroke={COLORS.lightGray}
                        strokeWidth={12}
                        strokeLinecap="round"
                    />
                    <Path
                        d="M 24 100 A 76 76 0 0 1 176 100"
                        fill="none"
                        stroke={COLORS.green}
                        strokeWidth={12}
                        strokeLinecap="round"
                        strokeDasharray={`${progressLength} ${circumference}`}
                    />
                </Svg>
                <Text style={styles.gaugeValue}>{pct.toFixed(2)}%</Text>
                <Text style={styles.gaugeLabel}>Target Achieved</Text>
            </View>

            <View style={styles.targetRows}>
                <Text style={styles.reimbursementHeading}>Monthly Reimbursement</Text>
                <TargetRow
                    label="Current"
                    value={formatMoney(data.reimbursementCurrent, currency, 0)}
                    right={<Text style={styles.targetMuted}>Previous {formatMoney(data.reimbursementPrevious, currency, 0)}</Text>}
                />
            </View>
        </View>
    );
}

function MetricTile({ label, value, good }: { label: string; value: string; good?: boolean }) {
    return (
        <View style={styles.metricTile}>
            <Text style={styles.metricLabel}>{label}</Text>
            <Text style={[styles.metricValue, good != null && { color: good ? COLORS.green : COLORS.red }]} numberOfLines={1}>
                {value}
            </Text>
        </View>
    );
}

function TargetRow({
    label,
    value,
    right,
}: {
    label: string;
    value: string;
    right?: React.ReactNode;
}) {
    return (
        <View style={styles.targetRow}>
            <Text style={styles.targetRowLabel}>{label}</Text>
            <View style={{ flexDirection: "row", alignItems: "center", gap: 8 }}>
                <Text style={styles.targetRowValue}>{value}</Text>
                {right}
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
}: {
    series: BiSeries;
    currency: CurrencyCode;
    previousMonthLabel: string;
}) {
    const width = Dimensions.get("window").width - 48;
    const height = 200;
    const padding = { top: 20, right: 12, bottom: 28, left: 48 };
    const innerW = width - padding.left - padding.right;
    const innerH = height - padding.top - padding.bottom;

    const all = [...series.current_mtd, ...series.previous];
    const maxVal = Math.max(...all.map((p) => Number(p.net_sales || 0)), 1);

    const xFor = (i: number, total: number) =>
        padding.left + (total <= 1 ? innerW / 2 : (i / (total - 1)) * innerW);
    const yFor = (v: number) =>
        padding.top + innerH - (Math.max(v, 0) / maxVal) * innerH;

    const toPath = (pts: DailyPoint[]) =>
        pts
            .map((p, i) => {
                const x = xFor(i, pts.length);
                const y = yFor(Number(p.net_sales || 0));
                return `${i === 0 ? "M" : "L"} ${x} ${y}`;
            })
            .join(" ");

    const currentPath = toPath(series.current_mtd);
    const prevPath = toPath(series.previous);

    const yTicks = [0, maxVal * 0.5, maxVal];

    return (
        <View style={styles.chartCard}>
            <View style={styles.chartHeader}>
                <Text style={styles.chartTitle}>Performance Trend</Text>
                <View style={{ flexDirection: "row", gap: 12 }}>
                    <LegendDot color={COLORS.orange} label="MTD Sale" />
                    <LegendDot color={COLORS.chartPrevLine} label={`${previousMonthLabel} Sale`} dashed />
                </View>
            </View>

            <Svg width={width} height={height}>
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
                            {formatMoneyShort(v, currency)}
                        </SvgText>
                    </G>
                ))}

                {prevPath ? (
                    <Path
                        d={prevPath}
                        stroke={COLORS.chartPrevLine}
                        strokeWidth={2}
                        strokeDasharray="6 4"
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

                {series.current_mtd.map((p, i) => (
                    <Circle
                        key={`dot-${i}`}
                        cx={xFor(i, series.current_mtd.length)}
                        cy={yFor(Number(p.net_sales || 0))}
                        r={3}
                        fill={COLORS.white}
                        stroke={COLORS.orange}
                        strokeWidth={2}
                    />
                ))}

                {[0, Math.floor((series.current_mtd.length - 1) / 2), series.current_mtd.length - 1]
                    .filter((i, idx, arr) => i >= 0 && arr.indexOf(i) === idx)
                    .map((i) => {
                        const p = series.current_mtd[i];
                        const day = p?.date ? p.date.slice(8, 10) : "";
                        return (
                            <SvgText
                                key={`xl-${i}`}
                                x={xFor(i, series.current_mtd.length)}
                                y={height - 8}
                                fontSize={10}
                                fontFamily="Lato"
                                fill={COLORS.mutedText}
                                textAnchor="middle"
                            >
                                {day}
                            </SvgText>
                        );
                    })}
            </Svg>
        </View>
    );
}

function LegendDot({
    color,
    label,
    dashed,
}: {
    color: string;
    label: string;
    dashed?: boolean;
}) {
    return (
        <View style={{ flexDirection: "row", alignItems: "center", gap: 4 }}>
            <View
                style={{
                    width: 10,
                    height: dashed ? 2 : 8,
                    backgroundColor: color,
                    borderRadius: 4,
                }}
            />
            <Text style={{ fontSize: 11, color: COLORS.mutedText }}>{label}</Text>
        </View>
    );
}

/* =========================================================
   MAIN SCREEN
   ========================================================= */
export default function DashboardScreen() {
    const { token } = useAuth();
    const profile = useUserProfile();
    const [view, setView] = useState<MtdView>("uk");
    const [refreshing, setRefreshing] = useState(false);
    const [loading, setLoading] = useState(true);
    const [error, setError] = useState<string | null>(null);
    const [data, setData] = useState<MtdDashboardData | null>(null);
    const [dataView, setDataView] = useState<MtdView | null>(null);
    const [lastUpdatedAt, setLastUpdatedAt] = useState<string | null>(null);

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
            const saved = await fetchSavedMtdDashboard(view, token, signal);
            if (signal?.aborted) return;
            setData(mapMtdDashboard(view, saved.response));
            setDataView(view);
            setLastUpdatedAt(saved.updatedAt);
        } catch (loadError) {
            if (signal?.aborted) return;
            setError(loadError instanceof Error ? loadError.message : "Could not load MTD sales.");
        } finally {
            if (!signal?.aborted) setLoading(false);
        }
    }, [token, view]);

    useEffect(() => {
        const controller = new AbortController();
        void loadDashboard(controller.signal);
        return () => controller.abort();
    }, [loadDashboard]);

    const fallbackMonthLabel = `${new Intl.DateTimeFormat("en-US", { month: "long" }).format(new Date())} '${String(new Date().getFullYear()).slice(-2)}`;
    const dashboardData = data && dataView === view ? data : emptyMtdDashboard(view, fallbackMonthLabel);
    const monthTitle = dashboardData.monthLabel.match(/^([A-Za-z]+)/)?.[1]?.slice(0, 3) ?? "MTD";
    const yearTitle = dashboardData.monthLabel.match(/'(\d+)$/)?.[1] ?? "";
    const countryTitle = view === "global" ? "Global" : view.toUpperCase();
    const periodTitle = `${monthTitle}'${yearTitle}`;
    const userName = profile?.member_name || profile?.name || profile?.email?.split("@")[0] || "there";
    const brandName = profile?.brand_name || profile?.company_name || "Skin Elements";

    const handleRefresh = useCallback(async () => {
        setRefreshing(true);
        setError(null);
        try {
            if (!token) throw new Error("Your session has expired. Please sign in again.");
            const refreshed = await refreshSavedMtdDashboard(view, token);
            setData(mapMtdDashboard(view, refreshed.response));
            setDataView(view);
            setLastUpdatedAt(refreshed.updatedAt);
        } catch (refreshError) {
            setError(refreshError instanceof Error ? refreshError.message : "Could not refresh MTD sales.");
        } finally {
            setRefreshing(false);
        }
    }, [token, view]);

    return (
        <View style={styles.container}>
            <ScrollView 
                showsVerticalScrollIndicator={false}
                contentContainerStyle={{ paddingBottom: 140 }}
                refreshControl={
                    <RefreshControl
                        refreshing={refreshing}
                        onRefresh={handleRefresh}
                        tintColor={COLORS.green}
                    />
                }
            >
                {/* ---------- Header ---------- */}
                <DashboardHeader
                    selectedCountry={view}
                    onCountryChange={setView}
                    userName={userName}
                    activeItem="MTD Sales"
                    activeSection="LIVE DASHBOARD"
                />

                {/* ---------- Dashboard title and refresh ---------- */}
                <View style={styles.pageHeading}>
                    <View style={styles.pageHeadingCopy}>
                        <Text style={styles.brandGreeting} numberOfLines={1}>
                            Let’s get started, <Text style={styles.brandName}>{brandName}!</Text>
                        </Text>
                        <Text style={styles.dashboardTitle} numberOfLines={2}>
                            Sales Dashboard - Amazon <Text style={styles.dashboardTitleAccent}>{countryTitle}</Text>
                            {" - "}<Text style={styles.dashboardTitleAccent}>{periodTitle}</Text>
                        </Text>
                    </View>
                    <View style={styles.pageHeadingActions}>
                        <TouchableOpacity
                            accessibilityRole="button"
                            accessibilityLabel="Refresh dashboard"
                            onPress={() => void handleRefresh()}
                            disabled={refreshing}
                            style={[styles.refreshButton, refreshing && styles.refreshButtonDisabled]}
                        >
                            {refreshing ? (
                                <ActivityIndicator size="small" color={COLORS.white} />
                            ) : (
                                <Ionicons name="sparkles" size={15} color={COLORS.white} />
                            )}
                            <Text style={styles.refreshButtonText}>{refreshing ? "Refreshing…" : "Refresh"}</Text>
                        </TouchableOpacity>
                        <Text style={styles.lastUpdated} numberOfLines={1}>
                            {formatLastUpdated(lastUpdatedAt, view)}
                        </Text>
                    </View>
                </View>

                {/* ---------- Stat cards ---------- */}
                <View style={styles.cardsGrid}>
                    {dashboardData.cards.map((card) => (
                        <MobileStatCard
                            key={card.label}
                            card={card}
                            currency={dashboardData.currency}
                            previousMonthLabel={dashboardData.previousMonthLabel}
                            loading={loading}
                        />
                    ))}
                </View>

                {error ? (
                    <View style={styles.errorCard}>
                        <Text style={styles.errorText}>{error}</Text>
                        <TouchableOpacity onPress={() => void handleRefresh()}>
                            <Text style={styles.errorAction}>Try again</Text>
                        </TouchableOpacity>
                    </View>
                ) : null}

                {/* ---------- Target card ---------- */}
                <TargetCard data={dashboardData.target} currency={dashboardData.currency} />
                {dashboardData.warnings.map((warning) => (
                    <Text key={warning} style={styles.warningText}>{warning}</Text>
                ))}

                {/* ---------- Daily chart ---------- */}
                <DailySalesChart
                    series={dashboardData.series}
                    currency={dashboardData.currency}
                    previousMonthLabel={dashboardData.previousMonthLabel}
                />
            </ScrollView>

        </View>
    );
}

/* =========================================================
   STYLES (Updated to use COLORS)
   ========================================================= */
const styles = StyleSheet.create({
    container: { flex: 1, backgroundColor: COLORS.bgApp, paddingHorizontal: 16, paddingTop: 52 },

    /* header */
    pageHeading: { marginBottom: 16, gap: 8 },
    pageHeadingCopy: { flex: 1, minWidth: 0 },
    brandGreeting: { color: COLORS.charcoal, fontSize: 14 },
    brandName: { color: COLORS.green, fontSize: 14, fontWeight: "700" },
    dashboardTitle: { color: COLORS.darkText, fontSize: 19, fontWeight: "700", marginTop: 3 },
    dashboardTitleAccent: { color: COLORS.green },
    pageHeadingActions: { flexDirection: "row", alignItems: "center", justifyContent: "space-between", gap: 8 },
    refreshButton: {
        minHeight: 34,
        flexDirection: "row",
        alignItems: "center",
        justifyContent: "center",
        gap: 5,
        paddingHorizontal: 10,
        borderRadius: 9,
        backgroundColor: COLORS.green,
    },
    refreshButtonDisabled: { opacity: 0.65 },
    refreshButtonText: { color: COLORS.white, fontSize: 12, fontWeight: "700" },
    lastUpdated: { flexShrink: 1, textAlign: "right", color: COLORS.mutedText, fontSize: 10 },
    /* view selector */
    /* stat cards grid (2 columns) */
    cardsGrid: {
        flexDirection: "row",
        flexWrap: "wrap",
        justifyContent: "space-between",
        gap: 12,
        marginBottom: 16,
    },
    statCard: {
        width: "48%",
        backgroundColor: COLORS.bgCard,
        borderRadius: 12,
        borderTopWidth: 4,
        paddingVertical: 12,
        paddingHorizontal: 12,
        borderWidth: 1,
        borderColor: COLORS.lightGray,
        minHeight: 108,
        justifyContent: "space-between",
    },
    statLabel: { fontSize: 11, fontWeight: "700", color: COLORS.mutedText, letterSpacing: 0.4 },
    statCurrentRow: { flexDirection: "row", alignItems: "baseline", gap: 4, marginTop: 6 },
    statCurrent: { fontSize: 18, fontWeight: "800", color: COLORS.darkText, flexShrink: 1 },
    statSecondary: { fontSize: 10, color: COLORS.mutedText, fontWeight: "600" },
    statPerUnit: { fontSize: 10, color: COLORS.mutedText, marginTop: 2 },
    statFooter: {
        flexDirection: "row",
        justifyContent: "space-between",
        alignItems: "center",
        marginTop: 8,
    },
    statPrev: { fontSize: 11, color: COLORS.textLight, flexShrink: 1 },
    statDelta: { fontSize: 11, fontWeight: "700" },

    /* target card */
    targetCard: {
        backgroundColor: COLORS.bgCard,
        borderRadius: 14,
        borderWidth: 1,
        borderColor: COLORS.lightGray,
        padding: 16,
        marginBottom: 16,
    },
    targetHeader: {
        flexDirection: "row",
        justifyContent: "space-between",
        alignItems: "center",
        marginBottom: 4,
    },
    targetTitle: { fontSize: 14, fontWeight: "700", color: COLORS.darkText },
    salesMetricsGrid: {
        flexDirection: "row",
        flexWrap: "wrap",
        marginTop: 6,
        marginHorizontal: -6,
    },
    metricTile: { width: "33.333%", paddingHorizontal: 6, paddingVertical: 10, minHeight: 58 },
    metricLabel: { color: COLORS.mutedText, fontSize: 10, textAlign: "center" },
    metricValue: { color: COLORS.darkText, fontSize: 15, fontWeight: "700", textAlign: "center", marginTop: 5 },
    gaugeWrap: { alignItems: "center", marginTop: 4, marginBottom: 12 },
    gaugeValue: { color: COLORS.darkText, fontSize: 22, fontWeight: "800", marginTop: -38 },
    gaugeLabel: { color: COLORS.mutedText, fontSize: 11, marginTop: 2 },
    reimbursementHeading: { color: COLORS.textMid, fontSize: 12, textAlign: "center", marginBottom: 2 },
    targetRows: { gap: 8, borderTopWidth: 1, borderTopColor: COLORS.lightGray, paddingTop: 12 },
    targetRow: {
        flexDirection: "row",
        justifyContent: "space-between",
        alignItems: "center",
    },
    targetRowLabel: { fontSize: 12, color: COLORS.textMid },
    targetRowValue: { fontSize: 13, fontWeight: "700", color: COLORS.darkText },
    targetMuted: { fontSize: 11, color: COLORS.mutedText },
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
        marginBottom: 4,
    },
    chartTitle: { fontSize: 14, fontWeight: "700", color: COLORS.darkText },
});
