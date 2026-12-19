import React, { useEffect, useMemo, useState } from "react";
import {
    ActivityIndicator,
    StyleSheet,
    View,
} from "react-native";

import { Text } from "../typography";
import PieChart, { type PieChartData } from "../ui/PieChart";
import SegmentedToggle from "../ui/SegmentedToggle";
import { COLORS } from "../../constants/colors";
import { API_BASE_URL } from "../../constants/config";
import type { FinancePeriod } from "./PeriodSelector";

type CmMetric = "net_sales" | "cm1" | "cm2";
type Row = Record<string, any>;

type Slice = {
    name: string;
    value: number;
    prevValue: number;
    pct: number;
    deltaPct: number | null;
};

type Props = {
    period: FinancePeriod;
    country: string;
    token: string | null;
    homeCurrency?: string;
    showCm2Toggle?: boolean;
};

const SLICE_COLORS = [
    "#FDD36F",
    "#B75A5A",
    "#ED9F50",
    "#C49466",
    "#3A8EA4",
    "#B8C78C",
];

const MONTHS = [
    "January", "February", "March", "April",
    "May", "June", "July", "August",
    "September", "October", "November", "December",
];

const toNumber = (value: unknown) => {
    const n = Number(value);
    return Number.isFinite(n) ? n : 0;
};

const normalize = (value: unknown) =>
    String(value ?? "").trim().toLowerCase();

function buildCurrentPreviousSlices(
    currentRows: Row[],
    previousRows: Row[],
    metric: CmMetric
): Slice[] {
    const getValue = (row: Row) => {
        if (metric === "net_sales") return toNumber(row.net_sales);
        if (metric === "cm2") return toNumber(row.cm2_profit);
        return toNumber(row.profit);
    };

    const previousMap = new Map<string, Row>();

    previousRows.forEach((row) => {
        const key = normalize(row.sku || row.product_name);
        if (key) previousMap.set(key, row);
    });

    const rows = currentRows
        .filter((row) => {
            const name = normalize(row.product_name);
            const sku = normalize(row.sku);

            return (
                name &&
                name !== "total" &&
                sku !== "total"
            );
        })
        .map((row) => {
            const key = normalize(row.sku || row.product_name);
            const previous = previousMap.get(key);

            return {
                name: String(row.product_name || row.sku || "-"),
                value: getValue(row),
                prevValue: previous ? getValue(previous) : 0,
            };
        })
        .filter((row) => row.value !== 0)
        .sort((a, b) => Math.abs(b.value) - Math.abs(a.value));

    return buildTopFiveAndOthers(rows);
}

function buildTopFiveAndOthers(
    rows: Array<{
        name: string;
        value: number;
        prevValue: number;
    }>
): Slice[] {
    // Keep existing Others rows separate from individual products.
    const existingOthers = rows.filter(
        (row) => normalize(row.name) === "others"
    );

    // Sort only actual products by current value.
    const products = rows
        .filter((row) => normalize(row.name) !== "others")
        .sort((a, b) => Math.abs(b.value) - Math.abs(a.value));

    const topFive = products.slice(0, 5);
    const remainingProducts = products.slice(5);

    // Combine API-provided Others with products outside the top five.
    const othersRows = [...existingOthers, ...remainingProducts];

    const finalRows = [
        ...topFive,
        ...(othersRows.length > 0
            ? [
                {
                    name: "Others",
                    value: othersRows.reduce(
                        (sum, row) => sum + row.value,
                        0
                    ),
                    prevValue: othersRows.reduce(
                        (sum, row) => sum + row.prevValue,
                        0
                    ),
                },
            ]
            : []),
    ];

    const total = finalRows.reduce(
        (sum, row) => sum + Math.abs(row.value),
        0
    );

    return finalRows.map((row) => {
        const current = Math.abs(row.value);
        const previous = Math.abs(row.prevValue);

        return {
            name: row.name,
            value: current,
            prevValue: previous,
            pct: total ? (current / total) * 100 : 0,
            deltaPct:
                previous === 0
                    ? null
                    : ((current - previous) / previous) * 100,
        };
    });
}

function buildNetSalesSlices(rows: Row[]): Slice[] {
    const normalizedRows = rows
        .map((row) => ({
            name: String(row.product || "").trim(),
            value: Math.abs(toNumber(row.current_net_sales)),
            prevValue: Math.abs(toNumber(row.previous_net_sales)),
        }))
        .filter((row) => row.name && row.value > 0)
        .sort((a, b) => b.value - a.value);

    return buildTopFiveAndOthers(normalizedRows);
}

function buildCm2Slices(
    currentRows: Row[],
    previousRows: Row[]
): Slice[] {
    const previousMap = new Map<string, number>();

    previousRows.forEach((row) => {
        const key = normalize(row.product_name);
        if (key) previousMap.set(key, toNumber(row.cm2_profit));
    });

    const rows = currentRows
        .map((row) => {
            const name = String(row.product_name || "").trim();

            return {
                name,
                value: toNumber(row.cm2_profit),
                prevValue: previousMap.get(normalize(name)) ?? 0,
            };
        })
        .filter((row) => row.name && row.value !== 0)
        .sort((a, b) => Math.abs(b.value) - Math.abs(a.value));

    return buildTopFiveAndOthers(rows);
}

export default function CMChartOfSku({
    period,
    country,
    token,
    homeCurrency,
    showCm2Toggle = false,
}: Props) {
    const [activeMetric, setActiveMetric] =
        useState<CmMetric>("net_sales");

    const [slices, setSlices] = useState<Slice[]>([]);
    const [loading, setLoading] = useState(false);
    const [noData, setNoData] = useState(false);

    const currency = homeCurrency || (
        country.toLowerCase() === "us"
            ? "USD"
            : country.toLowerCase() === "ca"
                ? "CAD"
                : "GBP"
    );

    useEffect(() => {
        if (activeMetric === "cm2" && !showCm2Toggle) {
            setActiveMetric("net_sales");
        }
    }, [activeMetric, showCm2Toggle]);

    useEffect(() => {
        if (!token) {
            setSlices([]);
            setNoData(true);
            return;
        }

        if (activeMetric === "cm2" && !showCm2Toggle) {
            setSlices([]);
            setNoData(true);
            return;
        }

        const controller = new AbortController();

        async function fetchChartData() {
            setLoading(true);
            setNoData(false);
            setSlices([]);

            try {
                const params = new URLSearchParams({
                    country,
                    year: String(period.year),
                    range:
                        period.range === "last12months"
                            ? "yearly"
                            : period.range,
                    homeCurrency: currency.toLowerCase(),
                });

                if (period.range === "monthly") {
                    params.set("month", MONTHS[period.month - 1]);
                }

                if (period.range === "quarterly") {
                    params.set("quarter", `Q${period.quarter}`);
                }

                const response = await fetch(
                    `${API_BASE_URL}/pie-chart?${params.toString()}`,
                    {
                        method: "GET",
                        headers: {
                            Accept: "application/json",
                            Authorization: `Bearer ${token}`,
                        },
                        signal: controller.signal,
                    }
                );

                const raw = await response.json();

                if (!response.ok) {
                    throw new Error(
                        raw?.error || "Failed to load chart data"
                    );
                }

                const payload = raw?.data ?? raw ?? {};
                let result: Slice[] = [];

                if (activeMetric === "net_sales") {
                    if (Array.isArray(payload.compare_top5_net_sales)) {
                        result = buildNetSalesSlices(
                            payload.compare_top5_net_sales
                        );
                    } else if (
                        Array.isArray(payload.net_sales_labels) &&
                        Array.isArray(payload.net_sales_values)
                    ) {
                        const rows = payload.net_sales_labels.map(
                            (name: string, index: number) => ({
                                name,
                                value: Math.abs(
                                    toNumber(payload.net_sales_values[index])
                                ),
                                prevValue: Math.abs(
                                    toNumber(
                                        payload.previous?.net_sales_values?.[index]
                                    )
                                ),
                            })
                        );

                        result = buildTopFiveAndOthers(
                            rows.filter((row: any) => row.value > 0)
                        );
                    }
                } else if (activeMetric === "cm2") {
                    if (Array.isArray(payload.cm2_profit)) {
                        result = buildCm2Slices(
                            payload.cm2_profit,
                            payload.previous?.cm2_profit ?? []
                        );
                    }
                } else if (
                    Array.isArray(payload.current_data) &&
                    Array.isArray(payload.previous_data)
                ) {
                    result = buildCurrentPreviousSlices(
                        payload.current_data,
                        payload.previous_data,
                        "cm1"
                    );
                } else if (Array.isArray(payload.compare_top5)) {
                    result = buildTopFiveAndOthers(
                        payload.compare_top5.map((row: Row) => ({
                            name: String(row.product || ""),
                            value: toNumber(row.current_profit),
                            prevValue: toNumber(row.previous_profit),
                        }))
                    );
                }

                if (!controller.signal.aborted) {
                    setSlices(result);
                    setNoData(result.length === 0);
                }
            } catch {
                if (!controller.signal.aborted) {
                    setSlices([]);
                    setNoData(true);
                }
            } finally {
                if (!controller.signal.aborted) {
                    setLoading(false);
                }
            }
        }

        fetchChartData();

        return () => controller.abort();
    }, [
        period.range,
        period.month,
        period.quarter,
        period.year,
        country,
        token,
        currency,
        activeMetric,
        showCm2Toggle,
    ]);

    const chartData = useMemo<PieChartData[]>(
        () =>
            slices.map((slice, index) => ({
                label: slice.name,
                value: slice.value,
                previousValue: slice.prevValue,
                color: SLICE_COLORS[index % SLICE_COLORS.length],
            })),
        [slices]
    );

    const percentageBase = useMemo(
        () => slices.reduce((sum, slice) => sum + slice.value, 0),
        [slices]
    );

    const title =
        activeMetric === "net_sales"
            ? "Net Sales Breakdown"
            : "Profit Breakdown";

    const options: Array<{
        value: CmMetric;
        label: string;
    }> = [
            { value: "net_sales", label: "Net Sales" },
            { value: "cm1", label: "CM1" },
            ...(showCm2Toggle
                ? [{ value: "cm2" as CmMetric, label: "CM2" }]
                : []),
        ];

    return (
        <View style={styles.container}>
            <View style={styles.header}>
                <Text style={styles.title} numberOfLines={1}>
                    {title}
                </Text>

                <SegmentedToggle<CmMetric>
                    value={activeMetric}
                    options={options}
                    onChange={setActiveMetric}
                    compact
                />
            </View>

            {loading ? (
                <View style={styles.center}>
                    <ActivityIndicator
                        color={COLORS.green}
                        size="large"
                    />
                    <Text style={styles.helper}>
                        Loading chart data...
                    </Text>
                </View>
            ) : noData ? (
                <View style={styles.center}>
                    <Text style={styles.empty}>
                        No data available
                    </Text>
                </View>
            ) : (
                <>
                    <PieChart
                        data={chartData}
                        currency={currency}
                        percentageBase={percentageBase}
                    />
                </>
            )}
        </View>
    );
}

const styles = StyleSheet.create({
    container: {
        width: "100%",
        backgroundColor: COLORS.white,
        borderRadius: 12,
        padding: 14,
        marginTop: 12,
        gap: 14,
    },
    header: {
        flexDirection: "row",
        alignItems: "center",
        justifyContent: "space-between",
        gap: 8,
    },
    title: {
        flex: 1,
        flexShrink: 1,
        color: COLORS.charcoal,
        fontSize: 15,
        fontWeight: "600",
    },
    center: {
        minHeight: 240,
        alignItems: "center",
        justifyContent: "center",
        gap: 10,
    },
    helper: {
        color: COLORS.mutedText,
        fontSize: 12,
    },
    empty: {
        color: COLORS.mutedText,
        fontSize: 13,
    },
    comparison: {
        gap: 9,
    },
    comparisonTitle: {
        color: COLORS.darkText,
        fontSize: 13,
        fontWeight: "700",
    },
    comparisonRow: {
        flexDirection: "row",
        justifyContent: "space-between",
        alignItems: "center",
        gap: 10,
    },
    productName: {
        flex: 1,
        flexDirection: "row",
        alignItems: "center",
        gap: 8,
    },
    dot: {
        width: 9,
        height: 9,
        borderRadius: 5,
    },
    productText: {
        flex: 1,
        color: "#414042",
        fontSize: 11,
    },
    delta: {
        fontSize: 11,
        fontWeight: "600",
    },
    positive: {
        color: "#16A34A",
    },
    negative: {
        color: "#DC2626",
    },
    neutral: {
        color: "#414042",
    },
});
