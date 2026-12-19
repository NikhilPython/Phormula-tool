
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
    response: Row;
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

const toNumber = (value: unknown): number => {
    if (value === null || value === undefined || value === "") return 0;

    const parsed = Number(String(value).replace(/,/g, "").trim());
    return Number.isFinite(parsed) ? parsed : 0;
};

const normalize = (value: unknown) =>
    String(value ?? "").trim().toLowerCase();

function getMetricValue(row: Row, metric: CmMetric): number {
    if (metric === "net_sales") {
        return toNumber(row.net_sales ?? row.total_sales);
    }

    if (metric === "cm2") {
        return toNumber(
            row.cm2_profit ??
            row.cm2_profit_total ??
            row.total_cm2_profit
        );
    }

    return toNumber(row.profit ?? row.total_profit);
}

function getProductKey(row: Row): string {
    return normalize(
        row.sku ||
        row.SKU ||
        row.seller_sku ||
        row.product_name ||
        row.product
    );
}


function buildSlices(
    currentRows: Row[],
    previousRows: Row[],
    metric: CmMetric,
    globalView: boolean
): Slice[] {
    const normalizeName = (value: unknown) =>
        normalize(value).replace(/\s+/g, " ");

    const previousBySku = new Map<string, Row>();
    const previousByName = new Map<string, Row>();

    previousRows.forEach((row) => {
        const sku = String(row.sku ?? row.SKU ?? "").trim().toUpperCase();
        const name = normalizeName(row.product_name || row.product);

        if (sku && !["TOTAL", "GRAND_TOTAL", "TOTAL_SEGMENT"].includes(sku)) {
            previousBySku.set(sku, row);
        }

        if (name && !["total", "grand total"].includes(name)) {
            previousByName.set(name, row);
        }
    });

    const valid = currentRows
        .filter((row) => {
            const name = normalizeName(row.product_name || row.product);
            const sku = String(row.sku ?? row.SKU ?? "").trim().toUpperCase();

            return (
                name &&
                !["total", "grand total"].includes(name) &&
                !["TOTAL", "GRAND_TOTAL", "TOTAL_SEGMENT"].includes(sku)
            );
        })
        .map((row) => {
            const sku = String(row.sku ?? row.SKU ?? "").trim().toUpperCase();
            const name = normalizeName(row.product_name || row.product);

            const previous =
                (sku ? previousBySku.get(sku) : undefined) ??
                previousByName.get(name);

            const currentValue = getMetricValue(row, metric);

            let previousValue: number;

            // Match the web app's previous-period value selection.
            if (metric === "cm2" && row.previous_cm2_profit != null) {
                previousValue = toNumber(row.previous_cm2_profit);
            } else if (metric === "cm1" && row.previous_profit != null) {
                previousValue = toNumber(row.previous_profit);
            } else if (
                globalView &&
                metric === "net_sales" &&
                row.previous_net_sales != null
            ) {
                previousValue = toNumber(row.previous_net_sales);
            } else if (
                !globalView &&
                metric === "cm2" &&
                row.previous_profit != null
            ) {
                previousValue = toNumber(row.previous_profit);
            } else if (previous) {
                previousValue = getMetricValue(previous, metric);

                if (
                    globalView &&
                    metric === "cm2" &&
                    previousValue === 0
                ) {
                    previousValue = toNumber(previous.profit);
                }
            } else {
                previousValue =
                    metric === "net_sales"
                        ? toNumber(row.previous_net_sales)
                        : metric === "cm1"
                            ? toNumber(row.previous_profit)
                            : toNumber(row.previous_cm2_profit) ||
                            (globalView
                                ? toNumber(row.previous_profit)
                                : 0);
            }

            return {
                row,
                currentValue,
                previousValue,
            };
        })
        .filter(
            (item) =>
                item.currentValue !== 0 ||
                item.previousValue !== 0
        );

    if (!valid.length) return [];

    const existingOthers = valid.filter(
        (item) =>
            item.row.isOthers ||
            normalizeName(item.row.product_name || item.row.product) === "others"
    );

    const products = valid.filter(
        (item) =>
            !item.row.isOthers &&
            normalizeName(item.row.product_name || item.row.product) !== "others"
    );

    // Same ranking logic as the web app.
    const rankValue = (item: typeof valid[number]) =>
        metric === "cm2"
            ? item.currentValue > 0
                ? item.currentValue
                : 0
            : Math.abs(item.currentValue);

    const sorted = [...products].sort(
        (a, b) => rankValue(b) - rankValue(a)
    );

    // Web app keeps products covering at least 80%,
    // with a minimum of 5 products.
    const totalRankValue =
        sorted.reduce((sum, item) => sum + rankValue(item), 0) || 1;

    let cumulative = 0;
    let cutoff = 0;

    for (let index = 0; index < sorted.length; index++) {
        cumulative += rankValue(sorted[index]);
        cutoff = index + 1;

        if (cumulative / totalRankValue >= 0.8) break;
    }

    const keepCount = Math.min(
        sorted.length,
        Math.max(5, cutoff)
    );

    const visible = sorted.slice(0, keepCount);

    const otherRows = [
        ...sorted.slice(keepCount),
        ...existingOthers,
    ];

    const createSlice = (
        name: string,
        value: number,
        prevValue: number,
        apiDelta?: unknown
    ): Slice => {
        const deltaPct =
            metric === "net_sales" &&
                apiDelta != null &&
                Number.isFinite(Number(apiDelta))
                ? Number(apiDelta)
                : prevValue === 0
                    ? null
                    : ((value - prevValue) / Math.abs(prevValue)) * 100;

        return {
            name,
            value: Math.abs(value),
            prevValue,
            pct: 0,
            deltaPct,
        };
    };

    const result = visible.map((item) =>
        createSlice(
            String(
                item.row.product_name ||
                item.row.product ||
                item.row.sku ||
                "-"
            ),
            item.currentValue,
            item.previousValue,
            item.row.net_sales_delta_percentage
        )
    );

    if (otherRows.length) {
        const otherValue = otherRows.reduce(
            (sum, item) => sum + item.currentValue,
            0
        );

        const otherPreviousValue = otherRows.reduce(
            (sum, item) => sum + item.previousValue,
            0
        );

        result.push(
            createSlice(
                "Others",
                otherValue,
                otherPreviousValue
            )
        );
    }

    const totalChartValue = result.reduce(
        (sum, item) => sum + item.value,
        0
    );

    return result.map((item) => ({
        ...item,
        pct: totalChartValue
            ? (item.value / totalChartValue) * 100
            : 0,
    }));
}


function getResponseRows(
    response: Row,
    period: FinancePeriod
): { current: Row[]; previous: Row[] } {
    // Standard finance API response.
    if (
        Array.isArray(response?.current_data) ||
        Array.isArray(response?.previous_data)
    ) {
        return {
            current: response.current_data ?? [],
            previous: response.previous_data ?? [],
        };
    }

    // Rolling 12-month response.
    if (period.range === "last12months") {
        return {
            current: response?.current_period?.skus ?? [],
            previous: response?.previous_period?.skus ?? [],
        };
    }

    return {
        current: [],
        previous: [],
    };
}

export default function CMChartOfSku({
    period,
    country,
    token,
    response,
    homeCurrency,
    showCm2Toggle = false,
}: Props) {
    const [activeMetric, setActiveMetric] =
        useState<CmMetric>("net_sales");

    const [loading, setLoading] = useState(false);

    useEffect(() => {
        if (activeMetric === "cm2" && !showCm2Toggle) {
            setActiveMetric("net_sales");
        }
    }, [activeMetric, showCm2Toggle]);

    const rows = useMemo(
        () => getResponseRows(response, period),
        [response, period]
    );


    const slices = useMemo(
        () =>
            buildSlices(
                rows.current,
                rows.previous,
                activeMetric,
                country.toLowerCase() === "global"
            ),
        [rows, activeMetric, country]
    );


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
        () => slices.reduce(
            (sum, slice) => sum + slice.value,
            0
        ),
        [slices]
    );

    const currency =
        homeCurrency ||
        (country.toLowerCase() === "us"
            ? "USD"
            : country.toLowerCase() === "ca"
                ? "CAD"
                : country.toLowerCase() === "global"
                    ? "USD"
                    : "GBP");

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

    const noData = !slices.length;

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
                <PieChart
                    data={chartData}
                    currency={currency}
                    percentageBase={percentageBase}
                />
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
});
