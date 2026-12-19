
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
type PiePayload = Record<string, any>;

type Slice = {
    name: string;
    value: number;
    prevValue: number;
    pct: number;
    deltaPct: number | null;
    webPct?: number;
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

function fromWebPiePayload(payload: PiePayload, metric: CmMetric): Slice[] {
    const numeric = (value: unknown) => toNumber(value);
    const normalizedName = (value: unknown) => normalize(value).replace(/\s+/g, " ");
    const finish = (rows: Array<{ name: string; value: number; prevValue: number; deltaPct?: number | null; webPct?: number | null }>) => {
        const visible = rows.filter((row) => row.name && Number.isFinite(row.value) && row.value !== 0);
        const total = visible.reduce((sum, row) => sum + Math.abs(row.value), 0);
        return visible.map((row) => ({
            name: row.name,
            value: Math.abs(row.value),
            prevValue: Math.abs(row.prevValue),
            pct: row.webPct != null ? Math.abs(row.webPct) : total ? Math.abs(row.value) / total * 100 : 0,
            deltaPct: row.deltaPct ?? (row.prevValue === 0 ? null : (Math.abs(row.value) - Math.abs(row.prevValue)) / Math.abs(row.prevValue) * 100),
        }));
    };

    if (metric === "net_sales") {
        const compareRows = Array.isArray(payload.compare_top5_net_sales) ? payload.compare_top5_net_sales : [];
        if (compareRows.length) {
            const rows = compareRows.map((row: Row) => ({
                name: String(row.product ?? "").trim(),
                value: numeric(row.current_net_sales),
                prevValue: numeric(row.previous_net_sales),
                deltaPct: row.net_sales_delta_percentage == null ? null : numeric(row.net_sales_delta_percentage),
                webPct: row.current_sales_mix_percentage ?? row.sales_mix_curr ?? null,
            }));
            const total = rows.reduce((sum, row) => sum + Math.abs(row.value), 0);
            return rows.filter((row) => row.name && row.value !== 0).map((row) => ({
                name: row.name,
                value: Math.abs(row.value),
                prevValue: Math.abs(row.prevValue),
                pct: total ? (Math.abs(row.value) / total) * 100 : 0,
                deltaPct: row.deltaPct ?? (row.prevValue === 0 ? null : (Math.abs(row.value) - Math.abs(row.prevValue)) / Math.abs(row.prevValue) * 100),
                webPct: row.webPct,
            }));
        }
        const labels = Array.isArray(payload.net_sales_labels) ? payload.net_sales_labels : [];
        const values = Array.isArray(payload.net_sales_values) ? payload.net_sales_values : [];
        const previous = Array.isArray(payload.previous?.net_sales_values) ? payload.previous.net_sales_values : [];
        if (labels.length) return finish(labels.map((name: string, index: number) => ({ name, value: numeric(values[index]), prevValue: numeric(previous[index]) })));
        return [];
    }

    if (metric === "cm2") {
        const cm2Rows = Array.isArray(payload.cm2_profit) ? payload.cm2_profit : [];
        const previousRows = Array.isArray(payload.previous?.cm2_profit) ? payload.previous.cm2_profit : [];
        const previousByName = new Map<string, number>(previousRows.map((row: Row) => [normalizedName(row.product_name), numeric(row.cm2_profit)]));
        const sorted = cm2Rows.map((row: Row) => ({
            name: String(row.product_name ?? "").trim(),
            value: numeric(row.cm2_profit),
            prevValue: previousByName.get(normalizedName(row.product_name)) ?? 0,
        })).filter((row: { name: string; value: number }) => row.name && row.value !== 0)
            .sort((a: { value: number }, b: { value: number }) => Math.abs(b.value) - Math.abs(a.value));
        const top5 = sorted.slice(0, 5);
        const rest = sorted.slice(5);
        const finalRows = rest.length ? [...top5, {
            name: "Others",
            value: rest.reduce((sum: number, row: { value: number }) => sum + row.value, 0),
            prevValue: rest.reduce((sum: number, row: { prevValue: number }) => sum + row.prevValue, 0),
        }] : top5;
        return finish(finalRows);
    }

    const isTotalOrEmpty = (row: Row) => {
        const name = String(row.product_name ?? "").trim().toLowerCase();
        const sku = String(row.sku ?? "").trim().toLowerCase();
        return !name || name === "total" || sku === "total" || name === "others" || sku === "others";
    };
    const current = Array.isArray(payload.current_data) ? payload.current_data : [];
    const previous = Array.isArray(payload.previous_data) ? payload.previous_data : [];
    if (current.length && previous.length) {
        const previousBySku = new Map<string, Row>();
        previous.filter((row: Row) => !isTotalOrEmpty(row)).forEach((row: Row) => {
            const key = String(row.sku || row.product_name || "").trim().toLowerCase();
            if (key) previousBySku.set(key, row);
        });
        const sorted = current.filter((row: Row) => !isTotalOrEmpty(row)).map((row: Row) => {
            const key = String(row.sku || row.product_name || "").trim().toLowerCase();
            const prior = previousBySku.get(key);
            return {
                name: String(row.product_name || row.sku || "-").trim(),
                value: numeric(row.profit),
                prevValue: numeric(prior?.profit),
            };
        }).filter((row: { value: number }) => row.value !== 0)
            .sort((a: { value: number }, b: { value: number }) => Math.abs(b.value) - Math.abs(a.value));
        const top5 = sorted.slice(0, 5);
        const rest = sorted.slice(5);
        const finalRows = rest.length ? [...top5, {
            name: "Others",
            value: rest.reduce((sum: number, row: { value: number }) => sum + row.value, 0),
            prevValue: rest.reduce((sum: number, row: { prevValue: number }) => sum + row.prevValue, 0),
        }] : top5;
        return finish(finalRows);
    }

    const compareRows = Array.isArray(payload.compare_top5) ? payload.compare_top5 : [];
    if (compareRows.length) return finish(compareRows.map((row: Row) => ({
        name: String(row.product ?? "").trim(),
        value: numeric(row.current_profit),
        prevValue: numeric(row.previous_profit),
    })));
    return finish((Array.isArray(payload.labels) ? payload.labels : []).map((name: string, index: number) => ({
        name,
        value: numeric(payload.values?.[index]),
        prevValue: 0,
    })));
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
    const [webPayload, setWebPayload] = useState<PiePayload | null>(null);

    useEffect(() => {
        if (activeMetric === "cm2" && !showCm2Toggle) {
            setActiveMetric("net_sales");
        }
    }, [activeMetric, showCm2Toggle]);

    useEffect(() => {
        if (!token || period.range === "last12months") {
            setWebPayload(null);
            setLoading(false);
            return;
        }
        const controller = new AbortController();
        const params = new URLSearchParams({
            country,
            year: String(period.year),
            range: period.range,
        });
        if (homeCurrency) params.set("homeCurrency", homeCurrency.toLowerCase());
        if (period.range === "monthly") {
            params.set("month", new Date(period.year, period.month - 1, 1)
                .toLocaleString("en-US", { month: "long" }).toLowerCase());
        } else if (period.range === "quarterly") {
            params.set("quarter", `Q${period.quarter}`);
        }
        setWebPayload(null);
        setLoading(true);
        void fetch(`${API_BASE_URL}/pie-chart?${params.toString()}`, {
            headers: { Accept: "application/json", Authorization: `Bearer ${token}` },
            signal: controller.signal,
        }).then(async (result) => {
            const body = await result.json();
            if (!result.ok) throw new Error(body?.error || "Could not load pie chart data.");
            if (!controller.signal.aborted) setWebPayload(body?.data ?? body ?? {});
        }).catch(() => {
            if (!controller.signal.aborted) setWebPayload(null);
        }).finally(() => {
            if (!controller.signal.aborted) setLoading(false);
        });
        return () => controller.abort();
    }, [token, country, period.range, period.year, period.month, period.quarter, homeCurrency]);

    const rows = useMemo(
        () => getResponseRows(response, period),
        [response, period]
    );


    const slices = useMemo(
        () => webPayload
            ? fromWebPiePayload(webPayload, activeMetric)
            : buildSlices(
                rows.current,
                rows.previous,
                activeMetric,
                country.toLowerCase() === "global"
            ),
        [rows, activeMetric, country, webPayload]
    );


    const chartData = useMemo<PieChartData[]>(
        () =>
            slices.map((slice, index) => ({
                label: slice.name,
                value: slice.value,
                previousValue: slice.prevValue,
                percentage: slice.pct,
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
