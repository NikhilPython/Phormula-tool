
import React, { useEffect, useMemo, useState } from "react";
import {
    StyleSheet,
    TouchableOpacity,
    View,
    useWindowDimensions,
} from "react-native";
import Svg, {
    Circle,
    Line,
    Path,
    Rect,
    Text as SvgText,
} from "react-native-svg";

import { Text } from "../typography";
import type { FinancePeriod } from "./PeriodSelector";

type Summary = Record<string, number | string | null | undefined>;

type Props = {
    period: FinancePeriod;
    summary?: Summary;
    monthlyData?: Record<string, Summary>;
    currency: string;
};

const METRICS = [
    { key: "net_sales", label: "Net Sales", short: "Net Sales", color: "#75BBDA" },
    { key: "amazon_fee", label: "Amazon Fees", short: "Amz Fees", color: "#B75A5A" },
    { key: "advertising_total", label: "Advertising Cost", short: "Ads", color: "#C49466" },
    { key: "taxncredit", label: "Tax and Credit", short: "Tax/Crd", color: "#ED9F50" },
    { key: "otherwplatform", label: "Other Charges", short: "Other", color: "#3A8EA4" },
    { key: "rembursement_fee", label: "Net Reimbursement", short: "Reimb", color: "#FDD36F" },
    { key: "cashflow", label: "Cash Generated", short: "Cash", color: "#7B9A6D" },
] as const;

const DEFAULT_LINE_METRICS = [
    "net_sales",
    "rembursement_fee",
    "cashflow",
];

const EXPENSE_METRICS = [
    "amazon_fee",
    "advertising_total",
    "otherwplatform",
];

const toNumber = (value: unknown) => {
    const number = Number(value);
    return Number.isFinite(number) ? number : 0;
};

const getMetricValue = (key: string, values: Summary) => {
    const value = toNumber(values[key]);

    return EXPENSE_METRICS.includes(key)
        ? Math.abs(value)
        : value;
};

const formatValue = (value: number, currency: string) => {
    const amount = Math.round(Math.abs(value)).toLocaleString("en-GB");
    return `${value < 0 ? "-" : ""}${currency}${amount}`;
};

const monthOrder = [
    "January", "February", "March", "April", "May", "June",
    "July", "August", "September", "October", "November", "December",
];

const getMonthLabel = (key: string) => {
    const match = key.match(/^(\d{4})-(\d{1,2})$/);

    if (match) {
        return monthOrder[Number(match[2]) - 1]?.slice(0, 3) ?? key;
    }

    const month = monthOrder.find(
        item => item.toLowerCase() === key.toLowerCase()
    );

    return month ? month.slice(0, 3) : key;
};

const getMonthlyPeriodLabel = (month: FinancePeriod["month"]) => {
    if (month === undefined || month === null) {
        return "Selected";
    }

    const monthValue = String(month);

    // Handles numeric month values: 1 = January, 12 = December.
    const monthNumber = Number(monthValue);

    if (
        Number.isInteger(monthNumber) &&
        monthNumber >= 1 &&
        monthNumber <= 12
    ) {
        return monthOrder[monthNumber - 1].slice(0, 3);
    }

    // Also supports month names if the period type uses strings.
    return getMonthLabel(monthValue);
};

export default function CashFlowChart({
    period,
    summary,
    monthlyData = {},
    currency,
}: Props) {
    const { width: screenWidth } = useWindowDimensions();

    const [selectedMetrics, setSelectedMetrics] = useState<string[]>(
        period.range === "monthly"
            ? METRICS.map(metric => metric.key)
            : DEFAULT_LINE_METRICS
    );

    const chartWidth = Math.max(300, screenWidth - 64);
    const chartHeight = 230;

    const left = 48;
    const right = 12;
    const top = 18;
    const bottom = 38;

    const plotWidth = chartWidth - left - right;
    const plotHeight = chartHeight - top - bottom;

    const isMonthly = period.range === "monthly";

    // Reset selected metrics when switching between monthly and other periods.
    useEffect(() => {
        setSelectedMetrics(
            period.range === "monthly"
                ? METRICS.map(metric => metric.key)
                : DEFAULT_LINE_METRICS
        );
    }, [period.range]);

    const points = useMemo(() => {
        if (isMonthly) {
            return [
                {
                    label: getMonthlyPeriodLabel(period.month),
                    values: summary ?? {},
                },
            ];
        }

        return Object.entries(monthlyData)
            .sort(([a], [b]) => {
                const dateA = a.match(/^(\d{4})-(\d{1,2})$/);
                const dateB = b.match(/^(\d{4})-(\d{1,2})$/);

                // Sort YYYY-MM keys chronologically.
                if (dateA && dateB) {
                    return (
                        Number(a.replace("-", "")) -
                        Number(b.replace("-", ""))
                    );
                }

                // Sort full month names January to December.
                const indexA = monthOrder.findIndex(
                    month => month.toLowerCase() === a.toLowerCase()
                );

                const indexB = monthOrder.findIndex(
                    month => month.toLowerCase() === b.toLowerCase()
                );

                if (indexA !== -1 && indexB !== -1) {
                    return indexA - indexB;
                }

                return a.localeCompare(b);
            })
            .map(([key, values]) => ({
                label: getMonthLabel(key),
                values,
            }));
    }, [isMonthly, monthlyData, summary, period.month]);

    const chartMetrics = METRICS.filter(metric =>
        selectedMetrics.includes(metric.key)
    );

    const allValues = points.flatMap(point =>
        chartMetrics.map(metric =>
            getMetricValue(metric.key, point.values)
        )
    );

    const maxValue = Math.max(0, ...allValues);
    const minValue = Math.min(0, ...allValues);
    const range = maxValue - minValue || 1;

    const yPosition = (value: number) =>
        top + ((maxValue - value) / range) * plotHeight;

    const toggleMetric = (key: string) => {
        setSelectedMetrics(current =>
            current.includes(key)
                ? current.filter(item => item !== key)
                : [...current, key]
        );
    };

    if (!points.length) {
        return (
            <View style={styles.container}>
                <Text style={styles.title}>Cashflow Trend</Text>
                <Text style={styles.empty}>
                    No graph data available for this period.
                </Text>
            </View>
        );
    }

    return (
        <View style={styles.container}>
            <Text style={styles.title}>Cashflow Trend</Text>

            {/* Metric Legend */}
            <View style={styles.legend}>
                {METRICS.map(metric => {
                    const active = selectedMetrics.includes(metric.key);

                    return (
                        <TouchableOpacity
                            key={metric.key}
                            style={styles.legendItem}
                            onPress={() => toggleMetric(metric.key)}
                            activeOpacity={0.7}
                        >
                            <View
                                style={[
                                    styles.legendDot,
                                    {
                                        backgroundColor: active
                                            ? metric.color
                                            : "#BDBDBD",
                                    },
                                ]}
                            />

                            <Text
                                style={[
                                    styles.legendText,
                                    !active && styles.disabledLegend,
                                ]}
                            >
                                {metric.short}
                            </Text>
                        </TouchableOpacity>
                    );
                })}
            </View>

            {/* Chart */}
            {chartMetrics.length > 0 ? (
                <View style={styles.chartWrapper}>
                    <Svg
                        width={chartWidth}
                        height={chartHeight}
                        viewBox={`0 0 ${chartWidth} ${chartHeight}`}
                    >
                        {/* Y-axis grid and labels */}
                        {[0, 1, 2, 3].map(index => {
                            const y = top + (plotHeight / 3) * index;
                            const value = maxValue - (range / 3) * index;

                            return (
                                <React.Fragment key={index}>
                                    <Line
                                        x1={left}
                                        x2={chartWidth - right}
                                        y1={y}
                                        y2={y}
                                        stroke="#E5E7EB"
                                        strokeWidth={1}
                                        strokeDasharray="4 4"
                                    />

                                    <SvgText
                                        x={left - 7}
                                        y={y + 4}
                                        fontSize={9}
                                        fill="#888"
                                        textAnchor="end"
                                    >
                                        {Math.round(value / 1000)}k
                                    </SvgText>
                                </React.Fragment>
                            );
                        })}

                        {/* Monthly Bar Chart */}
                        {isMonthly ? (
                            <>
                                {chartMetrics.map((metric, index) => {
                                    const value = getMetricValue(
                                        metric.key,
                                        points[0]?.values ?? {}
                                    );

                                    const zeroY = yPosition(0);
                                    const valueY = yPosition(value);

                                    const barWidth = Math.min(
                                        26,
                                        plotWidth /
                                            Math.max(
                                                chartMetrics.length * 1.5,
                                                1
                                            )
                                    );

                                    const gap = 7;

                                    const totalWidth =
                                        chartMetrics.length * barWidth +
                                        Math.max(
                                            0,
                                            chartMetrics.length - 1
                                        ) * gap;

                                    const startX =
                                        left + (plotWidth - totalWidth) / 2;

                                    const x =
                                        startX + index * (barWidth + gap);

                                    return (
                                        <Rect
                                            key={metric.key}
                                            x={x}
                                            y={Math.min(valueY, zeroY)}
                                            width={barWidth}
                                            height={Math.max(
                                                1,
                                                Math.abs(zeroY - valueY)
                                            )}
                                            rx={3}
                                            fill={metric.color}
                                        />
                                    );
                                })}
                            </>
                        ) : (
                            /* Multi-period Line Chart */
                            <>
                                {chartMetrics.map(metric => {
                                    const coords = points.map(
                                        (point, index) => {
                                            const x =
                                                left +
                                                (points.length === 1
                                                    ? plotWidth / 2
                                                    : (index /
                                                          (points.length - 1)) *
                                                      plotWidth);

                                            const value = getMetricValue(
                                                metric.key,
                                                point.values
                                            );

                                            return {
                                                x,
                                                y: yPosition(value),
                                            };
                                        }
                                    );

                                    const path = coords
                                        .map(
                                            (point, index) =>
                                                `${index === 0 ? "M" : "L"} ${point.x} ${point.y}`
                                        )
                                        .join(" ");

                                    return (
                                        <React.Fragment key={metric.key}>
                                            <Path
                                                d={path}
                                                stroke={metric.color}
                                                strokeWidth={2.5}
                                                fill="none"
                                                strokeLinecap="round"
                                                strokeLinejoin="round"
                                            />

                                            {coords.map((point, index) => (
                                                <Circle
                                                    key={`${metric.key}-${index}`}
                                                    cx={point.x}
                                                    cy={point.y}
                                                    r={3.5}
                                                    fill={metric.color}
                                                />
                                            ))}
                                        </React.Fragment>
                                    );
                                })}
                            </>
                        )}

                        {/* X-axis labels */}
                        {points.map((point, index) => {
                            const x =
                                left +
                                (isMonthly
                                    ? plotWidth / 2
                                    : points.length === 1
                                      ? plotWidth / 2
                                      : (index / (points.length - 1)) *
                                        plotWidth);

                            return (
                                <SvgText
                                    key={`${point.label}-${index}`}
                                    x={x}
                                    y={chartHeight - 12}
                                    fontSize={10}
                                    fill="#777"
                                    textAnchor="middle"
                                >
                                    {point.label}
                                </SvgText>
                            );
                        })}
                    </Svg>
                </View>
            ) : (
                <Text style={styles.empty}>
                    Select a metric to display the chart.
                </Text>
            )}

            {/* Latest Values */}
            {chartMetrics.length > 0 && (
                <View style={styles.valueList}>
                    {chartMetrics.map(metric => {
                        const latest = points[points.length - 1];

                        const value = getMetricValue(
                            metric.key,
                            latest?.values ?? {}
                        );

                        return (
                            <View
                                key={metric.key}
                                style={styles.valueRow}
                            >
                                <View
                                    style={[
                                        styles.valueDot,
                                        {
                                            backgroundColor: metric.color,
                                        },
                                    ]}
                                />

                                <Text style={styles.valueLabel}>
                                    {metric.label}
                                </Text>

                                <Text style={styles.value}>
                                    {formatValue(value, currency)}
                                </Text>
                            </View>
                        );
                    })}
                </View>
            )}
        </View>
    );
}

const styles = StyleSheet.create({
    container: {
        width: "100%",
        backgroundColor: "#FFFFFF",
        borderRadius: 14,
        padding: 14,
        marginTop: 18,
        marginBottom: 20,
        borderWidth: 1,
        borderColor: "#EAEAEA",
    },
    title: {
        fontSize: 16,
        fontWeight: "700",
        color: "#222",
        marginBottom: 14,
    },
    legend: {
        flexDirection: "row",
        flexWrap: "wrap",
        marginBottom: 12,
        rowGap: 10,
        columnGap: 12,
    },
    legendItem: {
        flexDirection: "row",
        alignItems: "center",
        width: "30%",
    },
    legendDot: {
        width: 8,
        height: 8,
        borderRadius: 5,
        marginRight: 6,
    },
    legendText: {
        fontSize: 10,
        color: "#444",
    },
    disabledLegend: {
        color: "#AAA",
    },
    chartWrapper: {
        alignItems: "center",
        width: "100%",
        overflow: "hidden",
    },
    empty: {
        color: "#888",
        fontSize: 12,
        paddingVertical: 20,
        textAlign: "center",
    },
    valueList: {
        marginTop: 10,
        gap: 8,
    },
    valueRow: {
        flexDirection: "row",
        alignItems: "center",
    },
    valueDot: {
        height: 8,
        width: 8,
        borderRadius: 4,
        marginRight: 7,
    },
    valueLabel: {
        flex: 1,
        color: "#555",
        fontSize: 11,
    },
    value: {
        color: "#222",
        fontSize: 11,
        fontWeight: "600",
    },
});
