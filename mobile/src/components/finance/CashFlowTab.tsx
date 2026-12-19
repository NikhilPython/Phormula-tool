
import React, { useEffect, useState } from "react";
import {
    ActivityIndicator,
    StyleSheet,
    View,
} from "react-native";

import { Text } from "../typography";
import AmazonStatCard from "../dashboard/AmazonStatCard";
import {
    previousFinancePeriodLabel,
    type FinancePeriod,
} from "./PeriodSelector";

import { COLORS } from "../../constants/colors";
import { API_BASE_URL } from "../../constants/config";

type CardMetrics = {
    current?: Record<string, number>;
    previous?: Record<string, number>;
    deltas?: Record<string, number | null>;
};

type CashFlowResponse = {
    summary?: Record<string, number>;
    previous_summary?: Record<string, number>;
    card_metrics?: CardMetrics;
    monthlyBreakdown?: Record<string, Record<string, number>>;
};

const MONTHS = [
    "January", "February", "March", "April",
    "May", "June", "July", "August",
    "September", "October", "November", "December",
];

const cashFlowCards = [
    {
        key: "units",
        label: "Units",
        color: "#FDD36F",
        kind: "units",
    },
    {
        key: "gross_sales",
        label: "Gross Sales",
        color: "#ED9F50",
        kind: "money",
        perUnit: "gross_sales_per_unit",
    },
    {
        key: "net_sales",
        label: "Net Sales",
        color: "#75BBDA",
        kind: "money",
        perUnit: "net_sales_per_unit",
    },
    {
        key: "promotions",
        label: "Promotions",
        color: "#7B9A6D",
        kind: "money",
        secondary: "promotions_pct",
        inverse: true,
    },
    {
        key: "marketplace_fees",
        label: "Marketplace Fees",
        color: "#B75A5A",
        kind: "money",
        perUnit: "marketplace_fees_per_unit",
        inverse: true,
    },
    {
        key: "others",
        label: "Others",
        color: "#3A8EA4",
        kind: "money",
        perUnit: "others_per_unit",
        inverse: true,
    },
    {
        key: "cash_generated",
        label: "Cash Generated",
        color: "#B8C78C",
        kind: "money",
        perUnit: "cash_generated_per_unit",
    },
    {
        key: "net_reimbursement",
        label: "Net Reimbursement",
        color: "#C49466",
        kind: "money",
        perUnit: "net_reimbursement_per_unit",
    },
] as const;

type Props = {
    country: string;
    token: string | null;
    period: FinancePeriod;
};

export default function CashFlowTab({
    country,
    token,
    period,
}: Props) {
    const [response, setResponse] = useState<CashFlowResponse | null>(null);
    const [loading, setLoading] = useState(false);
    const [error, setError] = useState<string | null>(null);

    const currency =
        country === "us" ? "$" :
            country === "ca" ? "C$" :
                country === "global" ? "$" : "£";

    useEffect(() => {
        if (!token) {
            setResponse(null);
            return;
        }

        const controller = new AbortController();

        const fetchCashFlow = async () => {
            setLoading(true);
            setError(null);
            setResponse(null);

            try {
                let url: URL;

                if (period.range === "last12months") {
                    url = new URL(
                        `${API_BASE_URL}/MonthsforBI/rolling-12-months/cashflow`
                    );

                    url.searchParams.set("countryName", country.toLowerCase());

                    if (country === "global") {
                        url.searchParams.set("homeCurrency", "usd");
                    }
                } else {
                    url = new URL(`${API_BASE_URL}/cashflow`);

                    url.searchParams.set("country", country.toLowerCase());
                    url.searchParams.set("year", String(period.year));

                    if (period.range === "monthly") {
                        url.searchParams.set(
                            "month",
                            MONTHS[period.month - 1].toLowerCase()
                        );
                    }

                    if (period.range === "quarterly") {
                        url.searchParams.set(
                            "period_type",
                            `quarter${period.quarter}`
                        );
                    } else {
                        url.searchParams.set("period_type", period.range);
                    }

                    if (country === "global") {
                        url.searchParams.set("homeCurrency", "usd");
                    }
                }

                const res = await fetch(url.toString(), {
                    method: "GET",
                    headers: {
                        Accept: "application/json",
                        Authorization: `Bearer ${token}`,
                    },
                    signal: controller.signal,
                });

                const data = await res.json();

                if (!res.ok) {
                    throw new Error(
                        data?.error || "Unable to load Cash Flow data."
                    );
                }

                if (!controller.signal.aborted) {
                    setResponse(data);
                }
            } catch (err) {
                if (!controller.signal.aborted) {
                    setError(
                        err instanceof Error
                            ? err.message
                            : "Unable to load Cash Flow data."
                    );
                }
            } finally {
                if (!controller.signal.aborted) {
                    setLoading(false);
                }
            }
        };

        void fetchCashFlow();

        return () => controller.abort();
    }, [
        token,
        country,
        period.range,
        period.month,
        period.quarter,
        period.year,
    ]);

    const metrics = response?.card_metrics;
    const comparisonLabel = previousFinancePeriodLabel(period);

    const formatValue = (
        value: number,
        kind: string
    ) => {
        if (kind === "units") {
            return Math.round(value).toLocaleString("en-GB");
        }

        return `${currency}${Math.round(value).toLocaleString("en-GB")}`;
    };

    return (
        <View style={styles.container}>
            {loading && (
                <ActivityIndicator
                    color={COLORS.green}
                    style={styles.loader}
                />
            )}

            {!!error && !loading && (
                <Text style={styles.message}>{error}</Text>
            )}

            {!loading && !error && metrics?.current && (
                <View style={styles.cardsGrid}>
                    {cashFlowCards.map((card) => (
                        <AmazonStatCard
                            key={card.key}
                            label={card.label}
                            current={metrics.current?.[card.key] ?? 0}
                            previous={metrics.previous?.[card.key] ?? null}
                            loading={false}
                            formatter={(value) =>
                                formatValue(value, card.kind)
                            }
                            bottomLabel={comparisonLabel}
                            deltaPct={metrics.deltas?.[card.key] ?? null}
                            inverseDelta={
                                "inverse" in card ? card.inverse : false
                            }
                            currentPerUnit={
                                "perUnit" in card
                                    ? metrics.current?.[card.perUnit]
                                    : undefined
                            }
                            previousPerUnit={
                                "perUnit" in card
                                    ? metrics.previous?.[card.perUnit]
                                    : undefined
                            }
                            perUnitFormatter={(value) =>
                                `${currency}${Math.round(value).toLocaleString("en-GB")}`
                            }
                            currentSecondaryPct={
                                "secondary" in card
                                    ? metrics.current?.[card.secondary]
                                    : undefined
                            }
                            previousSecondaryPct={
                                "secondary" in card
                                    ? metrics.previous?.[card.secondary]
                                    : undefined
                            }
                            secondaryIsAbsolute={card.key === "promotions"}
                            borderColor={card.color}
                        />
                    ))}
                </View>
            )}

            {!loading && !error && !metrics?.current && (
                <Text style={styles.message}>
                    No Cash Flow metrics found for this period.
                </Text>
            )}
        </View>
    );
}

const styles = StyleSheet.create({
    container: {
        width: "100%",
        marginTop: 12,
    },
    cardsGrid: {
        flexDirection: "row",
        flexWrap: "wrap",
        justifyContent: "space-between",
        rowGap: 10,
    },
    loader: {
        marginTop: 30,
    },
    message: {
        color: "#7B8580",
        marginTop: 12,
    },
});
