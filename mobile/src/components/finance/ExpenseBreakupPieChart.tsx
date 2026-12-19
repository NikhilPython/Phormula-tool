import React, { useMemo } from "react";
import { StyleSheet, View } from "react-native";

import { Text } from "../typography";
import { COLORS } from "../../constants/colors";
import PieChart, { type PieChartData } from "../ui/PieChart";

type ExpenseRow = Record<string, unknown>;

type ExpenseBreakupPieChartProps = {
  summary: ExpenseRow | null | undefined;
  currency: string;
};

const toNumber = (value: unknown): number => {
  const parsed = Number(value);
  return Number.isFinite(parsed) ? Math.abs(parsed) : 0;
};

const firstAvailable = (
  row: ExpenseRow,
  ...keys: string[]
): number => {
  for (const key of keys) {
    if (row[key] !== null && row[key] !== undefined && row[key] !== "") {
      return toNumber(row[key]);
    }
  }

  return 0;
};

export default function ExpenseBreakupPieChart({
  summary,
  currency,
}: ExpenseBreakupPieChartProps) {
  const chartData = useMemo<PieChartData[]>(() => {
    if (!summary) return [];

    const cm2Value =
      summary.total_cm2_profit !== null &&
      summary.total_cm2_profit !== undefined &&
      summary.total_cm2_profit !== ""
        ? summary.total_cm2_profit
        : summary.cm2_profit;

    return [
      {
        label: "COGS",
        value: firstAvailable(summary, "cost_of_unit_sold"),
        color: "#FDD36F",
      },
      {
        label: "Amazon Fees",
        value: firstAvailable(summary, "amazon_fee"),
        color: "#B75A5A",
      },
      {
        label: "Tax and credits",
        value: firstAvailable(summary, "tex_and_credits"),
        color: "#ED9F50",
      },
      {
        label: "Ads",
        value: firstAvailable(
          summary,
          "advertising_total_final",
          "advertising_total",
          "total_advertising_cost",
          "total_ads",
          "ads_spend",
          "cost_of_advertisement"
        ),
        color: "#C49466",
      },
      {
        label: "Others",
        value: firstAvailable(summary, "platform_fee"),
        color: "#3A8EA4",
      },
      {
        label: "CM2 Profit",
        value: toNumber(cm2Value),
        color: "#B8C78C",
      },
    ];
  }, [summary]);

  const totalSales = firstAvailable(
    summary ?? {},
    "net_sales",
    "total_sales"
  );

  const hasData = chartData.some((item) => item.value > 0);

  return (
    <View style={styles.container}>
      <Text style={styles.title}>Expense Breakup</Text>

      {hasData ? (
        <PieChart
          data={chartData}
          currency={currency}
          percentageBase={totalSales}
        />
      ) : (
        <Text style={styles.emptyText}>
          No expense data available.
        </Text>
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
  },
  title: {
    color: COLORS.charcoal,
    fontSize: 15,
    fontWeight: "600",
    marginBottom: 12,
  },
  emptyText: {
    color: COLORS.mutedText,
    fontSize: 12,
    textAlign: "center",
    paddingVertical: 20,
  },
});