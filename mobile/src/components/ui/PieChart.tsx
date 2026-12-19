import React, { useMemo, useState } from "react";
import { StyleSheet, View } from "react-native";
import Svg, { Circle, Path } from "react-native-svg";
import { Text } from "../typography";
import { COLORS } from "../../constants/colors";
import type { PnlDashboardData, PnlRow } from "../../services/dashboard/pnlMapping";

export type PieChartData = {
  label: string;
  value: number;
  color: string;
  previousValue?: number;
};

type DataPieChartProps = {
  data: PieChartData[];
  currency: string;
  percentageBase?: number;
};

type ContributionPieChartProps = {
  rows: PnlRow[];
  previousRows: PnlRow[];
  mode: PieMode;
  currency: PnlDashboardData["currency"];
  pieRowsByMode?: PnlDashboardData["pieRowsByMode"];
  globalView: boolean;
};

type PieChartProps = DataPieChartProps | ContributionPieChartProps;

export type PieMode = "net_sales" | "cm1" | "cm2";

const moneyText = (value: number, currency: string) => {
  const symbol =
    currency === "GBP" ? "£" :
      currency === "CAD" ? "CA$" : "$";

  return `${symbol}${Math.round(Number(value) || 0).toLocaleString("en-GB")}`;
};

function ContributionPieChart({
  rows,
  previousRows,
  mode,
  currency,
  pieRowsByMode,
  globalView,
}: ContributionPieChartProps) {

  const [activeSliceIndex, setActiveSliceIndex] = useState<number | null>(null);
  const [pieAreaWidth, setPieAreaWidth] = useState(0);
  const colors = ["#FDD36F", "#B75A5A", "#ED9F50", "#C49466", "#3A8EA4", "#B8C78C"];
  const chartRows = pieRowsByMode?.[mode] ?? rows;
  const valueKey: keyof PnlRow = mode === "net_sales" ? "net_sales" : mode === "cm1" ? "profit" : "cm2_profit";
  const slices = useMemo(() => {
    const previousBySku = new Map<string, PnlRow>(previousRows
      .filter((row) => !row.isTotal && row.sku)
      .map((row) => [row.sku.trim().toUpperCase(), row] as const));
    const nameKey = (name: string) => name.trim().toLowerCase().replace(/\s+/g, " ");
    const previousByName = new Map<string, PnlRow>(previousRows
      .filter((row) => !row.isTotal && row.product_name && !["total", "grand total"].includes(nameKey(row.product_name)) && !["TOTAL", "GRAND_TOTAL", "TOTAL_SEGMENT"].includes(row.sku.trim().toUpperCase()))
      .map((row) => [nameKey(row.product_name), row] as const));
    const valid = chartRows
      .filter((row) => !row.isTotal && row.product_name && !["total", "grand total"].includes(nameKey(row.product_name)) && !["TOTAL", "GRAND_TOTAL", "TOTAL_SEGMENT"].includes(row.sku.trim().toUpperCase()))
      .map((row) => {
        const previous = previousBySku.get(row.sku.trim().toUpperCase()) ?? previousByName.get(nameKey(row.product_name));
        const currentValue = Number(row[valueKey]) || 0;
        let previousValue: number;
        if (mode === "cm2" && row.previous_cm2_profit != null) {
          previousValue = row.previous_cm2_profit;
        } else if (mode === "cm1" && row.previous_profit != null) {
          previousValue = row.previous_profit;
        } else if (globalView && mode === "net_sales" && row.previous_net_sales != null) {
          previousValue = row.previous_net_sales;
        } else if (!globalView && mode === "cm2" && row.previous_profit != null) {
          previousValue = row.previous_profit;
        } else if (previous) {
          previousValue = Number(previous[valueKey]) || 0;
          if (globalView && mode === "cm2" && previousValue === 0) previousValue = Number(previous.profit) || 0;
        } else {
          previousValue = mode === "net_sales"
            ? Number(row.previous_net_sales) || 0
            : mode === "cm1"
              ? Number(row.previous_profit) || 0
              : Number(row.previous_cm2_profit) || (globalView ? Number(row.previous_profit) || 0 : 0);
        }
        return { row, currentValue, previousValue, chartValue: Math.abs(currentValue) };
      })
      .filter((item) => item.currentValue !== 0 || item.previousValue !== 0);
    if (!valid.length) return [];
    const existingOthers = valid.filter((item) => item.row.isOthers || nameKey(item.row.product_name) === "others");
    const products = valid.filter((item) => !item.row.isOthers && nameKey(item.row.product_name) !== "others");
    const rankValue = (item: typeof valid[number]) => mode === "cm2"
      ? item.currentValue > 0 ? item.currentValue : 0
      : Math.abs(item.currentValue);
    const sorted = [...products].sort((a, b) => rankValue(b) - rankValue(a) || b.chartValue - a.chartValue);
    const totalRankValue = sorted.reduce((sum, item) => sum + rankValue(item), 0) || 1;
    const totalChartValue = valid.reduce((sum, item) => sum + item.chartValue, 0);
    let cumulative = 0;
    let cutoff = 0;
    for (let index = 0; index < sorted.length; index += 1) {
      cumulative += rankValue(sorted[index]);
      cutoff = index + 1;
      if (cumulative / totalRankValue >= 0.8) break;
    }
    const keepCount = Math.min(sorted.length, Math.max(5, cutoff));
    const visible = sorted.slice(0, keepCount);
    const otherRows = [...sorted.slice(keepCount), ...existingOthers];
    const result = visible.map((item) => ({
      row: item.row,
      value: item.currentValue,
      previousValue: item.previousValue,
      chartValue: item.chartValue,
      pct: totalChartValue ? item.chartValue / totalChartValue * 100 : 0,
    }));
    if (otherRows.length) {
      const otherValue = otherRows.reduce((sum, item) => sum + item.currentValue, 0);
      const otherPreviousValue = otherRows.reduce((sum, item) => sum + item.previousValue, 0);
      const otherChartValue = otherRows.reduce((sum, item) => sum + item.chartValue, 0);
      result.push({
        row: { ...otherRows[0].row, sku: "OTHERS", product_name: "Others", isTotal: false, isOthers: true } as PnlRow,
        value: otherValue,
        previousValue: otherPreviousValue,
        chartValue: otherChartValue,
        pct: totalChartValue ? otherChartValue / totalChartValue * 100 : 0,
      });
    }
    return result;
  }, [chartRows, previousRows, valueKey, mode, globalView]);
  const cx = 90;
  const cy = 90;
  const radius = 64;
  let angle = -Math.PI / 2;
  const paths = slices.map((slice, index) => {
    const sweep = (slice.pct / 100) * Math.PI * 2;
    if (sweep > Math.PI * 1.999) return <Circle key={`${slice.row.sku}-${index}`} cx={cx} cy={cy} r={radius} fill={colors[index % colors.length]} onPress={() => setActiveSliceIndex(index)} />;
    const end = angle + sweep;
    const x1 = cx + radius * Math.cos(angle);
    const y1 = cy + radius * Math.sin(angle);
    const x2 = cx + radius * Math.cos(end);
    const y2 = cy + radius * Math.sin(end);
    const large = sweep > Math.PI ? 1 : 0;
    const path = `M ${cx} ${cy} L ${x1} ${y1} A ${radius} ${radius} 0 ${large} 1 ${x2} ${y2} Z`;
    angle = end;
    return <Path key={`${slice.row.sku}-${index}`} d={path} fill={colors[index % colors.length]} onPress={() => setActiveSliceIndex(index)} />;
  });
  const contributionRows = [slices.slice(0, 2), slices.slice(2, 4), slices.slice(4, 6)].filter((row) => row.length > 0);
  const total = slices.reduce((sum, slice) => sum + slice.chartValue, 0);
  const activeSlice = activeSliceIndex == null ? null : slices[activeSliceIndex] ?? null;
  const activeDelta = activeSlice
    ? mode === "net_sales" && pieRowsByMode?.net_sales && !activeSlice.row.isOthers && activeSlice.row.net_sales_delta_percentage != null
      ? activeSlice.row.net_sales_delta_percentage
      : activeSlice.previousValue === 0
        ? null
        : ((activeSlice.value - activeSlice.previousValue) / Math.abs(activeSlice.previousValue)) * 100
    : null;
  const activeDeltaColor = activeDelta == null
    ? COLORS.mutedText
    : activeDelta >= 0 ? COLORS.green : COLORS.red;
  let activeTooltipPosition = { left: 4, top: 4 };
  if (activeSlice && activeSliceIndex != null && pieAreaWidth > 0) {
    const startAngle = -Math.PI / 2 + slices.slice(0, activeSliceIndex).reduce((sum, slice) => sum + (slice.pct / 100) * Math.PI * 2, 0);
    const middleAngle = startAngle + (activeSlice.pct / 100) * Math.PI;
    const radialOffset = radius * 0.68 * (200 / 180);
    const anchorX = pieAreaWidth / 2 + Math.cos(middleAngle) * radialOffset;
    const anchorY = 100 + Math.sin(middleAngle) * radialOffset;
    activeTooltipPosition = {
      left: Math.max(4, Math.min(pieAreaWidth - 214, anchorX - 105)),
      top: Math.max(4, Math.min(144, anchorY - 30)),
    };
  }
  return (
    <View style={styles.contributionBody}>
      <View style={styles.contributionPieArea} onLayout={(event) => setPieAreaWidth(event.nativeEvent.layout.width)}>
        <View style={styles.contributionPie}>
          <Svg width={200} height={200} viewBox="0 0 180 180">
            {paths}
            {!total && <Circle cx={cx} cy={cy} r={radius} fill="#E8ECEA" />}
          </Svg>
        </View>
        {activeSlice && (
          <View pointerEvents="none" style={[styles.pieSliceTooltip, activeTooltipPosition]}>
            <Text style={styles.pieSliceTooltipTitle} numberOfLines={1}>{activeSlice.row.product_name}</Text>
            <View style={styles.pieSliceTooltipValueRow}>
              <View style={[styles.legendDot, { backgroundColor: colors[activeSliceIndex! % colors.length] }]} />
              <Text style={styles.pieSliceTooltipValue} numberOfLines={2}>
                {activeSlice.row.product_name}: {moneyText(Math.abs(activeSlice.value), currency)} ({Math.round(activeSlice.pct)}%)
                <Text style={[styles.pieSliceTooltipDelta, { color: activeDeltaColor }]}>
                  {activeDelta == null ? " (—)" : ` (${activeDelta > 0 ? "▲" : activeDelta < 0 ? "▼" : "■"} ${Math.abs(activeDelta).toFixed(2)}%)`}
                </Text>
              </Text>
            </View>
          </View>
        )}
      </View>
      <View style={styles.contributionGrid}>
        {contributionRows.map((row, rowIndex) => (
          <View key={`contribution-row-${rowIndex}`} style={styles.contributionGridRow}>
            {row.map((slice, columnIndex) => {
              const index = rowIndex * 2 + columnIndex;
              const apiDelta = mode === "net_sales" && pieRowsByMode?.net_sales
                ? slice.row.net_sales_delta_percentage
                : null;
              const delta = apiDelta != null ? apiDelta : slice.previousValue === 0 ? null : ((slice.value - slice.previousValue) / Math.abs(slice.previousValue)) * 100;
              const deltaLabel = delta == null ? "—" : `${delta > 0 ? "▲ " : delta < 0 ? "▼ " : "■ "}${Math.abs(delta).toFixed(2)}%`;
              return (
                <View style={styles.contributionTileCell} key={`${slice.row.sku}-${index}`}>
                  <View style={styles.contributionTile}>
                    <View style={styles.contributionTileNameRow}>
                      <View style={[styles.legendDot, { backgroundColor: colors[index % colors.length] }]} />
                      <Text style={styles.contributionTileName} numberOfLines={2}>{slice.row.product_name}</Text>
                    </View>
                    <Text style={styles.contributionTileValues} numberOfLines={1} adjustsFontSizeToFit>
                      {moneyText(Math.abs(slice.value), currency)} ({Math.round(slice.pct)}%) (<Text style={{ color: delta == null ? COLORS.mutedText : delta >= 0 ? COLORS.green : COLORS.red }}>{deltaLabel}</Text>)
                    </Text>
                  </View>
                </View>
              );
            })}
          </View>
        ))}
        {!slices.length && <Text style={styles.emptyText}>No product contribution data for this metric.</Text>}
      </View>
    </View>
  );
}

const styles = StyleSheet.create({
  contributionBody: { width: "100%", alignItems: "center" },
  contributionPieArea: { width: "100%", height: 200, position: "relative", alignItems: "center", marginBottom: 8 },
  contributionPie: { width: 200, height: 200, alignItems: "center", justifyContent: "center" },
  pieSliceTooltip: { position: "absolute", width: 210, zIndex: 5, borderWidth: 1, borderColor: "#E1E6E9", borderRadius: 7, backgroundColor: COLORS.white, paddingHorizontal: 8, paddingVertical: 6, shadowColor: "#0F172A", shadowOpacity: 0.16, shadowRadius: 5, shadowOffset: { width: 0, height: 2 }, elevation: 6 },
  pieSliceTooltipTitle: { color: "#414042", fontSize: 9, lineHeight: 12, fontWeight: "600", marginBottom: 2 },
  pieSliceTooltipValueRow: { flexDirection: "row", alignItems: "flex-start", gap: 5 },
  legendDot: { width: 7, height: 7, borderRadius: 4, flexShrink: 0 },
  pieSliceTooltipValue: { flex: 1, color: "#414042", fontSize: 8, lineHeight: 11 },
  pieSliceTooltipDelta: { fontWeight: "600" },
  contributionGrid: { width: "100%", gap: 4 },
  contributionGridRow: { width: "100%", flexDirection: "row", alignItems: "flex-start" },
  contributionTileCell: { width: "50%", paddingHorizontal: 4 },
  genericLegendGrid: {
    width: "100%",
    flexDirection: "row",
    flexWrap: "wrap",
    alignItems: "flex-start",
  },
  genericLegendItem: {
    width: "33.33%",
    paddingHorizontal: 4,
    marginBottom: 10,
  },
  contributionTile: { minHeight: 48, justifyContent: "center", alignItems: "center", paddingHorizontal: 3, paddingVertical: 3 },
  contributionTileNameRow: { flexDirection: "row", alignItems: "center", justifyContent: "center", gap: 4, minHeight: 20, alignSelf: "stretch" },
  contributionTileName: { flexShrink: 1, minWidth: 0, color: COLORS.charcoal, fontSize: 10, lineHeight: 13, fontWeight: "600", textAlign: "center" },
  contributionTileValues: { marginTop: 0, color: COLORS.darkText, fontSize: 8, lineHeight: 11, fontWeight: "600", textAlign: "center", alignSelf: "stretch" },
  emptyText: { color: COLORS.mutedText, fontSize: 12, textAlign: "center", paddingVertical: 20 },
});


function DataPieChart({
  data,
  currency,
  percentageBase,
}: DataPieChartProps) {
  const [activeSliceIndex, setActiveSliceIndex] = useState<number | null>(null);
  const [pieAreaWidth, setPieAreaWidth] = useState(0);

  const visibleData = data.filter((item) => item.value > 0);

  const total = visibleData.reduce((sum, item) => sum + item.value, 0);

  const cx = 90;
  const cy = 90;
  const radius = 64;

  let angle = -Math.PI / 2;

  const paths = visibleData.map((item, index) => {
    const sweep = total > 0
      ? (item.value / total) * Math.PI * 2
      : 0;

    if (sweep >= Math.PI * 1.999) {
      return (
        <Circle
          key={`${item.label}-${index}`}
          cx={cx}
          cy={cy}
          r={radius}
          fill={item.color}
          onPress={() => setActiveSliceIndex(index)}
        />
      );
    }

    const end = angle + sweep;

    const x1 = cx + radius * Math.cos(angle);
    const y1 = cy + radius * Math.sin(angle);
    const x2 = cx + radius * Math.cos(end);
    const y2 = cy + radius * Math.sin(end);

    const largeArc = sweep > Math.PI ? 1 : 0;

    const path = [
      `M ${cx} ${cy}`,
      `L ${x1} ${y1}`,
      `A ${radius} ${radius} 0 ${largeArc} 1 ${x2} ${y2}`,
      "Z",
    ].join(" ");

    angle = end;

    return (
      <Path
        key={`${item.label}-${index}`}
        d={path}
        fill={item.color}
        onPress={() => setActiveSliceIndex(index)}
      />
    );
  });

  const activeSlice =
    activeSliceIndex == null
      ? null
      : visibleData[activeSliceIndex] ?? null;

  const activePercentage = activeSlice
    ? percentageBase && percentageBase > 0
      ? (activeSlice.value / percentageBase) * 100
      : total > 0
        ? (activeSlice.value / total) * 100
        : 0
    : 0;

  const activeDelta = activeSlice
    ? activeSlice.previousValue == null ||
      activeSlice.previousValue === 0
      ? null
      : ((activeSlice.value - activeSlice.previousValue) /
        Math.abs(activeSlice.previousValue)) * 100
    : null;

  const activeDeltaColor =
    activeDelta == null
      ? COLORS.mutedText
      : activeDelta >= 0
        ? COLORS.green
        : COLORS.red;

  let activeTooltipPosition = { left: 4, top: 4 };

  if (activeSlice && activeSliceIndex != null && pieAreaWidth > 0) {
    const startAngle =
      -Math.PI / 2 +
      visibleData
        .slice(0, activeSliceIndex)
        .reduce(
          (sum, slice) =>
            sum + (slice.value / total) * Math.PI * 2,
          0
        );

    const middleAngle =
      startAngle + (activeSlice.value / total) * Math.PI;

    const radialOffset = radius * 0.68 * (200 / 180);

    const anchorX =
      pieAreaWidth / 2 +
      Math.cos(middleAngle) * radialOffset;

    const anchorY =
      100 + Math.sin(middleAngle) * radialOffset;

    activeTooltipPosition = {
      left: Math.max(
        4,
        Math.min(pieAreaWidth - 214, anchorX - 105)
      ),
      top: Math.max(4, Math.min(144, anchorY - 30)),
    };
  }

  const legendRows = [
    visibleData.slice(0, 2),
    visibleData.slice(2, 4),
    visibleData.slice(4, 6),
  ].filter((row) => row.length > 0);

  return (
    <View style={styles.contributionBody}>
      <View
        style={styles.contributionPieArea}
        onLayout={(event) =>
          setPieAreaWidth(event.nativeEvent.layout.width)
        }
      >
        <View style={styles.contributionPie}>
          <Svg width={200} height={200} viewBox="0 0 180 180">
            {paths}

            {!total && (
              <Circle
                cx={cx}
                cy={cy}
                r={radius}
                fill="#E8ECEA"
              />
            )}
          </Svg>
        </View>

        {activeSlice && (
          <View
            pointerEvents="none"
            style={[
              styles.pieSliceTooltip,
              activeTooltipPosition,
            ]}
          >
            <Text
              style={styles.pieSliceTooltipTitle}
              numberOfLines={1}
            >
              {activeSlice.label}
            </Text>

            <View style={styles.pieSliceTooltipValueRow}>
              <View
                style={[
                  styles.legendDot,
                  { backgroundColor: activeSlice.color },
                ]}
              />

              <Text
                style={styles.pieSliceTooltipValue}
                numberOfLines={2}
              >
                {activeSlice.label}:{" "}
                {moneyText(activeSlice.value, currency)}{" "}
                ({Math.round(activePercentage)}%)

                {activeSlice.previousValue !== undefined && (
                  <Text
                    style={[
                      styles.pieSliceTooltipDelta,
                      { color: activeDeltaColor },
                    ]}
                  >
                    {activeDelta == null
                      ? " (—)"
                      : ` (${activeDelta > 0 ? "▲" : activeDelta < 0 ? "▼" : "■"} ${Math.abs(activeDelta).toFixed(2)}%)`}
                  </Text>
                )}
              </Text>
            </View>
          </View>
        )}
      </View>

      <View style={styles.contributionGrid}>
        {legendRows.map((row, rowIndex) => (
          <View
            key={`data-legend-row-${rowIndex}`}
            style={styles.contributionGridRow}
          >
            {row.map((item, columnIndex) => {
              const index = rowIndex * 2 + columnIndex;

              const percentage =
                percentageBase && percentageBase > 0
                  ? (item.value / percentageBase) * 100
                  : total > 0
                    ? (item.value / total) * 100
                    : 0;

              const delta =
                item.previousValue == null ||
                  item.previousValue === 0
                  ? null
                  : ((item.value - item.previousValue) /
                    Math.abs(item.previousValue)) *
                  100;

              const deltaLabel =
                delta == null
                  ? "—"
                  : `${delta > 0 ? "▲ " : delta < 0 ? "▼ " : "■ "}${Math.abs(delta).toFixed(2)}%`;

              return (
                <View
                  key={`${item.label}-${index}`}
                  style={styles.contributionTileCell}
                >
                  <View style={styles.contributionTile}>
                    <View style={styles.contributionTileNameRow}>
                      <View
                        style={[
                          styles.legendDot,
                          { backgroundColor: item.color },
                        ]}
                      />

                      <Text
                        style={styles.contributionTileName}
                        numberOfLines={2}
                      >
                        {item.label}
                      </Text>
                    </View>

                    <Text
                      style={styles.contributionTileValues}
                      numberOfLines={1}
                      adjustsFontSizeToFit
                    >
                      {moneyText(item.value, currency)} ({Math.round(percentage)}%)
                      {item.previousValue !== undefined && (
                        <>
                          {" ("}
                          <Text
                            style={{
                              color:
                                delta == null
                                  ? COLORS.mutedText
                                  : delta >= 0
                                    ? COLORS.green
                                    : COLORS.red,
                            }}
                          >
                            {deltaLabel}
                          </Text>
                          {")"}
                        </>
                      )}
                    </Text>
                  </View>
                </View>
              );
            })}
          </View>
        ))}

        {!data.length && (
          <Text style={styles.emptyText}>
            No product contribution data for this metric.
          </Text>
        )}
      </View>
    </View>
  );
}

export default function PieChart(props: PieChartProps) {
  if ("data" in props) {
    return <DataPieChart {...props} />;
  }

  return <ContributionPieChart {...props} />;
}
