import React, { useMemo, useState } from "react";
import { ScrollView, Share, StyleSheet, TouchableOpacity, View, useWindowDimensions } from "react-native";
import Svg, { Circle, Line, Path, Rect, Text as SvgText } from "react-native-svg";
import { Ionicons } from "@expo/vector-icons";
import { Text } from "../typography";
import SegmentedToggle from "../ui/SegmentedToggle";
import { COLORS } from "../../constants/colors";
import type { PnlDashboardData, PnlRow } from "../../services/dashboard/pnlMapping";

type Props = { data: PnlDashboardData; loading: boolean; countryLabel: string };
type PieMode = "net_sales" | "cm1" | "cm2";
type SortKey = "net_sales" | "profit" | "cm2_profit" | "total_quantity";

const moneyText = (value: number, currency: PnlDashboardData["currency"]) => {
  const symbol = currency === "GBP" ? "£" : currency === "CAD" ? "CA$" : "$";
  return `${symbol}${Math.round(Number(value) || 0).toLocaleString("en-GB")}`;
};
const intText = (value: number) => Math.round(Number(value) || 0).toLocaleString("en-GB");
const pctText = (value: number) => `${Number(value || 0).toFixed(2)}%`;

const PNL_CHART_COLORS: Record<string, string> = {
  "Net Sales": "#75BBDA",
  COGS: "#FDD36F",
  "Marketplace Fees": "#B75A5A",
  "Tax & Credits": "#ED9F50",
  Advertisements: "#C49466",
  Others: "#3A8EA4",
  "CM1 Profit": "#7B9A6D",
  "CM2 Profit": "#B8C78C",
};

const EXPAND_DIAGONAL_PATH = "M21 3H13.5L16.5429 6.04289L13.2929 9.29289L14.7071 10.7071L17.9571 7.45711L21 10.5V3ZM3 21H10.5L7.45711 17.9571L10.7071 14.7071L9.29289 13.2929L6.04289 16.5429L3 13.5V21Z";
const COLLAPSE_DIAGONAL_PATH = "M20.5 11.0001H13V3.50008L16.0429 6.54297L19.2929 3.29297L20.7071 4.70718L17.4571 7.95718L20.5 11.0001ZM3.50008 13H11.0001V20.5L7.95718 17.4571L4.70718 20.7071L3.29297 19.2929L6.54297 16.0429L3.50008 13Z";

function DiagonalExpandIcon({ expanded, color }: { expanded: boolean; color: string }) {
  return (
    <Svg width={18} height={18} viewBox="0 0 24 24">
      <Path d={expanded ? COLLAPSE_DIAGONAL_PATH : EXPAND_DIAGONAL_PATH} fill={color} />
    </Svg>
  );
}

function PnlVerticalChart({ bars, currency, comparePrevious, currentLabel, previousLabel }: {
  bars: Array<{ label: string; current: number; previous: number }>;
  currency: PnlDashboardData["currency"];
  comparePrevious: boolean;
  currentLabel: string;
  previousLabel: string;
}) {
  const { width: screenWidth } = useWindowDimensions();
  const [selectedIndex, setSelectedIndex] = useState<number | null>(null);
  const width = Math.max(270, screenWidth - 68);
  const height = 245;
  const pad = { top: 14, right: 4, bottom: 45, left: 50 };
  const plotWidth = width - pad.left - pad.right;
  const plotHeight = height - pad.top - pad.bottom;
  const displayValue = (label: string, value: number) =>
    ["Tax & Credits", "Others", "Other Charges"].includes(label) ? Math.abs(value) : value;
  const shownValues = bars.flatMap((bar) => [displayValue(bar.label, bar.current), ...(comparePrevious ? [displayValue(bar.label, bar.previous)] : [])]);
  const maxPositive = Math.max(0, ...shownValues);
  const minNegative = Math.min(0, ...shownValues);
  const rawSpan = Math.max(1, maxPositive - minNegative);
  const roughStep = rawSpan / 5;
  const magnitude = 10 ** Math.floor(Math.log10(roughStep));
  const normalizedStep = roughStep / magnitude;
  const tickStep = (normalizedStep <= 1 ? 1 : normalizedStep <= 2 ? 2 : normalizedStep <= 5 ? 5 : 10) * magnitude;
  const domainMax = Math.max(tickStep, Math.ceil(maxPositive / tickStep) * tickStep);
  const domainMin = Math.floor(minNegative / tickStep) * tickStep;
  const domainSpan = Math.max(1, domainMax - domainMin);
  const yFor = (value: number) => pad.top + ((domainMax - value) / domainSpan) * plotHeight;
  const zeroY = yFor(0);
  const tickValues: number[] = [];
  for (let tick = domainMin; tick <= domainMax + tickStep / 2; tick += tickStep) tickValues.push(tick);
  const currencySymbol = currency === "GBP" ? "£" : currency === "CAD" ? "CA$" : "$";
  const formatAmount = (value: number) => Math.round(Number(value) || 0).toLocaleString("en-GB");
  const shortLabels: Record<string, string> = {
    "Net Sales": "Sales",
    COGS: "COGS",
    "Marketplace Fees": "Fees",
    "Tax & Credits": "Tax",
    Advertisements: "Ads",
    Others: "Other",
    "CM1 Profit": "CM1",
    "CM2 Profit": "CM2",
  };
  const groupWidth = plotWidth / Math.max(1, bars.length);
  const currentBarWidth = comparePrevious ? Math.min(10, groupWidth * 0.26) : Math.min(18, groupWidth * 0.48);
  const previousBarWidth = Math.min(9, groupWidth * 0.24);
  const barRect = (value: number, x: number, barWidth: number, key: string, color: string, opacity = 1) => {
    const valueY = yFor(value);
    const y = value >= 0 ? valueY : zeroY;
    const rectHeight = Math.max(1, Math.abs(zeroY - valueY));
    return <Rect key={key} x={x} y={y} width={barWidth} height={rectHeight} rx={2} fill={color} fillOpacity={opacity} />;
  };
  const selected = selectedIndex == null ? null : bars[selectedIndex];
  const selectedCenter = selectedIndex == null ? 0 : pad.left + groupWidth * (selectedIndex + 0.5);
  const tooltipWidth = Math.min(236, width - 12);
  const tooltipLeft = Math.max(6, Math.min(width - tooltipWidth - 6, selectedCenter - tooltipWidth / 2));
  const tooltipTop = selected ? Math.max(6, Math.min(height - 88, yFor(selected.current) - 82)) : 0;
  const selectedCurrent = selected ? displayValue(selected.label, selected.current) : 0;
  const selectedPrevious = selected ? displayValue(selected.label, selected.previous) : 0;
  const delta = selectedPrevious ? ((selectedCurrent - selectedPrevious) / selectedPrevious) * 100 : null;
  const inverseDelta = selected ? ["Marketplace Fees", "Advertisements"].includes(selected.label) : false;
  const deltaColor = delta == null ? COLORS.mutedText : (inverseDelta ? delta <= 0 : delta >= 0) ? COLORS.green : COLORS.red;

  return (
    <View style={styles.verticalChartWrap}>
      <View style={{ width, height, position: "relative" }}>
      <Svg width={width} height={height}>
        {tickValues.map((tick, index) => {
          const y = yFor(tick);
          return <React.Fragment key={`grid-${index}`}>
            <Line x1={pad.left} y1={y} x2={width - pad.right} y2={y} stroke={tick === 0 ? "#AEB8B3" : "#E6EBE8"} strokeWidth={tick === 0 ? 1.2 : 1} />
            <SvgText x={pad.left - 5} y={y + 3} textAnchor="end" fontSize={8} fill="#7B8580">{Math.round(tick).toLocaleString("en-GB")}</SvgText>
          </React.Fragment>;
        })}
        <SvgText x={10} y={pad.top + plotHeight / 2} textAnchor="middle" fontSize={8} letterSpacing={-0.35} fill="#68736E" rotation={-90} originX={10} originY={pad.top + plotHeight / 2}>{`Amount (${currencySymbol})`}</SvgText>
        {bars.map((bar, index) => {
          const center = pad.left + groupWidth * (index + 0.5);
          const color = PNL_CHART_COLORS[bar.label] ?? "#75BBDA";
          return <React.Fragment key={bar.label}>
            {comparePrevious && barRect(displayValue(bar.label, bar.previous), center - previousBarWidth - 1, previousBarWidth, `${bar.label}-previous`, color, 0.38)}
            {barRect(displayValue(bar.label, bar.current), center + (comparePrevious ? 1 : -currentBarWidth / 2), currentBarWidth, `${bar.label}-current`, color)}
            <SvgText x={center} y={height - 25} textAnchor="middle" fontSize={8} fill="#5D6963">{shortLabels[bar.label] ?? bar.label}</SvgText>
            <Rect x={pad.left + groupWidth * index} y={pad.top} width={groupWidth} height={plotHeight} fill="transparent" onPress={() => setSelectedIndex((active) => active === index ? null : index)} />
          </React.Fragment>;
        })}
      </Svg>
      {selected && (
        <View pointerEvents="none" style={[styles.pnlChartTooltip, { width: tooltipWidth, left: tooltipLeft, top: tooltipTop }]}>
          <Text style={styles.pnlChartTooltipTitle}>{selected.label}</Text>
          <View style={styles.pnlChartTooltipRow}>
            <View style={[styles.pnlChartTooltipSwatch, { backgroundColor: `${PNL_CHART_COLORS[selected.label] ?? "#75BBDA"}66`, borderColor: PNL_CHART_COLORS[selected.label] ?? "#75BBDA" }]} />
            <Text style={styles.pnlChartTooltipText} numberOfLines={1}>{previousLabel} - Amount ({currencySymbol}): {formatAmount(selectedPrevious)}</Text>
          </View>
          <View style={styles.pnlChartTooltipRow}>
            <View style={[styles.pnlChartTooltipSwatch, { backgroundColor: PNL_CHART_COLORS[selected.label] ?? "#75BBDA", borderColor: PNL_CHART_COLORS[selected.label] ?? "#75BBDA" }]} />
            <Text style={styles.pnlChartTooltipText} numberOfLines={1}>{currentLabel} - Amount ({currencySymbol}): {formatAmount(selectedCurrent)}</Text>
            {delta != null && <Text style={[styles.pnlChartTooltipDelta, { color: deltaColor }]}>{delta >= 0 ? "▲" : "▼"} {Math.abs(delta).toFixed(2)}%</Text>}
          </View>
        </View>
      )}
      </View>
      {/* {comparePrevious && (
        <View style={styles.chartLegend}>
          <View style={styles.chartLegendItem}><View style={[styles.chartLegendSwatch, { backgroundColor: "#75BBDA" }]} /><Text style={styles.chartLegendText}>{currentLabel}</Text></View>
          <View style={styles.chartLegendItem}><View style={[styles.chartLegendSwatch, { backgroundColor: "#AEB8B3" }]} /><Text style={styles.chartLegendText}>Previous period</Text></View>
        </View>
      )} */}
    </View>
  );
}

const addRows = (rows: PnlRow[]): PnlRow => {
  const sum = (key: keyof PnlRow) => rows.reduce((n, row) => n + (Number(row[key]) || 0), 0);
  const netSales = sum("net_sales");
  const profit = sum("profit");
  const cm2 = sum("cm2_profit");
  const quantity = sum("total_quantity");
  return {
    sku: "TOTAL",
    product_name: "Total",
    quantity: sum("quantity"),
    return_quantity: sum("return_quantity"),
    total_quantity: quantity,
    asp: quantity ? netSales / quantity : 0,
    gross_sales: sum("gross_sales"),
    refund_sales: sum("refund_sales"),
    net_sales: netSales,
    promotional_rebates: sum("promotional_rebates"),
    promotional_rebates_percentage: netSales ? Math.abs(sum("promotional_rebates")) / Math.abs(netSales) * 100 : 0,
    cogs: sum("cogs"),
    fba_fees: sum("fba_fees"),
    selling_fees: sum("selling_fees"),
    marketplace_fees: sum("marketplace_fees"),
    tax: sum("tax"),
    credits: sum("credits"),
    tax_and_credits: sum("tax_and_credits"),
    other_transactions: sum("other_transactions"),
    misc_transaction: sum("misc_transaction"),
    product_spend: sum("product_spend"),
    display_spend: sum("display_spend"),
    brand_spend: sum("brand_spend"),
    ads_spend: sum("ads_spend"),
    acos: netSales ? Math.abs(sum("ads_spend")) / Math.abs(netSales) * 100 : 0,
    profit,
    cm1_profit_per: netSales ? profit / netSales * 100 : 0,
    cm1_profit_per_unit: quantity ? profit / quantity : 0,
    cm2_profit: cm2,
    cm2_profit_per: netSales ? cm2 / netSales * 100 : 0,
    cm2_profit_per_unit: quantity ? cm2 / quantity : 0,
    platform_fee: sum("platform_fee"),
    platform_fee_inventory_storage: sum("platform_fee_inventory_storage"),
    lost_total: sum("lost_total"),
    debt_payment: sum("debt_payment"),
    disbursement: sum("disbursement"),
    isTotal: true,
  };
};

function getTotal(rows: PnlRow[]) {
  return rows.find((row) => row.isTotal || row.sku.toUpperCase() === "TOTAL" || row.sku.toUpperCase() === "GRAND_TOTAL") ?? addRows(rows);
}

function makeOthers(rows: PnlRow[]): PnlRow {
  const row = addRows(rows);
  return { ...row, sku: "OTHERS", product_name: "Others", isTotal: false, isOthers: true };
}

function PieChart({ rows, previousRows, mode, currency, pieRowsByMode, globalView }: {
  rows: PnlRow[];
  previousRows: PnlRow[];
  mode: PieMode;
  currency: PnlDashboardData["currency"];
  pieRowsByMode?: PnlDashboardData["pieRowsByMode"];
  globalView: boolean;
}) {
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
        row: makeOthers(otherRows.map((item) => item.row)),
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

function BreakdownRow({ row, currency, expanded, onToggle, hideSku, indexLabel }: { row: PnlRow; currency: PnlDashboardData["currency"]; expanded: boolean; onToggle: () => void; hideSku: boolean; indexLabel: string }) {
  const totalLike = row.isTotal || row.isOthers;
  const Metric = ({ label, value }: { label: string; value: string }) => (
    <View style={styles.detailMetric}>
      <Text style={styles.detailLabel}>{label}</Text>
      <Text style={styles.detailValue}>{value}</Text>
    </View>
  );
  return (
    <View style={[styles.productCard, totalLike && styles.totalCard]}>
      <TouchableOpacity accessibilityRole="button" accessibilityState={{ expanded }} onPress={onToggle} style={styles.productTop}>
        <View style={styles.productTitleBox}>
          <View style={[styles.productIndex, totalLike && styles.totalIndex]}><Text style={styles.productIndexText}>{row.isTotal ? "Σ" : row.isOthers ? "+" : indexLabel}</Text></View>
          <View style={{ flex: 1, minWidth: 0 }}>
            <Text style={[styles.productName, totalLike && styles.totalText]} numberOfLines={2}>{row.product_name}</Text>
            {!hideSku && row.sku && !totalLike && <Text style={styles.productSku} numberOfLines={1}>{row.sku}</Text>}
          </View>
          <Ionicons name={expanded ? "chevron-up" : "chevron-down"} size={17} color={COLORS.mutedText} />
        </View>
        <View style={styles.productHighlights}>
          <View style={styles.productHighlight}><Text style={styles.highlightLabel}>Net Sales</Text><Text style={styles.highlightValue}>{moneyText(row.net_sales, currency)}</Text></View>
          <View style={styles.productHighlight}><Text style={styles.highlightLabel}>CM1</Text><Text style={[styles.highlightValue, row.profit < 0 && styles.negativeValue]}>{moneyText(row.profit, currency)}</Text></View>
          <View style={styles.productHighlight}><Text style={styles.highlightLabel}>CM2</Text><Text style={[styles.highlightValue, row.cm2_profit < 0 && styles.negativeValue]}>{moneyText(row.cm2_profit, currency)}</Text></View>
        </View>
      </TouchableOpacity>
      {!expanded && (
        <View style={styles.productMeta}>
          <Text style={styles.productMetaText}>{intText(row.total_quantity)} net units</Text>
          <Text style={styles.productMetaText}>ASP {moneyText(row.asp, currency)}</Text>
          {row.previous_net_sales != null && <Text style={styles.productMetaText}>vs prior {moneyText(row.previous_net_sales, currency)}</Text>}
        </View>
      )}
      {expanded && (
        <View style={styles.detailGroups}>
          <View style={styles.detailGroup}>
            <Text style={styles.detailGroupTitle}>Quantity & Sales</Text>
            <View style={styles.detailGrid}>
              <Metric label="Units sold" value={intText(row.quantity)} />
              <Metric label="Returns" value={intText(row.return_quantity)} />
              <Metric label="Net units" value={intText(row.total_quantity)} />
              <Metric label="ASP" value={moneyText(row.asp, currency)} />
              <Metric label="Gross sales" value={moneyText(row.gross_sales, currency)} />
              <Metric label="Refund sales" value={moneyText(row.refund_sales, currency)} />
              <Metric label="Net sales" value={moneyText(row.net_sales, currency)} />
              <Metric label="COGS" value={moneyText(row.cogs, currency)} />
            </View>
          </View>
          <View style={styles.detailGroup}>
            <Text style={styles.detailGroupTitle}>Promotions & Fees</Text>
            <View style={styles.detailGrid}>
              <Metric label="Promotions" value={moneyText(row.promotional_rebates, currency)} />
              <Metric label="Promotions %" value={pctText(row.promotional_rebates_percentage)} />
              <Metric label="Selling fees" value={moneyText(row.selling_fees, currency)} />
              <Metric label="FBA fees" value={moneyText(row.fba_fees, currency)} />
              <Metric label="Marketplace fees" value={moneyText(row.marketplace_fees, currency)} />
              <Metric label="Other transactions" value={moneyText(row.other_transactions, currency)} />
              <Metric label="Net taxes" value={moneyText(row.tax, currency)} />
              <Metric label="Net credits" value={moneyText(row.credits, currency)} />
              <Metric label="Tax & credits" value={moneyText(row.tax_and_credits, currency)} />
            </View>
          </View>
          <View style={styles.detailGroup}>
            <Text style={styles.detailGroupTitle}>Profit & Advertising</Text>
            <View style={styles.detailGrid}>
              <Metric label="CM1 profit" value={moneyText(row.profit, currency)} />
              <Metric label="CM1 margin" value={pctText(row.cm1_profit_per)} />
              <Metric label="CM1 per unit" value={moneyText(row.cm1_profit_per_unit, currency)} />
              <Metric label="Sponsored Products" value={moneyText(row.product_spend, currency)} />
              <Metric label="Sponsored Display" value={moneyText(row.display_spend, currency)} />
              <Metric label="Sponsored Brands" value={moneyText(row.brand_spend, currency)} />
              <Metric label="Ads total" value={moneyText(row.ads_spend, currency)} />
              <Metric label="ACoS" value={pctText(row.acos)} />
              <Metric label="CM2 profit" value={moneyText(row.cm2_profit, currency)} />
              <Metric label="CM2 margin" value={pctText(row.cm2_profit_per)} />
              <Metric label="CM2 per unit" value={moneyText(row.cm2_profit_per_unit, currency)} />
              <Metric label="Other charges" value={moneyText(row.platform_fee, currency)} />
              <Metric label="Storage fees" value={moneyText(row.platform_fee_inventory_storage, currency)} />
              <Metric label="Lost inventory" value={moneyText(row.lost_total, currency)} />
              <Metric label="Debt payment" value={moneyText(row.debt_payment, currency)} />
              <Metric label="Disbursement" value={moneyText(row.disbursement, currency)} />
            </View>
          </View>
        </View>
      )}
    </View>
  );
}

export default function PnlBreakdown({ data, loading, countryLabel }: Props) {
  const [showAll, setShowAll] = useState(false);
  const [expandAll, setExpandAll] = useState(false);
  const [expandedRows, setExpandedRows] = useState<Record<string, boolean>>({});
  const [sort, setSort] = useState<SortKey>("net_sales");
  const [sortDirection, setSortDirection] = useState<"asc" | "desc">("desc");
  const [comparePrevious, setComparePrevious] = useState(false);
  const [pieMode, setPieMode] = useState<PieMode>("net_sales");
  const allRows = data.rows.filter((row) => !row.isTotal && !["total", "grand total"].includes(row.product_name.toLowerCase()));
  const total = getTotal(data.rows);
  const previousTotal = getTotal(data.previousRows);
  const periodLabel = data.comparisonPeriod === "last30" ? "Last 30 days" : `${data.monthLabel} MTD`;
  const currentChartValue = (label: string, fallback: number) => data.chartCurrentValues?.[label] ?? fallback;
  const previousChartValue = (label: string, fallback: number) => data.chartPreviousValues?.[label] ?? fallback;
  const sorted = [...allRows].sort((a, b) => (Number(b[sort]) - Number(a[sort])) * (sortDirection === "desc" ? 1 : -1));
  const visibleRows = useMemo(() => {
    if (showAll || sorted.length <= 9) return sorted;
    const top = sorted.slice(0, 9);
    const rest = sorted.slice(9);
    return rest.length ? [...top, makeOthers(rest)] : top;
  }, [showAll, sorted]);
  const displayRows = [...visibleRows, total];
  const barValues: Array<{ label: string; current: number; previous: number }> = [
    { label: "Net Sales", current: currentChartValue("Net Sales", total.net_sales), previous: previousChartValue("Net Sales", previousTotal.net_sales) },
    { label: "COGS", current: currentChartValue("COGS", total.cogs), previous: previousChartValue("COGS", previousTotal.cogs) },
    { label: "Marketplace Fees", current: total.marketplace_fees, previous: previousChartValue("Marketplace Fees", previousTotal.marketplace_fees) },
    { label: "Tax & Credits", current: currentChartValue("Tax & Credits", total.tax_and_credits), previous: previousChartValue("Tax & Credits", previousTotal.tax_and_credits) },
    { label: "CM1 Profit", current: currentChartValue("CM1 Profit", total.profit), previous: previousChartValue("CM1 Profit", previousTotal.profit) },
    { label: "Advertisements", current: currentChartValue("Advertisements", total.ads_spend), previous: previousChartValue("Advertisements", previousTotal.ads_spend) },
    { label: "Others", current: currentChartValue("Others", total.platform_fee ?? total.other_transactions), previous: previousChartValue("Others", previousTotal.platform_fee ?? previousTotal.other_transactions) },
    { label: "CM2 Profit", current: currentChartValue("CM2 Profit", total.cm2_profit), previous: previousChartValue("CM2 Profit", previousTotal.cm2_profit) },
  ];
  const sortOptions: Array<{ value: SortKey; label: string }> = [
    { value: "net_sales", label: "Net Sales" },
    { value: "profit", label: "CM1" },
    { value: "cm2_profit", label: "CM2" },
    { value: "total_quantity", label: "Units" },
  ];
  const keyOf = (row: PnlRow, index: number) => row.isTotal ? "TOTAL" : row.isOthers ? "OTHERS" : row.sku || `${row.product_name}-${index}`;
  const empty = data.rows.length === 0;
  const exportCsv = () => {
    const columns: Array<[string, keyof PnlRow]> = [
      ["SKU", "sku"], ["Product Name", "product_name"], ["Units Sold", "quantity"], ["Returns", "return_quantity"], ["Net Units Sold", "total_quantity"],
      ["ASP", "asp"], ["Gross Sales", "gross_sales"], ["Refund Sales", "refund_sales"], ["Net Sales", "net_sales"], ["Promotions", "promotional_rebates"],
      ["Promotions %", "promotional_rebates_percentage"], ["COGS", "cogs"], ["Selling Fees", "selling_fees"], ["FBA Fees", "fba_fees"], ["Marketplace Fees", "marketplace_fees"],
      ["Net Taxes", "tax"], ["Net Credits", "credits"], ["Tax & Credits", "tax_and_credits"], ["Other Transactions", "other_transactions"],
      ["Sponsored Products", "product_spend"], ["Sponsored Display", "display_spend"], ["Sponsored Brands", "brand_spend"], ["Ads Spend", "ads_spend"], ["ACoS", "acos"],
      ["CM1 Profit", "profit"], ["CM1 Margin %", "cm1_profit_per"], ["CM1 per Unit", "cm1_profit_per_unit"], ["CM2 Profit", "cm2_profit"], ["CM2 Margin %", "cm2_profit_per"],
      ["CM2 per Unit", "cm2_profit_per_unit"], ["Other Charges", "platform_fee"], ["Storage Fees", "platform_fee_inventory_storage"], ["Lost Inventory", "lost_total"],
      ["Debt Payment", "debt_payment"], ["Disbursement", "disbursement"],
    ];
    const escape = (value: unknown) => `"${String(value ?? "").replace(/"/g, '""')}"`;
    const csv = [columns.map(([label]) => escape(label)).join(","), ...[...allRows, total].map((row) => columns.map(([, key]) => escape(row[key])).join(","))].join("\n");
    void Share.share({ title: `P&L Breakdown · ${countryLabel}`, message: csv });
  };

  return (
    <>
      <View style={styles.sectionCard}>
        <View style={styles.sectionHeading}>
          <View style={{ flex: 1 }}><Text style={styles.sectionTitle}>{data.comparisonPeriod === "last30" ? "Last 30 Days P&L" : "MTD P&L"}</Text>
          {/* <Text style={styles.sectionSubtitle}>{countryLabel} · {periodLabel} · {data.currency}</Text> */}
          </View>
          <TouchableOpacity
            accessibilityRole="button"
            accessibilityLabel={comparePrevious ? "Collapse P&L graph" : "Expand P&L graph to show previous period"}
            accessibilityState={{ expanded: comparePrevious }}
            onPress={() => setComparePrevious((value) => !value)}
            style={styles.expandButton}
          >
            <DiagonalExpandIcon expanded={comparePrevious} color={comparePrevious ? COLORS.green : COLORS.charcoal} />
          </TouchableOpacity>
        </View>
        {loading && !data.rows.length ? <Text style={styles.emptyText}>Loading P&L data…</Text> : (
          <PnlVerticalChart
            bars={barValues}
            currency={data.currency}
            comparePrevious={comparePrevious}
            currentLabel={data.comparisonPeriod === "last30" ? "Current 30 days" : `${data.monthLabel} MTD`}
            previousLabel={data.comparisonPeriod === "last30" ? "Previous 30 days" : "Previous MTD"}
          />
        )}
      </View>

      <View style={styles.sectionCard}>
        <View style={styles.sectionHeading}>
          <View style={{ flex: 1, minWidth: 0 }}><Text style={styles.sectionTitle} numberOfLines={1}>{pieMode === "net_sales" ? "Sales Breakdown" : pieMode === "cm1" ? "CM1 Breakdown" : "CM2 Breakdown"}</Text></View>
          <SegmentedToggle compact value={pieMode} options={[
            { value: "net_sales", label: "Net Sales" },
            { value: "cm1", label: "CM1" },
            { value: "cm2", label: "CM2" },
          ]} onChange={setPieMode} />
        </View>
        <PieChart
          rows={allRows}
          previousRows={data.previousRows}
          mode={pieMode}
          currency={data.currency}
          pieRowsByMode={data.pieRowsByMode}
          globalView={countryLabel.toLowerCase() === "global"}
        />
      </View>

      <View style={styles.sectionCard}>
        <View style={styles.tableHeading}>
          <View style={{ flex: 1 }}><Text style={styles.sectionTitle}>P&L Productwise Breakdown</Text><Text style={styles.sectionSubtitle}>({data.currency}) · {countryLabel} · {periodLabel}</Text></View>
          <TouchableOpacity onPress={exportCsv} style={styles.expandButton} accessibilityRole="button" accessibilityLabel="Export P&L as CSV">
            <Ionicons name="download-outline" size={18} color={COLORS.charcoal} />
          </TouchableOpacity>
          <TouchableOpacity onPress={() => { const next = !expandAll; setExpandAll(next); setShowAll(next); setExpandedRows({}); }} style={styles.expandButton} accessibilityRole="button" accessibilityLabel={expandAll ? "Collapse all products and metrics" : "Expand all products and metrics"}>
            <Ionicons name={expandAll ? "contract-outline" : "expand-outline"} size={18} color={COLORS.charcoal} />
          </TouchableOpacity>
        </View>
        <View style={styles.tableTools}>
          <ScrollView horizontal showsHorizontalScrollIndicator={false} contentContainerStyle={styles.sortToggleList}>
            {sortOptions.map((option) => (
              <TouchableOpacity key={option.value} onPress={() => {
                if (sort === option.value) setSortDirection((direction) => direction === "desc" ? "asc" : "desc");
                else { setSort(option.value); setSortDirection("desc"); }
              }} style={[styles.sortChip, sort === option.value && styles.sortChipActive]}>
                <Text style={[styles.sortChipText, sort === option.value && styles.sortChipTextActive]}>{option.label}{sort === option.value ? (sortDirection === "desc" ? " ↓" : " ↑") : ""}</Text>
              </TouchableOpacity>
            ))}
          </ScrollView>
          <TouchableOpacity onPress={() => setShowAll((value) => !value)} style={styles.showAllButton}>
            <Text style={styles.showAllText}>{showAll ? "Top 9" : "Show all"}</Text>
            <Ionicons name={showAll ? "chevron-up" : "chevron-down"} size={14} color={COLORS.green} />
          </TouchableOpacity>
        </View>
        {loading && empty ? <Text style={styles.emptyText}>Loading productwise P&L…</Text> : empty ? <Text style={styles.emptyText}>No P&L product data is available in this saved dashboard.</Text> : (
          <View style={styles.productList}>
            {displayRows.map((row, index) => {
              const key = keyOf(row, index);
              const expanded = expandAll || Boolean(expandedRows[key]);
              return <BreakdownRow key={key} row={row} currency={data.currency} expanded={expanded} hideSku={countryLabel === "Global"} indexLabel={String(index + 1)} onToggle={() => setExpandedRows((current) => ({ ...current, [key]: !current[key] }))} />;
            })}
          </View>
        )}
        {!empty && sorted.length > 9 && (
          <Text style={styles.tableFootnote}>{showAll ? `Showing all ${intText(sorted.length)} products` : "Showing the top 9 products and the combined remainder, as in the Web dashboard."}</Text>
        )}
      </View>
    </>
  );
}

const styles = StyleSheet.create({
  sectionCard: { marginBottom: 12, padding: 14, borderRadius: 16, backgroundColor: COLORS.white, borderWidth: 1, borderColor: COLORS.lightGray, shadowColor: "#25332E", shadowOpacity: 0.05, shadowRadius: 6, shadowOffset: { width: 0, height: 2 }, elevation: 2 },
  sectionHeading: { flexDirection: "row", alignItems: "center", justifyContent: "space-between", gap: 9, marginBottom: 13 },
  sectionTitle: { fontSize: 17, lineHeight: 22, fontWeight: "700", color: COLORS.darkText },
  sectionSubtitle: { marginTop: 2, color: COLORS.mutedText, fontSize: 11 },
  negativeValue: { color: COLORS.red },
  verticalChartWrap: { alignItems: "center", width: "100%" },
  pnlChartTooltip: { position: "absolute", zIndex: 2, borderWidth: 1, borderColor: "#E1E6E9", borderRadius: 7, backgroundColor: COLORS.white, paddingHorizontal: 8, paddingVertical: 6, shadowColor: "#0F172A", shadowOpacity: 0.14, shadowRadius: 5, shadowOffset: { width: 0, height: 2 }, elevation: 5 },
  pnlChartTooltipTitle: { color: "#414042", fontSize: 10, lineHeight: 13, fontWeight: "600", marginBottom: 3 },
  pnlChartTooltipRow: { flexDirection: "row", alignItems: "center", gap: 4, minHeight: 14 },
  pnlChartTooltipSwatch: { width: 8, height: 8, borderWidth: 1, borderRadius: 1 },
  pnlChartTooltipText: { color: "#414042", fontSize: 9, lineHeight: 13, flexShrink: 1 },
  pnlChartTooltipDelta: { flexShrink: 0, fontSize: 9, lineHeight: 13, fontWeight: "600" },
  chartLegend: { flexDirection: "row", alignItems: "center", justifyContent: "center", gap: 16, marginTop: -2 },
  chartLegendItem: { flexDirection: "row", alignItems: "center", gap: 5 },
  chartLegendSwatch: { width: 9, height: 9, borderRadius: 2 },
  chartLegendText: { color: COLORS.mutedText, fontSize: 9 },
  contributionBody: { width: "100%", alignItems: "center" },
  contributionPieArea: { width: "100%", height: 200, position: "relative", alignItems: "center", marginBottom: 8 },
  contributionPie: { width: 200, height: 200, alignItems: "center", justifyContent: "center" },
  pieSliceTooltip: { position: "absolute", width: 210, zIndex: 5, borderWidth: 1, borderColor: "#E1E6E9", borderRadius: 7, backgroundColor: COLORS.white, paddingHorizontal: 8, paddingVertical: 6, shadowColor: "#0F172A", shadowOpacity: 0.16, shadowRadius: 5, shadowOffset: { width: 0, height: 2 }, elevation: 6 },
  pieSliceTooltipTitle: { color: "#414042", fontSize: 9, lineHeight: 12, fontWeight: "600", marginBottom: 2 },
  pieSliceTooltipValueRow: { flexDirection: "row", alignItems: "flex-start", gap: 5 },
  pieSliceTooltipValue: { flex: 1, color: "#414042", fontSize: 8, lineHeight: 11 },
  pieSliceTooltipDelta: { fontWeight: "600" },
  contributionGrid: { width: "100%", gap: 4 },
  contributionGridRow: { width: "100%", flexDirection: "row", alignItems: "flex-start" },
  contributionTileCell: { width: "50%", paddingHorizontal: 4 },
  contributionTile: { minHeight: 48, justifyContent: "center", alignItems: "center", paddingHorizontal: 3, paddingVertical: 3 },
  contributionTileNameRow: { flexDirection: "row", alignItems: "center", justifyContent: "center", gap: 4, minHeight: 20, alignSelf: "stretch" },
  contributionTileName: { flexShrink: 1, minWidth: 0, color: COLORS.charcoal, fontSize: 10, lineHeight: 13, fontWeight: "600", textAlign: "center" },
  contributionTileValues: { marginTop: 0, color: COLORS.darkText, fontSize: 8, lineHeight: 11, fontWeight: "600", textAlign: "center", alignSelf: "stretch" },
  legendDot: { width: 7, height: 7, borderRadius: 4, flexShrink: 0 },
                          tableHeading: { flexDirection: "row", alignItems: "center", gap: 8 },
  expandButton: { width: 34, height: 34, alignItems: "center", justifyContent: "center", borderWidth: 1, borderColor: COLORS.lightGray, borderRadius: 8 },
  tableTools: { flexDirection: "row", alignItems: "center", gap: 6, marginTop: 12, marginBottom: 11 },
  sortToggleList: { flexDirection: "row", gap: 5, paddingRight: 2 },
  sortChip: { paddingVertical: 6, paddingHorizontal: 9, borderRadius: 16, borderWidth: 1, borderColor: COLORS.lightGray },
  sortChipActive: { backgroundColor: COLORS.green, borderColor: COLORS.green },
  sortChipText: { color: COLORS.charcoal, fontSize: 10 },
  sortChipTextActive: { color: COLORS.white, fontWeight: "700" },
  showAllButton: { flexDirection: "row", alignItems: "center", gap: 3, paddingHorizontal: 4 },
  showAllText: { color: COLORS.green, fontSize: 10, fontWeight: "700" },
  productList: { gap: 8 },
  productCard: { borderWidth: 1, borderColor: COLORS.lightGray, borderRadius: 12, backgroundColor: COLORS.white, overflow: "hidden" },
  totalCard: { borderColor: "#B6D4C8", backgroundColor: "#F7FBF9" },
  productTop: { paddingHorizontal: 10, paddingTop: 10, paddingBottom: 8 },
  productTitleBox: { flexDirection: "row", alignItems: "center", gap: 7 },
  productIndex: { width: 22, height: 22, borderRadius: 11, alignItems: "center", justifyContent: "center", backgroundColor: "#EEF3F1" },
  totalIndex: { backgroundColor: COLORS.green },
  productIndexText: { color: COLORS.darkText, fontSize: 10, fontWeight: "700" },
  productName: { color: COLORS.darkText, fontSize: 12, fontWeight: "700" },
  totalText: { color: COLORS.green },
  productSku: { marginTop: 2, color: COLORS.mutedText, fontSize: 9 },
  productHighlights: { flexDirection: "row", justifyContent: "space-between", gap: 6, paddingTop: 10 },
  productHighlight: { flex: 1 },
  highlightLabel: { color: COLORS.mutedText, fontSize: 9 },
  highlightValue: { color: COLORS.darkText, marginTop: 3, fontSize: 11, fontWeight: "700" },
  productMeta: { flexDirection: "row", flexWrap: "wrap", gap: 8, paddingHorizontal: 10, paddingBottom: 9 },
  productMetaText: { color: COLORS.mutedText, fontSize: 9 },
  detailGroups: { borderTopWidth: 1, borderColor: COLORS.lightGray, paddingHorizontal: 10, paddingBottom: 8 },
  detailGroup: { paddingTop: 9 },
  detailGroupTitle: { color: COLORS.darkText, fontSize: 10, fontWeight: "700", marginBottom: 6 },
  detailGrid: { flexDirection: "row", flexWrap: "wrap", rowGap: 8 },
  detailMetric: { width: "50%", paddingRight: 5 },
  detailLabel: { color: COLORS.mutedText, fontSize: 9 },
  detailValue: { marginTop: 2, color: COLORS.charcoal, fontSize: 10, fontWeight: "600" },
  tableFootnote: { marginTop: 9, color: COLORS.mutedText, fontSize: 10, textAlign: "center" },
  emptyText: { color: COLORS.mutedText, fontSize: 12, textAlign: "center", paddingVertical: 20 },
});
