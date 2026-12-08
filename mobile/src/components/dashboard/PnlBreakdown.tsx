import React, { useMemo, useState } from "react";
import { ScrollView, Share, StyleSheet, TouchableOpacity, View } from "react-native";
import Svg, { Circle, Path, Text as SvgText } from "react-native-svg";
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

function DonutChart({ rows, mode, currency }: { rows: PnlRow[]; mode: PieMode; currency: PnlDashboardData["currency"] }) {
  const colors = ["#5EA68E", "#ED9F50", "#75BBDA", "#B75A5A", "#C49466", "#B8C78C", "#3A8EA4"];
  const valueKey: keyof PnlRow = mode === "net_sales" ? "net_sales" : mode === "cm1" ? "profit" : "cm2_profit";
  const slices = useMemo(() => {
    const valid = rows.filter((row) => !row.isTotal && !row.isOthers && row.product_name && Number(row[valueKey]) !== 0);
    const sorted = [...valid].sort((a, b) => Math.abs(Number(b[valueKey])) - Math.abs(Number(a[valueKey])));
    const positiveTotal = sorted.reduce((sum, row) => sum + Math.abs(Number(row[valueKey])), 0);
    if (!positiveTotal) return [];
    let cumulative = 0;
    const visible: PnlRow[] = [];
    const otherRows: PnlRow[] = [];
    sorted.forEach((row, index) => {
      if (index < 5 || cumulative < positiveTotal * 0.8) {
        visible.push(row);
        cumulative += Math.abs(Number(row[valueKey]));
      } else otherRows.push(row);
    });
    if (otherRows.length) visible.push(makeOthers(otherRows));
    return visible.map((row) => ({ row, value: Math.abs(Number(row[valueKey])), pct: Math.abs(Number(row[valueKey])) / positiveTotal * 100 }));
  }, [rows, valueKey]);
  const cx = 90;
  const cy = 90;
  const radius = 64;
  const inner = 39;
  let angle = -Math.PI / 2;
  const paths = slices.map((slice, index) => {
    const sweep = (slice.pct / 100) * Math.PI * 2;
    if (sweep > Math.PI * 1.999) return <Circle key={`${slice.row.sku}-${index}`} cx={cx} cy={cy} r={radius} fill={colors[index % colors.length]} />;
    const end = angle + sweep;
    const x1 = cx + radius * Math.cos(angle);
    const y1 = cy + radius * Math.sin(angle);
    const x2 = cx + radius * Math.cos(end);
    const y2 = cy + radius * Math.sin(end);
    const ix2 = cx + inner * Math.cos(end);
    const iy2 = cy + inner * Math.sin(end);
    const ix1 = cx + inner * Math.cos(angle);
    const iy1 = cy + inner * Math.sin(angle);
    const large = sweep > Math.PI ? 1 : 0;
    const path = `M ${x1} ${y1} A ${radius} ${radius} 0 ${large} 1 ${x2} ${y2} L ${ix2} ${iy2} A ${inner} ${inner} 0 ${large} 0 ${ix1} ${iy1} Z`;
    angle = end;
    return <Path key={`${slice.row.sku}-${index}`} d={path} fill={colors[index % colors.length]} />;
  });
  const total = slices.reduce((sum, slice) => sum + slice.value, 0);
  return (
    <View style={styles.mixBody}>
      <View style={styles.donutWrap}>
        <Svg width={180} height={180} viewBox="0 0 180 180">
          {paths}
          {!slices.length && <Circle cx={cx} cy={cy} r={radius} fill="#E8ECEA" />}
          <Circle cx={cx} cy={cy} r={inner - 1} fill="#FFFFFF" />
          <SvgText x={cx} y={cy - 2} textAnchor="middle" fontSize={10} fill="#7B8580">{slices.length ? "Total" : "No data"}</SvgText>
          {slices.length > 0 && <SvgText x={cx} y={cy + 14} textAnchor="middle" fontSize={12} fontWeight="700" fill="#25332E">{moneyText(total, currency)}</SvgText>}
        </Svg>
      </View>
      <View style={styles.mixLegend}>
        {slices.slice(0, 7).map((slice, index) => (
          <View style={styles.mixLegendRow} key={`${slice.row.sku}-${index}`}>
            <View style={[styles.legendDot, { backgroundColor: colors[index % colors.length] }]} />
            <Text style={styles.mixLegendName} numberOfLines={1}>{slice.row.product_name}</Text>
            <Text style={styles.mixLegendValue}>{pctText(slice.pct)}</Text>
          </View>
        ))}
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
  const sorted = [...allRows].sort((a, b) => (Number(b[sort]) - Number(a[sort])) * (sortDirection === "desc" ? 1 : -1));
  const visibleRows = useMemo(() => {
    if (showAll || sorted.length <= 9) return sorted;
    const top = sorted.slice(0, 9);
    const rest = sorted.slice(9);
    return rest.length ? [...top, makeOthers(rest)] : top;
  }, [showAll, sorted]);
  const displayRows = [...visibleRows, total];
  const barValues: Array<{ label: string; current: number; previous: number }> = [
    { label: "Net Sales", current: total.net_sales, previous: previousTotal.net_sales },
    { label: "COGS", current: total.cogs, previous: previousTotal.cogs },
    { label: "Marketplace fees", current: total.marketplace_fees, previous: previousTotal.marketplace_fees },
    { label: "Tax & credits", current: total.tax_and_credits, previous: previousTotal.tax_and_credits },
    { label: "Advertising", current: total.ads_spend, previous: previousTotal.ads_spend },
    { label: "Other transactions", current: total.platform_fee || total.other_transactions, previous: previousTotal.platform_fee || previousTotal.other_transactions },
    { label: "CM1 Profit", current: total.profit, previous: previousTotal.profit },
    { label: "CM2 Profit", current: total.cm2_profit, previous: previousTotal.cm2_profit },
  ];
  const maxBar = Math.max(1, ...barValues.flatMap((item) => [Math.abs(item.current), Math.abs(item.previous)]));
  const metrics: Array<{ label: string; value: string; previous: string; currentRaw: number; previousRaw: number }> = [
    { label: "Net Sales", value: moneyText(total.net_sales, data.currency), previous: moneyText(previousTotal.net_sales, data.currency), currentRaw: total.net_sales, previousRaw: previousTotal.net_sales },
    { label: "COGS", value: moneyText(total.cogs, data.currency), previous: moneyText(previousTotal.cogs, data.currency), currentRaw: total.cogs, previousRaw: previousTotal.cogs },
    { label: "Ads Spend", value: moneyText(total.ads_spend, data.currency), previous: moneyText(previousTotal.ads_spend, data.currency), currentRaw: total.ads_spend, previousRaw: previousTotal.ads_spend },
    { label: "CM1 Profit", value: moneyText(total.profit, data.currency), previous: moneyText(previousTotal.profit, data.currency), currentRaw: total.profit, previousRaw: previousTotal.profit },
    { label: "Marketplace Fees", value: moneyText(total.marketplace_fees, data.currency), previous: moneyText(previousTotal.marketplace_fees, data.currency), currentRaw: total.marketplace_fees, previousRaw: previousTotal.marketplace_fees },
    { label: "CM2 Profit", value: moneyText(total.cm2_profit, data.currency), previous: moneyText(previousTotal.cm2_profit, data.currency), currentRaw: total.cm2_profit, previousRaw: previousTotal.cm2_profit },
    { label: "Other Transactions", value: moneyText(total.other_transactions, data.currency), previous: moneyText(previousTotal.other_transactions, data.currency), currentRaw: total.other_transactions, previousRaw: previousTotal.other_transactions },
    { label: "Net Units Sold", value: intText(total.total_quantity), previous: intText(previousTotal.total_quantity), currentRaw: total.total_quantity, previousRaw: previousTotal.total_quantity },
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
          <View style={{ flex: 1 }}>
            <Text style={styles.sectionTitle}>P&L Summary</Text>
            <Text style={styles.sectionSubtitle}>{countryLabel} · {periodLabel} · {data.currency}</Text>
          </View>
          <View style={styles.countPill}><Text style={styles.countText}>{intText(allRows.length)} products</Text></View>
        </View>
        <View style={styles.kpiGrid}>
          {metrics.map((item) => {
            const delta = item.previousRaw === 0 ? null : ((item.currentRaw - item.previousRaw) / Math.abs(item.previousRaw)) * 100;
            return <View key={item.label} style={styles.kpiCard}>
              <Text style={styles.kpiLabel}>{item.label}</Text>
              <Text style={[styles.kpiValue, item.currentRaw < 0 && styles.negativeValue]} numberOfLines={1}>{item.value}</Text>
              <View style={styles.kpiComparison}>
                <Text style={styles.kpiPrevious} numberOfLines={1}>Prev: {item.previous}</Text>
                {delta != null && <Text style={[styles.kpiDelta, delta >= 0 ? styles.positiveValue : styles.negativeValue]}>{delta >= 0 ? "▲" : "▼"}{Math.abs(delta).toFixed(1)}%</Text>}
              </View>
            </View>
          })}
        </View>
      </View>

      <View style={styles.sectionCard}>
        <View style={styles.sectionHeading}>
          <View style={{ flex: 1 }}><Text style={styles.sectionTitle}>P&L Breakdown</Text><Text style={styles.sectionSubtitle}>{periodLabel} · {data.currency}</Text></View>
          <TouchableOpacity accessibilityRole="button" onPress={() => setComparePrevious((value) => !value)} style={[styles.compareButton, comparePrevious && styles.compareButtonActive]}>
            <Ionicons name={comparePrevious ? "checkmark-circle" : "ellipse-outline"} size={15} color={comparePrevious ? COLORS.green : COLORS.mutedText} />
            <Text style={[styles.compareText, comparePrevious && styles.compareTextActive]}>{data.comparisonPeriod === "last30" ? "Previous 30 days" : "Previous MTD"}</Text>
          </TouchableOpacity>
        </View>
        {loading && !data.rows.length ? <Text style={styles.emptyText}>Loading P&L data…</Text> : (
          <View style={styles.barList}>
            {barValues.map((item) => (
              <View key={item.label} style={styles.barItem}>
                <View style={styles.barLabelRow}><Text style={styles.barLabel}>{item.label}</Text><Text style={styles.barValue}>{moneyText(item.current, data.currency)}</Text></View>
              <View style={styles.barTrack}>
                  <View style={[styles.barFill, { width: `${Math.max(item.current === 0 ? 0 : 2, Math.abs(item.current) / maxBar * 100)}%`, backgroundColor: item.current < 0 ? COLORS.red : COLORS.green }]} />
                </View>
                {comparePrevious && <View style={styles.barTrack}><View style={[styles.previousBarFill, { width: `${Math.max(item.previous === 0 ? 0 : 2, Math.abs(item.previous) / maxBar * 100)}%` }]} /></View>}
                {comparePrevious && <Text style={styles.previousAmount}>{data.comparisonPeriod === "last30" ? "Previous 30 days" : "Previous MTD"}: {moneyText(item.previous, data.currency)}</Text>}
              </View>
            ))}
          </View>
        )}
      </View>

      <View style={styles.sectionCard}>
        <View style={styles.sectionHeading}>
          <View style={{ flex: 1 }}><Text style={styles.sectionTitle}>Product Contribution</Text><Text style={styles.sectionSubtitle}>Sales and profit mix by product</Text></View>
        </View>
        <SegmentedToggle value={pieMode} options={[
          { value: "net_sales", label: "Net Sales" },
          { value: "cm1", label: "CM1" },
          { value: "cm2", label: "CM2" },
        ]} onChange={setPieMode} />
        <DonutChart rows={allRows} mode={pieMode} currency={data.currency} />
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
  countPill: { borderRadius: 20, backgroundColor: "#EAF4F0", paddingHorizontal: 9, paddingVertical: 5 },
  countText: { color: COLORS.green, fontSize: 10, fontWeight: "700" },
  kpiGrid: { flexDirection: "row", flexWrap: "wrap", gap: 8 },
  kpiCard: { width: "47%", minHeight: 64, padding: 10, borderRadius: 11, borderWidth: 1, borderColor: COLORS.lightGray, backgroundColor: "#FCFDFC", justifyContent: "center" },
  kpiLabel: { color: COLORS.mutedText, fontSize: 10 },
  kpiValue: { color: COLORS.darkText, marginTop: 5, fontSize: 16, fontWeight: "700" },
  kpiComparison: { flexDirection: "row", alignItems: "center", justifyContent: "space-between", gap: 3, marginTop: 4 },
  kpiPrevious: { flex: 1, color: COLORS.mutedText, fontSize: 8 },
  kpiDelta: { fontSize: 8, fontWeight: "700" },
  positiveValue: { color: COLORS.green },
  negativeValue: { color: COLORS.red },
  compareButton: { flexDirection: "row", alignItems: "center", gap: 5, borderRadius: 8, borderWidth: 1, borderColor: COLORS.lightGray, paddingVertical: 6, paddingHorizontal: 8 },
  compareButtonActive: { backgroundColor: "#EAF4F0", borderColor: "#CFE3DA" },
  compareText: { color: COLORS.mutedText, fontSize: 10 },
  compareTextActive: { color: COLORS.green, fontWeight: "700" },
  barList: { gap: 12 },
  barItem: { gap: 5 },
  barLabelRow: { flexDirection: "row", justifyContent: "space-between", alignItems: "center" },
  barLabel: { color: COLORS.charcoal, fontSize: 11 },
  barValue: { color: COLORS.darkText, fontSize: 11, fontWeight: "700" },
  barTrack: { height: 8, overflow: "hidden", borderRadius: 6, backgroundColor: "#EEF1F3" },
  barFill: { height: "100%", borderRadius: 6 },
  previousBarFill: { position: "absolute", top: 2, height: 4, borderRadius: 4, backgroundColor: COLORS.chartPrevLine, opacity: 0.95 },
  previousAmount: { alignSelf: "flex-end", color: COLORS.mutedText, fontSize: 9 },
  mixBody: { flexDirection: "row", alignItems: "center", gap: 10, marginTop: 10 },
  donutWrap: { width: 150, alignItems: "center", justifyContent: "center", marginLeft: -8 },
  mixLegend: { flex: 1, gap: 9 },
  mixLegendRow: { flexDirection: "row", alignItems: "center", gap: 6 },
  legendDot: { width: 8, height: 8, borderRadius: 4 },
  mixLegendName: { flex: 1, color: COLORS.charcoal, fontSize: 10 },
  mixLegendValue: { color: COLORS.darkText, fontSize: 10, fontWeight: "700" },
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
