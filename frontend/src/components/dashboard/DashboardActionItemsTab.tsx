"use client";

import React, { useId, useMemo, useState } from "react";
import Link from "next/link";
import { useParams, useRouter } from "next/navigation";
import { Activity, ChevronRight, Info, MessageCircle, SquareCheck, UserRoundPlus, X } from "lucide-react";
import Loader from "@/components/loader/Loader";
import PageBreadcrumb from "../common/PageBreadCrumb";
import type { ActionStatus } from "@/lib/dashboard/actionLifecycle";
import { useTeamAssignments } from "@/components/context/TeamAssignmentsContext";
import { addCm2ThresholdParam, assignmentStatusStyle, formatAssignmentDate, isAssignmentVisibleInDashboard, matchesAssignment, updateMemberAssignment, type AssignmentScope, type TeamAssignment } from "@/lib/dashboard/teamAssignments";
import AssignActionItemDialog from "./AssignActionItemDialog";
import { actionItemPriorityStyles } from "./actionItemPriorityStyles";

export type ActionItemPriority = "Critical" | "High" | "Medium" | "Opportunity";
export type ActionItemCategory = "Inventory & Dispatch" | "Ads" | "Finance" | "Returns" | "Custom";

export type DashboardActionItem = {
  id: string;
  category: ActionItemCategory;
  priority: ActionItemPriority;
  title: string;
  reason: string;
  metrics: { value: string; label: string }[];
  action: string;
  status?: ActionStatus;
  statusUpdatedAt?: number;
  triggerThresholds?: Record<string, number>;
  reconciliationObservations?: Record<string, number>;
  actionHref?: string;
  affected_skus?: string[];
  affected_products?: string[];
  air_dispatch_sku_count?: number;
  sea_dispatch_sku_count?: number;
};

type ActionItem = DashboardActionItem;

type IconName =
  | "clipboard"
  | "check"
  | "box"
  | "megaphone"
  | "coin"
  | "star"
  | "target"
  | "trend"
  | "heart"
  | "filter"
  | "chevron"
  | "trophy"
  | "spark";

const iconPaths: Record<IconName, React.ReactNode> = {
  clipboard: <><rect x="5" y="4" width="14" height="17" rx="2" /><path d="M9 4.5V3h6v1.5M8 10h8M8 14h8M8 18h5" /></>,
  check: <path d="m5 12 4 4L19 6" />,
  box: <><path d="m12 3 8 4.5v9L12 21l-8-4.5v-9L12 3Z" /><path d="m4.5 7.5 7.5 4 7.5-4M12 11.5V21" /></>,
  megaphone: <><path d="M4 13h3l8 4V7l-8 4H4v2Z" /><path d="M7 13v5h3M18 9.5a4 4 0 0 1 0 5" /></>,
  coin: <><circle cx="12" cy="12" r="8" /><path d="M14.5 8.5c-.7-.5-1.4-.7-2.4-.7-1.5 0-2.6.8-2.6 2 0 3 5 1.4 5 4.2 0 1.2-1 2.1-2.8 2.1-1 0-1.9-.3-2.7-.8M12 6.5v11" /></>,
  star: <path d="m12 3 2.8 5.7 6.2.9-4.5 4.4 1.1 6.2L12 17.3l-5.6 2.9 1.1-6.2L3 9.6l6.2-.9L12 3Z" />,
  target: <><circle cx="12" cy="12" r="8" /><circle cx="12" cy="12" r="4" /><path d="m15 9 5-5M16 4h4v4" /></>,
  trend: <><path d="M4 17 9 12l3 3 7-8" /><path d="M14 7h5v5" /></>,
  heart: <path d="M20 8.5c0 5-8 10-8 10s-8-5-8-10A4.5 4.5 0 0 1 12 5a4.5 4.5 0 0 1 8 3.5Z" />,
  filter: <path d="M4 6h16l-6 7v5l-4 2v-7L4 6Z" />,
  chevron: <path d="m8 10 4 4 4-4" />,
  trophy: <><path d="M8 4h8v4c0 4-2 7-4 7s-4-3-4-7V4Z" /><path d="M8 6H5v2c0 2 1.5 3 3 3M16 6h3v2c0 2-1.5 3-3 3M12 15v4M9 21h6" /></>,
  spark: <><path d="m12 3 1.2 3.8L17 8l-3.8 1.2L12 13l-1.2-3.8L7 8l3.8-1.2L12 3Z" /><path d="m18 14 .7 2.3L21 17l-2.3.7L18 20l-.7-2.3L15 17l2.3-.7L18 14Z" /></>,
};

function Icon({ name, className = "h-4 w-4" }: { name: IconName; className?: string }) {
  return <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="1.8" strokeLinecap="round" strokeLinejoin="round" className={className} aria-hidden="true">{iconPaths[name]}</svg>;
}



export type MonthlyMetricRow = Record<string, string | number | null | undefined> & {
  sku?: string;
  product_name?: string;
  month?: string;
  year?: string | number;
  country?: string;
};

type MovementStatus = "up" | "down" | "stable";
type MetricFormat =
  | "currency"
  | "currencyWhole"
  | "percent"
  | "number"
  | "decimal";
type MetricCategory =
  | "Revenue & Demand"
  | "Profitability"
  | "Advertising & Promotion"
  | "Amazon Fees & Charges"
  | "Inventory & Dispatch";

type MonthSnapshot = {
  key: string;
  label: string;
  country: string;
  values: Record<string, number>;
};

type MetricDefinition = {
  key: string;
  title: string;
  category: MetricCategory;
  icon: IconName;
  format: MetricFormat;
  // For cost/efficiency KPIs where a lower value is better (for example TACoS).
  inverseTrend?: boolean;
  detail: (snapshot: MonthSnapshot, format: (value: number, type: MetricFormat) => string) => string;
};

const MONTHS = ["january", "february", "march", "april", "may", "june", "july", "august", "september", "october", "november", "december"];

function toNumber(value: unknown): number | null {
  if (typeof value === "number") return Number.isFinite(value) ? value : null;
  if (typeof value !== "string") return null;
  const cleaned = value.replace(/,/g, "").replace(/%/g, "").trim();
  if (!cleaned) return null;
  const parsed = Number(cleaned);
  return Number.isFinite(parsed) ? parsed : null;
}

function isTotalRow(row: MonthlyMetricRow) {
  return String(row.sku ?? "").trim().toUpperCase() === "TOTAL" || String(row.product_name ?? "").trim().toUpperCase() === "TOTAL";
}

function monthInfo(row: MonthlyMetricRow) {
  const monthName = String(row.month ?? "").trim().toLowerCase();
  const monthIndex = MONTHS.indexOf(monthName);
  const year = Number(row.year);
  if (monthIndex < 0 || !Number.isFinite(year)) return null;
  return {
    key: `${year}-${String(monthIndex + 1).padStart(2, "0")}`,
    sortKey: year * 12 + monthIndex,
    label: `${MONTHS[monthIndex].slice(0, 3).replace(/^./, (c) => c.toUpperCase())}'${String(year).slice(-2)}`,
  };
}

function safePercent(part: number, whole: number) {
  return whole === 0 ? 0 : (part / whole) * 100;
}

function buildSnapshot(rows: MonthlyMetricRow[]): MonthSnapshot | null {
  if (!rows.length) return null;
  const info = monthInfo(rows[0]);
  if (!info) return null;

  const totalRow = rows.find(isTotalRow);
  const skuRows = rows.filter((row) => !isTotalRow(row));

  const valueFromTotalOrSum = (...fields: string[]) => {
    if (totalRow) {
      let zeroFallback: number | null = null;
      for (const field of fields) {
        const value = toNumber(totalRow[field]);
        if (value === null) continue;
        if (value !== 0) return value;
        zeroFallback = 0;
      }
      if (zeroFallback !== null) return zeroFallback;
    }
    let zeroFallback: number | null = null;
    for (const field of fields) {
      const values = skuRows.map((row) => toNumber(row[field])).filter((value): value is number => value !== null);
      if (!values.length) continue;
      const total = values.reduce((sum, value) => sum + value, 0);
      if (total !== 0) return total;
      zeroFallback = 0;
    }
    return zeroFallback ?? 0;
  };

  const valueFromTotal = (...fields: string[]) => {
    if (!totalRow) return null;
    let zeroFallback: number | null = null;
    for (const field of fields) {
      const value = toNumber(totalRow[field]);
      if (value === null) continue;
      if (value !== 0) return value;
      zeroFallback = 0;
    }
    return zeroFallback;
  };

  const quantity = valueFromTotalOrSum("quantity");
  const returnQuantity = valueFromTotalOrSum("return_quantity");
  const totalQuantity = valueFromTotalOrSum("total_quantity");
  const agedInventory181To270 = valueFromTotalOrSum("aged_inventory_181_270");
  const agedInventory271To365 = valueFromTotalOrSum("aged_inventory_271_365");
  const agedInventory365Plus = valueFromTotalOrSum("aged_inventory_365_plus");
  const agedInventory180Plus = valueFromTotalOrSum("aged_inventory_180_plus");
  const grossSales = valueFromTotalOrSum("gross_sales");
  const refundSales = Math.abs(valueFromTotalOrSum("refund_sales", "refunded_sales"));
  const netSales = valueFromTotalOrSum("net_sales");
  const profit = valueFromTotalOrSum("profit");
  const promotionalRebates = valueFromTotalOrSum("promotional_rebates");
  const cogs = valueFromTotalOrSum("cogs", "cost_of_unit_sold");
  const fbaFees = Math.abs(valueFromTotalOrSum("fba_fees"));
  const sellingFees = Math.abs(valueFromTotalOrSum("selling_fees"));
  const amazonFeesFromApi = Math.abs(valueFromTotalOrSum("amazon_fees", "amazon_fee", "marketplace_fees"));
  const amazonFees = amazonFeesFromApi || (fbaFees + sellingFees);

  const explicitAds = valueFromTotal("total_ads", "advertising_fees", "advertising_total", "ads_spend");
  const adsSpend = explicitAds ?? (
    valueFromTotalOrSum("visible_ads") +
    valueFromTotalOrSum("dealsvouchar_ads") +
    valueFromTotalOrSum("brand_spend")
  );

  const cm2Profit = valueFromTotalOrSum("total_cm2_profit", "cm2_profit");
  const profitMargin = valueFromTotal("profit_percentage", "cm1_profit_per") ?? safePercent(profit, netSales);
  const cm2Margin = valueFromTotal("total_cm2_margins", "cm2_margins", "cm2_profit_percentage", "cm2_profit_per") ?? safePercent(cm2Profit, netSales);
  const tacos = valueFromTotal("tacos_total_advertising_cost_of_sale") ?? safePercent(adsSpend, netSales);
  const acos = valueFromTotal("ads_acos", "acos_percentage", "acos") ?? 0;
  const asp = valueFromTotal("asp") ?? (totalQuantity === 0 ? 0 : netSales / totalQuantity);
  const rebatePercent = valueFromTotal("promotional_rebates_percentage") ?? safePercent(promotionalRebates, netSales);
  const reimbursement = valueFromTotalOrSum("current_net_reimbursement", "rembursement_fee");
  const reimbursementVsSales = valueFromTotal("reimbursement_vs_sales") ?? safePercent(reimbursement, netSales);
  const cm1ProfitPerUnit = valueFromTotal("cm1_profit_per_unit", "unit_wise_profitability") ?? (totalQuantity === 0 ? 0 : profit / totalQuantity);
  const cm2ProfitPerUnit = valueFromTotal("cm2_profit_per_unit") ?? (totalQuantity === 0 ? 0 : cm2Profit / totalQuantity);

  return {
    key: info.key,
    label: info.label,
    country: String(totalRow?.country ?? rows[0]?.country ?? "").toLowerCase(),
    values: {
      grossSales,
      refundSales,
      netSales,
      quantity,
      totalQuantity,
      agedInventory181To270,
      agedInventory271To365,
      agedInventory365Plus,
      agedInventory180Plus,
      returnQuantity,
      returnRate: safePercent(returnQuantity, quantity),
      asp,
      profit,
      profitMargin,
      cm2Profit,
      cm2Margin,
      cm1ProfitPerUnit,
      cm2ProfitPerUnit,
      adsSpend,
      tacos,
      acos,
      adsRoas: valueFromTotal("ads_roas") ?? 0,
      adsConversionRate: valueFromTotal("ads_conversion_rate", "ad_conversion_rate", "conversion_rate", "ads_cvr", "cvr") ?? 0,
      promotionalRebates: Math.abs(promotionalRebates),
      rebatePercent,
      fbaFees,
      sellingFees,
      amazonFees,
      reimbursement,
      reimbursementVsSales,
      cogs,
      storageFee: valueFromTotalOrSum("storage_fee"),
      placementFee: valueFromTotalOrSum("placement_fee"),
      shipmentFees: valueFromTotalOrSum("shipment_fees"),
      shippingCharges: valueFromTotalOrSum("shipping_charges"),
      lostTotal: Math.abs(valueFromTotalOrSum("lost_total")),
      miscTransaction: Math.abs(valueFromTotalOrSum("misc_transaction", "misc_transactions")),
      platformInventoryStorageFee: Math.abs(valueFromTotalOrSum("platform_fee_inventory_storage")),
      subscriptionFees: Math.abs(valueFromTotalOrSum("platformfeenew", "platform_fee_new")),
      platformFee: valueFromTotalOrSum("platform_fee"),
      inventoryStorageFee: valueFromTotalOrSum(
        "storage_fee",
        "platform_fee_inventory_storage",
        "inventory_storage_fees"
      ),
      disbursement: valueFromTotalOrSum("disbursement"),
      inventoryUnits: valueFromTotalOrSum("inventory_units", "available_inventory_units"),
      inventoryCoverageMonths: valueFromTotal("inventory_coverage_months", "inventory_coverage") ?? 0,
      stockoutSkus: valueFromTotal("stockout_skus") ?? 0,
      lowStockSkus: valueFromTotal("low_stock_skus") ?? 0,
      agedInventoryPercent: valueFromTotal("aged_inventory_percent") ?? 0,
      inboundUnits: valueFromTotalOrSum("inbound_units"),
      dispatchedUnits: valueFromTotalOrSum("dispatched_units", "dispatch_units"),
      dispatchRate: valueFromTotal("dispatch_rate") ?? 0,
    },
  };
}

function buildMonthlySnapshots(rows: MonthlyMetricRow[]) {
  const groups = new Map<string, { sortKey: number; rows: MonthlyMetricRow[] }>();
  rows.forEach((row) => {
    const info = monthInfo(row);
    if (!info) return;
    const current = groups.get(info.key) ?? { sortKey: info.sortKey, rows: [] };
    current.rows.push(row);
    groups.set(info.key, current);
  });
  return [...groups.values()]
    .sort((a, b) => a.sortKey - b.sortKey)
    .map((group) => buildSnapshot(group.rows))
    .filter((snapshot): snapshot is MonthSnapshot => Boolean(snapshot));
}

function unitsFromRow(row: MonthlyMetricRow) {
  for (const field of ["total_quantity", "quantity"]) {
    const value = toNumber(row[field]);
    if (value !== null) return value;
  }
  return 0;
}

type ContributorMetric = "units" | "netSales" | "asp";

function contributorValue(row: MonthlyMetricRow, metric: ContributorMetric) {
  if (metric === "units") return unitsFromRow(row);
  if (metric === "netSales") return toNumber(row.net_sales) ?? 0;
  return toNumber(row.asp) ?? 0;
}

function buildProductContributorInsight(
  rows: MonthlyMetricRow[],
  metric: ContributorMetric,
  displayedOverallDelta?: number
) {
  const groups = new Map<string, { sortKey: number; rows: MonthlyMetricRow[] }>();

  rows.forEach((row) => {
    const info = monthInfo(row);
    if (!info || isTotalRow(row)) return;
    const group = groups.get(info.key) ?? { sortKey: info.sortKey, rows: [] };
    group.rows.push(row);
    groups.set(info.key, group);
  });

  const periods = [...groups.values()].sort((a, b) => a.sortKey - b.sortKey);
  const currentPeriod = periods[periods.length - 1];
  const previousPeriod = periods[periods.length - 2];

  if (!currentPeriod || !previousPeriod) {
    return "No previous-month SKU baseline is available.";
  }

  type ContributorEntry = { sku: string; productName: string; value: number };
  const aggregateValues = (periodRows: MonthlyMetricRow[]) => {
    const result = new Map<string, ContributorEntry>();

    periodRows.forEach((row) => {
      const sku = String(row.sku ?? row.SKU ?? "").trim();
      const productName = String(
        row.product_name ?? row["Product Name"] ?? ""
      ).trim();
      if (!sku && !productName) return;

      const key = sku
        ? `sku:${sku.toUpperCase()}`
        : `product:${productName.toLowerCase()}`;
      const current = result.get(key);
      result.set(key, {
        sku: sku || current?.sku || "",
        productName: productName || current?.productName || "",
        value: (current?.value ?? 0) + contributorValue(row, metric),
      });
    });

    return result;
  };

  const currentValues = aggregateValues(currentPeriod.rows);
  const previousValues = aggregateValues(previousPeriod.rows);
  const allKeys = new Set([...currentValues.keys(), ...previousValues.keys()]);
  const movements = [...allKeys]
    .map((key) => {
      const current = currentValues.get(key);
      const previous = previousValues.get(key);
      const currentValue = current?.value ?? 0;
      const previousValue = previous?.value ?? 0;
      const delta = currentValue - previousValue;

      return {
        label: (
          current?.productName
          || previous?.productName
          || current?.sku
          || previous?.sku
          || "Product"
        ),
        delta,
        percentage: previousValue
          ? (delta / Math.abs(previousValue)) * 100
          : null,
      };
    })
    .filter((item) => item.delta !== 0);

  const currentTotal = [...currentValues.values()].reduce((sum, item) => sum + item.value, 0);
  const previousTotal = [...previousValues.values()].reduce((sum, item) => sum + item.value, 0);
  const overallDelta = Number.isFinite(displayedOverallDelta)
    ? Number(displayedOverallDelta)
    : currentTotal - previousTotal;
  const direction = overallDelta < 0 ? "decline" : overallDelta > 0 ? "growth" : "movement";
  const directionalMovements = movements.filter((item) =>
    direction === "decline"
      ? item.delta < 0
      : direction === "growth"
        ? item.delta > 0
        : true
  );
  const candidates = directionalMovements.length ? directionalMovements : movements;
  const rankedContributors = [...candidates]
    .sort((a, b) =>
      direction === "decline"
        ? a.delta - b.delta
        : direction === "growth"
          ? b.delta - a.delta
          : Math.abs(b.delta) - Math.abs(a.delta)
    );
  const contributors = rankedContributors.slice(0, 1);
  const secondContributor = rankedContributors[1];

  if (
    secondContributor
    && (
      secondContributor.percentage === null
      || Math.abs(secondContributor.percentage) >= 10
    )
  ) {
    contributors.push(secondContributor);
  }

  if (!contributors.length) {
    return "No product-level movement was recorded.";
  }

  const contributorText = contributors
    .map((item) => {
      const percentageText = item.percentage === null
        ? "new"
        : `${item.percentage > 0 ? "+" : ""}${item.percentage.toFixed(1)}%`;
      return `${item.label} (${percentageText})`;
    })
    .join(", ");

  return `Top ${direction} product${contributors.length === 1 ? "" : "s"}: ${contributorText}.`;
}

function buildAcosContributorInsight(
  rows: MonthlyMetricRow[],
  displayedOverallDelta?: number
) {
  const groups = new Map<string, { sortKey: number; rows: MonthlyMetricRow[] }>();

  rows.forEach((row) => {
    const info = monthInfo(row);
    if (!info || isTotalRow(row)) return;
    const group = groups.get(info.key) ?? { sortKey: info.sortKey, rows: [] };
    group.rows.push(row);
    groups.set(info.key, group);
  });

  const periods = [...groups.values()].sort((a, b) => a.sortKey - b.sortKey);
  const currentPeriod = periods.at(-1);
  const previousPeriod = periods.at(-2);
  if (!currentPeriod || !previousPeriod) {
    return "No previous-month product ACOS baseline is available.";
  }

  type AcosEntry = {
    sku: string;
    productName: string;
    adsSpend: number;
    netSales: number;
    directAcosTotal: number;
    directAcosCount: number;
  };
  const aggregate = (periodRows: MonthlyMetricRow[]) => {
    const result = new Map<string, AcosEntry>();

    periodRows.forEach((row) => {
      const sku = String(row.sku ?? row.SKU ?? "").trim();
      const productName = String(row.product_name ?? row["Product Name"] ?? "").trim();
      if (!sku && !productName) return;

      const key = sku
        ? `sku:${sku.toUpperCase()}`
        : `product:${productName.toLowerCase()}`;
      const current = result.get(key);
      const directAcos = toNumber(row.acos ?? row.ads_acos ?? row.acos_percentage);
      result.set(key, {
        sku: sku || current?.sku || "",
        productName: productName || current?.productName || "",
        adsSpend: (current?.adsSpend ?? 0) + Math.abs(toNumber(row.ads_spend) ?? 0),
        netSales: (current?.netSales ?? 0) + Math.abs(toNumber(row.net_sales) ?? 0),
        directAcosTotal: (current?.directAcosTotal ?? 0) + (directAcos ?? 0),
        directAcosCount: (current?.directAcosCount ?? 0) + (directAcos === null ? 0 : 1),
      });
    });

    return result;
  };

  const currentEntries = aggregate(currentPeriod.rows);
  const previousEntries = aggregate(previousPeriod.rows);
  const acosValue = (entry?: AcosEntry) => {
    if (!entry) return 0;
    if (entry.netSales > 0 && entry.adsSpend > 0) {
      return (entry.adsSpend / entry.netSales) * 100;
    }
    return entry.directAcosCount > 0
      ? entry.directAcosTotal / entry.directAcosCount
      : 0;
  };

  const overallDelta = Number.isFinite(displayedOverallDelta)
    ? Number(displayedOverallDelta)
    : 0;
  const direction = overallDelta < 0 ? "decline" : overallDelta > 0 ? "increase" : "movement";
  const movements = [...new Set([...currentEntries.keys(), ...previousEntries.keys()])]
    .map((key) => {
      const current = currentEntries.get(key);
      const previous = previousEntries.get(key);
      const currentAcos = acosValue(current);
      const previousAcos = acosValue(previous);
      return {
        label: current?.productName || previous?.productName || current?.sku || previous?.sku || "Product",
        currentAcos,
        previousAcos,
        delta: currentAcos - previousAcos,
      };
    })
    .filter((item) =>
      direction === "decline"
        ? item.delta < 0
        : direction === "increase"
          ? item.delta > 0
          : item.delta !== 0
    )
    .sort((a, b) => Math.abs(b.delta) - Math.abs(a.delta));

  const strongest = movements[0];
  if (!strongest) {
    return `No product ACOS movement aligned with the overall TACoS ${direction}.`;
  }

  const verb = strongest.delta > 0 ? "increased" : "decreased";
  return `Main ACOS driver of TACoS ${direction}: ${strongest.label} ${verb} from ${strongest.previousAcos.toFixed(1)}% to ${strongest.currentAcos.toFixed(1)}% (${strongest.delta > 0 ? "+" : ""}${strongest.delta.toFixed(1)} pp).`;
}

function buildPromotionalRebateInsight(rows: MonthlyMetricRow[]) {
  const groups = new Map<string, { sortKey: number; rows: MonthlyMetricRow[] }>();

  rows.forEach((row) => {
    const info = monthInfo(row);
    if (!info || isTotalRow(row)) return;
    const group = groups.get(info.key) ?? { sortKey: info.sortKey, rows: [] };
    group.rows.push(row);
    groups.set(info.key, group);
  });

  const periods = [...groups.values()].sort((a, b) => a.sortKey - b.sortKey);
  const currentPeriod = periods.at(-1);
  const previousPeriod = periods.at(-2);
  if (!currentPeriod) {
    return {
      highest: "No product-level promotional rebate data is available.",
      improved: "",
    };
  }

  type RebateEntry = {
    sku: string;
    productName: string;
    rebate: number;
    netSales: number;
    directRateTotal: number;
    directRateCount: number;
  };
  const aggregate = (periodRows: MonthlyMetricRow[]) => {
    const result = new Map<string, RebateEntry>();

    periodRows.forEach((row) => {
      const sku = String(row.sku ?? row.SKU ?? "").trim();
      const productName = String(row.product_name ?? row["Product Name"] ?? "").trim();
      if (!sku && !productName) return;

      const key = sku
        ? `sku:${sku.toUpperCase()}`
        : `product:${productName.toLowerCase()}`;
      const current = result.get(key);
      const directRate = toNumber(
        row.promotional_rebates_percentage ?? row.promotion_rebates_percentage
      );
      result.set(key, {
        sku: sku || current?.sku || "",
        productName: productName || current?.productName || "",
        rebate: (current?.rebate ?? 0) + Math.abs(toNumber(row.promotional_rebates) ?? 0),
        netSales: (current?.netSales ?? 0) + Math.abs(toNumber(row.net_sales) ?? 0),
        directRateTotal: (current?.directRateTotal ?? 0) + Math.abs(directRate ?? 0),
        directRateCount: (current?.directRateCount ?? 0) + (directRate === null ? 0 : 1),
      });
    });

    return result;
  };

  const currentEntries = aggregate(currentPeriod.rows);
  const previousEntries = previousPeriod ? aggregate(previousPeriod.rows) : new Map<string, RebateEntry>();
  const rebateRate = (entry?: RebateEntry) => {
    if (!entry) return 0;
    if (entry.netSales > 0 && entry.rebate > 0) {
      return (entry.rebate / entry.netSales) * 100;
    }
    return entry.directRateCount > 0
      ? entry.directRateTotal / entry.directRateCount
      : 0;
  };
  const labelFor = (entry: RebateEntry) => entry.productName || entry.sku || "Product";

  const highestProducts = [...currentEntries.values()]
    .map((entry) => ({ label: labelFor(entry), rate: rebateRate(entry) }))
    .filter((item) => item.rate > 0)
    .sort((a, b) => b.rate - a.rate)
    .slice(0, 2);
  const highest = highestProducts.length
    ? `Highest promotional rebate rates: ${highestProducts.map((item) => `${item.label} (${item.rate.toFixed(1)}%)`).join(", ")}.`
    : "No product currently has a promotional rebate percentage.";

  if (!previousPeriod) return { highest, improved: "" };

  const improvements = [...currentEntries.entries()]
    .map(([key, currentEntry]) => {
      const previousEntry = previousEntries.get(key);
      if (!previousEntry) return null;
      const currentRate = rebateRate(currentEntry);
      const previousRate = rebateRate(previousEntry);
      if (previousRate <= 0 || currentRate >= previousRate) return null;
      const relativeImprovement = ((previousRate - currentRate) / previousRate) * 100;
      return {
        label: labelFor(currentEntry),
        currentRate,
        previousRate,
        percentagePointChange: currentRate - previousRate,
        relativeImprovement,
      };
    })
    .filter((item): item is NonNullable<typeof item> => Boolean(item))
    .filter((item) => item.relativeImprovement >= 10)
    .sort((a, b) => a.percentagePointChange - b.percentagePointChange);

  const mostImproved = improvements[0];
  const improved = mostImproved
    ? `Material improvement: ${mostImproved.label} fell from ${mostImproved.previousRate.toFixed(1)}% to ${mostImproved.currentRate.toFixed(1)}% (${mostImproved.percentagePointChange.toFixed(1)} pp).`
    : "";

  return { highest, improved };
}

function buildHighestReturnSkuInsight(rows: MonthlyMetricRow[]) {
  const groups = new Map<string, { sortKey: number; rows: MonthlyMetricRow[] }>();

  rows.forEach((row) => {
    const info = monthInfo(row);
    if (!info || isTotalRow(row)) return;
    const group = groups.get(info.key) ?? { sortKey: info.sortKey, rows: [] };
    group.rows.push(row);
    groups.set(info.key, group);
  });

  const currentPeriod = [...groups.values()]
    .sort((a, b) => a.sortKey - b.sortKey)
    .at(-1);
  if (!currentPeriod) return null;

  const bySku = new Map<string, { sku: string; productName: string; soldUnits: number; returnedUnits: number }>();
  currentPeriod.rows.forEach((row) => {
    const sku = String(row.sku ?? row.SKU ?? "").trim();
    const productName = String(row.product_name ?? row["Product Name"] ?? "").trim();
    if (!sku) return;

    const key = sku.toUpperCase();
    const current = bySku.get(key);
    bySku.set(key, {
      sku,
      productName: productName || current?.productName || "",
      soldUnits: (current?.soldUnits ?? 0) + Math.max(0, toNumber(row.quantity) ?? 0),
      returnedUnits: (current?.returnedUnits ?? 0) + Math.abs(toNumber(row.return_quantity) ?? 0),
    });
  });

  const highest = [...bySku.values()]
    .filter((item) => item.soldUnits > 0 && item.returnedUnits > 0)
    .map((item) => ({
      ...item,
      returnRate: (item.returnedUnits / item.soldUnits) * 100,
    }))
    .sort((a, b) => b.returnRate - a.returnRate)[0];

  return highest
    ? { label: highest.productName || highest.sku, returnRate: highest.returnRate }
    : null;
}

function buildHighestRefundSalesSkuInsight(rows: MonthlyMetricRow[]) {
  const groups = new Map<string, { sortKey: number; rows: MonthlyMetricRow[] }>();

  rows.forEach((row) => {
    const info = monthInfo(row);
    if (!info || isTotalRow(row)) return;
    const group = groups.get(info.key) ?? { sortKey: info.sortKey, rows: [] };
    group.rows.push(row);
    groups.set(info.key, group);
  });

  const currentPeriod = [...groups.values()]
    .sort((a, b) => a.sortKey - b.sortKey)
    .at(-1);
  if (!currentPeriod) return null;

  const bySku = new Map<string, { sku: string; productName: string; grossSales: number; refundSales: number }>();
  currentPeriod.rows.forEach((row) => {
    const sku = String(row.sku ?? row.SKU ?? "").trim();
    const productName = String(row.product_name ?? row["Product Name"] ?? "").trim();
    if (!sku) return;

    const key = sku.toUpperCase();
    const current = bySku.get(key);
    bySku.set(key, {
      sku,
      productName: productName || current?.productName || "",
      grossSales: (current?.grossSales ?? 0) + Math.abs(toNumber(row.gross_sales) ?? 0),
      refundSales: (current?.refundSales ?? 0) + Math.abs(toNumber(row.refund_sales ?? row.refunded_sales) ?? 0),
    });
  });

  const highest = [...bySku.values()]
    .filter((item) => item.grossSales > 0 && item.refundSales > 0)
    .map((item) => ({
      ...item,
      refundRate: (item.refundSales / item.grossSales) * 100,
    }))
    .sort((a, b) => b.refundRate - a.refundRate)[0];

  return highest
    ? { label: highest.productName || highest.sku, refundRate: highest.refundRate }
    : null;
}

function buildAspRangeInsight(rows: MonthlyMetricRow[]) {
  const groups = new Map<string, { sortKey: number; rows: MonthlyMetricRow[] }>();

  rows.forEach((row) => {
    const info = monthInfo(row);
    if (!info || isTotalRow(row)) return;
    const group = groups.get(info.key) ?? { sortKey: info.sortKey, rows: [] };
    group.rows.push(row);
    groups.set(info.key, group);
  });

  const currentPeriod = [...groups.values()]
    .sort((a, b) => a.sortKey - b.sortKey)
    .at(-1);
  if (!currentPeriod) return null;

  const products = currentPeriod.rows
    .map((row) => {
      const productName = String(row.product_name ?? row["Product Name"] ?? "").trim();
      const sku = String(row.sku ?? row.SKU ?? "").trim();
      return {
        label: productName || sku,
        asp: toNumber(row.asp) ?? 0,
      };
    })
    .filter((item) => item.label && item.asp > 0);

  if (!products.length) return null;

  const highest = [...products].sort((a, b) => b.asp - a.asp)[0];
  const lowest = [...products].sort((a, b) => a.asp - b.asp)[0];
  return { highest, lowest };
}

function buildCm2FactorInsight(current: MonthSnapshot, previous?: MonthSnapshot) {
  if (!previous) return "No previous-month CM2 factor baseline is available.";

  const cm2Delta = (current.values.cm2Profit ?? 0) - (previous.values.cm2Profit ?? 0);
  if (cm2Delta === 0) return "CM2 Profit was unchanged month over month.";
  const cm2Direction = cm2Delta > 0 ? "growth" : "decline";

  const factors = [
    { label: "CM1 Profit", key: "profit", cm2Effect: 1 },
    { label: "Ads", key: "adsSpend", cm2Effect: -1 },
    { label: "Shipping Charges", key: "shippingCharges", cm2Effect: -1 },
    { label: "Inventory Storage Charges", key: "inventoryStorageFee", cm2Effect: -1 },
  ]
    .map((factor) => {
      const currentValue = current.values[factor.key] ?? 0;
      const previousValue = previous.values[factor.key] ?? 0;
      const delta = currentValue - previousValue;
      return {
        ...factor,
        currentValue,
        previousValue,
        delta,
        cm2Impact: delta * factor.cm2Effect,
        percentage: percentageChange(currentValue, previousValue),
      };
    })
    .filter((factor) =>
      cm2Delta > 0 ? factor.cm2Impact > 0 : factor.cm2Impact < 0
    )
    .sort((a, b) => Math.abs(b.cm2Impact) - Math.abs(a.cm2Impact));

  if (!factors.length) {
    return `None of the selected factors contributed to the CM2 ${cm2Direction}.`;
  }

  const strongest = factors.slice(0, 1);
  const second = factors[1];
  if (
    second &&
    Math.abs(second.cm2Impact) >= Math.abs(strongest[0].cm2Impact) * 0.1
  ) {
    strongest.push(second);
  }

  const factorText = strongest.map((factor) => {
    if (factor.percentage === null) {
      return `${factor.label} moved from zero`;
    }
    const direction = factor.delta > 0 ? "increased" : "decreased";
    return `${factor.label} ${direction} ${Math.abs(factor.percentage).toFixed(1)}%`;
  }).join(", ");

  return `Main factor${strongest.length === 1 ? "" : "s"} behind CM2 ${cm2Direction}: ${factorText}.`;
}

function buildAmazonChargesMovementInsight(
  current: MonthSnapshot,
  previous: MonthSnapshot | undefined,
  format: (value: number, type: MetricFormat) => string
) {
  if (!previous) return "No previous-month Amazon Charges baseline is available.";

  const currentValue = Math.abs(current.values.platformFee ?? 0);
  const previousValue = Math.abs(previous.values.platformFee ?? 0);
  const delta = currentValue - previousValue;
  const changePct = percentageChange(currentValue, previousValue);

  if (Math.abs(delta) < 0.005) {
    return `Amazon Charges were unchanged at ${format(currentValue, "currency")}.`;
  }

  const direction = delta > 0 ? "increased" : "decreased";
  const impactWord = delta > 0 ? "additional cost" : "saving";
  const percentageText = changePct === null
    ? "no comparable percentage"
    : `${changePct > 0 ? "+" : ""}${changePct.toFixed(2)}%`;

  return `Amazon Charges ${direction} by ${format(Math.abs(delta), "currency")} (${percentageText}), from ${format(previousValue, "currency")} to ${format(currentValue, "currency")} — ${impactWord} vs previous month.`;
}

function buildAmazonChargesComponentInsight(
  current: MonthSnapshot,
  previous: MonthSnapshot | undefined,
  format: (value: number, type: MetricFormat) => string
) {
  if (!previous) return "No previous-month component baseline is available.";

  const factors = [
    { label: "Misc. Transactions", key: "miscTransaction" },
    { label: "Lost Inventory", key: "lostTotal" },
    { label: "Inventory Charges", key: "platformInventoryStorageFee" },
    { label: "Subscription Fees", key: "subscriptionFees" },
  ].map((factor) => {
    const currentValue = Math.abs(current.values[factor.key] ?? 0);
    const previousValue = Math.abs(previous.values[factor.key] ?? 0);
    return {
      ...factor,
      currentValue,
      previousValue,
      delta: currentValue - previousValue,
      percentage: percentageChange(currentValue, previousValue),
    };
  });

  const movingFactors = factors
    .filter((factor) => Math.abs(factor.delta) >= 0.005)
    .sort((a, b) => Math.abs(b.delta) - Math.abs(a.delta));

  if (!movingFactors.length) {
    return "Tracked Amazon-related cost components were unchanged month over month.";
  }

  const strongest = movingFactors[0];
  const movementLabel = strongest.delta > 0 ? "Largest increase" : "Largest saving";
  const movementPct = strongest.percentage === null
    ? "new cost"
    : `${strongest.percentage > 0 ? "+" : ""}${strongest.percentage.toFixed(1)}%`;
  const absoluteMovement = `${strongest.delta > 0 ? "+" : "-"}${format(Math.abs(strongest.delta), "currency")}`;

  return `${movementLabel}: ${strongest.label} ${format(strongest.previousValue, "currency")} → ${format(strongest.currentValue, "currency")} (${movementPct}, ${absoluteMovement}).`;
}

function buildAmazonChargesSalesShareInsight(
  current: MonthSnapshot,
  format: (value: number, type: MetricFormat) => string
) {
  const amazonCharges = Math.abs(current.values.platformFee ?? 0);
  const netSales = Math.abs(current.values.netSales ?? 0);

  if (netSales <= 0) {
    return "Amazon Charges as a share of net sales cannot be calculated because net sales are zero.";
  }

  const share = safePercent(amazonCharges, netSales);
  return `Amazon Charges are ${format(share, "percent")} of net sales (${format(amazonCharges, "currency")} of ${format(netSales, "currency")}).`;
}

function percentageChange(current: number, previous?: number) {
  if (previous === undefined || previous === null || previous === 0) return null;
  return ((current - previous) / Math.abs(previous)) * 100;
}

function movementStatus(delta: number | null): MovementStatus {
  if (delta !== null && delta >= 4) return "up";
  if (delta !== null && delta <= -4) return "down";
  return "stable";
}

const movementTheme: Record<MovementStatus, { label: string; text: string; border: string; bg: string; softBg: string }> = {
  up: { label: "Growing", text: "text-[#078B70]", border: "border-[#4FA98D] border-t-4 border-t-[#4FA98D]", bg: "bg-[#078B70]", softBg: "bg-[#F0FAF7]" },
  down: { label: "Down", text: "text-[#D94B4B]", border: "border-[#D97A7A] border-t-4 border-t-[#D97A7A]", bg: "bg-[#D94B4B]", softBg: "bg-[#FFF5F5]" },
  stable: { label: "Stable", text: "text-[#2878B8]", border: "border-[#6EA7D2] border-t-4 border-t-[#6EA7D2]", bg: "bg-[#2878B8]", softBg: "bg-[#F3F9FE]" },
};

function currencyFromCountry(country: string) {
  if (["uk", "gb", "gbr"].includes(country)) return "GBP";
  if (["ca", "can", "canada"].includes(country)) return "CAD";
  if (["in", "ind", "india"].includes(country)) return "INR";
  if (["eu", "de", "fr", "it", "es"].includes(country)) return "EUR";
  return "USD";
}

function makeFormatter(currency: string) {
  return (value: number, type: MetricFormat) => {
    if (!Number.isFinite(value)) return "—";

    // Whole currency value - no decimals
    if (type === "currencyWhole") {
      return new Intl.NumberFormat("en-US", {
        style: "currency",
        currency,
        minimumFractionDigits: 0,
        maximumFractionDigits: 0,
      }).format(value);
    }

    // Existing currency behaviour
    if (type === "currency") {
      const abs = Math.abs(value);
      const maximumFractionDigits = abs >= 1000 ? 0 : 2;

      return new Intl.NumberFormat("en-US", {
        style: "currency",
        currency,
        maximumFractionDigits,
      }).format(value);
    }

    if (type === "percent") return `${value.toFixed(2)}%`;

    if (type === "decimal") return value.toFixed(2);

    return new Intl.NumberFormat("en-US", {
      maximumFractionDigits: 0,
    }).format(value);
  };
}


function relationText(label: string, part: number, whole: number, format: (value: number, type: MetricFormat) => string) {
  return `${label}: ${format(safePercent(part, whole), "percent")} of net sales.`;
}

const metricDefinitions: MetricDefinition[] = [
  {
    key: "totalQuantity",
    title: "Units Sold",
    category: "Revenue & Demand",
    icon: "box",
    format: "number",
    detail: (s, f) => `${f(s.values.returnQuantity, "number")} units were returned this month.`,
  },
  {
    key: "netSales",
    title: "Net Sales",
    category: "Revenue & Demand",
    icon: "trend",
    format: "currencyWhole",
    detail: (s, f) => `Net sales after refunds, credits and promotions are ${f(s.values.netSales, "currency")}.`,
  },
  {
    key: "asp",
    title: "ASP",
    category: "Revenue & Demand",
    icon: "spark",
    format: "currency",
    detail: (s, f) => `Average selling price is ${f(s.values.asp, "currency")} per unit.`,
  },
  {
    key: "cm2Profit",
    title: "CM2 Profit",
    category: "Profitability",
    icon: "coin",
    format: "currencyWhole",
    detail: (s, f) => `CM2 margin is ${f(s.values.cm2Margin, "percent")} on current net sales.`,
  },
  {
    key: "tacos",
    title: "TACoS",
    category: "Advertising & Promotion",
    icon: "target",
    format: "percent",
    inverseTrend: true,
    detail: (s, f) => `Total advertising cost is ${f(s.values.tacos, "percent")} of net sales. Lower TACoS is better.`,
  },
  {
    key: "agedInventory180Plus",
    title: "Ageing Inventory 180+",
    category: "Inventory & Dispatch",
    icon: "box",
    format: "number",
    inverseTrend: true,
    detail: (s, f) => `181–270 days: ${f(s.values.agedInventory181To270, "number")}; 271–365 days: ${f(s.values.agedInventory271To365, "number")}; 365+ days: ${f(s.values.agedInventory365Plus, "number")}.`,
  },
  {
    key: "platformFee",
    title: "Amazon Charges",
    category: "Amazon Fees & Charges",
    icon: "coin",
    format: "currency",
    inverseTrend: true,
    detail: (s, f) => `Amazon Charges are ${f(safePercent(Math.abs(s.values.platformFee), Math.abs(s.values.netSales)), "percent")} of net sales.`,
  },
  {
    key: "promotionalRebates",
    title: "Promotional Rebate",
    category: "Advertising & Promotion",
    icon: "spark",
    format: "currencyWhole",
    inverseTrend: true,
    detail: (s, f) => `Promotional rebate is ${f(Math.abs(s.values.rebatePercent), "percent")} of net sales.`,
  },
];

function Sparkline({
  values,
  status,
}: {
  values: number[];
  status: MovementStatus;
}) {
  const areaClipId = `business-sparkline-area-${useId().replace(/:/g, "")}`;

  const width = 180;
  const height = 44;

  const raw = values.filter((value) => Number.isFinite(value));

  const startValue = raw[0] ?? 0;
  const endValue = raw[raw.length - 1] ?? startValue;

  /*
   * IMPORTANT:
   *
   * Up / Down graph actual metric movement follow karega.
   *
   * Lekin agar CARD status Stable hai (for example +1.85%),
   * to graph ko actual slight increase/decrease follow nahi karna hai.
   * Stable graph always horizontal zig-zag dikhega.
   */
  const actualDirection: MovementStatus =
    endValue > startValue
      ? "up"
      : endValue < startValue
        ? "down"
        : "stable";

  const direction: MovementStatus =
    status === "stable"
      ? "stable"
      : actualDirection;

  const makeMiniTrend = () => {
    const count = 7;

    const scale = Math.max(
      Math.abs(startValue),
      Math.abs(endValue),
      1
    );

    const realMove = endValue - startValue;

    /*
     * STABLE
     *
     * Always create the same sideways zig-zag pattern.
     * We intentionally don't return raw history here,
     * because raw values may have a slight upward/downward slope
     * even though the card is classified as Stable.
     */
    if (direction === "stable") {
      const center =
        raw.length > 0
          ? raw.reduce((sum, value) => sum + value, 0) / raw.length
          : (startValue + endValue) / 2;

      const stableWiggle = Math.max(
        Math.abs(center) * 0.012,
        0.35
      );

      /*
       * Starts and ends at same level.
       * Balanced zig-zag = visually stable.
       */
      const stableOffsets = [
        0,
        0.24,
        -0.22,
        0.2,
        -0.18,
        0.14,
        0,
      ];

      return stableOffsets.map(
        (offset) => center + offset * stableWiggle
      );
    }

    /*
     * UP / DOWN
     *
     * If enough real historical points exist,
     * continue using actual data.
     */
    if (raw.length > 2) {
      return raw;
    }

    /*
     * If only previous + current month exist,
     * create a visually useful mini trend while
     * maintaining the real overall direction.
     */
    const wiggle = Math.max(
      Math.abs(realMove) * 0.28,
      scale * 0.018
    );

    const offsets = [
      0,
      0.55,
      -0.28,
      0.42,
      -0.18,
      0.32,
      0,
    ];

    /*
     * Keep enough visual movement so a very small
     * change still looks directional.
     */
    const visualMove =
      Math.sign(realMove || (direction === "up" ? 1 : -1)) *
      Math.max(
        Math.abs(realMove),
        scale * 0.045
      );

    return offsets.map((offset, index) => {
      const progress = index / (count - 1);

      const base =
        startValue +
        visualMove * progress;

      return base + offset * wiggle;
    });
  };

  const usable = makeMiniTrend();

  const min = Math.min(...usable);
  const max = Math.max(...usable);

  const visualPadding = Math.max(
    (max - min) * 0.18,
    Math.max(Math.abs(max), 1) * 0.01
  );

  const low = min - visualPadding;
  const high = max + visualPadding;
  const range = high - low || 1;

  const pointList = usable.map((value, index) => {
    const x =
      (index / Math.max(usable.length - 1, 1)) *
      width;

    const y =
      height -
      4 -
      ((value - low) / range) *
        (height - 8);

    return {
      x,
      y,
    };
  });

  const toAreaPoints = (linePoints: string) =>
    `0,${height} ${linePoints} ${width},${height}`;

  const points = pointList
    .map(({ x, y }) => `${x},${y}`)
    .join(" ");

  /*
   * Animation starts from a straight horizontal line.
   * Then graph reveals into its final shape.
   *
   * This now also applies to Stable cards.
   */
  const introY =
    direction === "stable"
      ? height / 2
      : pointList[0]?.y ?? height / 2;

  const introPoints = pointList
    .map(({ x }) => `${x},${introY}`)
    .join(" ");

  /*
   * BEFORE:
   * direction !== "stable" && pointList.length > 1
   *
   * NOW:
   * Stable also gets animation.
   */
  const shouldAnimateTrend =
    pointList.length > 1;

  const trendAnimationProps = {
    dur: "2.4s",
    repeatCount: "indefinite",
    keyTimes: "0;0.58;1",
    calcMode: "spline",
    keySplines:
      "0.22 1 0.36 1; 0.4 0 1 1",
  };

  const revealAnimationProps = {
    ...trendAnimationProps,
    values: "1; 0; 0",
  };

  const areaRevealAnimationProps = {
    ...trendAnimationProps,
    values: `0; ${width}; ${width}`,
  };

  const first = pointList[0];
  const last =
    pointList[pointList.length - 1];

  const areaPoints =
    `0,${height} ${points} ${width},${height}`;

  const introAreaPoints =
    toAreaPoints(introPoints);

  return (
    <svg
      viewBox={`0 0 ${width} ${height}`}
      className="business-sparkline-svg h-10 w-full"
      preserveAspectRatio="none"
      aria-hidden="true"
    >
      <defs>
        <clipPath
          id={areaClipId}
          clipPathUnits="userSpaceOnUse"
        >
          <rect
            x="0"
            y="0"
            width={width}
            height={height}
          >
            {shouldAnimateTrend ? (
              <animate
                className="business-sparkline-animate"
                attributeName="width"
                {...areaRevealAnimationProps}
              />
            ) : null}
          </rect>
        </clipPath>
      </defs>

      {/* Soft area below graph */}
      <polygon
        points={areaPoints}
        fill="currentColor"
        opacity="0.055"
        clipPath={`url(#${areaClipId})`}
      >
        {shouldAnimateTrend ? (
          <animate
            className="business-sparkline-animate"
            attributeName="points"
            values={`${introAreaPoints}; ${areaPoints}; ${areaPoints}`}
            {...trendAnimationProps}
          />
        ) : null}
      </polygon>

      {/* Background / glow line */}
      <polyline
        points={points}
        fill="none"
        stroke="currentColor"
        strokeWidth="5"
        strokeLinecap="round"
        strokeLinejoin="round"
        opacity="0.07"
        pathLength={1}
        strokeDasharray="1"
        strokeDashoffset="0"
      >
        {shouldAnimateTrend ? (
          <animate
            className="business-sparkline-animate"
            attributeName="points"
            values={`${introPoints}; ${points}; ${points}`}
            {...trendAnimationProps}
          />
        ) : null}

        {shouldAnimateTrend ? (
          <animate
            className="business-sparkline-animate"
            attributeName="stroke-dashoffset"
            {...revealAnimationProps}
          />
        ) : null}
      </polyline>

      {/* Main graph line */}
      <polyline
        points={points}
        fill="none"
        stroke="currentColor"
        strokeWidth="2"
        strokeLinecap="round"
        strokeLinejoin="round"
        pathLength={1}
        strokeDasharray="1"
        strokeDashoffset="0"
      >
        {shouldAnimateTrend ? (
          <animate
            className="business-sparkline-animate"
            attributeName="points"
            values={`${introPoints}; ${points}; ${points}`}
            {...trendAnimationProps}
          />
        ) : null}

        {shouldAnimateTrend ? (
          <animate
            className="business-sparkline-animate"
            attributeName="stroke-dashoffset"
            {...revealAnimationProps}
          />
        ) : null}
      </polyline>

      {/* End point */}
      {last ? (
        <circle
          cx={last.x}
          cy={last.y}
          r="2.5"
          fill="white"
          stroke="currentColor"
          strokeWidth="1.6"
        >
          {shouldAnimateTrend ? (
            <animate
              className="business-sparkline-animate"
              attributeName="cx"
              values={`${first?.x ?? last.x}; ${last.x}; ${last.x}`}
              {...trendAnimationProps}
            />
          ) : null}

          {shouldAnimateTrend ? (
            <animate
              className="business-sparkline-animate"
              attributeName="cy"
              values={`${introY}; ${last.y}; ${last.y}`}
              {...trendAnimationProps}
            />
          ) : null}
        </circle>
      ) : null}
    </svg>
  );
}

function MetricFlipCard({
  definition,
  snapshots,
  currency,
  unitContributorData,
    tacosDeltaPct,
}: {
  definition: MetricDefinition;
  snapshots: MonthSnapshot[];
  currency: string;
  unitContributorData: MonthlyMetricRow[];
  tacosDeltaPct: number | null;
}) {
  const format = makeFormatter(currency);
  const current = snapshots[snapshots.length - 1];
  const previous = snapshots[snapshots.length - 2];
  const currentValue = current.values[definition.key] ?? 0;
  const previousValue = previous?.values[definition.key];
  const isTacos = definition.key === "tacos";
  const delta = isTacos ? tacosDeltaPct : percentageChange(currentValue, previousValue);
  const rawStatus = definition.key === "agedInventory180Plus" && delta !== null
    ? delta > 0
      ? "up"
      : delta < 0
        ? "down"
        : "stable"
    : movementStatus(delta);
  const status: MovementStatus = definition.inverseTrend
    ? rawStatus === "up"
      ? "down"
      : rawStatus === "down"
        ? "up"
        : "stable"
    : rawStatus;
  const theme = movementTheme[status];
  const history = snapshots.map((snapshot) => snapshot.values[definition.key] ?? 0);
  const deltaText = delta === null ? "No prev data" : `${delta >= 0 ? "+" : ""}${delta.toFixed(2)}%`;
  const movementPoint = delta === null
    ? "Add at least one previous month to activate MoM comparison."
    : `${definition.title} ${Math.abs(delta) < 0.005 ? "was flat" : delta > 0 ? "increased" : "decreased"} by ${Math.abs(delta).toFixed(2)}% month over month.${definition.inverseTrend && Math.abs(delta) >= 0.005 ? (delta > 0 ? " Higher is unfavorable." : " Lower is favorable.") : ""}`;
  const isUnitsSold = definition.key === "totalQuantity";
  const isNetSales = definition.key === "netSales";
  const isAsp = definition.key === "asp";
  const isCm2Profit = definition.key === "cm2Profit";
  const isOtherExpense = definition.key === "platformFee";
  const isPromotionalRebate = definition.key === "promotionalRebates";
  const hasProductMovementAnalysis = isUnitsSold || isNetSales || isAsp;
  const hasCustomMovementAnalysis = hasProductMovementAnalysis || isCm2Profit || isTacos || isOtherExpense || isPromotionalRebate;
  const productContributorInsight = hasProductMovementAnalysis
    ? buildProductContributorInsight(
      unitContributorData,
      isUnitsSold ? "units" : isNetSales ? "netSales" : "asp",
      previousValue === undefined ? undefined : currentValue - previousValue
    )
    : "";
  const highestReturnSku = isUnitsSold
    ? buildHighestReturnSkuInsight(unitContributorData)
    : null;
  const unitsReturnInsight = highestReturnSku
    ? `${format(current.values.returnQuantity ?? 0, "number")} units returned; ${highestReturnSku.label} had the highest return rate (${highestReturnSku.returnRate.toFixed(1)}%).`
    : definition.detail(current, format);
  const highestRefundSalesSku = isNetSales
    ? buildHighestRefundSalesSkuInsight(unitContributorData)
    : null;
  const refundSalesInsight = highestRefundSalesSku
    ? `${format(Math.abs(current.values.refundSales ?? 0), "currency")} refund sales; ${highestRefundSalesSku.label} had the highest refund-sales rate (${highestRefundSalesSku.refundRate.toFixed(1)}%).`
    : `${format(Math.abs(current.values.refundSales ?? 0), "currency")} refund sales this month.`;
  const aspRange = isAsp ? buildAspRangeInsight(unitContributorData) : null;
  const aspRangeInsight = aspRange
    ? `Highest ASP: ${aspRange.highest.label} (${format(aspRange.highest.asp, "currency")}); lowest ASP: ${aspRange.lowest.label} (${format(aspRange.lowest.asp, "currency")}).`
    : "No product-level ASP data is available.";
  const cm2FactorInsight = isCm2Profit
    ? buildCm2FactorInsight(current, previous)
    : "";
  const acosContributorInsight = isTacos
    ? buildAcosContributorInsight(
      unitContributorData,
      previousValue === undefined ? undefined : currentValue - previousValue
    )
    : "";
  const amazonChargesMovementInsight = isOtherExpense
    ? buildAmazonChargesMovementInsight(current, previous, format)
    : "";
  const amazonChargesComponentInsight = isOtherExpense
    ? buildAmazonChargesComponentInsight(current, previous, format)
    : "";
  const amazonChargesSalesShareInsight = isOtherExpense
    ? buildAmazonChargesSalesShareInsight(current, format)
    : "";
  const promotionalRebateInsight = isPromotionalRebate
    ? buildPromotionalRebateInsight(unitContributorData)
    : null;
  const customSecondInsight = isCm2Profit
    ? cm2FactorInsight
    : isTacos
      ? acosContributorInsight
      : isOtherExpense
        ? amazonChargesComponentInsight
        : isPromotionalRebate
          ? promotionalRebateInsight?.highest ?? ""
          : productContributorInsight;
  const customThirdInsight = isUnitsSold
    ? unitsReturnInsight
    : isNetSales
      ? refundSalesInsight
      : isAsp
        ? aspRangeInsight
        : isTacos
          ? ""
          : isOtherExpense
            ? amazonChargesSalesShareInsight
            : isPromotionalRebate
              ? promotionalRebateInsight?.improved ?? ""
              : definition.detail(current, format);

  return <div className="group h-[158px] [perspective:1400px] transition-[transform,filter] duration-500 ease-out hover:-translate-y-1.5 hover:scale-[1.012] focus-within:-translate-y-1.5 focus-within:scale-[1.012]">
    <div className="relative h-full w-full transition-transform duration-1000 ease-[cubic-bezier(0.22,1,0.36,1)] [transform-style:preserve-3d] group-hover:[transform:rotateY(180deg)_rotateX(2deg)_translateZ(8px)] group-focus-within:[transform:rotateY(180deg)_rotateX(2deg)_translateZ(8px)]">
      <article className={`absolute inset-0 flex h-full flex-col overflow-hidden rounded-[16px] border ${theme.border} bg-white p-3.5 shadow-[0_2px_7px_rgba(16,35,58,0.10)] transition-[box-shadow,border-color] duration-500 group-hover:shadow-[0_16px_34px_rgba(16,35,58,0.16)] [backface-visibility:hidden] [transform:translateZ(1px)]`}>
        <span className={`pointer-events-none absolute -right-8 -top-8 h-20 w-20 rounded-full ${theme.softBg} opacity-75 blur-2xl transition-transform duration-1000 group-hover:scale-125`} />

        <div className="relative z-10 flex items-start justify-between gap-3">
          <div className="flex min-w-0 items-center gap-2.5">
            <div>
              <h3 className="xl:text-sm text-xs font-semibold leading-4 text-[#17304F]">{definition.title}</h3>
              <p className="mt-0.5 text-[9px] text-[#738299]">{definition.category}</p>
            </div>
          </div>
          <span className={`rounded-full px-2 py-1 text-[9px] font-semibold ${theme.softBg} ${theme.text}`}></span>
        </div>

        <div className=" z-10 mt-8 flex min-h-0  items-start justify-between gap-4">
          <div className="min-w-0 shrink-0">
            <div className="min-[1700px]:text-[24px] xl:text-base text-sm font-semibold tracking-[-0.025em] text-charcoal-500">{format(currentValue, definition.format)}</div>
            <div className=" flex items-center gap-1.5">
              <span className={`xl:text-[12px] text-[10px] font-semibold ${theme.text}`}>{deltaText}</span>
            </div>
          </div>

          <div className={`w-[42%] min-w-[105px] max-w-[145px]   ${theme.text}`}>
            <Sparkline
  values={history}
  status={status}
/>
          </div>
        </div>

        {/* <div className="relative z-10 mt-1 flex items-center justify-between text-[8px] text-[#8793A4]">
          <span>{previous?.label ?? current.label}</span>
          <span>Hover for analysis</span>
          <span>{current.label}</span>
        </div> */}
      </article>

      <article className={`absolute inset-0 h-full overflow-hidden rounded-[16px] border ${theme.border} bg-white p-3.5 shadow-[0_16px_34px_rgba(16,35,58,0.16)] [backface-visibility:hidden] [transform:rotateY(180deg)_translateZ(1px)]`}>
        <span className={`pointer-events-none absolute -right-8 -top-8 h-20 w-20 rounded-full ${theme.softBg} opacity-75 blur-2xl`} />
        <div className="relative z-10 flex items-center gap-2">
          <span className={`flex h-7 w-7 items-center justify-center rounded-full ${theme.softBg} ${theme.text}`}><Icon name="spark" className="h-3.5 w-3.5" /></span>
          <div>
            <h3 className="xl:text-sm text-xs font-semibold text-[#17304F]">{definition.title} Analysis</h3>
            <p className="min-[1700px]:text-[10px] xl:text-[9px] text-[8px] text-[#75849A]">
              {current.label} business context
            </p>
          </div>
        </div>
        <ul className="relative z-10 min-[1700px]:mt-3 mt-2.5 min-[1700px]:space-y-1.5 space-y-1 min-[1700px]:text-[12px] xl:text-[10px] text-[8px] min-[1700px]:leading-[13px] leading-[11px] text-[#40536C]">
          {hasCustomMovementAnalysis ? <>
            <li className="flex gap-2">
              <span className={`mt-1 h-1.5 w-1.5 shrink-0 rounded-full ${theme.bg}`} />
              {isOtherExpense ? (
                <span>{amazonChargesMovementInsight}</span>
              ) : (
                <span>
                  Previous <strong className="text-charcoal-500">{format(previousValue ?? 0, definition.format)}</strong>
                  {" → "}Current <strong className="text-charcoal-500">{format(currentValue, definition.format)}</strong>
                  {" "}<strong className={theme.text}>({deltaText})</strong>
                </span>
              )}
            </li>
            <li className="flex gap-2">
              <span className={`mt-1 h-1.5 w-1.5 shrink-0 rounded-full ${theme.bg}`} />
              <span>{customSecondInsight}</span>
            </li>
            {customThirdInsight ? <li className="flex gap-2">
              <span className={`mt-1 h-1.5 w-1.5 shrink-0 rounded-full ${theme.bg}`} />
              <span>{customThirdInsight}</span>
            </li> : null}
          </> : <>
            <li className="flex gap-2"><span className={`mt-1 h-1.5 w-1.5 shrink-0 rounded-full ${theme.bg}`} /><span>Current: <strong className="text-charcoal-500">{format(currentValue, definition.format)}</strong>{previous ? <> · Previous: <strong className="text-charcoal-500">{format(previousValue ?? 0, definition.format)}</strong></> : null}</span></li>
            <li className="flex gap-2"><span className={`mt-1 h-1.5 w-1.5 shrink-0 rounded-full ${theme.bg}`} /><span>{movementPoint}</span></li>
            <li className="flex gap-2"><span className={`mt-1 h-1.5 w-1.5 shrink-0 rounded-full ${theme.bg}`} /><span>{definition.detail(current, format)}</span></li>
          </>}
        </ul>
      </article>
    </div>
  </div>;
}


const actionMetricDisplayOrder = new Map([
  ["Products", 0],
  ["SKUs", 0],
  ["Affected SKUs", 0],
  ["New SKUs", 0],
  ["Sea dispatch", 1],
  ["Air dispatch", 2],
]);

const actionItemViews = ["Action Items", "Action Taken", "Action Resolved", "Action Assigned"] as const;
const actionRowButton = "inline-flex min-h-9 items-center justify-center gap-1.5 rounded-lg border border-[#9FD1C6] px-2.5 py-1 text-center text-[11px] font-semibold leading-tight text-[#087D68] transition hover:bg-[#E4F5F1] @min-[60rem]:min-h-8 @min-[60rem]:px-1.5 @min-[60rem]:text-[10px]";

function ActionItemsView({
  items,
  resolvedItems,
  onActionTaken,
  assignmentScope,
  settingsLink,
}: {
  items: DashboardActionItem[];
  resolvedItems: DashboardActionItem[];
  onActionTaken?: (item: DashboardActionItem, taken: boolean) => void;
  assignmentScope?: AssignmentScope;
  settingsLink?: React.ReactNode;
}) {
  const router = useRouter();
  const params = useParams();
  const [view, setView] = useState<(typeof actionItemViews)[number]>("Action Items");
  const [showGuide, setShowGuide] = useState(true);
  const { role, assignments, openAssignment, refresh, saveAssignment, error: assignmentError } = useTeamAssignments();
  const [assignmentDialog, setAssignmentDialog] = useState<{ item?: DashboardActionItem; existing?: TeamAssignment } | null>(null);
  const [savingAssignmentId, setSavingAssignmentId] = useState<string | null>(null);
  const [updateError, setUpdateError] = useState("");
  const getRouteParam = (value: string | string[] | undefined) =>
    Array.isArray(value) ? value[0] ?? "" : value ?? "";

  // Keep navigation tied to the dashboard route exactly as before.
  // Global filtering is carried separately in the `products` query param.
  const countryName = getRouteParam(params?.countryName as string | string[] | undefined);
  const month = getRouteParam(params?.month as string | string[] | undefined);
  const year = getRouteParam(params?.year as string | string[] | undefined);

  const getActionHref = (item: DashboardActionItem) => {
    // Explicit item destinations take precedence over category fallbacks.
    // Referral Fees uses this to open Expense Reconciliation.
    if (item.actionHref) return item.actionHref;

    if (!countryName || !month || !year) return null;

    const countryPath = encodeURIComponent(countryName);
    const monthPath = encodeURIComponent(month);
    const yearPath = encodeURIComponent(year);

    const actionSearch = new URLSearchParams();
    actionSearch.set("actionItem", item.id);
    addCm2ThresholdParam(actionSearch, item);

    const affectedSkus = Array.from(
      new Set(
        (item.affected_skus || [])
          .map((sku) => String(sku || "").trim())
          .filter(Boolean)
      )
    );

    if (affectedSkus.length > 0) {
      actionSearch.set("skus", affectedSkus.join(","));
    }

    // Global P&L rows are grouped by product_name and have a blank SKU.
    // Send product names separately so the focused table can match them safely.
    const affectedProducts = Array.from(
      new Set(
        (item.affected_products || [])
          .map((product) => String(product || "").trim())
          .filter(Boolean)
      )
    );

    if (affectedProducts.length > 0) {
      actionSearch.set("products", affectedProducts.join("|"));
    }

    const actionQuery = actionSearch.toString();
    const querySuffix = actionQuery ? `?${actionQuery}` : "";

    // Dispatch opens Dispatch Planning and filters the dispatch product table.
    if (item.id === "dispatch-required") {
      return `/inventory-forecast/${countryPath}/${monthPath}/${yearPath}${querySuffix}#dispatch`;
    }

    // All other inventory actions open Inventory Insights and filter only the
    // Ageing / Current Inventory table. Inventory cards/charts stay untouched.
    if (item.category === "Inventory & Dispatch") {
      return `/live-dashboard/${countryPath}/${monthPath}/${yearPath}${querySuffix}#inventory-insights`;
    }

    // Returns, Ads and Finance actions (including Negative CM2 / Promotions)
    // open P&L and filter only the productwise table. Dashboard cards stay intact.
    if (["Returns", "Ads", "Finance"].includes(item.category)) {
      return `/live-dashboard/${countryPath}/${monthPath}/${yearPath}${querySuffix}#pnl-mtd`;
    }

    return null;
  };

  const handleActionClick = (item: DashboardActionItem) => {
    const href = getActionHref(item);
    if (!href) return;

    if (typeof window === "undefined") {
      router.push(href);
      return;
    }

    const targetUrl = new URL(href, window.location.origin);
    const targetHash = targetUrl.hash.replace("#", "");

    // If we are already on the same Live Dashboard route, update the hash
    // and notify the dashboard's existing hash-navigation listener.
    if (targetUrl.pathname === window.location.pathname) {
      window.history.pushState(
        null,
        "",
        `${targetUrl.pathname}${targetUrl.search}${targetUrl.hash}`
      );

      if (targetHash) {
    window.dispatchEvent(
        new CustomEvent("page-hash-navigate", {
            detail: { hash: targetHash },
        })
    );
}

      return;
    }

    router.push(href);
  };

  const handleActionLinkClick = (
    event: React.MouseEvent<HTMLAnchorElement>,
    item: DashboardActionItem,
    href: string
  ) => {
    if (typeof window === "undefined") return;
    if (event.metaKey || event.ctrlKey || event.shiftKey || event.altKey) return;

    const targetUrl = new URL(href, window.location.origin);
    if (targetUrl.pathname !== window.location.pathname) return;

    // Keep the dashboard's custom same-page hash navigation behavior while
    // retaining a real link for accessibility and browser link actions.
    event.preventDefault();
    handleActionClick(item);
  };
  const scopedAssignments = assignmentScope ? assignments.filter((assignment) => isAssignmentVisibleInDashboard(assignment, assignmentScope)) : [];
  const activeAssignments = scopedAssignments.filter(({ status }) => status !== "Resolved");
  const findAssignment = (item: DashboardActionItem) => assignmentScope && activeAssignments.find(
    (assignment) => matchesAssignment(assignment, item, assignmentScope)
  );
  const actionItems = items.filter((item) => item.id !== "amazon-fee-pressure").map((item) => {
    const assignment = findAssignment(item);
    return { item, assignment, status: assignment ? assignment.status : item.status };
  });
  for (const assignment of activeAssignments) {
    if (!actionItems.some((row) => row.assignment?.id === assignment.id)) {
      actionItems.push({ item: assignment.item, assignment, status: assignment.status });
    }
  }
  const sharedResolved = scopedAssignments.filter(({ status }) => status === "Resolved").map(
    (assignment) => ({ item: assignment.item, assignment, status: "Action Resolved" as const })
  );
  const resolved = [...sharedResolved, ...resolvedItems.filter((item) => !scopedAssignments.some(
    (assignment) => assignmentScope && matchesAssignment(assignment, item, assignmentScope)
  )).map((item) => ({ item, assignment: undefined, status: "Action Resolved" as const }))];
  const taken = actionItems.filter(({ status }) => status === "Action Taken");
  const sent = [...actionItems.filter(({ assignment }) => assignment), ...sharedResolved];
  const assignmentOrder = ({ assignment }: { assignment?: TeamAssignment }) => {
    if (role === "owner") return Number(Boolean(assignment));
    if (role === "member") return Number(!assignment?.can_act);
    return 0;
  };
  const itemsByView = {
    "Action Items": actionItems,
    "Action Taken": taken,
    "Action Resolved": resolved,
    "Action Assigned": sent,
  };
  const visible = [...itemsByView[view]].sort((a, b) => assignmentOrder(a) - assignmentOrder(b));
  const showAssignmentPeople = role === "owner" && view === "Action Assigned";
  const countLabel = {
    "Action Items": `${actionItems.length} active · ${taken.length} taken`,
    "Action Taken": `${taken.length} taken`,
    "Action Resolved": `${resolved.length} resolved`,
    "Action Assigned": `${sent.length} sent`,
  }[view];

  async function takeAssignedItem(assignmentId: string) {
    setSavingAssignmentId(assignmentId);
    setUpdateError("");
    try {
      const { assignment } = await updateMemberAssignment(assignmentId, "take");
      saveAssignment(assignment);
    } catch (error) {
      setUpdateError(error instanceof Error ? error.message : "Could not mark this action taken.");
    } finally {
      setSavingAssignmentId(null);
    }
  }

  return <div className="@container w-full min-w-0 space-y-3">
    <div className="flex flex-wrap items-center justify-between gap-3">
      <div role="group" aria-label="Action item status filter" className="grid w-full grid-cols-2 gap-2 @min-[35rem]:flex @min-[35rem]:w-auto @min-[35rem]:flex-wrap">
        {actionItemViews.map((filter) => <button
          key={filter}
          type="button"
          aria-pressed={view === filter}
          onClick={() => setView(filter)}
          className={`inline-flex min-h-9 items-center justify-center rounded-lg border px-3 text-center text-xs font-semibold shadow-[0_1px_2px_rgba(16,35,58,0.06)] transition ${view === filter ? "border-[#7ABFB2] bg-[#E8F7F3] text-[#087D68]" : "border-[#DDE5E8] bg-white text-[#263750] hover:border-[#AFC9C3]"}`}
        >
          {filter}
        </button>)}
      </div>
      <div className="flex w-full flex-wrap items-center gap-2 text-[11px] font-medium text-[#65758B] @min-[35rem]:ml-auto @min-[35rem]:w-auto @min-[35rem]:justify-end">
        <span className="w-full @min-[35rem]:mr-1 @min-[35rem]:w-auto">{countLabel}</span>
        {settingsLink}
        {role === "owner" && assignmentScope && <button type="button" onClick={() => setAssignmentDialog({})}
          className="inline-flex h-9 items-center rounded-lg border border-[#9FD1C6] bg-white px-3 text-xs font-semibold text-[#087D68] shadow-sm hover:bg-[#EDF8F5]">
          New action item
        </button>}
      </div>
    </div>

    {assignmentError && assignmentScope && <p role="status" className="text-xs text-[#7B514B]">
      Could not load team assignments. <button type="button" onClick={() => void refresh()} className="underline">Try again</button>
    </p>}
    {updateError && <p role="alert" className="text-xs text-[#7B514B]">{updateError}</p>}

    {visible.length === 0 ? <div className="rounded-xl border border-dashed border-[#CFE0DC] bg-[#F8FCFB] px-6 py-14 text-center">
      <div className="mx-auto mb-3 flex h-10 w-10 items-center justify-center rounded-full bg-[#E8F6F2] text-green-500"><Icon name="check" className="h-5 w-5" /></div>
      <p className="font-semibold text-[#17304F]">No action items in this view</p>
    </div> : <div className="overflow-hidden rounded-xl border border-[#DDE5E8] bg-white shadow-sm">
      {showGuide && (
        <aside aria-label="How to use Action Items" className="relative m-2 rounded-lg bg-[#EAF7F4] px-3 py-2.5 pr-10 text-[11px] leading-relaxed text-[#253750]">
          <div className="flex flex-wrap items-center gap-x-4 gap-y-2 @min-[60rem]:gap-x-5">
            <p className="flex items-center gap-2 font-semibold text-[#17304F]">
              <Info aria-hidden="true" className="h-4 w-4 shrink-0 text-[#087D68]" />
              How to use Action Items
            </p>
            <ul className="flex flex-wrap gap-x-4 gap-y-2 @min-[60rem]:gap-x-5">
              <li className="flex items-center gap-2">
                <SquareCheck aria-hidden="true" className="h-4 w-4 shrink-0 text-[#087D68]" />
                <span><strong>Tick checkbox</strong> = Mark as taken</span>
              </li>
              <li className="flex items-center gap-2 @min-[60rem]:border-s @min-[60rem]:border-[#AAD2C9] @min-[60rem]:ps-4">
                <UserRoundPlus aria-hidden="true" className="h-4 w-4 shrink-0 text-[#087D68]" />
                <span><strong>Assign</strong> = Send to team member</span>
              </li>
              <li className="flex items-center gap-2 @min-[60rem]:border-s @min-[60rem]:border-[#AAD2C9] @min-[60rem]:ps-4">
                <Activity aria-hidden="true" className="h-4 w-4 shrink-0 text-[#087D68]" />
                <span><strong>Click status badge</strong> = View activity, comments and reassignment history</span>
              </li>
            </ul>
          </div>
          <button type="button" aria-label="Dismiss Action Items guide" onClick={() => setShowGuide(false)}
            className="absolute end-1.5 top-1.5 grid h-7 w-7 place-items-center rounded-md text-[#087D68] hover:bg-[#D7EEE8]">
            <X aria-hidden="true" className="h-4 w-4" />
          </button>
        </aside>
      )}
      <ul aria-label="Action Items" className="divide-y divide-[#E7ECEF]">
        {visible.map(({ item, assignment, status }) => {
          const ownAssignment = role === "member" && assignment?.can_act;
          const canNavigate = role === "owner" || ownAssignment;
          const canAssign = assignmentScope && (assignment?.country ?? assignmentScope.country).toLowerCase() !== "global" &&
            (assignment ? assignment.can_reassign : role === "owner" || role === "member");
          const canMarkTaken = (role === "owner" && !assignment) || ownAssignment;
          const showMarkTaken = role === "owner" || ownAssignment;
          const markTakenDisabled = !canMarkTaken || Boolean(ownAssignment && (status !== "Pending" || savingAssignmentId !== null));
          const custom = item.category === "Custom";
          const itemResolved = status === "Action Resolved";
          const href = canNavigate && !custom && !itemResolved ? getActionHref(item) : null;
          const unreadComment = assignment?.unread_comment;

          return <li key={assignment?.id ?? item.id}
            className="grid min-w-0 content-center items-center gap-3 px-3 py-3 @min-[42rem]:grid-cols-[minmax(0,1.45fr)_minmax(0,1fr)] @min-[42rem]:px-4 @min-[60rem]:grid-cols-[minmax(0,1.75fr)_minmax(0,1fr)_auto] @min-[60rem]:py-2.5">
            <div className="grid min-w-0 gap-1.5 @min-[42rem]:grid-cols-[4.5rem_minmax(0,1fr)] @min-[42rem]:items-center @min-[42rem]:gap-3">
              <span className={`inline-flex w-fit min-w-[4.25rem] justify-center rounded-md border px-2 py-0.5 text-[10px] font-semibold ${custom ? "border-slate-200 bg-slate-50 text-slate-600" : actionItemPriorityStyles[item.priority].badge}`}>
                {custom ? "Custom" : item.priority}
              </span>

              <div className="min-w-0">
                <div className="flex flex-wrap items-center gap-x-2 gap-y-1">
                  <h3 className="min-w-0 break-words text-xs font-semibold leading-4 text-[#1B2D49]">{item.title}</h3>
                  {assignment ? (
                    <button type="button" title="Open assignment details" onClick={() => openAssignment(assignment.id)}
                      className={`inline-flex min-h-6 max-w-full items-center gap-1 rounded-full px-2 py-1 text-start text-[10px] font-semibold leading-tight hover:underline ${assignmentStatusStyle[assignment.status]}`}>
                      <Activity aria-hidden="true" className="h-3.5 w-3.5 shrink-0" />
                      <span className="min-w-0 break-words">{!showAssignmentPeople && `Assigned to ${assignment.member_name} · `}{assignment.status}</span>
                      <ChevronRight aria-hidden="true" className="h-3.5 w-3.5 shrink-0" />
                    </button>
                  ) : status && (
                    <span className={`rounded-full px-2 py-0.5 text-[10px] font-medium ${itemResolved ? "bg-emerald-50 text-emerald-700" : "bg-sky-50 text-sky-700"}`}>{status}</span>
                  )}
                  {assignment && unreadComment && unreadComment.count > 0 && (
                    <button type="button"
                      aria-label={`Open ${unreadComment.count} unread ${unreadComment.count === 1 ? "comment" : "comments"} for ${item.title}`}
                      title={`${unreadComment.count} unread ${unreadComment.count === 1 ? "comment" : "comments"}`}
                      onClick={() => openAssignment(assignment.id, unreadComment.id)}
                      className="inline-flex min-h-6 shrink-0 items-center gap-1 rounded-full border border-[#9FD1C6] bg-[#E8F7F3] px-2 py-0.5 text-[10px] font-semibold tabular-nums text-[#087D68] hover:bg-[#D7EEE8] focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-[#087D68]">
                      <MessageCircle aria-hidden="true" className="h-3.5 w-3.5" />
                      {unreadComment.count > 99 ? "99+" : unreadComment.count}
                    </button>
                  )}
                </div>
                <p className="mt-0.5 whitespace-pre-line break-words text-[11px] leading-4 text-[#536781]">{itemResolved && !custom ? "Latest data confirms the issue is cleared." : item.reason}</p>
                {assignment && showAssignmentPeople && <p className="mt-1 break-words text-[11px] text-[#354760]">
                  <span className="sr-only">Assigned by </span><strong>{assignment.assigned_by_name || "Account owner"}</strong>{" "}
                  <span aria-hidden="true">→</span><span className="sr-only">to</span>{" "}<strong>{assignment.member_name}</strong>
                </p>}
                {assignment && <p className="mt-0.5 text-[10px] text-[#536781]">{custom && `${assignment.country.toUpperCase()} · `}Assigned <time dateTime={assignment.assigned_at}>{formatAssignmentDate(assignment.assigned_at)}</time></p>}
              </div>
            </div>

            {!itemResolved && !custom && item.metrics.length > 0 && <dl className={`grid min-w-0 gap-2 rounded-xl bg-[#F5F7F9] px-2 py-2 ${item.metrics.length > 3 ? "grid-cols-2 @min-[42rem]:grid-cols-4" : "grid-cols-3"}`}>
              {[...item.metrics].sort((a, b) =>
                (actionMetricDisplayOrder.get(a.label) ?? 3) - (actionMetricDisplayOrder.get(b.label) ?? 3)
              ).map(({ label, value }) => <div key={label} className="flex min-w-0 flex-col gap-0.5 text-center">
                <dt className="order-2 break-words text-[10px] leading-tight text-[#536781] @min-[60rem]:text-[9px]">{label}</dt>
                <dd className="order-1 truncate text-xs font-semibold text-[#1B2D49]" title={value}>{value}</dd>
              </div>)}
            </dl>}

            {!itemResolved && (canNavigate || canAssign) && (
              <div className="flex min-w-0 flex-wrap items-center gap-2 @min-[42rem]:col-span-2 @min-[42rem]:justify-end @min-[60rem]:col-span-1 @min-[60rem]:col-start-3 @min-[60rem]:grid @min-[60rem]:grid-cols-[7.5rem_6.25rem_5.5rem] @min-[60rem]:gap-3">
                {canNavigate && (
                  custom && assignment ? (
                    <button type="button" onClick={() => openAssignment(assignment.id)} className={`${actionRowButton} bg-[#F0F9F7] @min-[60rem]:col-start-1`}>
                      {role === "owner" && status === "Action Taken" ? "Review and resolve" : "View details"}
                    </button>
                  ) : href ? (
                    <Link href={href} onClick={(event) => handleActionLinkClick(event, item, href)}
                      className={`${actionRowButton} bg-[#F0F9F7] @min-[60rem]:col-start-1`} title={`Open ${item.action}`}>
                      {item.action}
                    </Link>
                  ) : (
                    <span className="inline-flex min-h-8 items-center justify-center rounded-md border border-[#DDE5E8] bg-[#FAFBFC] px-2 text-center text-[11px] font-semibold text-[#74839A] @min-[60rem]:col-start-1">
                      {item.action}
                    </span>
                  )
                )}
                {showMarkTaken && (
                  <label className={`inline-flex min-h-9 items-center gap-2 text-[11px] leading-tight @min-[60rem]:col-start-2 @min-[60rem]:min-h-8 ${markTakenDisabled ? "text-[#65758B]" : "cursor-pointer text-[#263750]"}`}
                    title={!canMarkTaken ? "The assigned team member can mark this action taken." : undefined}>
                    <input
                      aria-label={`Mark action taken for ${item.title}`}
                      type="checkbox"
                      checked={status === "Action Taken"}
                      disabled={markTakenDisabled}
                      onChange={(event) => {
                        if (ownAssignment && assignment) void takeAssignedItem(assignment.id);
                        else onActionTaken?.(item, event.target.checked);
                      }}
                      className="h-4 w-4 shrink-0 rounded border-[#A8B7C4] accent-[#087D68]"
                    />
                    Mark as taken
                  </label>
                )}
                {canAssign && (
                  <button type="button"
                    aria-label={assignment ? `Reassign ${item.title}` : `Assign ${item.title}`}
                    onClick={() => setAssignmentDialog({ item, existing: assignment })}
                    className={`${actionRowButton} bg-white shadow-sm @min-[60rem]:col-start-3`}>
                    <UserRoundPlus aria-hidden="true" className="h-4 w-4 shrink-0" />
                    {assignment ? "Reassign" : "Assign"}
                  </button>
                )}
              </div>
            )}
          </li>;
        })}
      </ul>
    </div>}
    {assignmentDialog && assignmentScope && <AssignActionItemDialog
      item={assignmentDialog.item}
      scope={{ ...assignmentScope, country: assignmentDialog.existing?.country ?? assignmentScope.country }}
      existing={assignmentDialog.existing}
      onClose={() => setAssignmentDialog(null)}
      onCreated={() => setView("Action Items")}
    />}
  </div>;
}

export function BusinessAnalysisView({
  monthlyData,
  unitContributorData = [],
  currency,
  loading,
  comparisonPeriod = "mtd",
  tacosDeltaPct,
}: {
  monthlyData: MonthlyMetricRow[];
  unitContributorData?: MonthlyMetricRow[];
  currency?: string;
  loading: boolean;
  comparisonPeriod?: "mtd" | "last30";
  tacosDeltaPct: number | null;
}) {
  const snapshots = useMemo(() => buildMonthlySnapshots(monthlyData), [monthlyData]);

  if (loading && !snapshots.length) {
    return (
      <Loader
        fullscreen
        contained
        backgroundClass="bg-white/40"
      />
    );
  }

  if (!snapshots.length) {
    return <div className="rounded-xl border border-dashed border-[#B8D7EE] bg-[#F6FAFD] px-6 py-16 text-center"><div className="mx-auto mb-3 flex h-11 w-11 items-center justify-center rounded-full bg-[#EAF4FB] text-[#2878B8]"><Icon name="trend" className="h-5 w-5" /></div><h2 className="text-base font-semibold text-[#17304F]">Business Analysis data is not available yet</h2></div>;
  }

  const current = snapshots[snapshots.length - 1];
  const previous = snapshots[snapshots.length - 2];
  const resolvedCurrency = currency ?? currencyFromCountry(current.country);

  return <div className="min-w-0 space-y-5 mt-4">
    <div className="flex flex-wrap items-center justify-between gap-4">
      <div className="flex items-center gap-3">
        <div>
          <PageBreadcrumb
            pageTitle="Business Analysis"
            variant="page"
            align="left"
            textSize="2xl"
          />
          <p className="min-[1700px]:text-sm text-xs text-[#50627A]">
            Key business metrics and {comparisonPeriod === "last30" ? "previous 30-day period" : "month-over-month"} movement.
          </p>
        </div>
      </div>
    </div>

    <div className="grid gap-3 sm:grid-cols-2 lg:grid-cols-4">
      {metricDefinitions.map((definition) => (
        <MetricFlipCard
          key={definition.key}
          definition={definition}
          snapshots={snapshots}
          currency={resolvedCurrency}
          unitContributorData={unitContributorData}
          tacosDeltaPct={tacosDeltaPct}
        />
      ))}
    </div>
  </div>;
}

export default function DashboardActionItemsTab({
  actionItems = [],
  resolvedItems = [],
  onActionTaken,
  loading = false,
  error,
  onRetry,
  assignmentScope,
  settingsLink,
}: {
  actionItems?: DashboardActionItem[];
  resolvedItems?: DashboardActionItem[];
  onActionTaken?: (item: DashboardActionItem, taken: boolean) => void;
  loading?: boolean;
  error?: string | null;
  onRetry?: () => void;
  assignmentScope?: AssignmentScope;
  settingsLink?: React.ReactNode;
}) {
  const { assignments, role } = useTeamAssignments();
  const canCreate = role === "owner" && Boolean(assignmentScope);
  const hasItems = actionItems.length > 0 || resolvedItems.length > 0 || Boolean(assignmentScope && assignments.some(
    (assignment) => isAssignmentVisibleInDashboard(assignment, assignmentScope)
  ));
  if (loading && !hasItems && !canCreate && !settingsLink) {
    return (
      <Loader
        fullscreen
        contained
        backgroundClass="bg-white/40"
      />
    );
  }

  if (error && !hasItems && !canCreate && !settingsLink) {
    return <div className="my-4 rounded-xl border border-[#FFD0C7] bg-[#FFF7F5] px-6 py-10 text-center">
      <p className="font-semibold text-[#9F2D20]">Action items could not be loaded</p>
      <p className="mt-1 text-sm text-[#7B514B]">{error}</p>
      {onRetry ? <button type="button" onClick={onRetry} className="mt-4 rounded-md border border-[#D89A90] bg-white px-4 py-2 text-xs font-semibold text-[#9F2D20]">Try again</button> : null}
    </div>;
  }

  return <div className="w-full px-0 py-4">
    {loading && !hasItems && <p role="status" className="mb-3 text-xs text-[#65758B]">Loading dashboard action items…</p>}
    {error && <p role="status" className="mb-3 text-xs text-[#7B514B]">
      Could not refresh action items. {onRetry && <button type="button" onClick={onRetry} className="underline">Try again</button>}
    </p>}
    <ActionItemsView items={actionItems} resolvedItems={resolvedItems} onActionTaken={onActionTaken} assignmentScope={assignmentScope} settingsLink={settingsLink} />
  </div>;
}
