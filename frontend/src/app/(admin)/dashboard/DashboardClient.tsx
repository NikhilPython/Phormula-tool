"use client";

import React, { useCallback, useEffect, useMemo, useRef, useState } from "react";
import Link from "next/link";
import { useSelector } from "react-redux";
import ExcelJS from "exceljs";
import { saveAs } from "file-saver";
import Loader from "@/components/loader/Loader";
import AmazonStatCard, { type AmazonStatCardProps } from "@/components/dashboard/AmazonStatCard";
import SegmentedToggle from "@/components/ui/SegmentedToggle";
// import CurrentInventorySection from "@/components/dashboard/CurrentInventorySection";
import { useCurrentInventoryExcelExport } from "@/lib/inventory/useCurrentInventoryExcelExport";
import { RootState } from "@/lib/store";
import { useAmazonConnections } from "@/lib/utils/useAmazonConnections";
import HashScroll from "@/components/common/HashScroll";
import {
    getISTYearMonth,
    getPrevISTYearMonth,
    getPrevMonthShortLabel,
    getISTDayInfo,
    hasCompletedLast30DaysPeriods,
} from "@/lib/dashboard/date";
import {
    fmtGBP,
    fmtUSD,
    fmtNum,
    fmtPct,
    fmtInt,
    toNumberSafe,
    calculateAmazonFeesPercentage,
    calculateTacos,
    calculateTotalAdvertisingCost,
} from "@/lib/dashboard/format";
import type { RegionKey, RegionMetrics } from "@/lib/dashboard/types";
import { useGetUserDataQuery } from "@/lib/api/profileApi";
import { usePlatform } from "@/components/context/PlatformContext";
import type { PlatformId } from "@/lib/utils/platforms";
import LiveBusinessClient from "@/app/(admin)/live-business-insight/[ranged]/[countryName]/[month]/[year]/liveBusinessClient";
import { useRouter, useParams } from "next/navigation";
import type { ColGroup, LeafCol } from "@/components/ui/table/GroupedCollapsibleTable";
import {
    exportPnLProductwiseBreakdownMtdExcel,
    exportCurrentInventoryExcel,
    exportAgeingRiskHeatmapExcel,
    exportGlobalAgeingRiskHeatmapExcel,
} from "@/lib/excel/exportCurrentInventoryExcel";
import * as XLSX from "xlsx-js-style";
import { fetchCurrentInventoryData, normalizeCurrentInventoryResponse, InventoryRow } from "@/lib/inventory/fetchCurrentInventoryData";
import Alert from "@/components/ui/alert/Alert";
import DashboardStickyKpis from "./DashboardStickyKpis";
import { buildSkuwiseTableColumns } from "./DashboardSkuwiseColumns";
import {
    dummyBarLabels,
    dummyBarValues,
    dummyBiDailySeriesHome,
    dummyBiPeriods,
    dummyCm1ProfitPieData,
    dummyInventoryAlerts,
    dummyInventoryRows,
    dummyLiveBusinessClientData,
    dummyMonthlySkuwiseRowsForTable,
    dummyPrevBarValues,
    dummySalesTargetStats,
    dummyStatData,
    dummyTargetData,
} from "./DashboardPreviewData";
import DashboardPageHeader from "./DashboardPageHeader";
import { PreviewLockedSection } from "./DashboardAccessPanels";
import DashboardLiveSalesTab from "./DashboardLiveSalesTab";
import DashboardProductwisePnlSection from "./DashboardProductwisePnlSection";
import DashboardMtdPlSection from "./DashboardMtdPlSection";
import DashboardInventoryInsightsTab from "./DashboardInventoryInsightsTab";
import DashboardActionItemsTab, {
    BusinessAnalysisView,
    type DashboardActionItem,
    type MonthlyMetricRow,
} from "@/components/dashboard/DashboardActionItemsTab";
import { createZeroInventoryInsightsData } from "@/components/common/inventory/createZeroInventoryInsightsData";
import {
    AGEING_TREND_BUCKET_OPTIONS,
    buildAgeingTrendDataFromInventoryCurrent,
    buildAgeingTrendDataFromSummary,
    buildInventoryInsightsFromResponses,
    getSelectedCountryAgeSummaryResponses,
    getSelectedCountryInventoryResponse,
    inventoryMonthIndexMap,
    sliceByDayRange,
} from "./DashboardInventoryInsightsUtils";
import type {
    ApiDailySeries,
    BiAlignedTotals,
    BiApiResponse,
    Cm1PieSlice,
    CountryTimezoneResponse,
    CurrencyCode,
    DailyPoint,
    FetchLiveBiPayloadArgs,
    GraphDailySeries,
    GrandTotalSkuwiseRow,
    InventoryAgeSummaryApiResponse,
    InventoryAlertRecord,
    InventoryCurrentApiResponse,
    InventoryCurrentRow,
    InventoryInsightsData,
    MonthlySkuwiseRow,
    MonthlySkuwiseTableRow,
    MonthlySpRow,
    PlSummaryTotals,
    ProductwiseMoneyKey,
    UiAlert,
} from "./DashboardTypes";
import { Toaster, toast } from "sonner";
import { useHeaderNotifications } from "@/components/context/NotificationContext";
import {
    ActionItemsRequestError, decodeJwtUserId, getActionItemsCacheKey, getActionItemsHref,
    isFeeVarianceAction, loadDashboardActionItems,
} from "@/lib/dashboard/actionItems";
import { getActionThresholdsHref, type ThresholdObservations } from "@/lib/dashboard/actionThresholds";
import InventoryAgeGraphSection from "@/components/dashboard/InventoryAgeGraphSection";
import SkuRecommendationDrawer from "@/components/dashboard/SkuRecommendationDrawer";
import { CalendarDays } from "lucide-react";
import CustomerReviewsClient from "@/app/(admin)/customer-reviews/[countryName]/[month]/[year]/CustomerReviewsClient";
import type {
    AgeingBucket,
    AgeingRiskHeatmapRow,
    AgeingRiskUnitSalesDataKey,
} from "@/components/common/inventory/AgeingRiskHeatmap";

import type {
    DonutChartItem,
} from "@/components/common/inventory/SkuAgeingDonutChart";

import type {
    AgeingTrendItem,
    AgeingTrendAllSeriesItem,
} from "@/components/common/inventory/AgeingTrendChart";

import type {
    ActionCardItem,
    ActionLogicItem,
} from "@/components/common/inventory/ActionBasedDashboard";
import PageBreadcrumb from "@/components/common/PageBreadCrumb";
import PnlSummaryOverview, {
    type PnlSummaryCountryInventoryMetrics,
    type PnlSummaryOverviewData,
    type SummaryDestination,
} from "@/components/dropdowns/PnlSummaryOverview";

import MonthlyRecapModal, { type MonthlyRecapData } from "@/components/dashboard/MonthlyRecapModal";

import MidMonthTargetReminderModal, {
    type MidMonthTargetReminderData,
} from "@/components/dashboard/MidMonthTargetReminderModal";

type DashboardPnlPlacement = {
    anchor: string;
    side: "before" | "after";
    stage: "in_net_sales" | "before_cm1" | "after_cm1" | "in_ads_spend";
};

type MonthlyRecapHistory = {
    available?: boolean;
    card_metrics: {
        current: Record<string, number>;
        previous: Record<string, number>;
        deltas: Record<string, number | null>;
    };
    current_data: Record<string, unknown>[];
    previous_data: Record<string, unknown>[];
};

async function fetchSharedPnlLayout(country: string, token: string, signal: AbortSignal) {
    const url = new URL(`${baseURL}/pnl/column-layout`);
    url.searchParams.set("surface", "shared");
    url.searchParams.set("country", country);
    const response = await fetch(url.toString(), {
        headers: { Authorization: `Bearer ${token}` },
        cache: "no-store",
        signal,
    });
    if (!response.ok) throw new Error(`Could not load saved P&L layout (${response.status})`);
    const payload = await response.json();
    return payload?.layout ?? {};
}

const ROUND_LABELS = [
    "Gross Sales",
    "Net Sales",
    "Cost of Ads",
    "CM2 Profit",
    "Promotions",
];


/* ===================== ENV & ENDPOINTS ===================== */
const baseURL =
    process.env.NEXT_PUBLIC_API_BASE_URL || "http://127.0.0.1:5000";
const FIN_MTD_TX_ENDPOINT = `${baseURL}/amazon_api/finances/mtd_transactions`;
const PREVIOUS_SKUWISE_GLOBAL_ENDPOINT = `${baseURL}/live_mtd_bi/previous_skuwise_global`;
const SHOPIFY_DROPDOWN_ENDPOINT = `${baseURL}/shopify/dropdown`;
// const FX_RATES_GET_ENDPOINT = `${baseURL}/currency-rates`;

const LIVE_MTD_BI_ENDPOINT = `${baseURL}/live_mtd_bi`;
const LIVE_LAST_30_DAYS_ENDPOINT = `${baseURL}/live_last_30_days`;
const DASHBOARD_ACTION_ITEMS_ENDPOINT = `${baseURL}/dashboard/action-items`;
const EMPTY_DASHBOARD_ACTION_ITEMS: DashboardActionItem[] = [];
const DASHBOARD_CARD_DELTAS_ENDPOINT = `${baseURL}/dashboard/card-deltas`;
const LIVE_DASHBOARD_CACHE_ENDPOINT = `${baseURL}/amazon_api/live-dashboard/save`;
const DASHBOARD_CACHE_SCHEMA_VERSION = 10;

function isUsableDashboardCachePayload(payload: any): boolean {
    if (payload?.complete !== true) return false;

    const version = Number(payload.schemaVersion);
    if (version >= DASHBOARD_CACHE_SCHEMA_VERSION) {
        return Boolean(payload.data || payload.liveBiPayload || payload.invRows?.length);
    }

    // The worker preserves the version of the saved integration snapshot it refreshes.
    if (!Number.isInteger(version) || version < 2 ||
        (payload.source !== "amazon_financial_dashboard" &&
            payload.source !== "celery_refresh_dashboard_background")) {
        return false;
    }

    const isRecord = (value: unknown) => value !== null && typeof value === "object" && !Array.isArray(value);
    return isRecord(payload.data?.totals) && isRecord(payload.liveBiPayload?.aligned_totals);
}
const COUNTRY_TIMEZONE_ENDPOINT = `${baseURL}/country-timezone`;

const MONTHLY_SP_ENDPOINT = `${baseURL}/api/ads/monthly_sp_sd_to_db`;
const DAILY_SP_SD_SB_ENDPOINT = `${baseURL}/api/ads/daily_sp_sd_sb_to_db`;
const GBP_TO_USD_ENV = Number(process.env.NEXT_PUBLIC_GBP_TO_USD || "1.25");
const INR_TO_USD_ENV = Number(process.env.NEXT_PUBLIC_INR_TO_USD || "0.01128");
const CAD_TO_USD_ENV = Number(process.env.NEXT_PUBLIC_CAD_TO_USD || "0.74");
const SB_KEYWORD_ENDPOINT = `${baseURL}/api/ads/manager/sb_keyword_report`;

const DEFAULT_INVENTORY_MARKETPLACE_IDS: Record<string, string> = {
    uk: "A1F83G8C2ARO7P",
    us: "ATVPDKIKX0DER",
    ca: "A2EUQ1WTGCTBG2",
};

const USE_MANUAL_LAST_MONTH =
    (process.env.NEXT_PUBLIC_USE_MANUAL_LAST_MONTH || "false").toLowerCase() ===
    "true";

const MANUAL_LAST_MONTH_USD_GLOBAL = Number(
    process.env.NEXT_PUBLIC_MANUAL_LAST_MONTH_USD_GLOBAL || "0"
);
const MANUAL_LAST_MONTH_USD_UK = Number(
    process.env.NEXT_PUBLIC_MANUAL_LAST_MONTH_USD_UK || "0"
);
const MANUAL_LAST_MONTH_USD_US = Number(
    process.env.NEXT_PUBLIC_MANUAL_LAST_MONTH_USD_US || "0"
);
const MANUAL_LAST_MONTH_USD_CA = Number(
    process.env.NEXT_PUBLIC_MANUAL_LAST_MONTH_USD_CA || "0"
);
const LAST_REFRESH_KEY = "live-dashboard-last-refresh";

type BackendInventorySummaryOverview = {
    total_units: number;
    total_skus: number;
    current_fba_percentage: number;
    current_awd_percentage: number;
    inventory_coverage_ratio: number;
    ageing_inventory_units: number;
    healthy_units: number;
    healthy_skus: number;
    high_alert_units: number;
    high_alert_skus: number;
    return_rate: number;
    return_rate_skus: number;
    in_transit_units: number;
    in_transit_skus: number;
    sea_dispatch_units: number;
    sea_dispatch_skus: number;
    air_dispatch_units: number;
    air_dispatch_skus: number;
    estimated_storage_cost: number;
    estimated_storage_cost_display: string;
    estimated_storage_cost_delta_value: number | null;
    estimated_storage_cost_delta_display: string | null;
    estimated_storage_cost_delta_percentage: number | null;
};
const DASHBOARD_LOAD_CANCELLED_ERROR = "__dashboard_load_cancelled__";



const formatValue = (label: string, value: number) => {
    if (value == null || isNaN(value)) return "—";

    // Percentage case (if you have % cards)
    if (label.includes("%")) {
        return `${value.toFixed(2)}%`;
    }

    // Round only selected labels
    if (ROUND_LABELS.includes(label)) {
        return `£${Math.round(value).toLocaleString()}`;
    }

    // Default → 2 decimal currency
    return `£${value.toLocaleString(undefined, {
        minimumFractionDigits: 2,
        maximumFractionDigits: 2,
    })}`;
};

const formatRoundedCurrency = (val: any) => {
    const n = toNumberSafe(val);
    if (!n) return "£0";
    return `£${Math.round(n).toLocaleString()}`;
};

/* ===================== BI TYPES (for shared cards + graph) ===================== */

/* ===================== SMALL HELPERS ===================== */
const getShort = (label?: string) => (label ? label.split(" ")[0] || label : "");

const formatPositive2Decimal = (value: any) => {
    const n = Number(value);
    if (!Number.isFinite(n)) return "0.00";
    return Math.abs(n).toFixed(2);
};

const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

const toVariant = (t?: string): UiAlert["variant"] => {
    const x = (t || "").toLowerCase();

    if (x.includes("error") || x.includes("danger") || x.includes("critical")) return "error";
    if (x.includes("warn")) return "warning";
    if (x.includes("success") || x.includes("ok")) return "success";
    return "info";
};

const normalizeSku = (v: any) => String(v || "").trim().toUpperCase();

const normalizeProductDisplayName = (value: any) => {
    const raw = String(value ?? "").trim();

    if (!raw) return "Unknown";

    const lower = raw.toLowerCase();

    if (lower === "grand total") return "Total";
    if (lower === "total") return "Total";
    if (lower === "others") return "Others";

    return lower
        .split(/(\s+|\+|-|\/)/)
        .map((part) => {
            if (/^\s+$/.test(part)) return part;
            if (["+", "-", "/"].includes(part)) return part;

            return part
                .split("'")
                .map((piece) =>
                    piece
                        ? piece.charAt(0).toUpperCase() + piece.slice(1)
                        : piece
                )
                .join("'");
        })
        .join("");
};

const isMissingDisplayName = (value: any) => {
    if (value === undefined || value === null) return true;

    const clean = String(value).trim().toLowerCase();

    return (
        clean === "" ||
        clean === "-" ||
        clean === "0" ||
        clean === "nan" ||
        clean === "none" ||
        clean === "null" ||
        clean === "undefined" ||
        clean === "unknown"
    );
};

const getSkuwiseDisplayProductName = (row: any) => {
    const productName = row?.product_name;
    const sku = row?.sku;

    if (!isMissingDisplayName(productName)) {
        return normalizeProductDisplayName(productName);
    }

    if (!isMissingDisplayName(sku)) {
        return String(sku).trim();
    }

    return "-";
};

const formatPlainAmount = (value: unknown) => {
    const n = toNumberSafe(value ?? 0);

    if (Number.isInteger(n)) {
        return String(n);
    }

    return n.toLocaleString(undefined, {
        minimumFractionDigits: 0,
        maximumFractionDigits: 2,
    });
};

const formatRoundedNumber = (value: unknown) => {
    const n = toNumberSafe(value ?? 0);

    return Math.round(n).toLocaleString("en-GB", {
        minimumFractionDigits: 0,
        maximumFractionDigits: 0,
    });
};

const getRegionDateFromTimestamp = (
    timestamp: number | string | Date,
    region: RegionKey
) => {
    const date = new Date(timestamp);

    return new Date(
        date.toLocaleString("en-US", {
            timeZone: getTimezoneForRegion(region),
        })
    );
};

const getRegionYearMonthFromTimestamp = (
    region: RegionKey,
    timestamp: number | string | Date
) => {
    const date = getRegionDateFromTimestamp(timestamp, region);

    return {
        monthName: date.toLocaleString("en-US", { month: "long" }),
        year: date.getFullYear(),
    };
};

const getPrevRegionYearMonthFromTimestamp = (
    region: RegionKey,
    timestamp: number | string | Date
) => {
    const date = getRegionDateFromTimestamp(timestamp, region);
    const previousMonth = new Date(date.getFullYear(), date.getMonth() - 1, 1);

    return {
        monthName: previousMonth.toLocaleString("en-US", { month: "long" }),
        year: previousMonth.getFullYear(),
    };
};

const formatMonthYearShort = (monthName: string, year: number) => {
    return `${monthName.slice(0, 3)}'${String(year).slice(-2)}`;
};

/* ===================== P&L PRODUCTWISE SUMMARY (MTD) HELPERS ===================== */

const toNumber = (v: any) => {
    if (v === undefined || v === null || v === "") return 0;
    if (typeof v === "number") return Number.isFinite(v) ? v : 0;
    const n = Number(String(v).replace(/,/g, "").trim());
    return Number.isFinite(n) ? n : 0;
};

const formatSummaryRounded = (value: any) => {
    const n = toNumber(value);
    if (!Number.isFinite(n)) return "-";
    return Math.round(Math.abs(n)).toLocaleString();
};

const INT_KEYS = new Set<string>(["reimbursement_lost_inventory_units"]);

const SIGNED_KEYS = new Set<string>([
    "cm2_profit",
    "cm2_margins",
    "rembursment_vs_cm2_margins",
    "reimbursement_vs_sales",
    "misc_transaction",
    "inventory_charges_and_reimbursement",
    "others",
    "other_adjustment",
]);

const ROUNDED_SUMMARY_KEYS = new Set<string>([
    "misc_transaction",
    "lost_total",
    "net_reimbursement",
    "debt_payment",
    "disbursement",

    "short_term_storage_fee",
    "long_term_storage_fee",
    "awd_storage_fee",
    "fba_disposal",
    "placement_fees",
    "placement_fee",
    "shipping_charges",
    "shipment_fees",
    "customs_fees",
    "customs_fee",
    "storage_fees",
    "storage_fee",
    "inventory_charges",
    "inventory_charges_and_reimbursement",
    "reimbursement_lost_inventory_amount",
    "platform_management_fees",
    "others",
    "other_adjustment",
]);

function computePlSummaryTotalsFromSource(source: any): PlSummaryTotals {
    const netSales = toNumber(source?.Net_Sales ?? source?.net_sales);

    const advertisingTotal = toNumber(
        source?.advertising_total ??
        source?.ads_total ??
        source?.ads_spend_total ??
        source?.advertising_fees
    );

    const tacos = netSales
        ? (Math.abs(advertisingTotal) / Math.abs(netSales)) * 100
        : 0;

    const platformFees = toNumber(
        source?.platformfeenew ?? source?.platform_fee_new ?? source?.platform_fee
    );

    const inventoryStorageFees = toNumber(source?.platform_fee_inventory_storage);
    const inventoryCharges = toNumber(source?.fba_disposal);
    const lostInventory = toNumber(source?.lost_total);
    const inventoryChargesAndReimbursement =
        inventoryCharges || lostInventory
            ? Math.abs(inventoryCharges) - Math.abs(lostInventory)
            : toNumber(
                source?.inventory_charges_and_reimbursement ??
                source?.inventory_charges_reimbursement ??
                source?.inventory_charges_reimbursement_total
            );

    const netReimbursement = toNumber(
        source?.rembursement_fee ??
        source?.reimbursement_fee ??
        source?.net_reimbursement
    );

    const reimbursementUnits = toNumber(
        source?.reimbursement_lost_inventory_units ??
        source?.reimbursement_units ??
        source?.lost_inventory_units
    );

    const cm2MarginsValue = toNumber(
        source?.total_cm2_margins ??
        source?.cm2_margins ??
        source?.cm2_profit_percentage ??
        source?.cm2_profit_percent ??
        source?.cm2_profit_percentage_value ??
        source?.cm2_margin ??
        source?.cm2_margin_pct
    );

    return {
        advertising_total: advertisingTotal,
        visible_ads: toNumber(source?.visible_ads ?? source?.ads_visibility),
        dealsvouchar_ads: toNumber(source?.dealsvouchar_ads ?? source?.deals_vouchers_ads),
        placement_fee: toNumber(source?.placement_fee),
        placement_fees: toNumber(source?.placement_fees ?? source?.placement_fee),
        shipping_charges: toNumber(source?.shipping_charges),
        shipment_fees: toNumber(source?.shipment_fees),
        customs_fee: toNumber(source?.customs_fee),
        customs_fees: toNumber(source?.customs_fees ?? source?.customs_fee),
        storage_fee: toNumber(source?.storage_fee),
        storage_fees: toNumber(source?.storage_fees ?? source?.storage_fee),
        platform_management_fees: toNumber(source?.platform_management_fees),
        other_adjustment: toNumber(source?.other_adjustment),

        other_transactions: toNumber(source?.other_transactions ?? source?.platform_fee ?? source?.other_fees_total),
        platform_fee: platformFees,
        inventory_storage_fees: inventoryStorageFees,
        platform_fee_inventory_storage: inventoryStorageFees,

        short_term_storage_fee: toNumber(source?.short_term_storage_fee),
        long_term_storage_fee: toNumber(source?.long_term_storage_fee),
        awd_storage_fee: toNumber(source?.awd_storage_fee),
        fba_disposal: toNumber(source?.fba_disposal),
        inventory_charges_and_reimbursement: inventoryChargesAndReimbursement,

        misc_transaction: toNumber(source?.misc_transaction ?? source?.misc_transactions),
        reimbursement_lost_inventory_amount: toNumber(
            source?.reimbursement_lost_inventory_amount ?? source?.lost_inventory_amount
        ),
        reimbursement_lost_inventory_units: reimbursementUnits,
        lost_total: toNumber(source?.lost_total),

        shipment_charges: toNumber(
            source?.shipment_charges ??
            source?.shipping_charges ??
            source?.shipment_fees ??
            source?.shipment_charge ??
            source?.shipping_charge ??
            source?.shipping_fees ??
            source?.shipmentCharges ??
            source?.shippingCharges
        ),
        reimbursement_vs_sales: toNumber(
            source?.reimbursement_vs_sales ?? source?.reimbursement_vs_net_sales
        ),

        cm2_profit: toNumber(source?.cm2_profit),
        cm2_margins: cm2MarginsValue,
        acos: tacos,

        rembursment_vs_cm2_margins: toNumber(
            source?.rembursment_vs_cm2_margins ?? source?.reimbursement_vs_cm2_margins
        ),
        net_reimbursement: netReimbursement,

        debt_payment: toNumber(source?.debt_payment),
        disbursement: toNumber(source?.disbursement),

        profit: toNumber(source?.Profit ?? source?.profit ?? source?.cm1_profit),
        net_sales: netSales,
    };
}

function amountPerPeriodUnit(amount: unknown, row: any): number {
    const units = toNumber(row?.total_quantity ?? row?.net_quantity ?? row?.quantity);
    return units > 0 ? toNumber(amount) / units : 0;
}

function findSkuwiseTotalRow(rows: any[] = []) {
    if (!Array.isArray(rows)) return undefined;

    return (
        rows.find((r) => ["GRAND_TOTAL", "TOTAL"].includes(String(r?.sku || "").toUpperCase())) ||
        rows.find((r) => ["grand total", "total"].includes(String(r?.product_name || "").toLowerCase())) ||
        rows.find((r) => r?.isTotal)
    );
}

function getGrandTotalRow(rows: any[] = []) {
    return findSkuwiseTotalRow(rows) ?? rows[rows.length - 1] ?? {};
}

const pickFirstNonZeroNumber = (...values: any[]) => {
    let fallback = 0;
    let hasFallback = false;

    for (const value of values) {
        if (value === undefined || value === null || value === "") continue;

        const n = toNumber(value);

        if (!hasFallback) {
            fallback = n;
            hasFallback = true;
        }

        if (n !== 0) return n;
    }

    return fallback;
};

function computePlSummaryTotalsFromSkuwise(rows: any[]): PlSummaryTotals {
    const grand = getGrandTotalRow(rows);

    const sumMiscTransaction = rows
        .filter((r) => {
            const sku = String(r?.sku || "").toUpperCase();
            const name = String(r?.product_name || "").toLowerCase();
            return sku !== "GRAND_TOTAL" && name !== "grand total" && !r?.isTotal;
        })
        .reduce((sum, r) => sum + toNumber(r?.misc_transaction), 0);

    return {
        advertising_total: toNumber(grand?.total_ads),
        visible_ads: toNumber(grand?.product_spend),
        dealsvouchar_ads: toNumber(grand?.dealsvouchar_ads),
        placement_fee: toNumber(grand?.placement_fee),
        placement_fees: toNumber(grand?.placement_fees ?? grand?.placement_fee),
        shipping_charges: toNumber(grand?.shipping_charges),
        shipment_fees: toNumber(grand?.shipment_fees),
        customs_fee: toNumber(grand?.customs_fee),
        customs_fees: toNumber(grand?.customs_fees ?? grand?.customs_fee),
        storage_fee: toNumber(grand?.storage_fee),
        storage_fees: toNumber(grand?.storage_fees ?? grand?.storage_fee),
        platform_management_fees: toNumber(grand?.platform_management_fees),
        other_adjustment: toNumber(grand?.other_adjustment),

        other_transactions: toNumber(grand?.other),
        platform_fee: toNumber(grand?.platformfeenew ?? grand?.platform_fee),
        inventory_storage_fees: toNumber(grand?.platform_fee_inventory_storage),
        platform_fee_inventory_storage: toNumber(grand?.platform_fee_inventory_storage),

        short_term_storage_fee: toNumber(grand?.short_term_storage_fee),
        long_term_storage_fee: toNumber(grand?.long_term_storage_fee),
        awd_storage_fee: toNumber(grand?.awd_storage_fee),
        fba_disposal: toNumber(grand?.fba_disposal),

        misc_transaction: toNumber(grand?.misc_transaction) || sumMiscTransaction,
        reimbursement_lost_inventory_amount: toNumber(grand?.lost_total),
        reimbursement_lost_inventory_units: 0,
        lost_total: toNumber(grand?.lost_total),

        shipment_charges: toNumber(grand?.shipment_fees),
        reimbursement_vs_sales: toNumber(grand?.reimbursement_vs_sales),

        cm2_profit: toNumber(grand?.total_cm2_profit ?? grand?.cm2_profit),
        cm2_margins: toNumber(grand?.total_cm2_margins ?? grand?.cm2_profit_per),
        acos: toNumber(grand?.tacos_total_advertising_cost_of_sale),

        rembursment_vs_cm2_margins: toNumber(grand?.reimbursement_vs_cm2_margins),

        net_reimbursement: toNumber(grand?.current_net_reimbursement),
        debt_payment: toNumber(grand?.debt_payment),
        disbursement: toNumber(grand?.disbursement),

        profit: toNumber(grand?.profit),
        net_sales: toNumber(grand?.net_sales),
    };
}

function computePlSummaryTotals(
    data: any,
    skuwiseRows: any[],
    platform?: PlatformId,
    isLast30Days = false
): PlSummaryTotals {
    const apiRows = isLast30Days
        ? skuwiseRows || []
        : (
        platform === "global" && Array.isArray(data?.skuwise_items_global)
            ? data.skuwise_items_global
            : Array.isArray(data?.skuwise_items)
                ? data.skuwise_items
                : skuwiseRows || []
        );

    const skuTotals = computePlSummaryTotalsFromSkuwise(apiRows);
    if (isLast30Days) {
        const totals = data?.last30_totals;
        const last30Totals = totals && typeof totals === "object" ? totals : {};
        const has = (key: string) => Object.prototype.hasOwnProperty.call(last30Totals, key);
        const value = (key: string) => toNumber(last30Totals[key]);
        const currentNetReimbursement =
            data?.current_net_reimbursement ??
            data?.derived_totals?.current_net_reimbursement ??
            (has("current_net_reimbursement")
                ? value("current_net_reimbursement")
                : has("net_reimbursement")
                    ? value("net_reimbursement")
                    : skuTotals.net_reimbursement);
        const debtPayment = data?.debt_payment ??
            (has("debt_payment") ? value("debt_payment") : skuTotals.debt_payment);
        const disbursement = data?.disbursement ??
            (has("disbursement") ? value("disbursement") : skuTotals.disbursement);

        return {
            ...skuTotals,
            advertising_total: has("advertising_total") ? value("advertising_total") : skuTotals.advertising_total,
            cogs: has("cogs") ? value("cogs") : skuTotals.cogs,
            amazon_fees: has("amazon_fees") ? value("amazon_fees") : skuTotals.amazon_fees,
            net_taxes: has("net_taxes") ? value("net_taxes") : skuTotals.net_taxes,
            net_credits: has("net_credits") ? value("net_credits") : skuTotals.net_credits,
            tax_and_credits: has("tax_and_credits") ? value("tax_and_credits") : skuTotals.tax_and_credits,
            other_transactions: has("other_transactions") ? value("other_transactions") : skuTotals.other_transactions,
            dealsvouchar_ads: has("dealsvouchar_ads") ? value("dealsvouchar_ads") : skuTotals.dealsvouchar_ads,
            placement_fee: has("placement_fee") ? value("placement_fee") : skuTotals.placement_fee,
            placement_fees: has("placement_fee") ? value("placement_fee") : skuTotals.placement_fees,
            shipping_charges: has("shipping_charges") ? value("shipping_charges") : skuTotals.shipping_charges,
            shipment_fees: has("shipment_fees") ? value("shipment_fees") : skuTotals.shipment_fees,
            shipment_charges: has("shipment_fees") ? value("shipment_fees") : skuTotals.shipment_charges,
            customs_fee: has("customs_fee") ? value("customs_fee") : skuTotals.customs_fee,
            customs_fees: has("customs_fee") ? value("customs_fee") : skuTotals.customs_fees,
            storage_fee: has("storage_fee") ? value("storage_fee") : skuTotals.storage_fee,
            storage_fees: has("storage_fee") ? value("storage_fee") : skuTotals.storage_fees,
            short_term_storage_fee: has("short_term_storage_fee") ? value("short_term_storage_fee") : skuTotals.short_term_storage_fee,
            long_term_storage_fee: has("long_term_storage_fee") ? value("long_term_storage_fee") : skuTotals.long_term_storage_fee,
            awd_storage_fee: has("awd_storage_fee") ? value("awd_storage_fee") : skuTotals.awd_storage_fee,
            platform_management_fees: has("platform_management_fees") ? value("platform_management_fees") : skuTotals.platform_management_fees,
            other_adjustment: has("other_adjustment") ? value("other_adjustment") : skuTotals.other_adjustment,
            fba_disposal: has("fba_disposal") ? value("fba_disposal") : skuTotals.fba_disposal,
            misc_transaction: has("misc_transaction") ? value("misc_transaction") : skuTotals.misc_transaction,
            lost_total: has("lost_total") ? value("lost_total") : skuTotals.lost_total,
            platform_fee_inventory_storage: has("platform_fee_inventory_storage")
                ? value("platform_fee_inventory_storage")
                : skuTotals.platform_fee_inventory_storage,
            inventory_storage_fees: has("platform_fee_inventory_storage")
                ? value("platform_fee_inventory_storage")
                : skuTotals.inventory_storage_fees,
            platform_fee: has("platform_fee") ? value("platform_fee") : skuTotals.platform_fee,
            debt_payment: toNumber(debtPayment),
            disbursement: toNumber(disbursement),
            net_reimbursement: toNumber(currentNetReimbursement),
            cm2_profit: has("total_cm2_profit")
                ? value("total_cm2_profit")
                : has("cm2_profit")
                    ? value("cm2_profit")
                    : skuTotals.cm2_profit,
            cm2_margins: has("total_cm2_margins")
                ? value("total_cm2_margins")
                : has("total_cm2_profit") && has("net_sales") && value("net_sales")
                    ? (value("total_cm2_profit") / value("net_sales")) * 100
                    : has("cm2_profit") && has("net_sales") && value("net_sales")
                        ? (value("cm2_profit") / value("net_sales")) * 100
                        : skuTotals.cm2_margins,
            net_sales: has("net_sales") ? value("net_sales") : skuTotals.net_sales,
        };
    }

    const derivedSource =
        data?.derived_totals ||
        data?.summary ||
        data?.pl_summary ||
        data?.mtd_summary ||
        data?.totals;

    const derivedRecord =
        derivedSource && typeof derivedSource === "object"
            ? (derivedSource as Record<string, unknown>)
            : null;

    if (!derivedRecord) return skuTotals;

    const has = (key: string) => Object.prototype.hasOwnProperty.call(derivedRecord, key);
    const value = (key: string) => toNumber(derivedRecord[key]);

    return {
        ...skuTotals,
        placement_fee: has("placement_fee") ? value("placement_fee") : skuTotals.placement_fee,
        placement_fees: has("placement_fees")
            ? value("placement_fees")
            : has("placement_fee")
                ? value("placement_fee")
                : skuTotals.placement_fees,
        shipping_charges: has("shipping_charges")
            ? value("shipping_charges")
            : skuTotals.shipping_charges,
        shipment_fees: has("shipment_fees") ? value("shipment_fees") : skuTotals.shipment_fees,
        customs_fee: has("customs_fee") ? value("customs_fee") : skuTotals.customs_fee,
        customs_fees: has("customs_fees")
            ? value("customs_fees")
            : has("customs_fee")
                ? value("customs_fee")
                : skuTotals.customs_fees,
        storage_fee: has("storage_fee") ? value("storage_fee") : skuTotals.storage_fee,
        storage_fees: has("storage_fees")
            ? value("storage_fees")
            : has("storage_fee")
                ? value("storage_fee")
                : skuTotals.storage_fees,
        short_term_storage_fee: has("short_term_storage_fee")
            ? value("short_term_storage_fee")
            : skuTotals.short_term_storage_fee,
        long_term_storage_fee: has("long_term_storage_fee")
            ? value("long_term_storage_fee")
            : skuTotals.long_term_storage_fee,
        awd_storage_fee: has("awd_storage_fee")
            ? value("awd_storage_fee")
            : skuTotals.awd_storage_fee,
        platform_management_fees: has("platform_management_fees")
            ? value("platform_management_fees")
            : skuTotals.platform_management_fees,
        other_adjustment: has("other_adjustment")
            ? value("other_adjustment")
            : skuTotals.other_adjustment,
    };
}

const formatSummaryValue = (value: unknown, key: string) => {
    if (value === undefined || value === null || value === "") return "-";

    const raw = toNumber(value);
    if (!Number.isFinite(raw)) return "-";

    // preserve sign for certain metrics; otherwise display as absolute value
    const n = SIGNED_KEYS.has(key) ? raw : Math.abs(raw);

    if (INT_KEYS.has(key)) return String(Math.trunc(n));

    // ✅ rounded summary rows without decimals
    if (ROUNDED_SUMMARY_KEYS.has(key)) {
        const rounded = Math.round(Math.abs(n)).toLocaleString();
        return n < 0 ? `-${rounded}` : rounded;
    }

    const formatted = Math.abs(n).toLocaleString(undefined, {
        minimumFractionDigits: 2,
        maximumFractionDigits: 2,
    });

    return n < 0 ? `-${formatted}` : formatted;
};

const monthToNumber = (monthName: string): number => {
    const months: Record<string, number> = {
        january: 1,
        february: 2,
        march: 3,
        april: 4,
        may: 5,
        june: 6,
        july: 7,
        august: 8,
        september: 9,
        october: 10,
        november: 11,
        december: 12,
    };
    return months[monthName.toLowerCase()] || 1;
};

async function withLocalStorageLock<T>(
    lockKey: string,
    fn: () => Promise<T>,
    ttlMs = 2 * 60 * 1000 // 2 minutes
): Promise<T | null> {
    const now = Date.now();
    const existing = Number(localStorage.getItem(lockKey) || "0");

    // if lock is active and not expired, skip
    if (existing && now - existing < ttlMs) return null;

    // set lock
    localStorage.setItem(lockKey, String(now));

    try {
        return await fn();
    } finally {
        // release lock
        localStorage.removeItem(lockKey);
    }
}

const REGION_TIMEZONE: Record<RegionKey, string> = {
    Global: "Asia/Kolkata", // or keep a default of your choice
    UK: "Europe/London",
    US: "America/Los_Angeles",
    CA: "America/Toronto",
};

const getTimezoneForRegion = (region: RegionKey) => {
    return REGION_TIMEZONE[region] || "Asia/Kolkata";
};

const getRegionNow = (region: RegionKey) => {
    const tz = getTimezoneForRegion(region);

    return new Date(
        new Date().toLocaleString("en-US", {
            timeZone: tz,
        })
    );
};

const getRegionYearMonth = (region: RegionKey) => {
    const now = getRegionNow(region);

    const monthName = now.toLocaleString("en-US", {
        month: "long",
    });

    return {
        monthName,
        year: now.getFullYear(),
    };
};

const getPrevRegionYearMonth = (region: RegionKey) => {
    const now = getRegionNow(region);
    const previousMonth = new Date(now.getFullYear(), now.getMonth() - 1, 1);

    const monthName = previousMonth.toLocaleString("en-US", {
        month: "long",
    });

    return {
        monthName,
        year: previousMonth.getFullYear(),
    };
};

const getRegionDayInfo = (region: RegionKey) => {
    const now = getRegionNow(region);
    const todayDay = now.getDate();

    const prevMonthDate = new Date(now.getFullYear(), now.getMonth(), 0);
    const daysInPrevMonth = prevMonthDate.getDate();

    return { todayDay, daysInPrevMonth };
};

const getDaysInMonthByRegion = (region: RegionKey) => {
    const now = getRegionNow(region);
    return new Date(now.getFullYear(), now.getMonth() + 1, 0).getDate();
};

// ===================== ADS REPORT SEED (SP + SD) - ONCE PER DAY =====================


// const getBackendCountryDate = useCallback(() => {
//     const dt = countryTime?.selected_country?.datetime;

//     if (!dt) {
//         return new Date();
//     }

//     // Backend format: "YYYY-MM-DD HH:mm:ss"
//     // Convert to browser-safe local Date object.
//     return new Date(dt.replace(" ", "T"));
// }, [countryTime]);



const roundForAmazonCard = (label: string, value: number) => {
    const n = Number(value || 0);

    // keep decimals for percentage cards and ASP
    if (label.includes("%") || label === "ASP") return n;

    // round only these cards
    if (ROUND_LABELS.includes(label)) return Math.round(n);

    return n;
};

const getIstTodayISO = () => {
    const now = new Date();
    const ist = new Date(now.toLocaleString("en-US", { timeZone: "Asia/Kolkata" }));
    const y = ist.getFullYear();
    const m = ist.getMonth() + 1; // 1..12
    const d = ist.getDate();
    return `${y}-${String(m).padStart(2, "0")}-${String(d).padStart(2, "0")}`;
};

const getIstMonthStartISO = () => {
    const now = new Date();
    const ist = new Date(now.toLocaleString("en-US", { timeZone: "Asia/Kolkata" }));
    const y = ist.getFullYear();
    const m = ist.getMonth() + 1; // 1..12
    return `${y}-${String(m).padStart(2, "0")}-01`;
};

const getGlobalPreviousSkuwiseAsOfISO = () => {
    const now = new Date();
    const ist = new Date(now.toLocaleString("en-US", { timeZone: "Asia/Kolkata" }));

    const y = ist.getFullYear();
    const m = String(ist.getMonth() + 1).padStart(2, "0");
    const d = String(ist.getDate()).padStart(2, "0");

    return `${y}-${m}-${d}`;
};

const getIstMonthToTodayRangeISO = () => ({
    start_date: getIstMonthStartISO(),
    end_date: getIstTodayISO(),
});

const ensureSpReportSeedOncePerDay = async (
    baseUrl: string,
    jwtToken: string,
    country: string, // "UK" | "US" | "CA"
    force = false
) => {
    const userId = decodeJwtUserId(jwtToken) || "unknown";
    const { start_date, end_date } = getIstMonthToTodayRangeISO();

    // once per user + country + day
    const storageKey = `sp_report_seed_daily_${userId}_${country}_${end_date}`;
    if (!force && localStorage.getItem(storageKey) === "1") return;

    const lockKey = `${storageKey}_lock`;

    const didRun = await withLocalStorageLock(lockKey, async () => {
        // re-check after lock to avoid race
        if (!force && localStorage.getItem(storageKey) === "1") return;

        const body = {
            start_date,
            end_date,
            time_unit: "DAILY",
            countries: [country],
            return_excel: false,
        };

        const res = await fetch(
            `${baseUrl}/api/ads/manager/sp_advertised_product_report`,
            {
                method: "POST",
                headers: {
                    Authorization: `Bearer ${jwtToken}`,
                    Accept: "application/json",
                    "Content-Type": "application/json",
                },
                body: JSON.stringify(body),
            }
        );

        if (!res.ok) {
            const errJson = await res.json().catch(() => ({}));
            const msg = String(errJson?.error || errJson?.message || "");

            const isDuplicate =
                msg.toLowerCase().includes("uniqueviolation") ||
                msg.toLowerCase().includes("duplicate key value") ||
                msg.toLowerCase().includes("already exists");

            if (isDuplicate) {
                localStorage.setItem(storageKey, "1");
                return;
            }

            throw new Error(msg || `Failed to seed SP report (${res.status})`);
        }

        localStorage.setItem(storageKey, "1");
    });

    if (didRun === null && force) throw new Error("Ads report is already running in another request; cannot confirm completion");
};

const ensureSdReportSeedOncePerDay = async (
    baseUrl: string,
    jwtToken: string,
    country: string, // "UK" | "US"
    force = false
) => {
    const userId = decodeJwtUserId(jwtToken) || "unknown";
    const { start_date, end_date } = getIstMonthToTodayRangeISO();

    // once per user + country + day
    const storageKey = `sd_report_seed_daily_${userId}_${country}_${end_date}`;
    if (!force && localStorage.getItem(storageKey) === "1") return;

    const lockKey = `${storageKey}_lock`;

    const didRun = await withLocalStorageLock(lockKey, async () => {
        // re-check after lock to avoid race
        if (!force && localStorage.getItem(storageKey) === "1") return;

        // ✅ BODY EXACTLY AS REQUESTED (same keys/shape)
        const body = {
            start_date,
            end_date,
            time_unit: "DAILY",
            countries: [country], // ["UK"] or ["US"]
            max_wait_seconds: 1800,
            poll_every_seconds: 10,
        };

        const res = await fetch(
            `${baseUrl}/api/ads/manager/sd_advertised_product_report/sync`,
            {
                method: "POST",
                headers: {
                    Authorization: `Bearer ${jwtToken}`,
                    Accept: "application/json",
                    "Content-Type": "application/json",
                },
                body: JSON.stringify(body),
            }
        );

        if (res.ok) {
            localStorage.setItem(storageKey, "1");
            return;
        }

        const errJson = await res.json().catch(() => ({}));
        const msg = String(errJson?.error || errJson?.message || "");
        throw new Error(msg || `Failed to seed SD /sync (${res.status})`);
    });

    // ✅ IMPORTANT: if another tab/render is running it, don't error, just exit
    if (didRun === null && force) throw new Error("Ads report is already running in another request; cannot confirm completion");
};

const ensureSbKeywordReportSeedOncePerDay = async (
    baseUrl: string,
    jwtToken: string,
    country: string, // "UK" | "US" | "CA"
    force = false
) => {
    const userId = decodeJwtUserId(jwtToken) || "unknown";
    const { start_date, end_date } = getIstMonthToTodayRangeISO();

    // once per user + country + day
    const storageKey = `sb_keyword_report_seed_daily_${userId}_${country}_${end_date}`;
    if (!force && localStorage.getItem(storageKey) === "1") return;

    const lockKey = `${storageKey}_lock`;

    const didRun = await withLocalStorageLock(lockKey, async () => {
        // re-check after lock to avoid race
        if (!force && localStorage.getItem(storageKey) === "1") return;

        // ✅ BODY EXACTLY AS REQUESTED
        const body = {
            start_date,
            end_date,
            time_unit: "DAILY",
            countries: [country],
            return_excel: false,
        };

        const res = await fetch(`${baseUrl}/api/ads/manager/sb_keyword_report`, {
            method: "POST",
            headers: {
                Authorization: `Bearer ${jwtToken}`,
                Accept: "application/json",
                "Content-Type": "application/json",
            },
            body: JSON.stringify(body),
        });

        if (!res.ok) {
            const errJson = await res.json().catch(() => ({}));
            const msg = String(errJson?.error || errJson?.message || "");

            const isDuplicate =
                msg.toLowerCase().includes("uniqueviolation") ||
                msg.toLowerCase().includes("duplicate key value") ||
                msg.toLowerCase().includes("already exists");

            if (isDuplicate) {
                localStorage.setItem(storageKey, "1");
                return;
            }

            throw new Error(msg || `Failed to seed SB Keyword report (${res.status})`);
        }

        localStorage.setItem(storageKey, "1");
    });

    // ✅ if another tab/render is running it, don't error, just exit
    if (didRun === null && force) throw new Error("Ads report is already running in another request; cannot confirm completion");
};


const currencyForCountry = (countryName: string): CurrencyCode => {
    const c = (countryName || "").toLowerCase();
    if (c === "uk") return "GBP";
    if (c === "us") return "USD";
    if (c === "ca") return "CAD";
    if (c === "india") return "INR";
    return "USD";
};

const fmtPct2 = (v: number) => `${(Number(v) || 0).toFixed(2)}%`;

const SALES_DATA_EPSILON = 1e-9;

const CURRENT_SALES_ROW_KEYS = [
    "net_sales",
    "gross_sales",
    "total_net_sales",
    "total_gross_sales",
    "quantity",
    "total_quantity",
    "net_quantity",
    "units",
];

const CURRENT_SALES_TOTAL_KEYS = [
    ...CURRENT_SALES_ROW_KEYS,
    "current_net_sales",
    "current_gross_sales",
    "current_quantity",
    "current_units",
    "total_current_net_sales",
    "total_current_gross_sales",
    "total_current_quantity",
    "total_current_units",
    "period_sales_home",
    "today_sales_home",
];

const CURRENT_SALES_ROW_COLLECTION_KEYS = [
    "skuwise_items",
    "skuwise_items_global",
    "skuwise_items_uk",
    "skuwise_items_us",
    "skuwise_items_ca",
];

const CURRENT_DAILY_SERIES_KEYS = [
    "current_mtd",
    "current_mtd_global",
    "current_mtd_uk",
    "current_mtd_us",
    "current_mtd_ca",
];

type InventoryUnavailableNotice = {
    key: string;
    country: string;
    month: string;
    year: string;
    message: string;
    triedSources: string[];
};

const getInventoryUnavailableKey = (
    country: string,
    month: string,
    year: string
) =>
    [
        String(country || "").toLowerCase(),
        String(month || "").toLowerCase(),
        String(year || ""),
    ].join(":");

const isInventoryUnavailablePayload = (payload: any) => {
    if (!payload || payload.success !== false) return false;

    const message = String(payload?.message || payload?.error || "").toLowerCase();
    const triedSources = Array.isArray(payload?.tried_sources)
        ? payload.tried_sources.join(" ").toLowerCase()
        : "";

    return (
        message.includes("no current inventory table") ||
        message.includes("inventory_aged_history") ||
        triedSources.includes("currentinventory") ||
        triedSources.includes("inventory_aged_history")
    );
};

const makeInventoryUnavailableError = (payload: any, fallbackMessage: string) => {
    const error = new Error(
        payload?.message || payload?.error || fallbackMessage
    ) as Error & {
        inventoryUnavailable?: boolean;
        payload?: any;
    };

    error.inventoryUnavailable = true;
    error.payload = payload;

    return error;
};

const getInventoryUnavailablePayloadFromResults = (
    results: PromiseSettledResult<any>[]
) => {
    for (const result of results) {
        if (
            result.status === "fulfilled" &&
            isInventoryUnavailablePayload(result.value)
        ) {
            return result.value;
        }

        if (result.status !== "rejected") continue;

        const reason = result.reason as {
            inventoryUnavailable?: boolean;
            payload?: any;
        };

        if (reason?.inventoryUnavailable) {
            return reason.payload || { message: reason instanceof Error ? reason.message : "" };
        }
    }

    return null;
};

const hasNonZeroSalesValue = (value: unknown) =>
    Math.abs(toNumberSafe(value)) > SALES_DATA_EPSILON;

const hasCurrentSalesInRow = (row: any) =>
    !!row && CURRENT_SALES_ROW_KEYS.some((key) => hasNonZeroSalesValue(row?.[key]));

const hasCurrentSalesRows = (rows: unknown) =>
    Array.isArray(rows) && rows.some((row) => hasCurrentSalesInRow(row));

const hasCurrentSalesTotals = (...sources: any[]) =>
    sources.some((source) =>
        !!source &&
        CURRENT_SALES_TOTAL_KEYS.some((key) => hasNonZeroSalesValue(source?.[key]))
    );

const hasCurrentSalesInDailySeries = (series: any) =>
    !!series &&
    CURRENT_DAILY_SERIES_KEYS.some((key) => hasCurrentSalesRows(series?.[key]));

function DashboardGettingReadyPopup({
    show,
    onExploreOtherTabs,
}: {
    show: boolean;
    onExploreOtherTabs: () => void;
}) {
    if (!show) return null;

    return (
        <div
            className="pointer-events-none fixed inset-x-0 top-[104px] z-[70] flex justify-center px-4 sm:top-[116px]"
            aria-live="polite"
        >
            <div
                role="status"
                className="pointer-events-auto w-full max-w-[440px] rounded-lg border border-gray-200 bg-white px-6 py-7 text-center shadow-[0_14px_34px_rgba(15,23,42,0.18)] sm:px-7"
            >
                <CalendarDays
                    className="mx-auto mb-5 h-6 w-6 text-[#5EA68E]"
                    strokeWidth={2.25}
                    aria-hidden="true"
                />

                <h2 className="mb-4 text-xl font-bold text-[#5EA68E] sm:text-2xl">
                    Your Dashboard Is Getting Ready!
                </h2>

                <p className="mx-auto mb-7 max-w-[340px] text-sm leading-5 text-gray-700">
                    No sales recorded yet for this month. Your dashboard will update
                    automatically as soon as the first sale comes in.
                </p>

                <button
                    type="button"
                    onClick={onExploreOtherTabs}
                    className="inline-flex items-center justify-center rounded-md bg-[#37455F] px-4 py-2 text-sm font-semibold text-white shadow-md transition hover:bg-[#2f3a50] focus:outline-none focus:ring-2 focus:ring-[#5EA68E] focus:ring-offset-2"
                >
                    Explore Other Tabs
                </button>
            </div>
        </div>
    );
}

/* ===================== RANGE PICKER (moved above graph) ===================== */


export default function DashboardPage() {
    const router = useRouter();
    const params = useParams();
    const shownInventoryToastIdsRef = useRef<Set<string>>(new Set());
    const { publishDashboardActions, verifyDashboardActions, items: publishedActionItems,
        resolvedItems: publishedResolvedItems, cacheKey: publishedActionItemsKey, setActionTaken } = useHeaderNotifications();
    const actionItemsToken = useSelector((state: RootState) => state.auth.token);

    const urlMonthParam = Array.isArray(params?.month)
        ? params.month[0]
        : params?.month;

    const urlYearParam = Array.isArray(params?.year)
        ? params.year[0]
        : params?.year;

    const isMonthYearNA =
        String(urlMonthParam ?? "").toUpperCase() === "NA" &&
        String(urlYearParam ?? "").toUpperCase() === "NA";

    const [isMtdPlExpanded, setIsMtdPlExpanded] = useState(false);
    const [profitPieType, setProfitPieType] = useState<"cm1" | "cm2">("cm1");
    const shouldShowDummyUi = isMonthYearNA;

    // Mid-month target reminder modal state
    const [midMonthReminderOpen, setMidMonthReminderOpen] = useState(false);
    const midMonthReminderRequestRef = useRef(false);
    const midMonthReminderShownRef = useRef(new Set<string>());
    const [midMonthObjective, setMidMonthObjective] = useState<{
        growth_intent: "conservative" | "balanced" | "aggressive";
        profit_priority: "high" | "protect_growth" | "sacrifice_short_term";
        inventory_clearance_priority: boolean;
    } | null>(null);

    useEffect(() => {
        const onKey = (e: KeyboardEvent) => {
            if (e.key === "Escape") setIsMtdPlExpanded(false);
        };
        if (isMtdPlExpanded) window.addEventListener("keydown", onKey);
        return () => window.removeEventListener("keydown", onKey);
    }, [isMtdPlExpanded]);

    useEffect(() => {
        const token =
            typeof window !== "undefined" ? localStorage.getItem("jwtToken") : null;

        if (!token) {
            router.replace("/signin");
        }
    }, [router]);

    const getTimeZoneAbbr = (date: Date, timeZone: string) => {
        const parts = new Intl.DateTimeFormat("en-US", {
            timeZone,
            timeZoneName: "short",
        }).formatToParts(date);

        const abbr = parts.find((p) => p.type === "timeZoneName")?.value || "";

        // If browser gives PDT/BST/EDT, use it
        if (abbr && !abbr.startsWith("GMT")) return abbr;

        // Fallback when browser returns GMT-7 / GMT+1
        const month = Number(
            new Intl.DateTimeFormat("en-US", {
                timeZone,
                month: "numeric",
            }).format(date)
        );

        if (timeZone === "America/Los_Angeles") {
            return month >= 3 && month <= 11 ? "PDT" : "PST";
        }

        if (timeZone === "Europe/London") {
            return month >= 3 && month <= 10 ? "BST" : "GMT";
        }

        if (timeZone === "America/Toronto") {
            return month >= 3 && month <= 11 ? "EDT" : "EST";
        }

        return abbr;
    };

    const formatLastUpdatedDateTime = (
        timestamp: string | number | Date | null | undefined,
        timeZone: string
    ) => {
        if (!timestamp) return "";

        const date = new Date(timestamp);
        if (Number.isNaN(date.getTime())) return "";

        const parts = new Intl.DateTimeFormat("en-GB", {
            timeZone,
            day: "numeric",
            month: "short",
            year: "numeric",
            hour: "numeric",
            minute: "2-digit",
            hour12: true,
        }).formatToParts(date);

        const get = (type: Intl.DateTimeFormatPartTypes) =>
            parts.find((p) => p.type === type)?.value || "";

        const day = get("day");
        const month = get("month");
        const year = get("year");
        const hour = get("hour");
        const minute = get("minute");
        const dayPeriod = get("dayPeriod").toUpperCase();
        const timeZoneName = getTimeZoneAbbr(date, timeZone);

        return `${day} ${month} ${year}, ${hour}:${minute} ${dayPeriod} ${timeZoneName}`;
    };

    const formatUKTime12hr = (
        timestamp: string | number | Date | null | undefined
    ) => {
        if (timestamp == null) return "";

        if (typeof timestamp === "string") {
            const match = timestamp.match(
                /^(\d{4})-(\d{2})-(\d{2})[ T](\d{2}):(\d{2})(?::(\d{2}))?/
            );

            if (!match) return "";

            const [, year, month, day, hour, minute] = match;

            const date = new Date(
                Number(year),
                Number(month) - 1,
                Number(day),
                Number(hour),
                Number(minute)
            );

            const dateText = new Intl.DateTimeFormat("en-GB", {
                month: "short",
                day: "numeric",
                year: "numeric",
            }).format(date);

            const hour24 = Number(hour);
            const hour12 = hour24 % 12 || 12;
            const ampm = hour24 >= 12 ? "PM" : "AM";

            return `${dateText}, ${hour12}:${minute} ${ampm} BST`;
        }

        const date = timestamp instanceof Date ? timestamp : new Date(timestamp);
        if (Number.isNaN(date.getTime())) return "";

        return new Intl.DateTimeFormat("en-GB", {
            timeZone: "Europe/London",
            month: "short",
            day: "numeric",
            year: "numeric",
            hour: "numeric",
            minute: "2-digit",
            hour12: true,
            timeZoneName: "short",
        })
            .format(date)
            .replace("am", "AM")
            .replace("pm", "PM");
    };

    const formatUSTime12hr = (
        timestamp: string | number | Date | null | undefined
    ) => {
        if (!timestamp) return "";

        const date = new Date(timestamp);
        if (Number.isNaN(date.getTime())) return "";

        return new Intl.DateTimeFormat("en-US", {
            timeZone: "America/Los_Angeles",
            month: "short",
            day: "numeric",
            year: "numeric",
            hour: "numeric",
            minute: "2-digit",
            hour12: true,
            timeZoneName: "short",
        }).format(date);
    };

    const { platform } = usePlatform();
    const { data: userData } = useGetUserDataQuery();
    const isCountryMode = platform !== "global" && platform !== "shopify";

    const countryName = useMemo(() => {
        switch (platform) {
            case "amazon-uk":
                return "uk";
            case "amazon-us":
                return "us";
            case "amazon-ca":
                return "ca";
            default:
                return "global";
        }
    }, [platform]);

    const showLiveBI = isCountryMode || platform === "global";


    const brandName = useSelector(
        (state: RootState) => (state as RootState).auth.user?.brand_name
    );

    const companyName = String(
        (userData as any)?.companyName ||
        (userData as any)?.company_name ||
        (userData as any)?.company ||
        ""
    ).trim();


    const biCountryName = useMemo(() => {
        if (platform === "global") return "global";
        return countryName; // uk / us / ca for countrywise pages
    }, [platform, countryName]);

    const biDataCurrency = useMemo(() => currencyForCountry(biCountryName), [biCountryName]);

    const biSourceCurrency: CurrencyCode = useMemo(
        () => currencyForCountry(biCountryName),
        [biCountryName]
    );

    const amazonDataCurrency: CurrencyCode = useMemo(() => {
        if (platform === "global") return "USD";
        if (platform === "amazon-us") return "USD";
        if (platform === "amazon-ca") return "CAD";
        return "GBP";
    }, [platform]);

    const platformLabel = useMemo(() => {
        if (platform === "global") return "Amazon Global";
        if (platform === "amazon-uk") return "Amazon UK";
        if (platform === "amazon-us") return "Amazon US";
        if (platform === "amazon-ca") return "Amazon CA";
        return "Amazon";
    }, [platform]);

    /* ===================== PLATFORM → DISPLAY CURRENCY ===================== */
    const profileHomeCurrency = ((userData?.homeCurrency || "USD").toUpperCase() as CurrencyCode);

    const displayCurrency: CurrencyCode = useMemo(() => {
        switch (platform as PlatformId) {
            case "global":
                return profileHomeCurrency;
            case "amazon-uk":
                return "GBP";
            case "amazon-us":
                return "USD";
            case "amazon-ca":
                return "CAD";
            case "shopify":
                return "INR";
            default:
                return profileHomeCurrency;
        }
    }, [platform, profileHomeCurrency]);

    /* ===================== MONTHLY ADS (SP + SD) ===================== */
    // Used by fetchMonthlySp() and the monthly ads table UI.
    const [monthlySpRows, setMonthlySpRows] = useState<MonthlySpRow[]>([]);
    const [monthlySpLoading, setMonthlySpLoading] = useState(false);
    const [monthlySpError, setMonthlySpError] = useState<string | null>(null);
    const [monthlySpTotalSpend, setMonthlySpTotalSpend] = useState<number | null>(null);

    const [adsSeeded, setAdsSeeded] = useState(false);
    const [adsSeedError, setAdsSeedError] = useState<string | null>(null);

    // background-only state, not connected to Loader
    const [adsBackgroundLoading, setAdsBackgroundLoading] = useState(false);
    const [adsBackgroundError, setAdsBackgroundError] = useState<string | null>(null);

    const [adsLoading, setAdsLoading] = useState(false);
    const [invLoading, setInvLoading] = useState(false);
    const [invError, setInvError] = useState("");
    const [invRows, setInvRows] = useState<InventoryRow[]>([]);
    const [inventoryAlerts, setInventoryAlerts] = useState<InventoryAlertRecord>({});
    const [inventorySyncWarnings, setInventorySyncWarnings] = useState<string[]>([]);
    const [activeTab, setActiveTab] = useState<TopTab>("action");
    const [showDashboardDetails, setShowDashboardDetails] = useState(false);
    const [dismissedSalesDelayNoticeKey, setDismissedSalesDelayNoticeKey] =
        useState<string | null>(null);
    const [summaryLoading, setSummaryLoading] = useState(true);
    const [countryTime, setCountryTime] = useState<CountryTimezoneResponse | null>(null);
    const [countryTimeLoading, setCountryTimeLoading] = useState(false);
    const [countryTimeError, setCountryTimeError] = useState<string | null>(null);
    const [dismissedAlertIds, setDismissedAlertIds] = useState<Set<string>>(
        () => new Set()
    );
    const pageTopRef = useRef<HTMLDivElement | null>(null);
    const tabTopRef = useRef<HTMLDivElement | null>(null);
    const shouldScrollTabTopRef = useRef(false);

    const [selectedAgeingTrendBucket, setSelectedAgeingTrendBucket] =
        useState<string>("365+ days");

    const [selectedGlobalInventoryCountry, setSelectedGlobalInventoryCountry] =
        useState<"uk" | "us">("uk");

    const [inventoryInsightsData, setInventoryInsightsData] =
        useState<InventoryInsightsData | null>(null);
    const [inventoryInsightsDataKey, setInventoryInsightsDataKey] =
        useState<string | null>(null);
    const inventoryInsightsAbortControllerRef = useRef<AbortController | null>(null);
    const inventoryInsightsRequestSequenceRef = useRef(0);
    const inventoryInsightsActiveKeyRef = useRef("");

    const [inventoryInsightResponses, setInventoryInsightResponses] = useState<
        InventoryCurrentApiResponse[]
    >([]);

    const [inventoryAgeSummaryResponses, setInventoryAgeSummaryResponses] = useState<
        InventoryAgeSummaryApiResponse[]
    >([]);

    const [inventoryInsightsLoading, setInventoryInsightsLoading] =
        useState(false);

    const [inventoryInsightsError, setInventoryInsightsError] =
        useState<string | null>(null);
    const [inventoryUnavailableNotice, setInventoryUnavailableNotice] =
        useState<InventoryUnavailableNotice | null>(null);
    const [actionItemsSnapshots, setActionItemsSnapshots] = useState<Record<string, {
        items: DashboardActionItem[];
        source: "dashboard" | "api" | "denied";
    }>>({});
    const [backendInventorySummaryOverview, setBackendInventorySummaryOverview] =
        useState<BackendInventorySummaryOverview | null>(null);
    const [globalInventoryCountryMetrics, setGlobalInventoryCountryMetrics] =
        useState<PnlSummaryCountryInventoryMetrics>({});
    const [dashboardActionSourceMetrics, setDashboardActionSourceMetrics] = useState<{
        tacos: number;
        ads_spend: number;
        net_sales: number;
    } | null>(null);
    const [dashboardActionItemsLoading, setDashboardActionItemsLoading] = useState(false);
    const [actionItemsError, setActionItemsError] = useState<{ key: string; message: string } | null>(null);
    const [dashboardActionItemsRefreshKey, setDashboardActionItemsRefreshKey] = useState(0);

    type PlSortConfig = {
        key: string;
        direction: "asc" | "desc";
    };

    const [plSortConfig, setPlSortConfig] = useState<PlSortConfig>({
        key: "net_sales",
        direction: "desc",
    });



    const productwiseInitialCollapsed = useMemo(
        () => ({
            quantity: true,
            net_sales: true,
            promotions: true,
            marketplace_fees: true,
            other_transactions: true,
            profit: true,
            cm2_profit: true,
            ads_spend: true,
        }),
        []
    );

    const [productwiseCollapsed, setProductwiseCollapsed] = useState<Record<string, boolean>>(
        productwiseInitialCollapsed
    );

    const [productwiseAllColumnsExpanded, setProductwiseAllColumnsExpanded] = useState(false);

    const [productwiseAnyGroupExpanded, setProductwiseAnyGroupExpanded] = useState(false);

    const [showAllMtdProductwiseRows, setShowAllMtdProductwiseRows] = useState(false);
    const [previousSkuwiseGlobalData, setPreviousSkuwiseGlobalData] = useState<any>(null);
    const [previousSkuwiseGlobalLoading, setPreviousSkuwiseGlobalLoading] = useState(false);

    type MetricItem = {
        label: string;
        value: string;
        color?: string;
        adsRate?: string;
    };

    type SelectedRec = {
        productName: string;
        skuIdentity?: string;
        metrics: MetricItem[];
        journeyPoints: string[];
        recommendationPoints: string[];
        advertisingPoints?: string[];
        inventoryPoints?: string[];
        showChart?: boolean;
    } | null;

    type ComparisonPeriod = "mtd" | "last30";
    const [drawerComparisonPeriod, setDrawerComparisonPeriod] = useState<ComparisonPeriod | null>(null);
    const [drawerSelection, setDrawerSelection] = useState<{
        row: MonthlySkuwiseTableRow;
        period: ComparisonPeriod;
    } | null>(null);

    const normalizePieName = (name: any) =>
        normalizeProductDisplayName(String(name || "Unknown"))
            .trim()
            .toLowerCase();

    const safeDeltaPct = (current: number, previous: number) => {
        const c = Number(current || 0);
        const p = Number(previous || 0);
        if (!p) return null;
        return ((c - p) / Math.abs(p)) * 100;
    };

    const buildPreviousProfitMap = useCallback(
        (key: "profit" | "cm2_profit") => {
            const rows =
                platform === "global"
                    ? previousSkuwiseGlobalData?.skuwise_items_global
                    : [];

            const map = new Map<string, number>();

            if (!Array.isArray(rows)) return map;

            const toNullableNumber = (value: any): number | null => {
                if (value === undefined || value === null || value === "") return null;

                const n = Number(String(value).replace(/,/g, "").trim());
                return Number.isFinite(n) ? n : null;
            };

            const getFirstNonZeroNumber = (...values: any[]): number | null => {
                for (const value of values) {
                    const n = toNullableNumber(value);
                    if (n !== null && n !== 0) return n;
                }

                return null;
            };

            rows.forEach((row: any) => {
                const rawName = String(row?.product_name || "").trim();
                const rawSku = String(row?.sku || "").trim().toUpperCase();

                if (!rawName && !rawSku) return;
                if (rawSku === "TOTAL" || rawSku === "GRAND_TOTAL") return;

                const normalizedName = normalizePieName(rawName || rawSku);

                if (
                    !normalizedName ||
                    normalizedName === "total" ||
                    normalizedName === "grand total"
                ) {
                    return;
                }

                /**
                 * IMPORTANT FOR GLOBAL:
                 * /previous_skuwise_global currently does not send SKU-level cm2_profit.
                 * It sends SKU-level profit only.
                 * So for cm2_profit previous map, fallback to profit.
                 */
                const value =
                    key === "cm2_profit"
                        ? getFirstNonZeroNumber(
                            row?.cm2_profit,
                            row?.total_cm2_profit,
                            row?.profit
                        )
                        : getFirstNonZeroNumber(
                            row?.profit,
                            row?.cm1_profit
                        );

                if (value === null) return;

                map.set(normalizedName, value);

                if (rawSku) {
                    map.set(rawSku.toLowerCase(), value);
                }
            });

            return map;
        },
        [platform, previousSkuwiseGlobalData, normalizePieName]
    );

    type GlobalMtdView = "global" | "uk" | "us";

    const [globalMtdView, setGlobalMtdView] = useState<GlobalMtdView>("global");
    const selectedMarketplace =
        platform === "global" && showDashboardDetails &&
        (activeTab === "live" || activeTab === "productwise") &&
        globalMtdView !== "global" ? globalMtdView : null;
    const pnlMarketplace = activeTab === "productwise" ? selectedMarketplace : null;
    const pnlCountryName = pnlMarketplace ?? countryName;

    const isUkPnlSkuLayout = useMemo(() => {
        const normalizedCountry = String(pnlCountryName || "").trim().toLowerCase();
        return (
            ["uk", "united kingdom", "gb", "great britain"].includes(normalizedCountry) ||
            platform === "amazon-uk"
        );
    }, [pnlCountryName, platform]);

    const isUsPnlSkuLayout = useMemo(() => {
        const normalizedCountry = String(countryName || "").trim().toLowerCase();
        return (
            ["uk", "united kingdom", "gb", "great britain", "us", "usa", "united states", "global"].includes(
                normalizedCountry
            ) ||
            platform === "amazon-uk" ||
            platform === "amazon-us" ||
            platform === "global"
        );
    }, [countryName, platform]);

    const [dismissedAlerts, setDismissedAlerts] = React.useState<string[]>([]);
    const [globalCountryPayloads, setGlobalCountryPayloads] = useState<{
        uk?: any;
        us?: any;
    }>({});

    const timezoneCountry = platform === "amazon-us" ? "us" : "uk";

    const fetchCountryTime = useCallback(async () => {
        if (typeof window === "undefined") return null;

        const token = localStorage.getItem("jwtToken");

        if (!token) {
            setCountryTime(null);
            setCountryTimeError("Authorization token is missing");
            return null;
        }

        try {
            setCountryTimeLoading(true);
            setCountryTimeError(null);

            const res = await fetch(`${COUNTRY_TIMEZONE_ENDPOINT}/${timezoneCountry}`, {
                method: "GET",
                headers: {
                    Accept: "application/json",
                    Authorization: `Bearer ${token}`,
                },
                cache: "no-store",
            });

            const json = await res.json().catch(() => null);

            if (!res.ok) {
                throw new Error(json?.error || `Failed to fetch country time (${res.status})`);
            }

            setCountryTime(json);
            return json;
        } catch (err: any) {
            setCountryTime(null);
            setCountryTimeError(err?.message || "Failed to fetch country time");
            return null;
        } finally {
            setCountryTimeLoading(false);
        }
    }, [timezoneCountry]);

    useEffect(() => {
        if (typeof window === "undefined") return;

        const token = localStorage.getItem("jwtToken");

        if (!token) return;

        void fetchCountryTime();
    }, [fetchCountryTime]);

    const dismissAlert = useCallback((id?: string) => {
        if (!id) return;
        setDismissedAlertIds((prev) => {
            const next = new Set(prev);
            next.add(id);
            return next;
        });
    }, []);


    const isManualRefreshRef = useRef(false);
    const shouldPostCacheRef = useRef(false);
    const [cacheSaveTick, setCacheSaveTick] = useState(0);

    const triggerCachePost = useCallback(() => {
        shouldPostCacheRef.current = true;
        isManualRefreshRef.current = true;

        // Force the cache-save effect to run after manual refresh.
        setCacheSaveTick((x) => x + 1);
    }, []);


    const inventoryAlertList = useMemo<UiAlert[]>(() => {
        return Object.entries(inventoryAlerts || {})
            .map(([id, v]) => ({
                id,
                title: id, // if id is SKU, this is perfect; otherwise change to product name
                message: v.alert ?? "",
                variant: toVariant(v.alert_type),
            }))
            .filter((a) => a.message.trim().length > 0)
            .filter((a) => !dismissedAlertIds.has(a.id));
    }, [inventoryAlerts, dismissedAlertIds]);

    const isInventoryTotalRow = (r: InventoryRow) => {
        const name = String(r["Product Name"] ?? "").trim().toLowerCase();
        const sku = String(r["SKU"] ?? "").trim().toLowerCase();
        if (!name && !sku) return false;
        return (
            name === "total" ||
            name === "grand total" ||
            name.includes("total") ||
            sku === "total" ||
            sku === "grand total" ||
            sku.includes("total")
        );
    };

    const skuToProductName = useMemo(() => {
        const map: Record<string, string> = {};
        for (const r of invRows || []) {
            const sku = normalizeSku((r as any)["SKU"]);
            const name = String((r as any)["Product Name"] || "").trim();
            if (sku && name) map[sku] = name;
        }
        return map;
    }, [invRows]);

    const top5Skus = useMemo(() => {
        if (!invRows?.length) return [];

        const usable = invRows.filter((r) => {
            const name = String((r as any)["Product Name"] ?? "").trim();
            const sku = String((r as any)["SKU"] ?? "").trim();
            if (!name && !sku) return false;
            if (isInventoryTotalRow(r)) return false;
            return true;
        });

        const calc = usable.map((r, idx) => {
            const mtdKey = Object.keys(r).find((k) =>
                k.toLowerCase().startsWith("current month units sold")
            );
            const mtdSales = toNumberSafe(mtdKey ? (r as any)[mtdKey] : 0);

            return { idx, sku: normalizeSku((r as any)["SKU"]), mtdSales };
        });

        return calc
            .sort((a, b) => b.mtdSales - a.mtdSales)
            .slice(0, 5)
            .map((x) => x.sku)
            .filter(Boolean);
    }, [invRows]);




    const normalizedInventoryAlerts = useMemo(() => {
        const next: Record<string, { alert?: string; alert_type?: string }> = {};

        Object.entries(inventoryAlerts || {}).forEach(([sku, value]) => {
            next[String(sku).trim().toUpperCase()] = value;
        });

        return next;
    }, [inventoryAlerts]);

    const top5InventoryAlerts = useMemo(() => {
        return Object.entries(normalizedInventoryAlerts || {})
            .filter(([sku, v]) => {
                return top5Skus.includes(sku) && v.alert === "High alert";
            })
            .map(([sku, v]) => ({
                id: sku,
                title: sku,
                message: v.alert || "",
                variant: "error" as const,
            }));
    }, [normalizedInventoryAlerts, top5Skus]);


    /* ===================== AMAZON / SHOPIFY STATE ===================== */
    const [loading, setLoading] = useState(false);
    const [unauthorized, setUnauthorized] = useState(false);
    const [error, setError] = useState<string | null>(null);
    const [data, setData] = useState<any>(null);
    const backendDashboardMetrics = useMemo(
        () => (data as any)?.dashboard_card_metrics || {},
        [data]
    );

    const [skuStatusMap, setSkuStatusMap] = useState<Record<string, "Active" | "Discontinued">>({});
    const backendDashboardMetric = useCallback(
        (key: string) => backendDashboardMetrics[key] || {},
        [backendDashboardMetrics]
    );
    const { connections: amazonConnections } = useAmazonConnections();
    const [shopifyLoading, setShopifyLoading] = useState(false);
    const [shopifyError, setShopifyError] = useState<string | null>(null);
    const [shopifyRows, setShopifyRows] = useState<any[]>([]);
    const shopify = shopifyRows?.[0] || null;
    const [shopifyPrevRows, setShopifyPrevRows] = useState<any[]>([]);
    const [shopifyStore, setShopifyStore] = useState<any | null>(null);
    const [amazonRegion, setAmazonRegion] = useState<RegionKey>("Global");
    const [graphRegion, setGraphRegion] = useState<RegionKey>("Global");
    const [biStatus, setBiStatus] = useState<
        "idle" | "loading" | "processing" | "ready" | "error"
    >("idle");
    const [closedAlerts, setClosedAlerts] = useState<string[]>([]);
    const chartRef = React.useRef<HTMLDivElement | null>(null);
    // const prevLabel = useMemo(() => getPrevMonthShortLabel(), []);

    const [lastRefreshAt, setLastRefreshAt] = useState<number | null>(null);

    const isDiscontinuedSkuRow = useCallback((row: any) => {
        const name = String(row?.product_name || "").trim().toLowerCase();
        const sku = String(row?.sku || "").trim().toLowerCase();

        // Total and Others are aggregate rows, never discontinued
        if (name === "total" || name === "others" || sku === "total" || sku === "others") {
            return false;
        }

        const normalizedName = String(row?.product_name || "")
            .toLowerCase()
            .trim()
            .replace(/\s+/g, " ")
            .replace(/[^\w\s-]/g, "");

        const rowCountry = String(row?.country || countryName || "").trim().toLowerCase();
        const normalizedSku = String(row?.sku || "").trim().toLowerCase();
        const status = String(
            skuStatusMap[`${rowCountry}|${normalizedName}`] ||
            skuStatusMap[`${rowCountry}|sku:${normalizedSku}`] ||
            row?.product_status ||
            skuStatusMap[normalizedName] || ""
        )
            .trim()
            .toLowerCase();

        return status === "discontinued" || status === "discontinuous";
    }, [skuStatusMap, countryName]);

    const forcedRegion: RegionKey = useMemo(() => {
        switch (platform) {
            case "amazon-uk":
                return "UK";
            case "amazon-us":
                return "US";
            case "amazon-ca":
                return "CA";
            default:
                return "Global";
        }
    }, [platform]);

    const graphRegionToUse: RegionKey = isCountryMode ? forcedRegion : graphRegion;
    const activeDateRegion = graphRegionToUse;



    const isUsAmazonConnected = useMemo(() => {
        return (amazonConnections || []).some(
            (connection: any) =>
                String(connection?.country || "").toLowerCase() === "us"
        );
    }, [amazonConnections]);

    const dashboardTimeRegion: RegionKey = useMemo(() => {
        // Keep dashboard data date aligned with the same timezone used by "Last Updated at"
        if (platform === "global") return isUsAmazonConnected ? "US" : "UK";

        return activeDateRegion;
    }, [platform, isUsAmazonConnected, activeDateRegion]);

    const getRegionISODateFromTimestamp = useCallback(
        (timestamp: number | string | Date, region: RegionKey) => {
            const date = new Date(timestamp);

            const parts = new Intl.DateTimeFormat("en-CA", {
                timeZone: getTimezoneForRegion(region),
                year: "numeric",
                month: "2-digit",
                day: "2-digit",
            }).formatToParts(date);

            const get = (type: Intl.DateTimeFormatPartTypes) =>
                parts.find((p) => p.type === type)?.value || "";

            return `${get("year")}-${get("month")}-${get("day")}`;
        },
        []
    );

    const getRegionDayFromTimestamp = useCallback(
        (timestamp: number | string | Date, region: RegionKey) => {
            const iso = getRegionISODateFromTimestamp(timestamp, region);
            return Number(iso.slice(8, 10)) || 1;
        },
        [getRegionISODateFromTimestamp]
    );

    // A previous cache timestamp must not cap today's refresh window. It can
    // otherwise freeze Global at the day when the cache was last saved.
    const dashboardDateAnchor = useMemo(() => Date.now(), [lastRefreshAt]);

    const dashboardAllowedEndISO = useMemo(() => {
        return platform === "global"
            ? getIstTodayISO()
            : getRegionISODateFromTimestamp(dashboardDateAnchor, dashboardTimeRegion);
    }, [platform, dashboardDateAnchor, dashboardTimeRegion, getRegionISODateFromTimestamp]);

    // Use the US calendar for the combined UK + US rolling period: a day
    // has to be complete in both marketplaces before Global can include it.
    const rollingAsOfISO = platform === "global"
        ? getRegionISODateFromTimestamp(dashboardDateAnchor, "US")
        : dashboardAllowedEndISO;

    const dashboardAllowedDay = useMemo(() => {
        return platform === "global"
            ? Number(dashboardAllowedEndISO.slice(8, 10)) || 1
            : getRegionDayFromTimestamp(dashboardDateAnchor, dashboardTimeRegion);
    }, [platform, dashboardAllowedEndISO, dashboardDateAnchor, dashboardTimeRegion, getRegionDayFromTimestamp]);

    const globalUsAllowedDay = useMemo(
        () => getRegionDayFromTimestamp(Date.now(), "US"),
        [dashboardDateAnchor, getRegionDayFromTimestamp]
    );
    const globalUkAllowedDay = useMemo(
        () => getRegionDayFromTimestamp(Date.now(), "UK"),
        [dashboardDateAnchor, getRegionDayFromTimestamp]
    );

    const dashboardDaysInMonth = useMemo(() => {
        const anchorDate = new Date(dashboardDateAnchor);

        const parts = new Intl.DateTimeFormat("en-CA", {
            timeZone: getTimezoneForRegion(dashboardTimeRegion),
            year: "numeric",
            month: "2-digit",
        }).formatToParts(anchorDate);

        const year = Number(parts.find((p) => p.type === "year")?.value);
        const month = Number(parts.find((p) => p.type === "month")?.value);

        return new Date(year, month, 0).getDate();
    }, [dashboardDateAnchor, dashboardTimeRegion]);

    const salesDataEndISO = selectedMarketplace
        ? getRegionISODateFromTimestamp(dashboardDateAnchor, selectedMarketplace === "uk" ? "UK" : "US")
        : dashboardAllowedEndISO;
    const salesChartEndISO = useMemo(() => {
        if (!lastRefreshAt) return salesDataEndISO;

        const chartRegion = platform === "global"
            ? "US"
            : selectedMarketplace
                ? selectedMarketplace === "uk" ? "UK" : "US"
                : dashboardTimeRegion;
        const lastUpdatedDate = getRegionISODateFromTimestamp(lastRefreshAt, chartRegion);

        // The sales chart must stop at the date represented by its cached data.
        // Keep historical month views tied to their own period instead of the latest refresh date.
        if (lastUpdatedDate.slice(0, 7) !== salesDataEndISO.slice(0, 7)) return salesDataEndISO;
        return lastUpdatedDate < salesDataEndISO ? lastUpdatedDate : salesDataEndISO;
    }, [
        lastRefreshAt,
        salesDataEndISO,
        platform,
        selectedMarketplace,
        dashboardTimeRegion,
        getRegionISODateFromTimestamp,
    ]);
    const isCurrentPointAllowed = useCallback(
        (point?: DailyPoint) => {
            if (!point?.date) return false;
            return point.date <= salesDataEndISO;
        },
        [salesDataEndISO]
    );

    const isPreviousPointAllowed = useCallback(
        (point?: DailyPoint) => {
            if (!point?.date) return false;
            const day = Number(point.date.slice(8, 10));
            return Number.isFinite(day) && day <= dashboardAllowedDay;
        },
        [dashboardAllowedDay]
    );

    const getBackendCountryDate = useCallback(() => {
        const dt = countryTime?.selected_country?.datetime;

        if (!dt) {
            return getRegionNow(activeDateRegion);
        }

        return new Date(dt.replace(" ", "T"));
    }, [countryTime, activeDateRegion]);

    const getBackendCountryYearMonth = useCallback(() => {
        const now = getBackendCountryDate();

        const monthName = now.toLocaleString("en-US", {
            month: "long",
        });

        return {
            monthName,
            year: now.getFullYear(),
        };
    }, [getBackendCountryDate]);

    const getPrevBackendCountryYearMonth = useCallback(() => {
        const now = getBackendCountryDate();
        const previousMonth = new Date(now.getFullYear(), now.getMonth() - 1, 1);

        const monthName = previousMonth.toLocaleString("en-US", {
            month: "long",
        });

        return {
            monthName,
            year: previousMonth.getFullYear(),
        };
    }, [getBackendCountryDate]);

    const getBackendCountryDayInfo = useCallback(() => {
        const now = getBackendCountryDate();

        const todayDay = now.getDate();
        const prevMonthDate = new Date(now.getFullYear(), now.getMonth(), 0);
        const daysInPrevMonth = prevMonthDate.getDate();

        return { todayDay, daysInPrevMonth };
    }, [getBackendCountryDate]);

    const getDaysInBackendCountryMonth = useCallback(() => {
        const now = getBackendCountryDate();
        return new Date(now.getFullYear(), now.getMonth() + 1, 0).getDate();
    }, [getBackendCountryDate]);


    const dashboardLabelAnchor = lastRefreshAt ?? Date.now();

    const currentDisplayMonth = useMemo(() => {
        return getRegionYearMonthFromTimestamp(activeDateRegion, dashboardLabelAnchor);
    }, [activeDateRegion, dashboardLabelAnchor]);

    const previousDisplayMonth = useMemo(() => {
        return getPrevRegionYearMonthFromTimestamp(activeDateRegion, dashboardLabelAnchor);
    }, [activeDateRegion, dashboardLabelAnchor]);

    const formattedMonthYear = useMemo(() => {
        return formatMonthYearShort(
            currentDisplayMonth.monthName,
            currentDisplayMonth.year
        );
    }, [currentDisplayMonth]);

    const prevLabel = useMemo(() => {
        return formatMonthYearShort(
            previousDisplayMonth.monthName,
            previousDisplayMonth.year
        );
    }, [previousDisplayMonth]);

    const lastUpdatedTimeText = useMemo(() => {
        if (!lastRefreshAt) return "";

        if (platform === "global" && isUsAmazonConnected) {
            return formatLastUpdatedDateTime(lastRefreshAt, "America/Los_Angeles");
        }

        return activeDateRegion === "US"
            ? formatLastUpdatedDateTime(lastRefreshAt, "America/Los_Angeles")
            : activeDateRegion === "CA"
                ? formatLastUpdatedDateTime(lastRefreshAt, "America/Toronto")
                : formatLastUpdatedDateTime(lastRefreshAt, "Europe/London");
    }, [lastRefreshAt, platform, isUsAmazonConnected, activeDateRegion]);

    const dashboardCompletedTimeZone = useMemo(() => {
        if (platform === "global" && isUsAmazonConnected) {
            return "America/Los_Angeles";
        }

        if (activeDateRegion === "US") return "America/Los_Angeles";
        if (activeDateRegion === "CA") return "America/Toronto";
        if (activeDateRegion === "UK") return "Europe/London";

        return "Asia/Kolkata";
    }, [platform, isUsAmazonConnected, activeDateRegion]);

    const countryLastRefreshTimeText = useMemo(() => {
        const selected = countryTime?.selected_country;

        if (!selected?.time) {
            return "";
        }

        return `${selected.time} ${selected.abbreviation || ""}`.trim();
    }, [countryTime]);

    const globalInventoryCountryOptions = useMemo(() => {
        const connected = new Set(
            (amazonConnections || [])
                .map((connection: any) =>
                    String(connection?.country || "").trim().toLowerCase()
                )
                .filter(Boolean)
        );

        const options: { value: "uk" | "us"; label: string }[] = [];

        if (connected.has("uk")) {
            options.push({ value: "uk", label: "UK" });
        }

        if (connected.has("us")) {
            options.push({ value: "us", label: "US" });
        }

        return options;
    }, [amazonConnections]);

    useEffect(() => {
        if (platform !== "global") return;
        if (!globalInventoryCountryOptions.length) return;

        const selectedStillAvailable = globalInventoryCountryOptions.some(
            (option) => option.value === selectedGlobalInventoryCountry
        );

        if (!selectedStillAvailable) {
            setSelectedGlobalInventoryCountry(globalInventoryCountryOptions[0].value);
        }
    }, [
        platform,
        globalInventoryCountryOptions,
        selectedGlobalInventoryCountry,
    ]);

    const globalMtdViewOptions = useMemo(() => {
        if (shouldShowDummyUi) {
            return [
                { value: "global" as const, label: "Global" },
                { value: "uk" as const, label: "UK" },
                { value: "us" as const, label: "US" },
            ];
        }

        const connected = new Set(
            (amazonConnections || [])
                .map((c: any) => String(c?.country || "").toLowerCase())
                .filter(Boolean)
        );

        const options: { value: GlobalMtdView; label: string }[] = [
            { value: "global", label: "Global" },
        ];

        if (connected.has("uk")) {
            options.push({ value: "uk", label: "UK" });
        }

        if (connected.has("us")) {
            options.push({ value: "us", label: "US" });
        }

        return options;
    }, [amazonConnections, shouldShowDummyUi]);

    useEffect(() => {
        if (!globalMtdViewOptions.length) return;

        const selectedStillAvailable = globalMtdViewOptions.some(
            (option) => option.value === globalMtdView
        );

        if (!selectedStillAvailable) {
            setGlobalMtdView(globalMtdViewOptions[0].value);
        }
    }, [globalMtdViewOptions, globalMtdView]);


    const [prevTargetSummaries, setPrevTargetSummaries] = useState<{
        uk?: any;
        us?: any;
        ca?: any;
        global?: any;
    }>({});




    const fetchMonthlySp = useCallback(async (silent = false) => {
        if (isMonthYearNA) {
            setMonthlySpLoading(false);
            setMonthlySpError(null);
            setMonthlySpRows([]);
            setMonthlySpTotalSpend(null);
            return;
        }
        try {
            if (!silent) setMonthlySpLoading(true);
            setMonthlySpError(null);

            const token =
                typeof window !== "undefined" ? localStorage.getItem("jwtToken") : null;

            if (!token) throw new Error("No token found. Please sign in.");

            const country =
                platform === "amazon-us" ? "US" : platform === "amazon-ca" ? "CA" : "UK";

            const { monthName, year } = getBackendCountryYearMonth();

            const res = await fetch(MONTHLY_SP_ENDPOINT, {
                method: "POST",
                headers: {
                    "Content-Type": "application/json",
                    Accept: "application/json",
                    Authorization: `Bearer ${token}`,
                },
                body: JSON.stringify({
                    month: monthToNumber(monthName.toLowerCase()),
                    year,
                    country,
                    // month: 1,
                    // year: 2026,
                    // country: "UK"
                }),
            });

            const json = await res.json().catch(() => ({}));

            if (!res.ok) {
                const msg =
                    (json as any)?.message ||
                    (json as any)?.error ||
                    `Failed to load Monthly SP data (${res.status})`;
                throw new Error(msg);
            }

            const items: any[] = Array.isArray((json as any)?.items) ? (json as any).items : [];

            const grandTotalRow = items.find((r) => r?.products === "Grand Total");
            setMonthlySpTotalSpend(
                typeof grandTotalRow?.spend === "number" ? grandTotalRow.spend : null
            );

            const mapped: MonthlySpRow[] = items
                .filter((r) => r && r.products !== "Grand Total") // keep body clean
                .map((r) => ({
                    sno: r.sno ?? null,
                    products: r.products ?? null,
                    spend: r.spend ?? null,
                }));

            setMonthlySpRows(mapped);

        } catch (e: any) {
            setMonthlySpError(e?.message || "Failed to load Monthly SP data");
            setMonthlySpRows([]);
            setMonthlySpTotalSpend(null);
        } finally {
            if (!silent) setMonthlySpLoading(false);
        }
    }, [platform, isMonthYearNA, getBackendCountryYearMonth]);

    const adsBackgroundLoadingRef = useRef(false);
    const adsSeededRef = useRef(false);
    const adsSeedErrorRef = useRef<string | null>(null);
    const adsBackgroundErrorRef = useRef<string | null>(null);

    const runAdsBackgroundSync = useCallback(async ({
        forceReportSync = false,
        trackStep,
    }: {
        forceReportSync?: boolean;
        trackStep?: (step: string, state: "running" | "completed") => Promise<void>;
    } = {}) => {
        if (adsBackgroundLoadingRef.current) {
            if (forceReportSync) throw new Error("Ads synchronization already running");
            return;
        }
        if (isMonthYearNA) return;
        if (platform === "shopify") return;

        const jwtToken =
            typeof window !== "undefined" ? localStorage.getItem("jwtToken") : null;

        if (!jwtToken) {
            adsBackgroundErrorRef.current = "No token found. Please sign in.";
            if (forceReportSync) throw new Error(adsBackgroundErrorRef.current);
            return;
        }

        const countries =
            platform === "global"
                ? ["UK", "US"]
                : platform === "amazon-us"
                    ? ["US"]
                    : platform === "amazon-ca"
                        ? ["CA"]
                        : ["UK"];
        const adsReportCountries = countries.filter(
            (country) => country === "UK" || country === "US"
        );

        adsBackgroundLoadingRef.current = true;
        adsBackgroundErrorRef.current = null;

        try {
            // For tracked refresh, only acknowledge a report after its awaited
            // API request resolves. Preserve parallel Ads reports for performance.
            const runCountriesStep = async (
                step: string,
                stepCountries: string[],
                task: (country: string) => Promise<void>
            ) => {
                if (trackStep) await trackStep(step, "running");
                await Promise.all(stepCountries.map(task));
                if (trackStep) await trackStep(step, "completed");
            };
            const adsSeedTasks = [
                runCountriesStep("sp_report", countries, (country) =>
                    ensureSpReportSeedOncePerDay(baseURL, jwtToken, country, forceReportSync)),
            ];
            if (adsReportCountries.length) {
                adsSeedTasks.push(
                    runCountriesStep("sb_report", adsReportCountries, (country) =>
                        ensureSbKeywordReportSeedOncePerDay(baseURL, jwtToken, country, forceReportSync)),
                    runCountriesStep("sd_report", adsReportCountries, (country) =>
                        ensureSdReportSeedOncePerDay(baseURL, jwtToken, country, forceReportSync))
                );
            }
            await Promise.all(adsSeedTasks);

            const { monthName, year } = getRegionYearMonth(activeDateRegion);
            const month = monthToNumber(monthName.toLowerCase());

            const callAdsDbSync = async (
                url: string,
                fallbackName: string,
                country: string
            ) => {
                const adsDbPayload = {
                    month,
                    year,
                    country,
                    include: country === "UK" || country === "US" ? ["SP", "SD", "SB"] : ["SP"],
                };
                const res = await fetch(url, {
                    method: "POST",
                    headers: {
                        Authorization: `Bearer ${jwtToken}`,
                        Accept: "application/json",
                        "Content-Type": "application/json",
                    },
                    body: JSON.stringify(adsDbPayload),
                });

                const json = await res.json().catch(() => ({}));
                const errMsg = String(json?.error || json?.message || json?.detail || "");

                const isNoRows404 =
                    res.status === 404 && errMsg.toLowerCase().includes("no rows found");

                const isDuplicateOrInProgress =
                    res.status === 425 ||
                    errMsg.toLowerCase().includes("duplicate") ||
                    errMsg.toLowerCase().includes("already exists") ||
                    errMsg.toLowerCase().includes("request is a duplicate") ||
                    errMsg.toLowerCase().includes("in progress");

                if (forceReportSync && (isNoRows404 || isDuplicateOrInProgress)) {
                    throw new Error(`${fallbackName}: update not confirmed (${res.status})`);
                }
                if (!res.ok && !isNoRows404 && !isDuplicateOrInProgress) {
                    throw new Error(errMsg || `${fallbackName} failed`);
                }
                if (json?.success === false || json?.error) {
                    throw new Error(errMsg || `${fallbackName} returned an error`);
                }

                return json;
            };

            await runCountriesStep("monthly_ads_db", countries, (country) =>
                callAdsDbSync(MONTHLY_SP_ENDPOINT, "monthly_sp_sd_to_db", country));
            await runCountriesStep("daily_ads_db", countries, (country) =>
                callAdsDbSync(DAILY_SP_SD_SB_ENDPOINT, "daily_sp_sd_sb_to_db", country));


            adsSeededRef.current = true;
            adsSeedErrorRef.current = null;

            // IMPORTANT: do not update UI automatically here.
            // await fetchMonthlySp(true);
        } catch (e: any) {
            console.error("Background ads sync failed:", e);
            adsSeededRef.current = false;
            adsSeedErrorRef.current = e?.message || "Ads background sync failed";
            adsBackgroundErrorRef.current = e?.message || "Ads background sync failed";
            if (forceReportSync) throw e;
        } finally {
            adsBackgroundLoadingRef.current = false;
        }
    }, [
        isMonthYearNA,
        platform,
        activeDateRegion,
    ]);

    useEffect(() => {
        if (shouldShowDummyUi || typeof window === "undefined") return;
        const token = localStorage.getItem("jwtToken");
        if (!token) return;

        const fetchSkuStatuses = async () => {
            try {
                const res = await fetch(`${baseURL}/skuprice`, {
                    headers: { Authorization: `Bearer ${token}` },
                    cache: "no-store",
                });
                if (!res.ok) return;

                const data = await res.json();
                const map: Record<string, "Active" | "Discontinued"> = {};

                data.forEach((row: any) => {
                    // Normalize name to match consistently
                    const name = String(row.product_name || "")
                        .trim()
                        .toLowerCase()
                        .replace(/\s+/g, " ")
                        .replace(/[^\w\s-]/g, "");

                    const getStatus = (value: unknown) => {
                        const raw = String(value || "").trim().toLowerCase();
                        return (raw === "discontinued" || raw === "discontinuous")
                            ? "Discontinued" as const
                            : "Active" as const;
                    };
                    const country = String(row.country || "").trim().toLowerCase();
                    const sku = String(row.sku || "").trim().toLowerCase();
                    const statuses = [
                        [country, row.product_status],
                        ["uk", row.product_status_uk],
                        ["us", row.product_status_us],
                        ["canada", row.product_status_canada],
                    ] as const;
                    statuses.forEach(([statusCountry, value]) => {
                        if (!statusCountry || value == null || value === "") return;
                        const status = getStatus(value);
                        if (name) map[`${statusCountry}|${name}`] = status;
                        if (sku) map[`${statusCountry}|sku:${sku}`] = status;
                    });
                    // Use the general field only as a fallback; country-specific fields take precedence.
                    const fallbackStatus = getStatus(row.product_status);
                    if (name && !map[name]) map[name] = fallbackStatus;
                });
                setSkuStatusMap(map);
            } catch (e) {
                console.error("Failed to fetch SKU statuses", e);
            }
        };
        fetchSkuStatuses();
    }, [shouldShowDummyUi]);

    useEffect(() => {
        if (activeTab === "summary") {
            setSummaryLoading(true);
        }
    }, [activeTab]);

    // useEffect(() => {
    //     fetchMonthlySp();
    // }, [fetchMonthlySp]);

    useEffect(() => {
        const stored = localStorage.getItem("dismissedInventoryAlerts");
        if (stored) {
            setDismissedAlerts(JSON.parse(stored));
        }
    }, []);

    const handleDismiss = (sku: string) => {
        setDismissedAlerts((prev) => {
            if (prev.includes(sku)) return prev;

            const updated = [...prev, sku];
            localStorage.setItem("dismissedInventoryAlerts", JSON.stringify(updated));
            return updated;
        });

        toast.dismiss(sku);
    };

    /* ===================== ✅ SHARED RANGE STATE (PARENT) ===================== */
    const [selectedStartDay, setSelectedStartDay] = useState<number | null>(null);
    const [selectedEndDay, setSelectedEndDay] = useState<number | null>(null);
    const [biLoading, setBiLoading] = useState(false);
    const [biError, setBiError] = useState<string | null>(null);
    const [biDailySeries, setBiDailySeries] = useState<ApiDailySeries | null>(null);
    const [biPeriods, setBiPeriods] = useState<BiApiResponse["periods"] | null>(null);
    const [liveBiPayload, setLiveBiPayload] = useState<any>(null);
    const [biAlignedTotals, setBiAlignedTotals] = useState<BiAlignedTotals | null>(null);
    const [comparisonPeriod, setComparisonPeriod] = useState<"mtd" | "last30">("mtd");
    const comparisonPeriodRef = useRef(comparisonPeriod);
    comparisonPeriodRef.current = comparisonPeriod;
    const biSelectedRangeTotals = useMemo(() => {
        if (
            selectedStartDay == null ||
            selectedEndDay == null ||
            comparisonPeriod === "last30" ||
            !biDailySeries
        ) return null;

        const sumRange = (points: any[] = []) => {
            const start = Math.min(selectedStartDay, selectedEndDay);
            const end = Math.max(selectedStartDay, selectedEndDay);
            const selected = points.filter((point) => {
                const day = Number(String(point?.date ?? "").slice(8, 10));
                return day >= start && day <= end;
            });
            const sum = (key: string) => selected.reduce((total, point) => total + toNumber(point?.[key]), 0);
            const units = sum("quantity");
            const netSales = sum("net_sales");
            const grossSales = sum("gross_sales");
            const advertising = sum("advertising");
            const cm2Profit = selected.reduce((total, point) => {
                const dailyCm2 = point?.cm2_profit;
                return total + (dailyCm2 != null
                    ? toNumber(dailyCm2)
                    : toNumber(point?.profit) - toNumber(point?.advertising));
            }, 0);
            const promotions = sum("promotional_rebates");
            return {
                units,
                netSales,
                netSalesPerUnit: units ? netSales / units : 0,
                grossSales,
                grossSalesPerUnit: units ? grossSales / units : 0,
                advertising,
                advertisingPerUnit: units ? advertising / units : 0,
                tacos: netSales ? (advertising / netSales) * 100 : 0,
                cm2Profit,
                cm2Margin: netSales ? (cm2Profit / netSales) * 100 : 0,
                promotions,
                promotionsPct: netSales ? (Math.abs(promotions) / netSales) * 100 : 0,
            };
        };

        const current = sumRange((selectedMarketplace
            ? biDailySeries[`current_mtd_${selectedMarketplace}`]
            : biDailySeries.current_mtd) ?? []);
        const previous = sumRange((selectedMarketplace
            ? biDailySeries[`previous_${selectedMarketplace}`]
            : biDailySeries.previous) ?? []);
        const delta = (now: number, before: number) => before
            ? ((now - before) / Math.abs(before)) * 100
            : 0;

        return {
            current,
            previous,
            deltas: {
                units: delta(current.units, previous.units),
                netSales: delta(current.netSales, previous.netSales),
                grossSales: delta(current.grossSales, previous.grossSales),
                advertising: delta(current.advertising, previous.advertising),
                tacos: delta(current.tacos, previous.tacos),
                cm2Profit: delta(current.cm2Profit, previous.cm2Profit),
                promotions: delta(current.promotions, previous.promotions),
                asp: delta(current.netSalesPerUnit, previous.netSalesPerUnit),
            },
        };
    }, [biDailySeries, selectedStartDay, selectedEndDay, comparisonPeriod, selectedMarketplace]);
    const [dashboardPromotionsPlacement, setDashboardPromotionsPlacement] =
        useState<DashboardPnlPlacement>({
            anchor: "sales",
            side: "before",
            stage: "in_net_sales",
        });
    const [dashboardAmazonFeesPlacement, setDashboardAmazonFeesPlacement] =
        useState<DashboardPnlPlacement>({
            anchor: "cogs",
            side: "after",
            stage: "before_cm1",
        });
    const dashboardPnlPlacementsRef = useRef({
        promotions: dashboardPromotionsPlacement,
        amazonFees: dashboardAmazonFeesPlacement,
    });
    const [last30Loading, setLast30Loading] = useState(false);
    const mtdPayloadCacheRef = useRef<{
        payload: any;
        totals: BiAlignedTotals | null;
        dailySeries?: ApiDailySeries | null;
        periods?: BiApiResponse["periods"] | null;
    } | null>(null);
    const last30PayloadCacheRef = useRef<{ payload: any; totals: BiAlignedTotals | null } | null>(null);
    const fullMtdBiPayloadCacheRef = useRef<{
        payload: any;
        totals: BiAlignedTotals | null;
        dailySeriesHome: GraphDailySeries | null;
    } | null>(null);
    const cachedMtdForRolling = comparisonPeriod === "last30" ? mtdPayloadCacheRef.current : null;

    const fetchLast30Payload = useCallback(async (signal?: AbortSignal) => {
        const token = typeof window !== "undefined" ? localStorage.getItem("jwtToken") : null;
        const params = new URLSearchParams({
            countryName: biCountryName.toLowerCase(),
            as_of: rollingAsOfISO,
            promotions_placement: dashboardPnlPlacementsRef.current.promotions.stage,
            amazon_fees_placement: dashboardPnlPlacementsRef.current.amazonFees.stage,
        });
        if (biCountryName.toLowerCase() === "global") params.set("data_only_refresh", "true");
        const response = await fetch(`${LIVE_LAST_30_DAYS_ENDPOINT}?${params.toString()}`, {
            headers: token ? { Authorization: `Bearer ${token}` } : undefined,
            cache: "no-store",
            signal,
        });
        if (!response.ok) throw new Error(`Last 30 days comparison failed: ${response.status}`);
        const json: BiApiResponse & Record<string, any> = await response.json();
        const alignedTotals = json?.aligned_totals;
        if (!alignedTotals) throw new Error("Last 30 days response is missing aligned_totals");
        if (["uk", "us", "global"].includes(biCountryName.toLowerCase()) &&
            (json.last30_window_version !== 2 ||
                !hasCompletedLast30DaysPeriods(json.periods, rollingAsOfISO))) {
            throw new Error("Last 30 days response does not contain two completed 30-day periods");
        }
        return { ...json, aligned_totals: alignedTotals };
    }, [biCountryName, rollingAsOfISO]);
    const [liveBiReady, setLiveBiReady] = useState(false);
    const retryRef = useRef(0);

    /* ===================== FX RATES ===================== */
    const [gbpToUsd, setGbpToUsd] = useState(GBP_TO_USD_ENV);
    const [inrToUsd, setInrToUsd] = useState(INR_TO_USD_ENV);
    const [cadToUsd, setCadToUsd] = useState(CAD_TO_USD_ENV);
    const [fxLoading, setFxLoading] = useState(false);

    const biUiLoading = biLoading;

    const pageLoading =
        loading ||
        shopifyLoading ||
        biLoading ||
        invLoading ||
        monthlySpLoading ||
        fxLoading ||
        previousSkuwiseGlobalLoading;

    const businessAnalysisLoading =
        !shouldShowDummyUi &&
        (
            loading ||
            (
                platform === "global" &&
                previousSkuwiseGlobalLoading
            )
        );

    type CurrencyRateRow = {
        conversion_rate: number;
        country: string;
        month: string;
        selected_currency: string;
        user_currency: string;
        year: number;
    };

    const FX_RATES_GET_ENDPOINT = `${baseURL}/currency-rates`;

    const fetchFxRates = useCallback(async (signal: AbortSignal) => {
        try {
            setFxLoading(true);

            const token =
                typeof window !== "undefined" ? localStorage.getItem("jwtToken") : null;

            const headers: HeadersInit = { Accept: "application/json" };
            if (token) (headers as any).Authorization = `Bearer ${token}`;

            const res = await fetch(FX_RATES_GET_ENDPOINT, { method: "GET", headers, signal });
            if (!res.ok) throw new Error(`FX rates fetch failed: ${res.status}`);

            const payload = await res.json();
            if (signal.aborted) return;
            const rows: CurrencyRateRow[] = Array.isArray(payload)
                ? payload
                : Array.isArray(payload?.currency_rates) ? payload.currency_rates : [];

            const { monthName, year } = getRegionYearMonth(activeDateRegion);
            const month = monthName.toLowerCase();

            const cur = rows.filter(
                (r) =>
                    String(r?.month || "").toLowerCase() === month &&
                    Number(r.year) === Number(year)
            );

            const getRate = (from: string, to: string) => {
                const row = cur.find(
                    (r) =>
                        String(r.user_currency).toLowerCase() === from &&
                        String(r.selected_currency).toLowerCase() === to
                );
                const rate = Number(row?.conversion_rate);
                return Number.isFinite(rate) && rate > 0 ? rate : null;
            };

            const gbpUsd = getRate("gbp", "usd");
            const inrUsd = getRate("inr", "usd");
            const cadUsd = getRate("cad", "usd");

            if (gbpUsd != null) setGbpToUsd(gbpUsd);
            if (inrUsd != null) setInrToUsd(inrUsd);
            if (cadUsd != null) setCadToUsd(cadUsd);

        } catch (err) {
            if (!signal.aborted) console.error("Failed to fetch FX from DB, keeping env defaults", err);
        } finally {
            if (!signal.aborted) setFxLoading(false);
        }
    }, [activeDateRegion]);

    useEffect(() => {
        const controller = new AbortController();
        void fetchFxRates(controller.signal);
        return () => controller.abort();
    }, [fetchFxRates]);

    useEffect(() => {
        if (activeTab !== "summary") return;
        if (liveBiPayload) {
            setSummaryLoading(false);
        }
    }, [activeTab, liveBiPayload]);

    useEffect(() => {
        const timezone = getTimezoneForRegion(activeDateRegion);
        const now = new Date();
    }, [activeDateRegion]);

    useEffect(() => {
        if (!isCountryMode) return;
        setGraphRegion(forcedRegion);
        setAmazonRegion(forcedRegion);
    }, [isCountryMode, forcedRegion]);

    const [targetRegion, setTargetRegion] = useState<RegionKey>(
        isCountryMode ? forcedRegion : "Global"
    );

    const [cachedTargetSummaries, setCachedTargetSummaries] = useState<{
        uk?: any;
        us?: any;
        ca?: any;
        global?: any;
    }>({});
    const targetSummaryScope = [platform, activeDateRegion, urlMonthParam, urlYearParam].join(":");
    const [liveTargetSummaries, setLiveTargetSummaries] = useState<{
        scope: string;
        values: typeof cachedTargetSummaries;
    } | null>(null);
    const targetSummaries = useMemo(() => (
        liveTargetSummaries?.scope === targetSummaryScope
            ? { ...cachedTargetSummaries, ...liveTargetSummaries.values }
            : cachedTargetSummaries
    ), [cachedTargetSummaries, liveTargetSummaries, targetSummaryScope]);

    useEffect(() => {
        if (isCountryMode) setTargetRegion(forcedRegion);
    }, [isCountryMode, forcedRegion]);

    const targetSummaryCountry = useMemo(() => {
        if (platform === "amazon-us") return "us";
        if (platform === "amazon-uk") return "uk";
        if (platform === "amazon-ca") return "ca";
        if (platform === "global") return "global";
        return "uk";
    }, [platform]);

    const fetchTargetSummary = useCallback(async (marketplace?: "uk" | "us", signal?: AbortSignal, draft?: DashboardCachePayload) => {
        if (isMonthYearNA) {
            setCachedTargetSummaries({});
            setLiveTargetSummaries(null);
            return;
        }

        const token =
            typeof window !== "undefined" ? localStorage.getItem("jwtToken") : null;

        if (!token) return;

        const region = marketplace === "uk" ? "UK" : marketplace === "us" ? "US" : activeDateRegion;
        const { monthName, year } = getRegionYearMonth(region);

        const countries = marketplace
            ? [marketplace]
            : platform === "global"
                ? ["global", "uk", "us"]
                : [targetSummaryCountry];

        const results = await Promise.all(
            countries.map(async (country) => {
                const params = new URLSearchParams({
                    month: monthName,
                    year: String(year),
                    country,
                });

                const res = await fetch(`${baseURL}/target-summary?${params.toString()}`, {
                    method: "GET",
                    signal,
                    cache: "no-store",
                    headers: {
                        Accept: "application/json",
                        Authorization: `Bearer ${token}`,
                    },
                });

                const json = res.ok ? await res.json().catch(() => null) : null;

                return [country, json?.data ?? null] as const;
            })
        );

        const next = Object.fromEntries(results.filter(([, summary]) => summary !== null));
        if (Object.keys(next).length === 0) return;
        if (draft) {
            draft.targetSummaries = platform === "global" ? { ...draft.targetSummaries, ...next } : next;
        } else if (!signal?.aborted && localStorage.getItem("jwtToken") === token) {
            setLiveTargetSummaries((current) => ({
                scope: targetSummaryScope,
                values: current?.scope === targetSummaryScope ? { ...current.values, ...next } : next,
            }));
        }
        return next;
    }, [activeDateRegion, targetSummaryCountry, targetSummaryScope, isMonthYearNA, platform]);

    const fetchPrevTargetSummary = useCallback(async (marketplace?: "uk" | "us", signal?: AbortSignal, draft?: DashboardCachePayload) => {
        if (isMonthYearNA) {
            setPrevTargetSummaries({});
            return;
        }

        const token =
            typeof window !== "undefined" ? localStorage.getItem("jwtToken") : null;

        if (!token) return;

        const { monthName, year } = marketplace
            ? getPrevRegionYearMonth(marketplace === "uk" ? "UK" : "US")
            : getPrevBackendCountryYearMonth();

        const countries = [marketplace ?? targetSummaryCountry];

        const results = await Promise.all(
            countries.map(async (country) => {
                const params = new URLSearchParams({
                    month: monthName,
                    year: String(year),
                    country,
                });

                const res = await fetch(`${baseURL}/target-summary?${params.toString()}`, {
                    method: "GET",
                    signal,
                    headers: {
                        Accept: "application/json",
                        Authorization: `Bearer ${token}`,
                    },
                });

                const json = await res.json().catch(() => null);

                return [country, json?.data ?? null] as const;
            })
        );

        const next = Object.fromEntries(results);
        if (draft) {
            draft.prevTargetSummaries = platform === "global" ? { ...draft.prevTargetSummaries, ...next } : next;
        } else if (!signal?.aborted) {
            setPrevTargetSummaries((current) => platform === "global" ? { ...current, ...next } : next);
        }
    }, [
        targetSummaryCountry,
        isMonthYearNA,
        platform,
        getPrevBackendCountryYearMonth,
    ]);

    useEffect(() => {
        if (shouldShowDummyUi || platform === "shopify" || (activeTab !== "live" && !selectedMarketplace)) return;

        let request: AbortController | undefined;
        const revalidateTarget = () => {
            request?.abort();
            const controller = new AbortController();
            request = controller;
            void fetchTargetSummary(selectedMarketplace ?? undefined, controller.signal).catch((error) => {
                if (!controller.signal.aborted) console.error("Failed to load live dashboard target", error);
            });
        };

        revalidateTarget();
        window.addEventListener("focus", revalidateTarget);
        return () => {
            request?.abort();
            window.removeEventListener("focus", revalidateTarget);
        };
    }, [activeTab, selectedMarketplace, shouldShowDummyUi, platform, lastRefreshAt, fetchTargetSummary]);

    useEffect(() => {
        if (!selectedMarketplace || shouldShowDummyUi || isMonthYearNA) return;
        const controller = new AbortController();
        void fetchPrevTargetSummary(selectedMarketplace, controller.signal).catch((error) => {
            if (!controller.signal.aborted) console.error("Failed to load previous dashboard target", error);
        });
        return () => controller.abort();
    }, [selectedMarketplace, shouldShowDummyUi, isMonthYearNA, fetchPrevTargetSummary]);

    // ─── Mid-month reminder: hydrate the current country's objective so the
    // modal pre-fills the user's existing selections instead of resetting
    // them to defaults. Mirrors ObjectivesPageClient's GET /objective call.
    useEffect(() => {
        if (typeof window === "undefined") return;
        if (shouldShowDummyUi) return;

        const token = localStorage.getItem("jwtToken");
        if (!token) return;

        const now = new Date();
        const objectiveMonth = `${now.getFullYear()}-${String(
            now.getMonth() + 1
        ).padStart(2, "0")}`;

        const controller = new AbortController();

        fetch(
            `${baseURL}/objective?country=${encodeURIComponent(
                targetSummaryCountry
            )}&month=${encodeURIComponent(objectiveMonth)}`,
            {
                headers: {
                    Accept: "application/json",
                    Authorization: `Bearer ${token}`,
                },
                signal: controller.signal,
            }
        )
            .then((r) => (r.ok ? r.json() : null))
            .then((json) => {
                const obj = json?.objective;
                setMidMonthObjective(
                    obj
                        ? {
                            growth_intent: obj.growth_intent ?? "balanced",
                            profit_priority:
                                obj.profit_priority ?? "protect_growth",
                            inventory_clearance_priority:
                                obj.inventory_clearance_priority ?? false,
                        }
                        : null
                );
            })
            .catch(() => {
                // 404 is expected for users who never set objectives.
                // Leave midMonthObjective as-is (null → modal uses defaults).
            });

        return () => controller.abort();
    }, [targetSummaryCountry, shouldShowDummyUi]);


    const inventoryCountry = useMemo(() => {
        if (platform === "global") return "global";

        if (graphRegionToUse === "UK") return "uk";
        if (graphRegionToUse === "US") return "us";
        if (graphRegionToUse === "CA") return "ca";

        return "global";
    }, [platform, graphRegionToUse]);



    const inventoryMarketplaceIds = useMemo(() => {
        const inventoryConnections = (amazonConnections || []) as Array<{
            country?: string;
            marketplace_id?: string;
        }>;

        const marketplaceForCountry = (countryKey: "uk" | "us" | "ca") => {
            const connectedMarketplace = inventoryConnections.find(
                (connection) =>
                    String(connection?.country || "").toLowerCase() === countryKey
            )?.marketplace_id;

            return (
                connectedMarketplace ||
                DEFAULT_INVENTORY_MARKETPLACE_IDS[countryKey]
            );
        };

        if (inventoryCountry === "global") {
            return [marketplaceForCountry("uk"), marketplaceForCountry("us")];
        }

        if (inventoryCountry === "uk" || inventoryCountry === "us" || inventoryCountry === "ca") {
            return [marketplaceForCountry(inventoryCountry)];
        }

        return [];
    }, [amazonConnections, inventoryCountry]);

    const invMonthYear = useMemo(() => {
        const { monthName, year } = getBackendCountryYearMonth();

        return {
            month: monthName.toLowerCase(),
            year: String(year),
        };
    }, [getBackendCountryYearMonth]);
    const getActionItemsKeyForRange = useCallback((startDay: number | null, endDay: number | null) =>
        getActionItemsCacheKey(actionItemsToken, [
            inventoryCountry, invMonthYear.month, invMonthYear.year, startDay, endDay, profileHomeCurrency,
        ]), [actionItemsToken, inventoryCountry, invMonthYear, profileHomeCurrency]);
    const actionItemsCacheKey = getActionItemsKeyForRange(selectedStartDay, selectedEndDay);
    const scopedActionItems = actionItemsCacheKey ? actionItemsSnapshots[actionItemsCacheKey] : undefined;
    const hasActionItemsSnapshot = Boolean(scopedActionItems && scopedActionItems.source !== "denied");
    const dashboardActionItems = scopedActionItems?.items ?? EMPTY_DASHBOARD_ACTION_ITEMS;
    const dashboardActionItemsError = actionItemsError?.key === actionItemsCacheKey ? actionItemsError.message : null;
    const actionItemsColdLoading = Boolean(actionItemsCacheKey && !hasActionItemsSnapshot &&
        (dashboardActionItemsLoading || !dashboardActionItemsError));
    const activeActionItems = hasActionItemsSnapshot && publishedActionItemsKey === actionItemsCacheKey
        ? publishedActionItems : dashboardActionItems;
    const resolvedItems = publishedActionItemsKey === actionItemsCacheKey ? publishedResolvedItems : EMPTY_DASHBOARD_ACTION_ITEMS;

    const inventoryInsightsRequestKey = useMemo(
        () =>
            getInventoryUnavailableKey(
                inventoryCountry,
                invMonthYear.month,
                invMonthYear.year
            ) + ":rolling-sales-v2-transit",
        [inventoryCountry, invMonthYear.month, invMonthYear.year]
    );

    inventoryInsightsActiveKeyRef.current = inventoryInsightsRequestKey;

    useEffect(() => {
        inventoryInsightsAbortControllerRef.current?.abort();
        inventoryInsightsAbortControllerRef.current = null;
        inventoryInsightsRequestSequenceRef.current += 1;

        // A route/platform change must never keep the previous country's
        // inventory visible while the new country is loading.
        setInventoryInsightsData(null);
        setInventoryInsightsDataKey(null);
        setInventoryInsightResponses([]);
        setInventoryAgeSummaryResponses([]);
        setInventoryInsightsError(null);
        setInventoryUnavailableNotice(null);
        setInventoryInsightsLoading(false);

        return () => {
            inventoryInsightsAbortControllerRef.current?.abort();
            inventoryInsightsAbortControllerRef.current = null;
            inventoryInsightsRequestSequenceRef.current += 1;
        };
    }, [inventoryInsightsRequestKey]);

    const getActionItemsAllowedDay = useCallback(() => platform === "global"
        ? Number(getIstTodayISO().slice(8, 10)) || 1
        : getRegionDayFromTimestamp(Date.now(), dashboardTimeRegion),
    [platform, dashboardTimeRegion, getRegionDayFromTimestamp]);

    const fetchDashboardActionItems = useCallback(async (
        signal: AbortSignal,
        onVerified?: (items: DashboardActionItem[], checks: string[], observations: ThresholdObservations) => void,
        actionItemsOnly = false,
    ) => {
        const token = localStorage.getItem("jwtToken");
        if (!token) throw new Error("Authorization token is missing");

        const allowedDay = getActionItemsAllowedDay();
        const params = new URLSearchParams({
            country_key: inventoryCountry,
            month_name: invMonthYear.month,
            year: invMonthYear.year,
            start_day: String(selectedStartDay ?? 1),
            end_day: String(Math.min(selectedEndDay ?? allowedDay, allowedDay)),
        });

        const countryMetrics: PnlSummaryCountryInventoryMetrics = {};

        const countrySummaryRequest = inventoryCountry === "global" && !actionItemsOnly
            ? Promise.all(
                (["uk", "us"] as const).map(async (country) => {
                    try {
                        const countryParams = new URLSearchParams(params);
                        countryParams.set("country_key", country);
                        countryParams.set("inventory_summary_only", "true");
                        const countryResponse = await fetch(
                            `${DASHBOARD_ACTION_ITEMS_ENDPOINT}?${countryParams.toString()}`,
                            {
                                method: "GET",
                                headers: {
                                    Accept: "application/json",
                                    Authorization: `Bearer ${token}`,
                                },
                                cache: "no-store",
                                signal: signal,
                            }
                        );
                        const countryPayload = await countryResponse.json().catch(() => null);
                        const summary = countryPayload?.inventory_summary_overview;
                        if (!countryResponse.ok || countryPayload?.success === false || !summary) return;

                        countryMetrics[country] = {
                            returnRate: Number(summary.return_rate),
                            returnRateSkus: Number(summary.return_rate_skus),
                            highAlertUnits: Number(summary.high_alert_units),
                            highAlertSkus: Number(summary.high_alert_skus),
                        };
                    } catch {
                        // Keep any country summary that loaded successfully.
                    }
                })
            )
            : Promise.resolve();

        const [payload] = await Promise.all([
            loadDashboardActionItems<BackendInventorySummaryOverview>({ params, token, signal, homeCurrency: profileHomeCurrency }),
            countrySummaryRequest,
        ]);
        const sourceMetrics = payload.source_metrics;
        if (!signal.aborted) onVerified?.(payload.items, payload.verified_action_ids, payload.threshold_observations);
        return {
            dashboardActionItems: payload.items,
            backendInventorySummaryOverview: payload?.inventory_summary_overview ?? null,
            globalInventoryCountryMetrics: countryMetrics,
            dashboardActionSourceMetrics: sourceMetrics && typeof sourceMetrics === "object"
                ? {
                    tacos: toNumber(sourceMetrics.tacos),
                    ads_spend: toNumber(sourceMetrics.ads_spend),
                    net_sales: toNumber(sourceMetrics.net_sales),
                }
                : null,
            dashboardActionItemsError: null,
        };
    }, [
        inventoryCountry, invMonthYear.month, invMonthYear.year, selectedStartDay, selectedEndDay,
        getActionItemsAllowedDay, profileHomeCurrency,
    ]);

    const inventoryInsightsReportCountry =
        platform === "global" ? selectedGlobalInventoryCountry : countryName;

    const showCurrentInventoryTableLayout = useMemo(() => {
        return ["uk", "united kingdom", "gb", "great britain", "us", "usa", "united states"].includes(
            String(inventoryInsightsReportCountry || "").trim().toLowerCase()
        );
    }, [inventoryInsightsReportCountry]);

    const inventoryHeatmapUnitSalesDataKey: AgeingRiskUnitSalesDataKey =
        "salesLast30Days";

    const inventoryInsightsSalesLabel = "Sales Last 30 Days";

    const fetchInventory = useCallback(async (draft: DashboardCachePayload, signal?: AbortSignal) => {
        const token = localStorage.getItem("jwtToken");
        if (!token) throw new Error("Authorization token is missing");

        const { rows, alerts, warnings } = await fetchCurrentInventoryData({
            baseURL,
            token,
            country: inventoryCountry,
            month: invMonthYear.month,
            year: invMonthYear.year,
            marketplaceIds: inventoryMarketplaceIds,
            signal,
            XLSX,
        });

        draft.invRows = rows;
        draft.inventoryAlerts = alerts;
        draft.inventorySyncWarnings = warnings || [];
    }, [inventoryCountry, inventoryMarketplaceIds, invMonthYear.month, invMonthYear.year]);

    const fetchSingleMonthInventoryCurrentForInsights = useCallback(
        async (
            monthName: string,
            yearValue: string,
            countryValue: string,
            signal?: AbortSignal
        ): Promise<InventoryCurrentApiResponse> => {
            const token =
                typeof window !== "undefined"
                    ? localStorage.getItem("jwtToken")
                    : null;

            if (!token) {
                throw new Error("Missing token");
            }

            const url = new URL(`${baseURL}/inventory_current`);

            url.searchParams.set("country_key", String(countryValue).toLowerCase());
            url.searchParams.set("month_name", String(monthName).toLowerCase());
            url.searchParams.set("year", String(yearValue));
            url.searchParams.set("sales_window", "last30days");

            const res = await fetch(url.toString(), {
                method: "GET",
                headers: {
                    Authorization: `Bearer ${token}`,
                },
                cache: "no-store",
                signal,
            });

            const json = await res.json().catch(() => ({}));

            if (!res.ok || json?.success === false) {
                if (isInventoryUnavailablePayload(json)) {
                    throw makeInventoryUnavailableError(
                        json,
                        `Inventory data is not available for ${monthName} ${yearValue}`
                    );
                }

                throw new Error(
                    json?.message ||
                    json?.error ||
                    `Failed to fetch inventory for ${monthName} ${yearValue}`
                );
            }

            return json;
        },
        []
    );

    const fetchSingleMonthInventoryAgeSummaryForInsights = useCallback(
        async (
            monthName: string,
            yearValue: string,
            countryValue: string,
            signal?: AbortSignal
        ): Promise<InventoryAgeSummaryApiResponse> => {
            const token =
                typeof window !== "undefined"
                    ? localStorage.getItem("jwtToken")
                    : null;

            if (!token) {
                throw new Error("Missing token");
            }

            const url = new URL(`${baseURL}/inventory_current_age_summary`);

            url.searchParams.set("country_key", String(countryValue).toLowerCase());
            url.searchParams.set("month_name", String(monthName).toLowerCase());
            url.searchParams.set("year", String(yearValue));

            const res = await fetch(url.toString(), {
                method: "GET",
                headers: {
                    Authorization: `Bearer ${token}`,
                },
                cache: "no-store",
                signal,
            });

            const json = await res.json().catch(() => ({}));

            if (!res.ok || json?.success === false) {
                if (isInventoryUnavailablePayload(json)) {
                    throw makeInventoryUnavailableError(
                        json,
                        `Inventory age summary is not available for ${monthName} ${yearValue}`
                    );
                }

                throw new Error(
                    json?.message ||
                    json?.error ||
                    `Failed to fetch inventory age summary for ${monthName} ${yearValue}`
                );
            }

            return json;
        },
        []
    );

    const getInventoryInsightMonthRange = (
        currentMonth: string,
        currentYear: string,
        count = 6
    ) => {
        const monthIndex = inventoryMonthIndexMap[String(currentMonth).toLowerCase()];

        if (monthIndex == null || monthIndex < 0) {
            return [];
        }

        const startDate = new Date(Number(currentYear), monthIndex, 1);

        return Array.from({ length: count }, (_, index) => {
            const d = new Date(startDate);
            d.setMonth(startDate.getMonth() - (count - 1 - index));

            const monthName = d.toLocaleString("en-US", {
                month: "long",
            }).toLowerCase();

            return {
                month: monthName,
                year: String(d.getFullYear()),
            };
        });
    };

    type InventoryInsightsSnapshot = Pick<DashboardCachePayload,
        "inventoryInsightsRequestKey" | "inventoryInsightResponses" | "inventoryAgeSummaryResponses" |
        "inventoryInsightsData" | "inventoryInsightsError" | "inventoryUnavailableNotice">;

    const fetchInventoryInsights = useCallback(async (draft: InventoryInsightsSnapshot, signal: AbortSignal) => {
        const country = inventoryCountry;
        const { month, year } = invMonthYear;
        const inventoryResults = await Promise.allSettled([
            fetchSingleMonthInventoryCurrentForInsights(month, year, country, signal),
        ]);
        const ageSummaryResults = await Promise.allSettled([
            fetchSingleMonthInventoryAgeSummaryForInsights(month, year, country, signal),
        ]);
        if (signal.aborted) return;

        const unavailable = getInventoryUnavailablePayloadFromResults(inventoryResults);
        draft.inventoryInsightsRequestKey = inventoryInsightsRequestKey;
        draft.inventoryInsightsError = null;

        if (unavailable) {
            draft.inventoryInsightResponses = [];
            draft.inventoryAgeSummaryResponses = [];
            draft.inventoryInsightsData = null;
            draft.inventoryUnavailableNotice = {
                key: inventoryInsightsRequestKey,
                country: country.toUpperCase(),
                month,
                year,
                message: unavailable.message || "Inventory Data is not available at this moment",
                triedSources: Array.isArray(unavailable.tried_sources) ? unavailable.tried_sources.map(String) : [],
            };
            return;
        }

        const inventoryResponses = inventoryResults.flatMap((result) =>
            result.status === "fulfilled" && result.value?.success ? [result.value] : []
        );
        const ageSummaryResponses = ageSummaryResults.flatMap((result) =>
            result.status === "fulfilled" && result.value?.success ? [result.value] : []
        );
        if (!inventoryResponses.length) throw new Error("Failed to fetch inventory insights");

        draft.inventoryInsightResponses = inventoryResponses;
        draft.inventoryAgeSummaryResponses = ageSummaryResponses;
        draft.inventoryUnavailableNotice = null;
        draft.inventoryInsightsData = buildInventoryInsightsFromResponses(
            inventoryResponses,
            ageSummaryResponses,
            country,
            profileHomeCurrency,
            selectedAgeingTrendBucket,
            selectedGlobalInventoryCountry
        );
    }, [
        inventoryCountry,
        invMonthYear.month,
        invMonthYear.year,
        inventoryInsightsRequestKey,
        profileHomeCurrency,
        selectedAgeingTrendBucket,
        selectedGlobalInventoryCountry,
        fetchSingleMonthInventoryCurrentForInsights,
        fetchSingleMonthInventoryAgeSummaryForInsights,
    ]);

    useEffect(() => {
        if (platform !== "global") return;
        if (!inventoryInsightResponses.length) return;

        const builtInventoryInsights = buildInventoryInsightsFromResponses(
            inventoryInsightResponses,
            inventoryAgeSummaryResponses,
            inventoryCountry,
            profileHomeCurrency,
            selectedAgeingTrendBucket,
            selectedGlobalInventoryCountry
        );

        setInventoryInsightsData(builtInventoryInsights);
        setInventoryInsightsDataKey(inventoryInsightsRequestKey);
    }, [
        platform,
        inventoryInsightResponses,
        inventoryAgeSummaryResponses,
        inventoryCountry,
        profileHomeCurrency,
        selectedAgeingTrendBucket,
        selectedGlobalInventoryCountry,
        inventoryInsightsRequestKey,
    ]);

    const handleAgeingTrendBucketChange = useCallback(
        (bucketValue: string) => {
            setSelectedAgeingTrendBucket(bucketValue);

            setInventoryInsightsData((prev) => {
                if (!prev) return prev;

                const isAllTrendSelected = bucketValue === "all";

                const selectedBucket =
                    AGEING_TREND_BUCKET_OPTIONS.find(
                        (bucket) => bucket.value === bucketValue
                    ) ||
                    AGEING_TREND_BUCKET_OPTIONS.find(
                        (bucket) => bucket.value === "365+ days"
                    ) ||
                    AGEING_TREND_BUCKET_OPTIONS[0];

                const selectedAgeSummaryResponses =
                    platform === "global"
                        ? getSelectedCountryAgeSummaryResponses(
                            inventoryAgeSummaryResponses,
                            selectedGlobalInventoryCountry
                        )
                        : inventoryAgeSummaryResponses;

                const selectedInventoryResponses =
                    platform === "global"
                        ? inventoryInsightResponses
                            .map((res) =>
                                getSelectedCountryInventoryResponse(
                                    res,
                                    selectedGlobalInventoryCountry
                                )
                            )
                            .filter(Boolean) as InventoryCurrentApiResponse[]
                        : inventoryInsightResponses;

                const trendDataFromSummary = isAllTrendSelected
                    ? []
                    : buildAgeingTrendDataFromSummary(
                        selectedAgeSummaryResponses,
                        selectedBucket.column
                    );

                const trendDataFromInventoryCurrent = isAllTrendSelected
                    ? []
                    : buildAgeingTrendDataFromInventoryCurrent(
                        selectedInventoryResponses,
                        selectedBucket.column
                    );

                const trendData =
                    trendDataFromSummary.length > 0
                        ? trendDataFromSummary
                        : trendDataFromInventoryCurrent;

                const trendAllSeriesData: AgeingTrendAllSeriesItem[] =
                    AGEING_TREND_BUCKET_OPTIONS.map((bucket) => {
                        const dataFromSummary = buildAgeingTrendDataFromSummary(
                            selectedAgeSummaryResponses,
                            bucket.column
                        );

                        const dataFromInventoryCurrent =
                            buildAgeingTrendDataFromInventoryCurrent(
                                selectedInventoryResponses,
                                bucket.column
                            );

                        return {
                            bucketValue: bucket.value,
                            bucketLabel: bucket.label,
                            color: bucket.color,
                            data:
                                dataFromSummary.length > 0
                                    ? dataFromSummary
                                    : dataFromInventoryCurrent,
                        };
                    });

                return {
                    ...prev,
                    trendSelectedBucket: isAllTrendSelected
                        ? "all"
                        : selectedBucket.value,

                    trendData,

                    trendLineColor: isAllTrendSelected
                        ? "#B75A5A"
                        : selectedBucket.color,

                    trendAllSeriesData,
                };
            });
        },
        [inventoryAgeSummaryResponses, inventoryInsightResponses, platform,
            selectedGlobalInventoryCountry,]
    );

    useEffect(() => {
        setInventoryUnavailableNotice((prev) =>
            prev && prev.key !== inventoryInsightsRequestKey ? null : prev
        );
    }, [inventoryInsightsRequestKey]);

    /* ===================== CONVERSION + FORMATTING (DISPLAY CURRENCY) ===================== */
    const convertToDisplayCurrency = useCallback(
        (value: number | null | undefined, from: CurrencyCode) => {
            const n = toNumberSafe(value ?? 0);
            if (!n) return 0;

            // from -> USD
            let usd = n;
            if (from === "GBP") usd = n * gbpToUsd;
            if (from === "INR") usd = n * inrToUsd;
            if (from === "CAD") usd = n * cadToUsd;

            // USD -> displayCurrency
            if (displayCurrency === "USD") return usd;
            if (displayCurrency === "GBP") return gbpToUsd ? usd / gbpToUsd : usd;
            if (displayCurrency === "INR") return inrToUsd ? usd / inrToUsd : usd;
            if (displayCurrency === "CAD") return cadToUsd ? usd / cadToUsd : usd;

            return usd;
        },
        [displayCurrency, gbpToUsd, inrToUsd, cadToUsd]
    );

    const userMonthlyTargetHome = useMemo(() => {
        return toNumberSafe(
            targetSummaries[targetSummaryCountry as keyof typeof targetSummaries]?.target_sales ?? 0
        );
    }, [targetSummaries, targetSummaryCountry]);


    const prevFullMonthNetSalesDisp = useMemo(() => {
        const v = liveBiPayload?.aligned_totals?.total_previous_net_sales_full_month;
        if (v == null) return 0;

        return platform === "global"
            ? convertToDisplayCurrency(Number(v) || 0, "USD")
            : convertToDisplayCurrency(Number(v) || 0, biSourceCurrency);
    }, [liveBiPayload, convertToDisplayCurrency, biSourceCurrency, platform]);

    const mtdPrevFullMonthNetSalesDisp = comparisonPeriod === "last30"
        ? convertToDisplayCurrency(
            cachedMtdForRolling?.payload?.aligned_totals?.total_previous_net_sales_full_month ??
                cachedMtdForRolling?.totals?.total_previous_net_sales_full_month,
            platform === "global" ? "USD" : biSourceCurrency
        )
        : prevFullMonthNetSalesDisp;

    /* ===================== INTEGRATION FLAGS ===================== */
    const shopifyDeriv = useMemo(() => {
        if (!shopify) return null;
        const totalOrders = toNumberSafe(shopify.total_orders);
        const netSales = toNumberSafe(shopify.net_sales);
        return { totalOrders, netSales };
    }, [shopify]);

    const shopifyPrevDeriv = useMemo(() => {
        const row = shopifyPrevRows?.[0];
        if (!row) return null;
        const netSales = toNumberSafe(row.net_sales);
        const totalOrders = toNumberSafe(row.total_orders);
        return { netSales, totalOrders };
    }, [shopifyPrevRows]);

    const globalPrevFullMonthNetSalesDisp = useMemo(() => {
        const amazonFull = mtdPrevFullMonthNetSalesDisp;
        const shopifyFull = convertToDisplayCurrency(shopifyPrevDeriv?.netSales ?? 0, "INR");
        return amazonFull + shopifyFull;
    }, [mtdPrevFullMonthNetSalesDisp, shopifyPrevDeriv?.netSales, convertToDisplayCurrency]);


    const formatDisplayAmount = useCallback(
        (value: number | null | undefined, label?: string) => {
            const raw = toNumberSafe(value ?? 0);

            const shouldRound =
                label &&
                ["Gross Sales", "Net Sales", "Cost of Ads", "CM2 Profit", "Promotions"].includes(label);

            const precision = shouldRound ? 0 : 2;
            const n = Number(raw.toFixed(precision)) === 0 ? 0 : raw;

            const options = shouldRound
                ? {
                    minimumFractionDigits: 0,
                    maximumFractionDigits: 0,
                }
                : {
                    minimumFractionDigits: 2,
                    maximumFractionDigits: 2,
                };

            switch (displayCurrency) {
                case "USD":
                    return new Intl.NumberFormat("en-US", {
                        style: "currency",
                        currency: "USD",
                        ...options,
                    }).format(n);

                case "GBP":
                    return new Intl.NumberFormat("en-GB", {
                        style: "currency",
                        currency: "GBP",
                        ...options,
                    }).format(n);

                case "CAD":
                    return new Intl.NumberFormat("en-CA", {
                        style: "currency",
                        currency: "CAD",
                        ...options,
                    }).format(n);

                case "INR":
                    return new Intl.NumberFormat("en-IN", {
                        style: "currency",
                        currency: "INR",
                        ...options,
                    }).format(n);

                default:
                    return n.toString();
            }
        },
        [displayCurrency]
    );

    const formatAmountWithPct = useCallback(
        (
            amount: number | null | undefined,
            pct: number | null | undefined,
            amountLabel: string,
            absoluteAmount = false
        ) => {
            const amountToShow = absoluteAmount
                ? Math.abs(toNumberSafe(amount ?? 0))
                : toNumberSafe(amount ?? 0);
            const pctToShow = Math.abs(toNumberSafe(pct ?? 0));

            return (
                <span className="inline-flex items-baseline gap-1 leading-tight">
                    <span>{formatDisplayAmount(amountToShow, amountLabel)}</span>
                    <span className="text-[10px] 2xl:text-xs text-slate-500 font-medium">
                        ({fmtPct2(pctToShow)})
                    </span>
                </span>
            );
        },
        [formatDisplayAmount]
    );

    const formatCurrentAmountWithPct = useCallback(
        (
            amount: number | null | undefined,
            pct: number | null | undefined,
            amountLabel: string,
            absoluteAmount = false
        ) => {
            const amountToShow = absoluteAmount
                ? Math.abs(toNumberSafe(amount ?? 0))
                : toNumberSafe(amount ?? 0);
            const pctToShow = Math.abs(toNumberSafe(pct ?? 0));

            return (
                <span className="inline-flex items-baseline gap-1 leading-tight">
                    <span>{formatDisplayAmount(amountToShow, amountLabel)}</span>
                    <span className="text-[10px] 2xl:text-xs text-charcoal-400 font-medium">
                        ({fmtPct2(pctToShow)})
                    </span>
                </span>
            );
        },
        [formatDisplayAmount]
    );

    const formatDisplayAmountNoDecimals = useCallback(
        (value: number | null | undefined) => {
            const n = Math.round(toNumberSafe(value ?? 0));

            switch (displayCurrency) {
                case "USD":
                    return new Intl.NumberFormat("en-US", {
                        style: "currency",
                        currency: "USD",
                        minimumFractionDigits: 0,
                        maximumFractionDigits: 0,
                    }).format(n);

                case "GBP":
                    return new Intl.NumberFormat("en-GB", {
                        style: "currency",
                        currency: "GBP",
                        minimumFractionDigits: 0,
                        maximumFractionDigits: 0,
                    }).format(n);

                case "CAD":
                    return new Intl.NumberFormat("en-CA", {
                        style: "currency",
                        currency: "CAD",
                        minimumFractionDigits: 0,
                        maximumFractionDigits: 0,
                    }).format(n);

                case "INR":
                    return new Intl.NumberFormat("en-IN", {
                        style: "currency",
                        currency: "INR",
                        minimumFractionDigits: 0,
                        maximumFractionDigits: 0,
                    }).format(n);

                default:
                    return n.toLocaleString(undefined, {
                        minimumFractionDigits: 0,
                        maximumFractionDigits: 0,
                    });
            }
        },
        [displayCurrency]
    );

    const buildAdsMetric = (row: any) => {
        const adsSpend = toNumberSafe(
            row?.ads_spend ??
            row?.total_ads ??
            row?.advertising_fees ??
            row?.advertising_total ??
            0
        );

        const prevAdsSpend = toNumberSafe(
            row?.previous_ads_spend ??
            row?.prev_ads_spend ??
            row?.ads_spend_prev ??
            0
        );

        const growthPct =
            row?.ads_spend_growth_pct != null
                ? Number(row.ads_spend_growth_pct)
                : prevAdsSpend
                    ? safeDeltaPct(adsSpend, prevAdsSpend)
                    : 0;

        const sign = Number(growthPct) > 0 ? "+" : "";
        const growthText = `${sign}${Number(growthPct || 0).toFixed(2)}%`;
        const tableAcos = Number(row?.acos ?? Number.NaN);

        return {
            label: "Ads",
            value: `${formatDisplayAmountNoDecimals(adsSpend)} (${growthText})`,
            color: "#414042",
            adsRate: Number.isFinite(tableAcos) ? `${formatAdsNumber(tableAcos)}%` : undefined,
        };
    };

    const buildDrawerMetricsWithAds = (
        metrics: MetricItem[] = [],
        sourceRow: any
    ) => {
        const baseMetrics = metrics.filter((m) => {
            const label = m.label.trim().toLowerCase();

            return label !== "ads";
        });

        return [
            ...baseMetrics,
            ...(sourceRow ? [buildAdsMetric(sourceRow)] : []),
        ];
    };

    const formatAdsNumber = (value: number) =>
        Number.isFinite(value)
            ? value.toLocaleString("en-GB", {
                minimumFractionDigits: 2,
                maximumFractionDigits: 2,
            })
            : "-";

    const formatDisplayK = useCallback(
        (value: number | null | undefined) => {
            const n = toNumberSafe(value ?? 0);
            const abs = Math.abs(n);
            const isK = abs >= 1000;

            const displayVal = isK ? n / 1000 : n;
            const suffix = isK ? "k" : "";

            return `${formatDisplayAmount(displayVal)}${suffix}`;
        },
        [formatDisplayAmount]
    );

    const currencySymbol =
        displayCurrency === "USD"
            ? "$"
            : displayCurrency === "GBP"
                ? "£"
                : displayCurrency === "CAD"
                    ? "CA$"
                    : displayCurrency === "INR"
                        ? "₹"
                        : "¤";

    const inventoryStorageCostCurrencySymbol =
        platform === "global"
            ? selectedGlobalInventoryCountry === "uk"
                ? "£"
                : "$"
            : currencySymbol;

    const displayedInventoryInsightsData = useMemo(() => {
        if (isMonthYearNA) {
            return createZeroInventoryInsightsData(inventoryStorageCostCurrencySymbol);
        }

        if (inventoryInsightsDataKey !== inventoryInsightsRequestKey) return null;

        // Rebuild the selected Global country during render so the data and the
        // UK/US label switch atomically. The effect below still synchronizes the
        // stored/cached derived value, but the UI never gets an intermediate
        // frame containing the previous country's numbers.
        if (platform === "global" && inventoryInsightResponses.length > 0) {
            return buildInventoryInsightsFromResponses(
                inventoryInsightResponses,
                inventoryAgeSummaryResponses,
                inventoryCountry,
                profileHomeCurrency,
                selectedAgeingTrendBucket,
                selectedGlobalInventoryCountry
            );
        }

        return inventoryInsightsData;
    },
        [
            inventoryInsightsData,
            inventoryInsightsDataKey,
            inventoryInsightsRequestKey,
            inventoryInsightResponses,
            inventoryAgeSummaryResponses,
            inventoryCountry,
            platform,
            profileHomeCurrency,
            selectedAgeingTrendBucket,
            selectedGlobalInventoryCountry,
            inventoryStorageCostCurrencySymbol,
            isMonthYearNA,
        ]
    );

    const convertBiDailySeriesToHome = useCallback((biDailySeries: ApiDailySeries | null): GraphDailySeries | null => {
        if (!biDailySeries) return null;

        const fromCurrency: CurrencyCode =
            platform === "global" ? "USD" : biDataCurrency;

        const filterSeriesByCountry = (
            rows: DailyPoint[] | undefined,
            country: "uk" | "us" | "ca"
        ) => {
            return (rows || []).filter((row: any) => {
                const rowCountry = String(
                    row?.source_country || row?.country || ""
                ).toLowerCase();

                return rowCountry === country;
            });
        };

        const getCurrentSource = (): DailyPoint[] => {
            if (platform !== "global") {
                return biDailySeries.current_mtd || [];
            }

            if (selectedMarketplace === "uk") {
                return (
                    biDailySeries.current_mtd_uk ||
                    filterSeriesByCountry(biDailySeries.current_mtd, "uk")
                );
            }

            if (selectedMarketplace === "us") {
                return (
                    biDailySeries.current_mtd_us ||
                    filterSeriesByCountry(biDailySeries.current_mtd, "us")
                );
            }

            return biDailySeries.current_mtd_global || biDailySeries.current_mtd || [];
        };

        const getPreviousSource = (): DailyPoint[] => {
            if (platform !== "global") {
                return biDailySeries.previous || [];
            }

            if (selectedMarketplace === "uk") {
                return (
                    biDailySeries.previous_uk ||
                    filterSeriesByCountry(biDailySeries.previous, "uk")
                );
            }

            if (selectedMarketplace === "us") {
                return (
                    biDailySeries.previous_us ||
                    filterSeriesByCountry(biDailySeries.previous, "us")
                );
            }

            return biDailySeries.previous_global || biDailySeries.previous || [];
        };

        const currentSource = getCurrentSource();
        const previousSource = getPreviousSource();

        const getPointCurrency = (p: DailyPoint): CurrencyCode => {
            const code = String(p.currency || "").toUpperCase();

            if (code === "GBP" || code === "USD" || code === "CAD" || code === "INR") {
                return code as CurrencyCode;
            }

            return fromCurrency;
        };

        const convPoint = (p: DailyPoint): DailyPoint => {
            const pointCurrency = getPointCurrency(p);

            return {
                ...p,
                quantity: Number(p.quantity || 0),

                net_sales:
                    p.net_sales != null
                        ? convertToDisplayCurrency(Number(p.net_sales || 0), pointCurrency)
                        : p.net_sales,

                gross_sales:
                    p.gross_sales != null
                        ? convertToDisplayCurrency(Number(p.gross_sales || 0), pointCurrency)
                        : p.gross_sales,

                profit:
                    p.profit != null
                        ? convertToDisplayCurrency(Number(p.profit || 0), pointCurrency)
                        : p.profit,

                cm2_profit:
                    p.cm2_profit != null
                        ? convertToDisplayCurrency(Number(p.cm2_profit || 0), pointCurrency)
                        : p.cm2_profit,
            };
        };

        const blankFutureCurrentPoint = (p: DailyPoint): DailyPoint => {
            const converted = convPoint(p);

            if (isCurrentPointAllowed(p)) {
                return converted;
            }

            return {
                ...converted,
                quantity: undefined,
                net_sales: undefined,
                gross_sales: undefined,
                profit: undefined,
                cm2_profit: undefined,
            };
        };

        return {
            previous: previousSource.map(convPoint),
            current_mtd: currentSource.map(blankFutureCurrentPoint),
        };
    }, [
        convertToDisplayCurrency,
        biDataCurrency,
        platform,
        selectedMarketplace,
        isCurrentPointAllowed,
    ]);
    const biDailySeriesHome = useMemo(
        () => convertBiDailySeriesToHome(biDailySeries),
        [biDailySeries, convertBiDailySeriesToHome]
    );

    /* ===================== AMAZON FETCH ===================== */
    const fetchAmazon = useCallback(async (strict = false, placementOnly = false, draft?: DashboardCachePayload, signal?: AbortSignal) => {
        if (isMonthYearNA) {
            setLoading(false);
            setUnauthorized(false);
            setError(null);
            setData(null);
            return;
        }
        if (!draft) {
            setLoading(true);
            setUnauthorized(false);
            setError(null);
        }

        try {
            const token =
                typeof window !== "undefined" ? localStorage.getItem("jwtToken") : null;

            if (!token) {
                if (!draft) setUnauthorized(true);
                throw new Error("No token found. Please sign in.");
            }

            const apiCountry =
                platform === "global"
                    ? "global"
                    : platform === "amazon-us"
                        ? "us"
                        : platform === "amazon-ca"
                            ? "ca"
                            : "uk";

            const marketplaceId =
                apiCountry === "uk"
                    ? (
                        amazonConnections?.find?.(
                            (c: any) => (c?.country || "").toLowerCase() === "uk"
                        )?.marketplace_id || "A1F83G8C2ARO7P"
                    )
                    : apiCountry === "us"
                        ? (
                            amazonConnections?.find?.(
                                (c: any) => (c?.country || "").toLowerCase() === "us"
                            )?.marketplace_id || "ATVPDKIKX0DER"
                        )
                        : apiCountry === "ca"
                            ? (
                                amazonConnections?.find?.(
                                    (c: any) => (c?.country || "").toLowerCase() === "ca"
                                )?.marketplace_id || "A2EUQ1WTGCTBG2"
                            )
                            : "";

            const params =
                apiCountry === "global"
                    ? new URLSearchParams({
                        country: "global",
                        store_in_db: placementOnly ? "false" : "true",
                    })
                    : new URLSearchParams({
                        country: apiCountry,
                        marketplace_id: marketplaceId,
                        store_in_db: placementOnly ? "false" : "true",
                        format: "json",
                    });
            params.set(
                "promotions_placement",
                dashboardPnlPlacementsRef.current.promotions.stage
            );
            params.set(
                "amazon_fees_placement",
                dashboardPnlPlacementsRef.current.amazonFees.stage
            );
            params.set("placement_only", placementOnly ? "true" : "false");

            if (apiCountry === "global") {
                params.set("as_of", getGlobalPreviousSkuwiseAsOfISO());
                params.set("start_day", String(selectedStartDay ?? 1));
                params.set("end_day", String(Math.min(selectedEndDay ?? dashboardAllowedDay, dashboardAllowedDay)));
                params.set("end_day_uk", String(Math.min(selectedEndDay ?? globalUkAllowedDay, globalUkAllowedDay)));
                params.set("end_day_us", String(Math.min(selectedEndDay ?? globalUsAllowedDay, globalUsAllowedDay)));
            } else {
                // Keep the previous-period KPI window aligned with the same
                // dashboard cutoff/range used by Global and the current cards.
                params.set("as_of", dashboardAllowedEndISO);
                params.set("start_day", String(selectedStartDay ?? 1));
                params.set("end_day", String(Math.min(selectedEndDay ?? dashboardAllowedDay, dashboardAllowedDay)));
            }

            const url = `${FIN_MTD_TX_ENDPOINT}?${params.toString()}`;


            const res = await fetch(url, {
                method: "GET",
                headers: {
                    Accept: "application/json",
                    Authorization: `Bearer ${token}`,
                },
                credentials: "omit",
                cache: "no-store",
                signal,
            });

            if (res.status === 401) {
                if (!draft) setUnauthorized(true);
                throw new Error("Unauthorized — token missing/invalid/expired.");
            }

            const json = await res.json();
            if (!res.ok || json?.success === false) {
                throw new Error(json?.error || `Request failed: ${res.status}`);
            }

            if (draft) draft.data = json;
            else if (!placementOnly) setData(json);
            return json;
        } catch (e: any) {
            if (draft) throw e;
            setError(e?.message || "Failed to load data");
            if (strict) throw e;
            if (!placementOnly) setData(null);
        } finally {
            if (!draft) setLoading(false);
        }
    }, [platform, amazonConnections, isMonthYearNA, selectedStartDay, selectedEndDay,
        dashboardAllowedDay, globalUkAllowedDay, globalUsAllowedDay]);

    const applyDashboardPnlColumnPlacements = useCallback(
        async (
            promotions: DashboardPnlPlacement,
            amazonFees: DashboardPnlPlacement
        ) => {
            const next = { promotions, amazonFees };
            const token = typeof window !== "undefined" ? localStorage.getItem("jwtToken") : null;
            if (!token) throw new Error("Please sign in again to save this layout.");
            const layoutUrl = new URL(`${process.env.NEXT_PUBLIC_API_BASE_URL}/pnl/column-layout`);
            layoutUrl.searchParams.set("surface", "shared");
            layoutUrl.searchParams.set("country", String(pnlCountryName || "global").toLowerCase());

            setLast30Loading(true);
            try {
                const saveResponse = await fetch(layoutUrl.toString(), {
                    method: "PUT",
                    headers: {
                        Authorization: `Bearer ${token}`,
                        "Content-Type": "application/json",
                    },
                    body: JSON.stringify(next),
                });
                const savePayload = await saveResponse.json().catch(() => ({}));
                if (!saveResponse.ok) {
                    throw new Error(savePayload?.error || "Could not save the P&L column layout.");
                }

                dashboardPnlPlacementsRef.current = next;
                setDashboardPromotionsPlacement(promotions);
                setDashboardAmazonFeesPlacement(amazonFees);

                const [mtdPayload, last30Payload] = await Promise.all([
                    fetchAmazon(true, true),
                    fetchLast30Payload(),
                ]);
                last30PayloadCacheRef.current = { payload: last30Payload, totals: last30Payload.aligned_totals };
                setData(mtdPayload);
                if (comparisonPeriodRef.current === "last30") {
                    setLiveBiPayload(last30Payload);
                    setBiAlignedTotals(last30Payload.aligned_totals);
                    setBiDailySeries(last30Payload.daily_series || null);
                    setBiPeriods(last30Payload.periods || null);
                }
            } finally {
                setLast30Loading(false);
            }
        },
        [fetchAmazon, fetchLast30Payload, pnlCountryName]
    );

    const dashboardPnlLayoutLoadedScopeRef = useRef<string | null>(null);
    React.useEffect(() => {
        const scope = String(pnlCountryName || "global").toLowerCase();
        if (isMonthYearNA || dashboardPnlLayoutLoadedScopeRef.current === scope) return;
        const controller = new AbortController();

        const loadSavedLayout = async () => {
            const token = typeof window !== "undefined" ? localStorage.getItem("jwtToken") : null;
            if (!token) return;
            try {
                const layout = await fetchSharedPnlLayout(scope, token, controller.signal);
                if (controller.signal.aborted) return;
                const validPromotionStages = ["in_net_sales", "before_cm1", "after_cm1", "in_ads_spend"];
                const promotionsStage = validPromotionStages.includes(layout.promotions?.stage)
                    ? layout.promotions.stage as DashboardPnlPlacement["stage"]
                    : "in_net_sales";
                const amazonFeesStage: DashboardPnlPlacement["stage"] =
                    layout.amazonFees?.stage === "in_net_sales" ? "in_net_sales" : "before_cm1";
                const promotions: DashboardPnlPlacement = {
                    anchor: promotionsStage === "in_ads_spend"
                        ? "ads_spend_breakdown"
                        : promotionsStage === "before_cm1"
                            ? "profit_breakdown"
                            : promotionsStage === "after_cm1"
                                ? "cm2_profit_breakdown"
                                : "sales",
                    side: "before",
                    stage: promotionsStage,
                };
                const amazonFees: DashboardPnlPlacement = {
                    anchor: amazonFeesStage === "in_net_sales" ? "sales" : "cogs",
                    side: "after",
                    stage: amazonFeesStage,
                };
                dashboardPnlPlacementsRef.current = { promotions, amazonFees };
                setDashboardPromotionsPlacement(promotions);
                setDashboardAmazonFeesPlacement(amazonFees);
                dashboardPnlLayoutLoadedScopeRef.current = scope;
            } catch (error) {
                if (!controller.signal.aborted) {
                    console.error("Could not load saved Live Dashboard P&L column layout", error);
                }
            }
        };

        void loadSavedLayout();
        return () => controller.abort();
    }, [isMonthYearNA, pnlCountryName]);

    /* ===================== SHOPIFY STORE INFO ===================== */
    useEffect(() => {
        const fetchShopifyStore = async () => {
            try {
                const token =
                    typeof window !== "undefined" ? localStorage.getItem("jwtToken") : null;
                if (!token) return;

                const res = await fetch(`${baseURL}/shopify/store`, {
                    headers: { Authorization: `Bearer ${token}` },
                });

                const ct = res.headers.get("content-type") || "";
                if (!ct.includes("application/json")) return;

                const d = await res.json();
                if (!res.ok || d?.error) return;

                setShopifyStore(d);
            } catch (err) {
                console.error("Error fetching Shopify store in Dashboard:", err);
            }
        };
        fetchShopifyStore();
    }, []);

    /* ===================== SHOPIFY CURRENT MONTH ===================== */
    const fetchShopify = useCallback(async (draft: DashboardCachePayload) => {
        try {
            const user_token =
                typeof window !== "undefined" ? localStorage.getItem("jwtToken") : null;
            if (!user_token) throw new Error("No token found. Please sign in.");

            if (!shopifyStore?.shop_name || !shopifyStore?.access_token) {
                throw new Error("Shopify store not connected.");
            }

            const { monthName, year } = getRegionYearMonth(activeDateRegion);

            const params = new URLSearchParams({
                range: "monthly",
                month: monthName.toLowerCase(),
                year: String(year),
                user_token,
                shop: shopifyStore.shop_name,
                token: shopifyStore.access_token,
            });

            const url = `${SHOPIFY_DROPDOWN_ENDPOINT}?${params.toString()}`;

            const res = await fetch(url, {
                method: "GET",
                headers: { Accept: "application/json", Authorization: `Bearer ${user_token}` },
                credentials: "omit",
            });

            if (res.status === 401) throw new Error("Unauthorized — token missing/invalid/expired.");
            if (!res.ok) throw new Error(`Shopify request failed: ${res.status}`);

            const json = await res.json();
            const row = json?.last_row_data ? json.last_row_data : null;
            draft.shopifyRows = row ? [row] : [];
        } catch (e: any) {
            throw new Error(e?.message || "Failed to load Shopify data");
        }
    }, [shopifyStore, activeDateRegion]);

    /* ===================== SHOPIFY PREVIOUS MONTH ===================== */
    const fetchShopifyPrev = useCallback(async (draft: DashboardCachePayload) => {
        try {
            const user_token =
                typeof window !== "undefined" ? localStorage.getItem("jwtToken") : null;
            if (!user_token) throw new Error("No token found. Please sign in.");

            if (!shopifyStore?.shop_name || !shopifyStore?.access_token) {
                throw new Error("Shopify store not connected.");
            }

            const { year, monthName } = getPrevRegionYearMonth(activeDateRegion);

            const params = new URLSearchParams({
                range: "monthly",
                month: monthName.toLowerCase(),
                year: String(year),
                user_token,
                shop: shopifyStore.shop_name,
                token: shopifyStore.access_token,
            });

            const url = `${SHOPIFY_DROPDOWN_ENDPOINT}?${params.toString()}`;

            const res = await fetch(url, {
                method: "GET",
                headers: { Accept: "application/json", Authorization: `Bearer ${user_token}` },
                credentials: "omit",
            });

            if (res.status === 401) throw new Error("Unauthorized — token missing/invalid/expired.");
            if (!res.ok) throw new Error(`Shopify (prev) request failed: ${res.status}`);

            const json = await res.json();
            const row = json?.last_row_data ? json.last_row_data : null;
            draft.shopifyPrevRows = row ? [row] : [];
        } catch (e: any) {
            console.warn("Shopify prev-month fetch failed:", e?.message);
            throw e;
        }
    }, [shopifyStore, activeDateRegion]);

    /* ===================== ✅ SHARED BI FETCH (FOR CARDS + GRAPH) ===================== */
    const { monthName: currMonthName, year: currYear } =
        getBackendCountryYearMonth();
    const lastBiKeyRef = useRef<string>("");
    const aiRequestedRef = useRef<boolean>(false);

    // const fetchBiSeries = useCallback(
    //     async (startDay?: number | null, endDay?: number | null) => {
    //         if (isMonthYearNA) {
    //             setBiError(null);
    //             setBiLoading(false);
    //             setBiStatus("ready");
    //             setBiDailySeries(null);
    //             setBiPeriods(null);
    //             setBiAlignedTotals(null);
    //             setLiveBiPayload(null);
    //             return;
    //         }

    //         if (!showLiveBI) return;

    //         const normalized = (biCountryName || "").toLowerCase();

    //         if (!normalized) return;

    //         // Safety: only global page can call countryName=global
    //         if (normalized === "global" && platform !== "global") return;

    //         // Safety: countrywise pages should never accidentally call global
    //         if (platform !== "global" && normalized === "global") return;

    //         setBiError(null);
    //         setBiLoading(true);
    //         setBiStatus("loading");

    //         try {
    //             const token =
    //                 typeof window !== "undefined" ? localStorage.getItem("jwtToken") : null;

    //             const params = new URLSearchParams({
    //                 countryName: normalized,
    //                 ranged: "MTD",
    //                 month: currMonthName.toLowerCase(),
    //                 year: String(currYear),
    //                 generate_ai_insights: aiRequestedRef.current ? "true" : "false",
    //             });

    //             const finalStartDay = startDay ?? 1;
    //             const finalEndDay = Math.min(endDay ?? dashboardAllowedDay, dashboardAllowedDay);

    //             params.set("start_day", String(finalStartDay));
    //             params.set("end_day", String(finalEndDay));

    //             let attempts = 0;
    //             const maxAttempts = 10;

    //             while (attempts < maxAttempts) {
    //                 const res = await fetch(`${LIVE_MTD_BI_ENDPOINT}?${params.toString()}`, {
    //                     headers: token ? { Authorization: `Bearer ${token}` } : undefined,
    //                 });

    //                 if (res.status === 202) {
    //                     setBiStatus("processing");
    //                     attempts += 1;
    //                     await sleep(3000);
    //                     continue;
    //                 }

    //                 if (!res.ok) {
    //                     throw new Error(`BI failed: ${res.status}`);
    //                 }

    //                 const json: BiApiResponse = await res.json();

    //                 setLiveBiPayload(json);
    //                 setBiPeriods(json?.periods || null);
    //                 setBiDailySeries(json?.daily_series || null);

    //                 const alignedFromNested = json?.aligned_totals;
    //                 const alignedFromTopLevel: BiAlignedTotals = {
    //                     total_current_advertising: (json as any)?.total_current_advertising,
    //                     total_previous_advertising: (json as any)?.total_previous_advertising,

    //                     total_current_net_sales: (json as any)?.total_current_net_sales,
    //                     total_previous_net_sales: (json as any)?.total_previous_net_sales,
    //                     total_previous_net_sales_full_month:
    //                         (json as any)?.total_previous_net_sales_full_month,

    //                     total_current_platform_fees: (json as any)?.total_current_platform_fees,
    //                     total_previous_platform_fees: (json as any)?.total_previous_platform_fees,

    //                     total_current_profit: (json as any)?.total_current_profit,
    //                     total_previous_profit: (json as any)?.total_previous_profit,

    //                     // ✅ add these
    //                     current_cm2_profit: (json as any)?.current_cm2_profit,
    //                     previous_cm2_profit: (json as any)?.previous_cm2_profit,

    //                     total_current_profit_cm2: (json as any)?.total_current_profit_cm2,
    //                     total_previous_profit_cm2: (json as any)?.total_previous_profit_cm2,

    //                     total_current_profit_percentage: (json as any)?.total_current_profit_percentage,
    //                     total_previous_profit_percentage: (json as any)?.total_previous_profit_percentage,

    //                     total_current_rembursement_fee: (json as any)?.total_current_rembursement_fee,
    //                     total_previous_rembursement_fee: (json as any)?.total_previous_rembursement_fee,
    //                 };

    //                 setBiAlignedTotals(alignedFromNested ?? alignedFromTopLevel ?? null);
    //                 setBiStatus("ready");
    //                 return;
    //             }

    //             throw new Error("Live BI is still processing. Max retry limit reached.");
    //         } catch (e: any) {
    //             setBiPeriods(null);
    //             setBiDailySeries(null);
    //             setBiAlignedTotals(null);
    //             setBiStatus("error");
    //             setBiError(e?.message || "Failed to load BI series");
    //         } finally {
    //             setBiLoading(false);
    //         }
    //     },
    //     [showLiveBI, biCountryName, currMonthName, currYear, isMonthYearNA, platform, dashboardAllowedDay]
    // );

    const fetchPreviousSkuwiseGlobal = useCallback(async (
        startDay: number | null = selectedStartDay,
        endDay: number | null = selectedEndDay,
        draft?: DashboardCachePayload,
        signal?: AbortSignal
    ) => {
        if (isMonthYearNA) {
            setPreviousSkuwiseGlobalData(null);
            return;
        }

        if (platform !== "global") {
            setPreviousSkuwiseGlobalData(null);
            return;
        }

        const token =
            typeof window !== "undefined" ? localStorage.getItem("jwtToken") : null;

        if (!token) return;

        try {
            if (!draft) setPreviousSkuwiseGlobalLoading(true);

            const finalStartDay = startDay ?? 1;
            const finalEndDay = Math.min(endDay ?? dashboardAllowedDay, dashboardAllowedDay);

            const params = new URLSearchParams({
                as_of: getGlobalPreviousSkuwiseAsOfISO(),
                start_day: String(finalStartDay),
                end_day: String(finalEndDay),
                end_day_uk: String(Math.min(endDay ?? globalUkAllowedDay, globalUkAllowedDay)),
                end_day_us: String(Math.min(endDay ?? globalUsAllowedDay, globalUsAllowedDay)),
            });

            const res = await fetch(
                `${PREVIOUS_SKUWISE_GLOBAL_ENDPOINT}?${params.toString()}`,
                {
                    method: "GET",
                    signal,
                    headers: {
                        Accept: "application/json",
                        Authorization: `Bearer ${token}`,
                    },
                }
            );

            const json = await res.json().catch(() => null);

            if (!res.ok || json?.success === false) {
                throw new Error(json?.error || `Previous SKU-wise global failed: ${res.status}`);
            }

            if (draft) draft.previousSkuwiseGlobalData = json;
            else setPreviousSkuwiseGlobalData(json);
        } catch (err) {
            console.error("Failed to fetch previous SKU-wise global:", err);
            if (!draft) setPreviousSkuwiseGlobalData(null);
        } finally {
            if (!draft) setPreviousSkuwiseGlobalLoading(false);
        }
    }, [
        isMonthYearNA,
        platform,
        selectedStartDay,
        selectedEndDay,
        dashboardAllowedDay,
        globalUkAllowedDay,
        globalUsAllowedDay,
    ]);

    const fetchLiveBiPayload = useCallback(
        async ({
            startDay = selectedStartDay,
            endDay = selectedEndDay,
            generateInsights = false,
            skipLoader = false,
            dataOnlyRefresh = false,
            dashboardRecap = null,

            // ✅ ADD THIS
            manualAiRefresh = false,
            draft,
            signal,
        }: FetchLiveBiPayloadArgs & { draft?: DashboardCachePayload } = {}) => {
            if (isMonthYearNA) return;

            const shouldShowBiLoader = !skipLoader && !generateInsights;

            if (!draft) setBiError(null);

            if (shouldShowBiLoader) {
                setBiLoading(true);
                setBiStatus("loading");
            }

            try {
                const token =
                    typeof window !== "undefined" ? localStorage.getItem("jwtToken") : null;

                const params = new URLSearchParams({
                    countryName: biCountryName.toLowerCase(),
                    ranged: "MTD",
                    month: currMonthName.toLowerCase(),
                    year: String(currYear),
                    generate_ai_insights: generateInsights ? "true" : "false",

                    // ✅ Manual refresh should hit backend as true
                    manual_ai_refresh: manualAiRefresh ? "true" : "false",

                    // ✅ Manual AI refresh must never behave like data-only refresh
                    data_only_refresh: manualAiRefresh ? "false" : dataOnlyRefresh ? "true" : "false",
                });

                const finalStartDay = startDay ?? 1;
                const finalEndDay = Math.min(endDay ?? dashboardAllowedDay, dashboardAllowedDay);

                params.set("as_of", platform === "global"
                    ? getGlobalPreviousSkuwiseAsOfISO()
                    : dashboardAllowedEndISO);
                params.set("start_day", String(finalStartDay));
                params.set("end_day", String(finalEndDay));
                if (dashboardRecap && typeof dashboardRecap === "object") {
                    params.set("dashboard_recap", JSON.stringify(dashboardRecap));
                }
                if (platform === "global") {
                    params.set("end_day_uk", String(Math.min(endDay ?? globalUkAllowedDay, globalUkAllowedDay)));
                    params.set("end_day_us", String(Math.min(endDay ?? globalUsAllowedDay, globalUsAllowedDay)));
                }

                const res = await fetch(`${LIVE_MTD_BI_ENDPOINT}?${params.toString()}`, {
                    headers: token ? { Authorization: `Bearer ${token}` } : undefined,
                    signal,
                });

                if (!res.ok) {
                    throw new Error(`BI failed: ${res.status}`);
                }

                const json: BiApiResponse = await res.json();

                const mergeBiPayload = (prev: any) => {
                    // ✅ Manual AI refresh must replace parent payload completely.
                    // Otherwise page reload will hydrate old Business Summary again.
                    if (manualAiRefresh || !dataOnlyRefresh || !prev) {
                        return json;
                    }

                    return {
                        ...json,

                        // Retain AI recommendations, but never retain stale numeric summary metrics.
                        overall_summary: json.overall_summary_source === "dashboard_metrics"
                            ? json.overall_summary
                            : prev.overall_summary,
                        overall_actions: prev.overall_actions,
                        recommended_actions_mtd: prev.recommended_actions_mtd,
                        portfolio_recommendation: prev.portfolio_recommendation,
                        remaining_skus_recommendation: prev.remaining_skus_recommendation,
                        remaining_skus_ads_recommendation: prev.remaining_skus_ads_recommendation,
                        remaining_skus_inventory_recommendation: prev.remaining_skus_inventory_recommendation,
                        remaining_skus_journey_summary: prev.remaining_skus_journey_summary,
                        remaining_skus_block: prev.remaining_skus_block,
                        sku_strategy_actions: prev.sku_strategy_actions,
                        ai_insights: prev.ai_insights,
                        product_journey: prev.product_journey,
                        ai_last_refreshed_at: prev.ai_last_refreshed_at,
                    };
                };
                if (draft) {
                    draft.liveBiPayload = mergeBiPayload(draft.liveBiPayload);
                    draft.biPeriods = json?.periods ?? null;
                    draft.biDailySeries = json?.daily_series ?? null;
                    draft.biAlignedTotals = json?.aligned_totals ?? null;
                    draft.liveBiReady = true;
                    draft.biStatus = "ready";
                    return json;
                }
                setLiveBiPayload(mergeBiPayload);
                setBiPeriods(json?.periods || null);
                setBiDailySeries(json?.daily_series || null);
                setBiAlignedTotals(json?.aligned_totals || null);
                setLiveBiReady(true);

                if (!skipLoader) {
                    setBiStatus("ready");
                }

                return json;
            } catch (e: any) {
                if (draft) throw e;
                setBiError(e?.message || "Failed to load BI data");

                if (!skipLoader) {
                    setBiStatus("error");
                }

                throw e;
            } finally {
                if (shouldShowBiLoader) {
                    setBiLoading(false);
                }
            }
        },
        [
            selectedStartDay,
            selectedEndDay,
            isMonthYearNA,
            biCountryName,
            currMonthName,
            currYear,
            dashboardAllowedDay,
            dashboardAllowedEndISO,
            globalUkAllowedDay,
            globalUsAllowedDay,
            platform,
        ]
    );

    const switchComparisonPeriod = useCallback(async (period: ComparisonPeriod) => {
        if (period === comparisonPeriod) return;
        if (shouldShowDummyUi) {
            setComparisonPeriod(period);
            return;
        }

        let cached = period === "last30"
            ? last30PayloadCacheRef.current
            : mtdPayloadCacheRef.current;
        if (period === "last30" && ["uk", "us", "global"].includes(biCountryName.toLowerCase()) &&
            (cached?.payload?.last30_totals?.refund_units_version !== 3 ||
                cached?.payload?.last30_window_version !== 2 ||
                !hasCompletedLast30DaysPeriods(cached?.payload?.periods, rollingAsOfISO))) {
            const scope = currentRefreshScopeRef.current;
            const revision = snapshotRevisionRef.current;
            setLast30Loading(true);
            try {
                const payload = await fetchLast30Payload();
                if (currentRefreshScopeRef.current !== scope || snapshotRevisionRef.current !== revision) return;
                cached = { payload, totals: payload.aligned_totals };
                last30PayloadCacheRef.current = cached;
            } catch (error) {
                if (currentRefreshScopeRef.current === scope) {
                    setBiError(error instanceof Error ? error.message : "Unable to load the corrected Last 30 days comparison");
                }
                return;
            } finally {
                setLast30Loading(false);
            }
        }
        if (!cached && period === "last30") return;

        if (comparisonPeriod === "mtd" && (liveBiPayload || biDailySeries || biAlignedTotals)) {
            mtdPayloadCacheRef.current = {
                payload: liveBiPayload,
                totals: biAlignedTotals,
                dailySeries: biDailySeries,
                periods: biPeriods,
            };
        }

        const mtd = period === "mtd" ? mtdPayloadCacheRef.current : null;
        setLiveBiPayload(cached?.payload ?? null);
        setBiAlignedTotals(cached?.totals ?? null);
        setBiDailySeries(mtd?.dailySeries ?? cached?.payload?.daily_series ?? null);
        setBiPeriods(mtd?.periods ?? cached?.payload?.periods ?? null);
        setBiError(null);
        setComparisonPeriod(period);
    }, [comparisonPeriod, shouldShowDummyUi, liveBiPayload, biAlignedTotals, biDailySeries, biPeriods, biCountryName, rollingAsOfISO, fetchLast30Payload]);

    // One tracked manual refresh per dashboard cache key. The old cache remains
    // published until all required steps finish and the final snapshot is saved.
    const refreshIdRef = useRef<string | null>(null);
    const refreshStepRef = useRef(new Set<string>());
    // A full browser reload destroys React state. Persist only the server run ID,
    // never a fake completion flag or a bearer token.
    const dashboardCacheScope = [
        "phormula:dashboard-refresh:v1", platform, activeDateRegion, currYear, currMonthName,
    ].join(":");
    const hasSelectedDayRange = selectedStartDay != null && selectedEndDay != null;
    const refreshStorageKey = hasSelectedDayRange
        ? [dashboardCacheScope, selectedStartDay, selectedEndDay].join(":")
        : dashboardCacheScope;
    // The server is authoritative, including after logout (which can clear storage).
    // Lock on the very first render until the authenticated status lookup resolves.
    const refreshScope = useMemo(() => ({
        country: platform === "global" ? "global" : platform === "amazon-us" ? "us" : platform === "amazon-ca" ? "ca" : "uk",
        platform: String(platform || "").toLowerCase(),
        region: String(activeDateRegion || ""),
        month: monthToNumber(currMonthName.toLowerCase()),
        year: currYear,
        ...(hasSelectedDayRange ? { startDay: selectedStartDay, endDay: selectedEndDay } : {}),
    }), [platform, activeDateRegion, currMonthName, currYear, hasSelectedDayRange, selectedStartDay, selectedEndDay]);
    const currentRefreshScopeRef = useRef(refreshStorageKey);
    currentRefreshScopeRef.current = refreshStorageKey;
    const browserRefreshRef = useRef<AbortController | null>(null);
    const queueingRefreshRef = useRef(false);
    const [refreshStarting, setRefreshStarting] = useState(false);
    const [refreshStatusError, setRefreshStatusError] = useState(false);
    const [cacheState, setCacheState] = useState<{
        scope: string;
        status: "ready" | "pending" | "missing" | "error";
        hasTemplate: boolean;
    } | null>(null);
    const [refreshStatusChecking, setRefreshStatusChecking] = useState(true);
    const [verifiedRefreshScope, setVerifiedRefreshScope] = useState<string | null>(null);
    const [trackedRefreshId, setTrackedRefreshId] = useState<string | null>(null);
    const refreshPollingActiveRef = useRef(false);
    const observedRefreshRef = useRef<{ scope: string; id: string } | null>(null);
    const publishedRefreshRef = useRef<string | null>(null);
    const appliedCoreRefreshRef = useRef<{ scope: string; id: string } | null>(null);
    const snapshotRevisionRef = useRef(0);
    const [refreshStatus, setRefreshStatus] = useState<{
        status: "idle" | "running" | "completed" | "failed";
        message: string;
        completed?: number;
        total?: number;
        refreshId?: string | null;
        publishedPhase?: "core" | "final" | null;
    }>({ status: "idle", message: "" });
    const waitingForCoreSnapshot = refreshStatus.status === "running" &&
        refreshStatus.publishedPhase === "core" && !!refreshStatus.refreshId &&
        (appliedCoreRefreshRef.current?.scope !== refreshStorageKey ||
            appliedCoreRefreshRef.current.id !== refreshStatus.refreshId);
    const awaitingBootstrapSnapshot = !hasSelectedDayRange &&
        cacheState?.scope === dashboardCacheScope && cacheState.status === "pending";
    const waitingForPublishedSnapshot = refreshStatus.status === "completed" &&
        !!refreshStatus.refreshId && publishedRefreshRef.current !== refreshStatus.refreshId &&
        (awaitingBootstrapSnapshot || (
            observedRefreshRef.current?.scope === refreshStorageKey &&
            observedRefreshRef.current.id === refreshStatus.refreshId
        ) || (
            appliedCoreRefreshRef.current?.scope === refreshStorageKey &&
            appliedCoreRefreshRef.current.id === refreshStatus.refreshId
        ));
    const isRefreshing = refreshStarting || (verifiedRefreshScope === refreshStorageKey &&
        (trackedRefreshId !== null || refreshStatus.status === "running" || waitingForPublishedSnapshot));

    const refreshRequest = useCallback(async (method: "POST" | "PATCH" | "GET", body?: Record<string, unknown>) => {
        const token = localStorage.getItem("jwtToken");
        if (!token) throw new Error("Session token missing");
        const query = new URLSearchParams();
        if (method === "GET") {
            Object.entries(body || {}).forEach(([key, value]) => {
                if (value !== undefined && value !== null && value !== "") query.set(key, String(value));
            });
        }
        const url = `${baseURL}/amazon_api/live-dashboard/refresh${method === "GET" ? `?${query}` : ""}`;
        const response = await fetch(url, {
            method,
            headers: { Authorization: `Bearer ${token}`, Accept: "application/json", ...(method !== "GET" ? { "Content-Type": "application/json" } : {}) },
            ...(method !== "GET" ? { body: JSON.stringify(body ?? {}) } : {}),
            cache: "no-store",
        });
        const result = await response.json().catch(() => null);
        if (!response.ok || result?.success !== true) throw new Error(result?.error || `Refresh tracking failed: HTTP ${response.status}`);
        return result;
    }, []);

    // Reconcile from PostgreSQL every time the page mounts, including after login,
    // and keep polling independently of browser localStorage or tab navigation.
    useEffect(() => {
        let cancelled = false;
        setRefreshStatusChecking(true);
        setRefreshStatusError(false);
        setVerifiedRefreshScope(null);
        setTrackedRefreshId(null);
        setRefreshStatus({ status: "idle", message: "" });
        if (isMonthYearNA) {
            setRefreshStatusChecking(false);
            return;
        }
        let requestInFlight = false;
        const check = async () => {
            if (requestInFlight) return;
            requestInFlight = true;
            try {
                const result = await refreshRequest("GET", refreshScope);
                if (cancelled) return;
                if (queueingRefreshRef.current) {
                    refreshPollingActiveRef.current = true;
                    return;
                }
                const state: "idle" | "running" | "completed" | "failed" =
                    result.status === "running" || result.status === "saving" ? "running" :
                        result.status === "completed" ? "completed" :
                            result.status === "failed" ? "failed" : "idle";
                refreshPollingActiveRef.current = state === "running";
                setRefreshStatusError(false);
                setRefreshStatus({
                    status: state,
                    message: state === "running"
                        ? (result.current_step ? `Updating ${String(result.current_step).replace(/_/g, " ")}...` : "Refresh in progress...")
                        : state === "completed" ? "All data updated successfully"
                            : state === "failed" ? String(result.error || "Refresh did not complete") : "",
                    completed: result.completed,
                    total: result.total,
                    refreshId: result.refresh_id ?? null,
                    publishedPhase: result.published_phase ?? null,
                });
                const runId = state === "running" ? String(result.refresh_id || "") : "";
                setTrackedRefreshId(runId || null);
                if (state !== "running") {
                    // Remove stale local locks on successful backend verification.
                    window.localStorage.removeItem(refreshStorageKey);
                } else if (runId) {
                    observedRefreshRef.current = { scope: refreshStorageKey, id: runId };
                    window.localStorage.setItem(refreshStorageKey, runId);
                }
                setVerifiedRefreshScope(refreshStorageKey);
            } catch (error) {
                if (cancelled || queueingRefreshRef.current) return;
                // Fail closed: API/auth errors must NEVER enable Refresh.
                refreshPollingActiveRef.current = true;
                setRefreshStatusError(true);
            } finally {
                requestInFlight = false;
                if (!cancelled) setRefreshStatusChecking(false);
            }
        };
        void check();
        const poll = window.setInterval(() => {
            if (refreshPollingActiveRef.current) void check();
        }, 3000);
        return () => { cancelled = true; window.clearInterval(poll); };
    }, [refreshStorageKey, refreshRequest, refreshScope, isMonthYearNA]);

    const updateRefreshStep = useCallback(async (step: string, state: "running" | "completed" | "failed", error?: string) => {
        const refresh_id = refreshIdRef.current;
        if (!refresh_id) return;
        const result = await refreshRequest("PATCH", { refresh_id, step, state, ...(error ? { error } : {}) });
        if (state === "running") refreshStepRef.current.add(step);
        else refreshStepRef.current.delete(step);
        if (state === "failed") refreshStepRef.current.clear();
        if (currentRefreshScopeRef.current !== refreshStorageKey) return;
        setRefreshStatus({
            status: result.status === "failed" ? "failed" : "running",
            message: state === "running" ? `Updating ${step.replace(/_/g, " ")}...` :
                state === "failed" ? error || "Refresh failed" : "Updating dashboard...",
            completed: result.completed,
            total: result.total,
        });
    }, [refreshRequest, refreshStorageKey]);

    const runDashboardRefresh = useCallback(async (
        draft: DashboardCachePayload,
        signal: AbortSignal,
        trackStep?: (step: string, state: "running" | "completed") => Promise<void>,
    ) => {
        const [dashboardTargets] = await Promise.all([
            fetchTargetSummary(undefined, signal, draft),
            fetchPrevTargetSummary(undefined, signal, draft),
            ...(platform === "global" ? [fetchPreviousSkuwiseGlobal(selectedStartDay, selectedEndDay, draft, signal)] : []),
        ]);
        if (signal.aborted) throw new Error(DASHBOARD_LOAD_CANCELLED_ERROR);

        await trackStep?.("mtd_transactions", "running");
        const dashboardMtdPayload = await fetchAmazon(true, false, draft, signal);
        if (shopifyStore?.shop_name && shopifyStore?.access_token) {
            await fetchShopify(draft);
            await fetchShopifyPrev(draft);
        }
        await trackStep?.("mtd_transactions", "completed");

        await trackStep?.("inventory_current", "running");
        if (platform === "global") {
            await Promise.all([fetchInventory(draft, signal), fetchInventoryInsights(draft, signal)]);
        } else {
            await fetchInventory(draft, signal);
            await fetchInventoryInsights(draft, signal);
        }
        if (signal.aborted) throw new Error(DASHBOARD_LOAD_CANCELLED_ERROR);
        await trackStep?.("inventory_current", "completed");

        if (showLiveBI) {
            await trackStep?.("live_mtd_bi", "running");
            const countryKey = platform === "amazon-us" ? "us" : platform === "amazon-ca" ? "ca" : platform === "global" ? "global" : "uk";
            const dashboardCurrent = dashboardMtdPayload?.dashboard_totals_global
                ?? dashboardMtdPayload?.dashboard_totals
                ?? dashboardMtdPayload?.totals
                ?? {};
            const dashboardDerived = dashboardMtdPayload?.derived_totals_global
                ?? dashboardMtdPayload?.derived_totals
                ?? {};
            const dashboardPrevious = dashboardMtdPayload?.previous_period?.totals ?? {};
            const currentDashboardSkus = (dashboardMtdPayload?.skuwise_items ?? [])
                .filter((row: any) => {
                    const sku = String(row?.sku ?? "").trim().toUpperCase();
                    const name = String(row?.product_name ?? "").trim().toLowerCase();
                    return !["TOTAL", "GRAND_TOTAL"].includes(sku) && !["total", "grand total"].includes(name);
                });
            const previousDashboardSkus = dashboardMtdPayload?.previous_period?.sku_metrics ?? [];
            const previousDashboardBySku = new Map(previousDashboardSkus.map((row: any) => [String(row?.sku ?? "").trim().toLowerCase(), row]));
            const dashboardSkuHighlights = (() => {
                const normalized = currentDashboardSkus.map((row: any) => {
                    const sku = String(row?.sku ?? "").trim();
                    const previousRow: any = previousDashboardBySku.get(sku.toLowerCase());
                    const sales = Number(row?.net_sales ?? 0);
                    const previousSales = Number(previousRow?.net_sales);
                    const growth = Number.isFinite(previousSales) && previousSales !== 0
                        ? ((sales - previousSales) / Math.abs(previousSales)) * 100
                        : null;
                    return { row, sku, sales, growth };
                }).filter((item: any) => item.sku && Number.isFinite(item.sales));
                const top = [...normalized].sort((a: any, b: any) => b.sales - a.sales)[0];
                const growing = normalized.filter((item: any) => item.growth !== null)
                    .sort((a: any, b: any) => b.growth - a.growth);
                const declining = [...growing].sort((a: any, b: any) => a.growth - b.growth);
                const toHighlight = (title: string, item: any) => item ? {
                    title,
                    sku: item.sku,
                    name: item.row?.product_name ?? item.sku,
                    units: item.row?.total_quantity ?? item.row?.quantity ?? item.row?.net_quantity,
                    asp: item.row?.asp,
                    net_sales: item.row?.net_sales,
                    acos: item.row?.acos ?? item.row?.ads_acos,
                    cm2_profit: item.row?.total_cm2_profit ?? item.row?.cm2_profit,
                } : null;
                return [
                    toHighlight("Top Selling SKU", top),
                    toHighlight("Highest Net Sales Growth", growing[0]),
                    toHighlight("Lowest Net Sales Growth", declining[0]),
                ].filter(Boolean);
            })();
            const dashboardRecap = dashboardMtdPayload ? {
                target_sales: dashboardTargets?.[countryKey]?.target_sales,
                sku_highlights: dashboardSkuHighlights,
                current: {
                    units: dashboardCurrent.quantity ?? dashboardCurrent.total_quantity,
                    asp: dashboardDerived.asp ?? dashboardCurrent.asp,
                    net_sales: dashboardDerived.net_sales ?? dashboardCurrent.net_sales,
                    advertising: dashboardDerived.advertising_fees ?? dashboardCurrent.advertising_fees,
                    tacos: (dashboardDerived.net_sales ?? dashboardCurrent.net_sales)
                        ? ((dashboardDerived.advertising_fees ?? dashboardCurrent.advertising_fees ?? 0) / (dashboardDerived.net_sales ?? dashboardCurrent.net_sales)) * 100
                        : 0,
                    cm2_profit: dashboardDerived.cm2_profit ?? dashboardCurrent.cm2_profit,
                },
                previous: {
                    units: dashboardPrevious.quantity ?? dashboardPrevious.total_quantity,
                    asp: dashboardPrevious.asp,
                    net_sales: dashboardPrevious.net_sales,
                    advertising: dashboardPrevious.advertising_fees,
                    tacos: dashboardPrevious.tacos
                        ?? dashboardPrevious.tacos_total_advertising_cost_of_sale
                        ?? (dashboardPrevious.net_sales
                            ? ((dashboardPrevious.advertising_fees ?? 0) / dashboardPrevious.net_sales) * 100
                            : undefined),
                    cm2_profit: dashboardPrevious.cm2_profit,
                },
            } : null;
            await fetchLiveBiPayload({ skipLoader: true, dataOnlyRefresh: true, dashboardRecap, draft, signal });
            draft.last30BiPayload = await fetchLast30Payload(signal);
            await trackStep?.("live_mtd_bi", "completed");
        }
    }, [
        platform, selectedStartDay, selectedEndDay, shopifyStore, showLiveBI,
        fetchTargetSummary, fetchPrevTargetSummary, fetchPreviousSkuwiseGlobal,
        fetchAmazon, fetchShopify, fetchShopifyPrev, fetchInventory,
        fetchInventoryInsights, fetchLiveBiPayload, fetchLast30Payload,
    ]);

    const liveDashboardCountry = useMemo(() => {
        if (platform === "global") return "global";
        if (platform === "amazon-us") return "us";
        if (platform === "amazon-ca") return "ca";
        return "uk";
    }, [platform]);

    // useEffect(() => {
    //     if (typeof window === "undefined") return;

    //     const key = "live-dashboard-cache-init";

    //     if (!localStorage.getItem(key)) {
    //         localStorage.setItem(key, "initialized");
    //     }
    // }, []);

    const didBootstrapRef = useRef<string | null>(null);
    const isRangeChangeRef = useRef(false);

    const saveDashboardCacheToBackend = useCallback(
        async (payload: DashboardCachePayload, refreshId?: string): Promise<void> => {
            if (typeof window === "undefined") return;

            const token = localStorage.getItem("jwtToken");
            if (!token) return;

            const res = await fetch(LIVE_DASHBOARD_CACHE_ENDPOINT, {
                method: "POST",
                headers: {
                    "Content-Type": "application/json",
                    Accept: "application/json",
                    Authorization: `Bearer ${token}`,
                },
                body: JSON.stringify({
                    country: liveDashboardCountry,
                    platform: String(platform || "").toLowerCase(),
                    region: String(activeDateRegion || ""),
                    month: monthToNumber(currMonthName.toLowerCase()),
                    year: currYear,
                    startDay: selectedStartDay,
                    endDay: selectedEndDay,
                    savedAt: refreshId ? payload.savedAt : Date.now(),
                    ...(refreshId ? { refreshId } : {}),
                    cachePayload: refreshId ? { ...payload, refreshRunId: refreshId, refreshPhase: "final" } : payload,
                }),
            });

            const json = await res.json().catch(() => null);

            if (!res.ok || !json?.success || json?.stale_ignored) {
                throw new Error(
                    json?.error || `Failed to save dashboard cache (${res.status})`
                );
            }
        },
        [
            liveDashboardCountry,
            platform,
            activeDateRegion,
            currMonthName,
            currYear,
            selectedStartDay,
            selectedEndDay,
        ]
    );

    // const ensureLocalStorageThenSave = async (payload: DashboardCachePayload) => {
    //     if (typeof window === "undefined") return;

    //     localStorage.setItem(
    //         liveCacheKey,
    //         JSON.stringify({
    //             ...payload,
    //             savedAt: Date.now(),
    //         })
    //     );

    //     await saveDashboardCacheToBackend(payload);
    // };

    const formatAppliedRangeLabel = (start: number | null, end: number | null) => {
        if (start == null || end == null) return "Select Date Range";

        const shortMonth = currentDisplayMonth.monthName.slice(0, 3);

        return `${shortMonth} ${start}-${end}`;
    };

    type DashboardCachePayload = ReturnType<typeof buildDashboardCachePayload>;

    const normalizeRefreshTimestamp = useCallback((value: any): number | null => {
        if (value === undefined || value === null || value === "") return null;

        const numeric = Number(value);
        if (Number.isFinite(numeric) && numeric > 0) {
            // Support both milliseconds and Unix seconds.
            return numeric < 10_000_000_000 ? numeric * 1000 : numeric;
        }

        const parsedDate = new Date(value).getTime();
        return Number.isFinite(parsedDate) && parsedDate > 0 ? parsedDate : null;
    }, []);

    const applyDashboardCachePayload = useCallback((parsed: any, updatedAt?: unknown, itemsKey = actionItemsCacheKey) => {
        snapshotRevisionRef.current += 1;
        setData(parsed?.data ?? null);
        mtdPayloadCacheRef.current = {
            payload: parsed?.liveBiPayload ?? null,
            totals: parsed?.biAlignedTotals ?? parsed?.liveBiPayload?.aligned_totals ?? null,
            dailySeries: parsed?.biDailySeries ?? null,
            periods: parsed?.biPeriods ?? null,
        };
        fullMtdBiPayloadCacheRef.current = null;
        last30PayloadCacheRef.current = parsed?.last30BiPayload?.aligned_totals &&
            (!["uk", "us", "global"].includes(biCountryName.toLowerCase()) ||
                (parsed.last30BiPayload.last30_window_version === 2 &&
                    hasCompletedLast30DaysPeriods(parsed.last30BiPayload.periods, rollingAsOfISO)))
            ? { payload: parsed.last30BiPayload, totals: parsed.last30BiPayload.aligned_totals }
            : null;
        const wantsLast30Days = comparisonPeriodRef.current === "last30";
        const last30 = wantsLast30Days ? last30PayloadCacheRef.current : null;
        if (wantsLast30Days && !last30) setComparisonPeriod("mtd");

        const mtd = mtdPayloadCacheRef.current;
        setLiveBiPayload(last30 ? last30.payload : mtd.payload);
        setBiPeriods(last30 ? last30.payload.periods ?? null : mtd.periods ?? mtd.payload?.periods ?? null);
        setBiDailySeries(last30 ? last30.payload.daily_series ?? null : mtd.dailySeries ?? mtd.payload?.daily_series ?? null);
        setBiAlignedTotals(last30 ? last30.totals : mtd.totals);

        if (parsed?.source === "celery_refresh_dashboard_background" && liveDashboardCountry !== "global") {
            const inventory = normalizeCurrentInventoryResponse({
                skuwise_items: parsed?.invRows ?? [],
                inventory_alerts: parsed?.inventoryAlerts ?? {},
            }, liveDashboardCountry);
            setInvRows(inventory.rows);
            setInventoryAlerts(inventory.alerts);
        } else {
            setInvRows(parsed?.invRows ?? []);
            setInventoryAlerts(parsed?.inventoryAlerts ?? {});
        }
        setInventorySyncWarnings(Array.isArray(parsed?.inventorySyncWarnings) ? parsed.inventorySyncWarnings : []);
        const inventoryMatches = parsed?.inventoryInsightsRequestKey === inventoryInsightsRequestKey;
        const inventoryResponses = inventoryMatches ? parsed?.inventoryInsightResponses ?? [] : [];
        const ageSummaryResponses = inventoryMatches ? parsed?.inventoryAgeSummaryResponses ?? [] : [];
        const inventoryData = inventoryMatches
            ? inventoryResponses.length > 0
                ? buildInventoryInsightsFromResponses(inventoryResponses, ageSummaryResponses, inventoryCountry,
                    profileHomeCurrency, parsed?.selectedAgeingTrendBucket ?? "365+ days", selectedGlobalInventoryCountry)
                : parsed?.inventoryInsightsData ?? null
            : null;
        setInventoryInsightsData(inventoryData);
        setInventoryInsightsDataKey(inventoryData ? inventoryInsightsRequestKey : null);
        setInventoryInsightResponses(inventoryResponses);
        setInventoryAgeSummaryResponses(ageSummaryResponses);
        setInventoryInsightsError(inventoryMatches ? parsed?.inventoryInsightsError ?? null : null);
        setInventoryUnavailableNotice(inventoryMatches ? parsed?.inventoryUnavailableNotice ?? null : null);
        setSelectedAgeingTrendBucket(parsed?.selectedAgeingTrendBucket ?? "365+ days");
        setInventoryInsightsLoading(false);
        setMonthlySpRows(parsed?.monthlySpRows ?? []);
        setMonthlySpTotalSpend(parsed?.monthlySpTotalSpend ?? null);

        setCachedTargetSummaries(parsed?.targetSummaries ?? {});
        setPrevTargetSummaries(parsed?.prevTargetSummaries ?? {});
        setShopifyRows(parsed?.shopifyRows ?? []);
        setShopifyPrevRows(parsed?.shopifyPrevRows ?? []);
        setPreviousSkuwiseGlobalData(parsed?.previousSkuwiseGlobalData ?? null);
        setGlobalCountryPayloads(parsed?.globalCountryPayloads ?? {});
        if (itemsKey) {
            const cachedItems: DashboardActionItem[] | undefined = Array.isArray(parsed?.dashboardActionItems)
                ? parsed.dashboardActionItems.filter((item: DashboardActionItem) =>
                    !isFeeVarianceAction(item) || (item.id === "fee-variance" && item.reconciliationObservations))
                : undefined;
            setActionItemsSnapshots((current) => {
                const previous = current[itemsKey];
                if (previous?.source === "denied") return current;
                if (!cachedItems) {
                    return previous?.source === "dashboard"
                        ? { ...current, [itemsKey]: { ...previous, source: "api" } }
                        : current;
                }
                const items = cachedItems.some(isFeeVarianceAction) ? cachedItems :
                    [...cachedItems, ...(previous?.items.filter(isFeeVarianceAction) ?? [])];
                return { ...current, [itemsKey]: { items, source: "dashboard" } };
            });
        }
        setBackendInventorySummaryOverview(
            parsed?.backendInventorySummaryOverview ?? null
        );
        setGlobalInventoryCountryMetrics(parsed?.globalInventoryCountryMetrics ?? {});
        const cachedActionSourceMetrics = parsed?.dashboardActionSourceMetrics;
        setDashboardActionSourceMetrics(
            cachedActionSourceMetrics && typeof cachedActionSourceMetrics === "object"
                ? {
                    tacos: toNumber(cachedActionSourceMetrics.tacos),
                    ads_spend: toNumber(cachedActionSourceMetrics.ads_spend),
                    net_sales: toNumber(cachedActionSourceMetrics.net_sales),
                }
                : null
        );

        setLiveBiReady(!!parsed?.liveBiReady);
        setBiStatus(parsed?.biStatus ?? (parsed?.biDailySeries ? "ready" : "idle"));
        const payloadRefreshAt =
            normalizeRefreshTimestamp(parsed?.lastUpdatedAt) ??
            normalizeRefreshTimestamp(parsed?.lastRefreshAt) ??
            normalizeRefreshTimestamp(parsed?.savedAt) ??
            normalizeRefreshTimestamp(updatedAt);

        setLastRefreshAt(payloadRefreshAt);

        setBiLoading(false);
        setSummaryLoading(false);
        setBiError(null);
    }, [actionItemsCacheKey, inventoryInsightsRequestKey, normalizeRefreshTimestamp, inventoryCountry, liveDashboardCountry,
        profileHomeCurrency, selectedGlobalInventoryCountry, biCountryName, rollingAsOfISO]);


    const getDashboardCacheFromBackend = useCallback(
        async (
            rangeStartDay: number | null = selectedStartDay,
            rangeEndDay: number | null = selectedEndDay,
            expectedRefreshId?: string,
            expectedPhase: "core" | "final" = "final"
        ) => {
            if (typeof window === "undefined") return null;

            const token = localStorage.getItem("jwtToken");
            if (!token) return null;

            const params = new URLSearchParams({
                country: liveDashboardCountry,
                platform: String(platform || "").toLowerCase(),
                region: String(activeDateRegion || ""),
                month: String(monthToNumber(currMonthName.toLowerCase())),
                year: String(currYear),
            });
            if (rangeStartDay != null) {
                params.set("start_day", String(rangeStartDay));
            }

            if (rangeEndDay != null) {
                params.set("end_day", String(rangeEndDay));
            }

            const res = await fetch(`${LIVE_DASHBOARD_CACHE_ENDPOINT}?${params.toString()}`, {
                method: "GET",
                headers: {
                    Accept: "application/json",
                    Authorization: `Bearer ${token}`,
                },
                cache: "no-store",
            });

            const json = await res.json().catch(() => null);

            if (!res.ok) {
                throw new Error(json?.error || `Failed to fetch dashboard cache (${res.status})`);
            }

            const payload = json?.data?.payload ?? null;
            const matchesRefresh = !expectedRefreshId || (
                payload?.refreshRunId === expectedRefreshId && payload?.refreshPhase === expectedPhase
            );

            return {
                found: Boolean(json?.found &&
                    matchesRefresh && isUsableDashboardCachePayload(payload)),
                hasTemplate: Boolean(json?.found && payload && typeof payload === "object"),
                payload,
                updatedAt: json?.data?.updated_at ?? json?.data?.created_at ?? null,
            };
        }, [
        liveDashboardCountry,
        platform,
        activeDateRegion,
        currMonthName,
        currYear,
        selectedStartDay,
        selectedEndDay,
    ]);

    const loadRangeFromCache = useCallback(
        async (
            startDay: number | null,
            endDay: number | null,
        ) => {
            const cacheResult = await getDashboardCacheFromBackend(startDay, endDay);

            if (!cacheResult?.found || !cacheResult.payload) return false;
            applyDashboardCachePayload(cacheResult.payload, cacheResult.updatedAt, getActionItemsKeyForRange(startDay, endDay));
            return true;
        },
        [getDashboardCacheFromBackend, applyDashboardCachePayload, getActionItemsKeyForRange]
    );

    useEffect(() => {
        const id = refreshStatus.refreshId;
        if (verifiedRefreshScope !== refreshStorageKey || (!waitingForCoreSnapshot && !waitingForPublishedSnapshot) ||
            !id || browserRefreshRef.current) return;

        const phase = waitingForCoreSnapshot ? "core" : "final";
        let cancelled = false;
        let retry: number | undefined;
        const stillInScope = () => !cancelled && currentRefreshScopeRef.current === refreshStorageKey;
        const loadPublishedSnapshot = async (attemptsRemaining: number) => {
            try {
                const result = await getDashboardCacheFromBackend(selectedStartDay, selectedEndDay, id, phase);
                if (!stillInScope()) return;

                // A newer saved snapshot can replace the completed run's final row.
                const saved = phase === "final" && !result?.found && result?.hasTemplate && result.payload?.refreshRunId !== id
                    ? await getDashboardCacheFromBackend(selectedStartDay, selectedEndDay)
                    : result;
                if (!stillInScope()) return;

                if (saved?.found && saved.payload &&
                    (phase === "core" || (saved.payload.refreshPhase !== "core" &&
                        (!showLiveBI || saved.payload.last30BiPayload?.aligned_totals)))) {
                    if (phase === "core") {
                        appliedCoreRefreshRef.current = { scope: refreshStorageKey, id };
                    } else {
                        publishedRefreshRef.current = id;
                    }
                    applyDashboardCachePayload(saved.payload, saved.updatedAt);
                    if (!hasSelectedDayRange) {
                        didBootstrapRef.current = dashboardCacheScope;
                        setCacheState({ scope: dashboardCacheScope, status: "ready", hasTemplate: true });
                    }
                    return;
                }
            } catch (error) {
                if (!stillInScope()) return;
                console.error("Cannot load the published dashboard snapshot:", error);
            }
            if (attemptsRemaining > 0) {
                retry = window.setTimeout(() => void loadPublishedSnapshot(attemptsRemaining - 1), 3000);
            } else if (phase === "final") {
                setRefreshStatus({ status: "failed", message: "The final dashboard snapshot could not be loaded." });
            }
        };

        void loadPublishedSnapshot(2);
        return () => {
            cancelled = true;
            window.clearTimeout(retry);
        };
    }, [refreshStatus.refreshId, verifiedRefreshScope, waitingForCoreSnapshot, waitingForPublishedSnapshot, refreshStorageKey,
        getDashboardCacheFromBackend, applyDashboardCachePayload, selectedStartDay, selectedEndDay,
        dashboardCacheScope, hasSelectedDayRange, showLiveBI]);

    const dashboardSnapshotReady = hasSelectedDayRange || (cacheState?.scope === dashboardCacheScope && cacheState.status === "ready");
    const isActionTabOpen = showDashboardDetails && activeTab === "action";
    const canLoadDashboardActions = !shouldShowDummyUi && !isMonthYearNA && !unauthorized && (
        dashboardSnapshotReady || isActionTabOpen
    );
    const actionItemsHref = getActionItemsHref(inventoryCountry, invMonthYear.month, invMonthYear.year);
    const actionItemsAllowedDay = getActionItemsAllowedDay();
    const assignmentScope = {
        country: inventoryCountry, month: invMonthYear.month, year: invMonthYear.year,
        start_day: selectedStartDay ?? 1, end_day: Math.min(selectedEndDay ?? actionItemsAllowedDay, actionItemsAllowedDay),
    };
    const actionThresholdsLink = !shouldShowDummyUi && !isMonthYearNA && (
        <Link
            href={getActionThresholdsHref(inventoryCountry, invMonthYear.month, invMonthYear.year, !userData?.is_member)}
            className="inline-flex h-9 shrink-0 items-center rounded-lg border border-[#9FD1C6] bg-white px-3 text-xs font-semibold text-[#087D68] transition hover:bg-[#EDF8F5]"
        >
            {userData?.is_member ? "View alert thresholds" : "Edit alert thresholds"}
        </Link>
    );

    useEffect(() => {
        if (!canLoadDashboardActions || !actionItemsCacheKey || !actionItemsToken) return;
        const controller = new AbortController();
        const isCurrent = () => !controller.signal.aborted && localStorage.getItem("jwtToken") === actionItemsToken;
        let fetching = false;
        const refreshActions = async (actionItemsOnly = false) => {
            if (fetching || !isCurrent()) return;
            fetching = true;
            setDashboardActionItemsLoading(true);
            const checkedAt = Date.now();
            try {
                const result = await fetchDashboardActionItems(controller.signal, hasSelectedDayRange ? undefined : (items, checks, observations) => {
                    if (isCurrent()) verifyDashboardActions(actionItemsHref, items, checks, checkedAt, observations);
                }, actionItemsOnly);
                if (!isCurrent() || !result) return;
                setActionItemsSnapshots((current) => {
                    const cached = current[actionItemsCacheKey];
                    if (cached?.source === "dashboard") {
                        // Keep snapshot alerts tied to the dashboard figures. Reconciliation still uses its verified report.
                        const items = [
                            ...cached.items.filter((item) => !isFeeVarianceAction(item)),
                            ...result.dashboardActionItems.filter(isFeeVarianceAction),
                        ];
                        return { ...current, [actionItemsCacheKey]: { ...cached, items } };
                    }
                    return { ...current, [actionItemsCacheKey]: { items: result.dashboardActionItems, source: "api" } };
                });
                if (!actionItemsOnly) {
                    setBackendInventorySummaryOverview(result.backendInventorySummaryOverview);
                    setGlobalInventoryCountryMetrics(result.globalInventoryCountryMetrics);
                    setDashboardActionSourceMetrics(result.dashboardActionSourceMetrics);
                }
                setActionItemsError(null);
            } catch (error) {
                if (!isCurrent()) return;
                if (error instanceof ActionItemsRequestError && (error.status === 401 || error.status === 403)) {
                    setActionItemsSnapshots((current) => ({
                        ...current,
                        [actionItemsCacheKey]: { items: EMPTY_DASHBOARD_ACTION_ITEMS, source: "denied" },
                    }));
                }
                setActionItemsError({ key: actionItemsCacheKey, message: error instanceof Error ? error.message : "Failed to load dashboard action items" });
            } finally {
                fetching = false;
                if (isCurrent()) setDashboardActionItemsLoading(false);
            }
        };
        const refreshWhileVisible = () => { if (document.visibilityState === "visible") void refreshActions(true); };
        void refreshActions();
        const refreshInterval = isActionTabOpen ? window.setInterval(refreshWhileVisible, 60_000) : undefined;
        if (isActionTabOpen) document.addEventListener("visibilitychange", refreshWhileVisible);
        return () => {
            controller.abort();
            window.clearInterval(refreshInterval);
            document.removeEventListener("visibilitychange", refreshWhileVisible);
            setDashboardActionItemsLoading(false);
        };
    }, [canLoadDashboardActions, actionItemsCacheKey, actionItemsToken, isActionTabOpen, cacheState,
        dashboardActionItemsRefreshKey, fetchDashboardActionItems, lastRefreshAt, hasSelectedDayRange, actionItemsHref, verifyDashboardActions]);

    useEffect(() => {
        publishDashboardActions({
            items: canLoadDashboardActions ? dashboardActionItems : [],
            viewAllHref: actionItemsHref,
            cacheKey: canLoadDashboardActions && hasActionItemsSnapshot ? actionItemsCacheKey : null,
            loading: canLoadDashboardActions && actionItemsColdLoading,
            error: canLoadDashboardActions ? dashboardActionItemsError : null,
        });
    }, [actionItemsHref, actionItemsCacheKey, canLoadDashboardActions, hasActionItemsSnapshot,
        dashboardActionItems, dashboardActionItemsError, actionItemsColdLoading, publishDashboardActions]);

    // Older saved snapshots may not include inventory responses. Load that section
    // from its own APIs without waiting for Ads or replacing the sales snapshot.
    useEffect(() => {
        if (shouldShowDummyUi || isMonthYearNA ||
            (inventoryInsightsDataKey === inventoryInsightsRequestKey && inventoryInsightsData) ||
            inventoryUnavailableNotice || inventoryInsightsError) return;
        if (!hasSelectedDayRange && (cacheState?.scope !== dashboardCacheScope || cacheState.status !== "ready")) return;

        const controller = new AbortController();
        let cancelled = false;
        const scope = refreshStorageKey;
        const revision = snapshotRevisionRef.current;
        const draft: InventoryInsightsSnapshot = {
            inventoryInsightsRequestKey, inventoryInsightResponses: [], inventoryAgeSummaryResponses: [],
            inventoryInsightsData: null, inventoryInsightsError: null, inventoryUnavailableNotice: null,
        };
        setInventoryInsightsLoading(true);
        const loadMissingInventory = async () => {
            try {
                await fetchInventoryInsights(draft, controller.signal);
                if (cancelled || currentRefreshScopeRef.current !== scope || snapshotRevisionRef.current !== revision) return;
                setInventoryInsightsData(draft.inventoryInsightsData);
                setInventoryInsightsDataKey(draft.inventoryInsightsData ? inventoryInsightsRequestKey : null);
                setInventoryInsightResponses(draft.inventoryInsightResponses);
                setInventoryAgeSummaryResponses(draft.inventoryAgeSummaryResponses);
                setInventoryUnavailableNotice(draft.inventoryUnavailableNotice);
            } catch (error) {
                if (cancelled || currentRefreshScopeRef.current !== scope || snapshotRevisionRef.current !== revision) return;
                setInventoryInsightsError(error instanceof Error ? error.message : "Could not load inventory insights.");
            } finally {
                if (!cancelled) setInventoryInsightsLoading(false);
            }
        };
        void loadMissingInventory();
        return () => {
            cancelled = true;
            controller.abort();
            setInventoryInsightsLoading(false);
        };
    }, [shouldShowDummyUi, isMonthYearNA, inventoryInsightsDataKey, inventoryInsightsRequestKey,
        inventoryInsightsData, inventoryUnavailableNotice, inventoryInsightsError, hasSelectedDayRange,
        cacheState, dashboardCacheScope, refreshStorageKey, fetchInventoryInsights]);

    // const liveCacheKey = useMemo(() => {
    //     const country =
    //         platform === "amazon-us" ? "us" :
    //             platform === "amazon-uk" ? "uk" :
    //                 platform === "amazon-ca" ? "ca" :
    //                     "global";

    //     return `live-dashboard-cache:${country}:${activeDateRegion}`;
    // }, [platform, activeDateRegion]);

    // const lastRefreshKey = useMemo(() => {
    //     return `${liveCacheKey}:last-updated-at`;
    // }, [liveCacheKey]);

    // const restoreLiveCacheFromLocalStorage = useCallback(() => {
    //     if (typeof window === "undefined") return false;

    //     const raw = localStorage.getItem(liveCacheKey);
    //     if (!raw) return false;

    //     try {
    //         const parsed = JSON.parse(raw);

    //         applyDashboardCachePayload(parsed);

    //         const normalizeRefreshTimestamp = (value: any): number | null => {
    //             if (!value) return null;

    //             const numeric = Number(value);
    //             if (Number.isFinite(numeric) && numeric > 0) {
    //                 return numeric;
    //             }

    //             const parsedDate = new Date(value).getTime();
    //             return Number.isFinite(parsedDate) && parsedDate > 0 ? parsedDate : null;
    //         };

    //         const restoredLastRefreshAt =
    //             normalizeRefreshTimestamp(parsed?.lastRefreshAt) ??
    //             normalizeRefreshTimestamp(parsed?.savedAt) ??
    //             normalizeRefreshTimestamp(localStorage.getItem(lastRefreshKey));

    //         setLastRefreshAt(restoredLastRefreshAt);

    //         if (restoredLastRefreshAt) {
    //             localStorage.setItem(lastRefreshKey, String(restoredLastRefreshAt));
    //         }

    //         return true;
    //     } catch (err) {
    //         console.error("Failed to restore live cache from localStorage:", err);
    //         return false;
    //     }
    // }, [liveCacheKey, lastRefreshKey, applyDashboardCachePayload]);

    const getLiveCacheKey = useCallback(
        (country: "uk" | "us") =>
            `live-dashboard-cache:${country}:${activeDateRegion}:${selectedStartDay ?? "na"}:${selectedEndDay ?? "na"}`,
        [activeDateRegion, selectedStartDay, selectedEndDay]
    );

    const fetchDashboardCacheByCountry = useCallback(async (country: "uk" | "us") => {
        const token = localStorage.getItem("jwtToken");
        if (!token) return null;

        const params = new URLSearchParams({
            country,
            platform: country === "uk" ? "amazon-uk" : "amazon-us",
            region: country.toUpperCase(),
        });

        const countryPeriod = getRegionYearMonth(country.toUpperCase() as RegionKey);
        params.set("month", String(monthToNumber(countryPeriod.monthName.toLowerCase())));
        params.set("year", String(countryPeriod.year));

        if (selectedStartDay != null) params.set("start_day", String(selectedStartDay));
        if (selectedEndDay != null) params.set("end_day", String(selectedEndDay));

        const res = await fetch(`${LIVE_DASHBOARD_CACHE_ENDPOINT}?${params}`, {
            headers: { Accept: "application/json", Authorization: `Bearer ${token}` },
        });

        const json = await res.json().catch(() => null);
        const payload = json?.data?.payload;
        if (!res.ok || !json?.success || !json?.found || !isUsableDashboardCachePayload(payload)) return null;

        return payload;
    }, [selectedStartDay, selectedEndDay]);

    const usdFrom = (value: any, country: "uk" | "us") => {
        const n = toNumberSafe(value);
        return country === "uk" ? n * gbpToUsd : n;
    };

    const mergeMoneyField = (
        ukObj: any,
        usObj: any,
        key: string
    ) => usdFrom(ukObj?.[key], "uk") + usdFrom(usObj?.[key], "us");

    const mergeNumberField = (
        ukObj: any,
        usObj: any,
        key: string
    ) => toNumberSafe(ukObj?.[key]) + toNumberSafe(usObj?.[key]);

    const mergeSeries = (ukSeries: any[] = [], usSeries: any[] = []) => {
        const map = new Map<string, any>();

        const addRows = (rows: any[], country: "uk" | "us") => {
            rows.forEach((row) => {
                const date = row?.date;
                if (!date) return;

                const prev = map.get(date) || { date };

                map.set(date, {
                    ...prev,
                    quantity: toNumberSafe(prev.quantity) + toNumberSafe(row.quantity),
                    gross_sales: toNumberSafe(prev.gross_sales) + usdFrom(row.gross_sales, country),
                    net_sales: toNumberSafe(prev.net_sales) + usdFrom(row.net_sales, country),
                    profit: toNumberSafe(prev.profit) + usdFrom(row.profit, country),
                    cm2_profit: toNumberSafe(prev.cm2_profit) + usdFrom(row.cm2_profit, country),
                    advertising: toNumberSafe(prev.advertising) + usdFrom(row.advertising, country),
                    platform_fee: toNumberSafe(prev.platform_fee) + usdFrom(row.platform_fee, country),
                });
            });
        };

        addRows(ukSeries, "uk");
        addRows(usSeries, "us");

        return Array.from(map.values()).sort((a, b) => a.date.localeCompare(b.date));
    };

    const mergeDashboardPayloads = (ukPayload: any, usPayload: any) => {
        const ukData = ukPayload?.data || {};
        const usData = usPayload?.data || {};

        const ukDerived = ukData?.derived_totals || {};
        const usDerived = usData?.derived_totals || {};

        const firstNonZero = (...values: any[]) => {
            for (const v of values) {
                const n = toNumberSafe(v);
                if (n !== 0) return n;
            }
            return 0;
        };

        const getShipmentCharges = (payload: any, country: "uk" | "us") => {
            const data = payload?.data || {};

            const raw = firstNonZero(
                payload?.shipmentCharges,
                data?.summary?.shipment_charges,
                data?.summary?.shipping_charges,
                data?.summary?.shipment_fees,
                data?.pl_summary?.shipment_charges,
                data?.mtd_summary?.shipment_charges,
                data?.totals?.shipment_charges,
                data?.derived_totals?.shipment_charges
            );

            return country === "uk" ? raw * gbpToUsd : raw;
        };

        const ukCurrentAspUsd = toNumberSafe(ukDerived?.asp) * gbpToUsd;
        const usCurrentAspUsd = toNumberSafe(usDerived?.asp);

        const ukPrevAspUsd = toNumberSafe(ukData?.previous_period?.totals?.asp) * gbpToUsd;
        const usPrevAspUsd = toNumberSafe(usData?.previous_period?.totals?.asp);

        const globalMergedCurrentAsp = (ukCurrentAspUsd + usCurrentAspUsd) / 2;
        const globalMergedPrevAsp = (ukPrevAspUsd + usPrevAspUsd) / 2;

        const ukTotals = ukData?.totals || {};
        const usTotals = usData?.totals || {};

        const currentUnits = mergeNumberField(ukTotals, usTotals, "quantity");
        const currentNetSales = mergeMoneyField(ukDerived, usDerived, "net_sales");
        const currentGrossSales = mergeMoneyField(ukTotals, usTotals, "gross_sales");

        const getPayloadAdsTotal = (payload: any) => {
            if (payload?.adsSpendTotal != null) return toNumberSafe(payload.adsSpendTotal);
            if (payload?.data?.adsSpendTotal != null) return toNumberSafe(payload.data.adsSpendTotal);
            if (payload?.data?.rawAdsSpendTotal != null) return toNumberSafe(payload.data.rawAdsSpendTotal);
            return 0;
        };

        const currentAdvertising =
            getPayloadAdsTotal(ukPayload) * gbpToUsd +
            getPayloadAdsTotal(usPayload);

        const currentShipmentCharges =
            getShipmentCharges(ukPayload, "uk") + getShipmentCharges(usPayload, "us");

        const getPayloadCm2Profit = (payload: any) => {
            if (payload?.cm2Profit != null) return toNumberSafe(payload.cm2Profit);

            const profit = toNumberSafe(payload?.grandTotalProfit);
            const ads = toNumberSafe(payload?.adsSpendTotal);
            const platformFee = Math.abs(toNumberSafe(payload?.grandTotalPlatformFee));

            if (payload?.grandTotalProfit != null) {
                return profit - ads - platformFee;
            }

            return toNumberSafe(payload?.data?.derived_totals?.cm2_profit);
        };

        const ukCurrentCm2Local = getPayloadCm2Profit(ukPayload);
        const usCurrentCm2Local = getPayloadCm2Profit(usPayload);

        const currentCm2Profit = ukCurrentCm2Local * gbpToUsd + usCurrentCm2Local;
        const currentProfit = mergeMoneyField(ukDerived, usDerived, "profit");

        const ukPrevTotals = ukData?.previous_period?.totals || {};
        const usPrevTotals = usData?.previous_period?.totals || {};

        const prevGraphDebugRows = labels.map((label) => {
            const getRaw = (row: any) => {
                switch (label) {
                    case "Net Sales":
                        return row?.net_sales;
                    case "COGS":
                        return row?.cogs;
                    case "Marketplace Fees":
                        return row?.amazon_fees;
                    case "Tax & Credits":
                        return row?.tax_and_credits;
                    case "Advertisements":
                        return row?.advertising_fees;
                    case "Others":
                        return row?.platform_fee;
                    case "CM1 Profit":
                        return row?.profit;
                    case "CM2 Profit":
                        return row?.cm2_profit;
                    default:
                        return 0;
                }
            };

            const ukRaw = toNumberSafe(getRaw(ukPrevTotals));
            const usRaw = toNumberSafe(getRaw(usPrevTotals));
            const ukUsd = ukRaw * gbpToUsd;
            const usUsd = usRaw;

            return {
                label,
                ukRawGBP: ukRaw,
                ukConvertedUSD: ukUsd,
                usRawUSD: usRaw,
                mergedUSD: ukUsd + usUsd,
            };
        });

        // console.table(prevGraphDebugRows);

        const prevUnits = mergeNumberField(ukPrevTotals, usPrevTotals, "quantity");
        const prevNetSales = mergeMoneyField(ukPrevTotals, usPrevTotals, "net_sales");
        const prevGrossSales = mergeMoneyField(ukPrevTotals, usPrevTotals, "gross_sales");

        const prevAdvertising =
            toNumberSafe(ukPrevTotals?.advertising_fees) * gbpToUsd +
            toNumberSafe(usPrevTotals?.advertising_fees);

        const prevCm2Profit = mergeMoneyField(ukPrevTotals, usPrevTotals, "cm2_profit");
        const prevProfit = mergeMoneyField(ukPrevTotals, usPrevTotals, "profit");


        const prevCogs = mergeMoneyField(ukPrevTotals, usPrevTotals, "cogs");

        const prevMarketplaceFees =
            mergeMoneyField(ukPrevTotals, usPrevTotals, "amazon_fees") ||
            (
                mergeMoneyField(ukPrevTotals, usPrevTotals, "fba_fees") +
                mergeMoneyField(ukPrevTotals, usPrevTotals, "selling_fees")
            );

        const prevTaxAndCredits = mergeMoneyField(
            ukPrevTotals,
            usPrevTotals,
            "tax_and_credits"
        );

        const prevPlatformFee = mergeMoneyField(
            ukPrevTotals,
            usPrevTotals,
            "platform_fee"
        );

        const ukPrevFullMonthNetSalesGBP = toNumberSafe(
            ukPayload?.biAlignedTotals?.total_previous_net_sales_full_month
        );

        const usPrevFullMonthNetSalesUSD = toNumberSafe(
            usPayload?.biAlignedTotals?.total_previous_net_sales_full_month
        );

        const ukPrevFullMonthNetSalesUSD =
            ukPrevFullMonthNetSalesGBP * gbpToUsd;

        const prevFullMonthNetSales =
            ukPrevFullMonthNetSalesUSD + usPrevFullMonthNetSalesUSD;

        const currentTacos =
            currentNetSales > 0 ? (currentAdvertising / currentNetSales) * 100 : 0;

        const prevTacos =
            prevNetSales > 0 ? (prevAdvertising / prevNetSales) * 100 : 0;

        const mergedBiAlignedTotals = {
            ...ukPayload?.biAlignedTotals,

            total_current_net_sales: currentNetSales,
            total_previous_net_sales: prevNetSales,
            total_previous_net_sales_full_month: prevFullMonthNetSales,

            total_current_advertising: currentAdvertising,
            total_previous_advertising: prevAdvertising,

            total_current_tacos: currentTacos,
            total_previous_tacos: prevTacos,

            total_current_profit_cm2: currentCm2Profit,
            total_previous_profit_cm2: prevCm2Profit,

            total_current_profit: currentProfit,
            total_previous_profit: prevProfit,

            total_current_profit_percentage:
                currentNetSales > 0 ? (currentCm2Profit / currentNetSales) * 100 : 0,

            total_previous_profit_percentage:
                prevNetSales > 0 ? (prevCm2Profit / prevNetSales) * 100 : 0,
        };

        const mergedBiDailySeries = {
            current_mtd: mergeSeries(
                ukPayload?.biDailySeries?.current_mtd,
                usPayload?.biDailySeries?.current_mtd
            ),
            previous: mergeSeries(
                ukPayload?.biDailySeries?.previous,
                usPayload?.biDailySeries?.previous
            ),
        };

        const mergedSkuwiseItems = mergeProductwiseRowsGlobal(
            ukPayload?.data?.skuwise_items || [],
            usPayload?.data?.skuwise_items || []
        );

        return {
            ...ukPayload,

            biAlignedTotals: mergedBiAlignedTotals,
            biDailySeries: mergedBiDailySeries,

            liveBiPayload: {
                ...ukPayload?.liveBiPayload,
                aligned_totals: mergedBiAlignedTotals,
                daily_series: mergedBiDailySeries,
            },

            data: {
                ...ukData,

                summary: {
                    ...(ukData?.summary || {}),
                    shipment_charges: currentShipmentCharges,
                    shipping_charges: currentShipmentCharges,
                    shipment_fees: currentShipmentCharges,
                },

                skuwise_items: mergedSkuwiseItems,
                derived_totals: {
                    ...ukDerived,
                    net_sales: currentNetSales,
                    gross_sales: currentGrossSales,
                    asp: globalMergedCurrentAsp,
                    advertising_fees: currentAdvertising,
                    tacos: currentTacos,
                    acos: currentTacos,
                    cm2_profit: currentCm2Profit,
                    profit: currentProfit,
                    shipment_charges: currentShipmentCharges,
                    shipping_charges: currentShipmentCharges,
                    shipment_fees: currentShipmentCharges,
                },
                totals: {
                    ...ukTotals,
                    quantity: currentUnits,
                    gross_sales: currentGrossSales,
                },
                previous_period: {
                    ...ukData?.previous_period,
                    totals: {
                        ...ukPrevTotals,

                        quantity: prevUnits,
                        net_sales: prevNetSales,
                        gross_sales: prevGrossSales,
                        asp: globalMergedPrevAsp,

                        cogs: prevCogs,
                        amazon_fees: prevMarketplaceFees,
                        tax_and_credits: prevTaxAndCredits,
                        platform_fee: prevPlatformFee,

                        advertising_fees: prevAdvertising,
                        cm2_profit: prevCm2Profit,
                        profit: prevProfit,
                        profit_percentage:
                            prevNetSales > 0 ? (prevCm2Profit / prevNetSales) * 100 : 0,
                    },
                },
                previous_month_total_net_sales: {
                    ...(ukData?.previous_month_total_net_sales || {}),
                    total: prevFullMonthNetSales,
                },
            },
        };
    };



    const STEP_ESTIMATED_SECONDS: Record<number, number> = {
        1: 60,
        2: 60,
        3: 60,
    };

    // useEffect(() => {
    //     if (typeof window === "undefined") return;

    //     const saved = localStorage.getItem(lastRefreshKey);
    //     if (!saved) {
    //         setLastRefreshAt(null);
    //         return;
    //     }

    //     const ts = Number(saved);
    //     setLastRefreshAt(Number.isNaN(ts) ? null : ts);
    // }, [lastRefreshKey]);

    const getRelativeRefreshText = useCallback((ts: number | null) => {
        if (!ts) return "Never refreshed";

        const diffMs = Date.now() - ts;
        const diffSec = Math.floor(diffMs / 1000);
        const diffMin = Math.floor(diffSec / 60);
        const diffHr = Math.floor(diffMin / 60);
        const diffDay = Math.floor(diffHr / 24);

        if (diffSec < 60) return "just now";
        if (diffMin < 60) return `${diffMin} min ago`;
        if (diffHr < 24) return `${diffHr} hr ago`;
        return `${diffDay} day ago`;
    }, []);


    useEffect(() => {
        if (isRangeChangeRef.current) {
            isRangeChangeRef.current = false;
            return;
        }
        if (isMonthYearNA || hasSelectedDayRange || didBootstrapRef.current === dashboardCacheScope) return;

        let cancelled = false;
        const revision = snapshotRevisionRef.current;
        const loadSavedDashboard = async () => {
            try {
                const cache = await getDashboardCacheFromBackend();
                if (cancelled || currentRefreshScopeRef.current !== refreshStorageKey ||
                    snapshotRevisionRef.current !== revision) return;
                didBootstrapRef.current = dashboardCacheScope;
                if (!cache?.found || !cache.payload) {
                    const status = cache?.payload?.refreshPhase === "core" ? "pending" : "missing";
                    setCacheState({ scope: dashboardCacheScope, status, hasTemplate: cache?.hasTemplate ?? false });
                    return;
                }

                applyDashboardCachePayload(cache.payload, cache.updatedAt);
                if (cache.payload.refreshPhase === "core" && cache.payload.refreshRunId) {
                    appliedCoreRefreshRef.current = { scope: refreshStorageKey, id: cache.payload.refreshRunId };
                }
                setCacheState({ scope: dashboardCacheScope, status: "ready", hasTemplate: true });
            } catch (error) {
                if (cancelled || currentRefreshScopeRef.current !== refreshStorageKey ||
                    snapshotRevisionRef.current !== revision) return;
                console.error("Could not read the saved dashboard:", error);
                setCacheState({ scope: dashboardCacheScope, status: "error", hasTemplate: false });
            }
        };

        void loadSavedDashboard();
        return () => { cancelled = true; };
    }, [isMonthYearNA, hasSelectedDayRange, dashboardCacheScope, refreshStorageKey,
        getDashboardCacheFromBackend, applyDashboardCachePayload]);

    /* ===================== AMAZON DERIVED DATA ===================== */
    const totals = data?.totals || null;
    const derived = data?.derived_totals || null;

    const globalMergedCurrentUnits = toNumberSafe(totals?.quantity);
    const globalMergedCurrentGross = toNumberSafe(totals?.gross_sales);
    const globalMergedCurrentNet = toNumberSafe(derived?.net_sales);
    const globalMergedCurrentAsp = toNumberSafe(derived?.asp);

    const globalMergedPrevTotals = data?.previous_period?.totals || {};

    const globalMergedPrevUnits = toNumberSafe(globalMergedPrevTotals?.quantity);
    const globalMergedPrevGross = toNumberSafe(globalMergedPrevTotals?.gross_sales);
    const globalMergedPrevNet = toNumberSafe(globalMergedPrevTotals?.net_sales);
    const globalMergedPrevAsp = toNumberSafe(globalMergedPrevTotals?.asp);

    const globalMergedCostOfAds = toNumberSafe(biAlignedTotals?.total_current_advertising);
    const globalMergedPrevCostOfAds = toNumberSafe(biAlignedTotals?.total_previous_advertising);

    const globalMergedTacos =
        globalMergedCurrentNet > 0 ? (globalMergedCostOfAds / globalMergedCurrentNet) * 100 : 0;

    const globalMergedPrevTacos =
        globalMergedPrevNet > 0 ? (globalMergedPrevCostOfAds / globalMergedPrevNet) * 100 : 0;

    const globalMergedCm2Profit = toNumberSafe(
        biAlignedTotals?.total_current_profit_cm2 ??
        biAlignedTotals?.total_current_profit
    );

    const globalMergedPrevCm2Profit = toNumberSafe(
        biAlignedTotals?.total_previous_profit_cm2 ??
        biAlignedTotals?.total_previous_profit
    );

    const globalMergedCm2Pct =
        globalMergedCurrentNet > 0 ? (globalMergedCm2Profit / globalMergedCurrentNet) * 100 : 0;

    const globalMergedPrevCm2Pct =
        globalMergedPrevNet > 0 ? (globalMergedPrevCm2Profit / globalMergedPrevNet) * 100 : 0;

    const uk = useMemo(() => {
        const netSalesGBP = derived?.net_sales != null ? toNumberSafe(derived.net_sales) : null;
        const aspGBP = derived?.asp != null ? toNumberSafe(derived.asp) : null;
        const cm2ProfitGBP =
            derived?.cm2_profit != null ? toNumberSafe(derived.cm2_profit) : null;
        const cogsGBP = totals?.cogs != null ? toNumberSafe(totals.cogs) : 0;
        const fbaFeesGBP = totals?.fba_fees != null ? toNumberSafe(totals.fba_fees) : 0;
        const sellingFeesGBP = totals?.selling_fees != null ? toNumberSafe(totals.selling_fees) : 0;
        const amazonFeesGBP =
            derived?.amazon_fees != null
                ? toNumberSafe(derived.amazon_fees)
                : (fbaFeesGBP + sellingFeesGBP);
        const profitGBP = derived?.profit != null ? toNumberSafe(derived.profit) : null;
        const unitsGBP = totals?.quantity != null ? toNumberSafe(totals.quantity) : null;

        let profitPctGBP: number | null = null;
        if (cm2ProfitGBP !== null && netSalesGBP && netSalesGBP !== 0) {
            profitPctGBP = (cm2ProfitGBP / netSalesGBP) * 100;
        }

        const grossSalesGBP =
            totals?.gross_sales != null ? toNumberSafe(totals.gross_sales) : null;
        const advertisingGBP =
            derived?.advertising_fees != null ? toNumberSafe(derived.advertising_fees) : 0;
        const platformFeeGBP =
            derived?.platform_fee != null ? toNumberSafe(derived.platform_fee) : 0;

        return {
            unitsGBP,
            netSalesGBP,
            grossSalesGBP,
            aspGBP,
            profitGBP,
            cm2ProfitGBP,
            profitPctGBP,
            cogsGBP,
            amazonFeesGBP,
            advertisingGBP,
            platformFeeGBP,
        };
    }, [totals, derived]);

    // const safeDeltaPct = (current: number, previous: number) => {
    //     const c = Number(current) || 0;
    //     const p = Number(previous) || 0;

    //     if (p === 0) return null; // avoid wrong spikes
    //     return ((c - p) / Math.abs(p)) * 100;
    // };

    const prevTotals = data?.previous_period?.totals || null;

    const prev = useMemo(() => {
        return {
            quantity: toNumberSafe(prevTotals?.quantity ?? 0),
            netSales: toNumberSafe(prevTotals?.net_sales ?? 0),
            grossSales: toNumberSafe(prevTotals?.gross_sales ?? 0),
            asp: toNumberSafe(prevTotals?.asp ?? 0),
            profit: toNumberSafe(prevTotals?.profit ?? 0),
            cm2Profit: toNumberSafe(prevTotals?.cm2_profit ?? 0),
            profitPct: toNumberSafe(prevTotals?.profit_percentage ?? 0),
            promotions: Math.abs(toNumberSafe(prevTotals?.promotional_rebates ?? 0)),
            promotionsPct: Math.abs(
                toNumberSafe(prevTotals?.net_sales ?? 0)
                    ? (toNumberSafe(prevTotals?.promotional_rebates ?? 0) /
                        toNumberSafe(prevTotals?.net_sales ?? 0)) * 100
                    : toNumberSafe(prevTotals?.promotional_rebates_percentage ?? 0)
            ),
        };
    }, [prevTotals]);

    const amazonCurrAdsDisp = useMemo(() => {
        const ads = toNumberSafe(derived?.advertising_fees ?? 0);
        return convertToDisplayCurrency(ads, amazonDataCurrency);
    }, [derived?.advertising_fees, convertToDisplayCurrency, amazonDataCurrency]);

    const amazonPrevAdsDisp = useMemo(() => {
        const ads = toNumberSafe(data?.previous_period?.totals?.advertising_fees ?? 0);
        return convertToDisplayCurrency(ads, amazonDataCurrency);
    }, [data?.previous_period?.totals?.advertising_fees, convertToDisplayCurrency, amazonDataCurrency]);

    const amazonCurrRoasPct = useMemo(() => {
        const sales = toNumberSafe(derived?.net_sales ?? 0);
        const ads = toNumberSafe(derived?.advertising_fees ?? 0);
        return sales > 0 ? (ads / sales) * 100 : 0;
    }, [derived?.net_sales, derived?.advertising_fees]);

    const amazonPrevRoasPct = useMemo(() => {
        const sales = toNumberSafe(data?.previous_period?.totals?.net_sales ?? 0);
        const ads = toNumberSafe(data?.previous_period?.totals?.advertising_fees ?? 0);
        return sales > 0 ? (ads / sales) * 100 : 0;
    }, [data?.previous_period?.totals?.net_sales, data?.previous_period?.totals?.advertising_fees]);

    const curr = useMemo(() => {
        return {
            quantity: toNumberSafe(totals?.quantity ?? 0),
            netSales: toNumberSafe(derived?.net_sales ?? 0),
            asp: toNumberSafe(derived?.asp ?? 0),
            profit: toNumberSafe(derived?.profit ?? 0),
            profitPct: toNumberSafe(uk.profitPctGBP ?? 0),
        };
    }, [totals, derived, uk.profitPctGBP]);

    const deltas = useMemo(() => {
        return {
            quantityPct: toNumber(backendDashboardMetric("units").change_percentage),
            grossSalesPct: toNumber(backendDashboardMetric("gross_sales").change_percentage),
            netSalesPct: toNumber(backendDashboardMetric("net_sales").change_percentage),
            aspPct: toNumber(backendDashboardMetric("asp").change_percentage),
            profitPct: toNumber(backendDashboardMetric("cm2_profit").change_percentage),
            profitMarginPctPts:
                curr.profitPct != null && prev.profitPct != null
                    ? Number(curr.profitPct) - Number(prev.profitPct)
                    : null,
        };
    }, [backendDashboardMetric, curr.profitPct, prev.profitPct]);

    /* ===================== ✅ RANGE KPIs FOR CARDS (FROM SAME BI DATA AS GRAPH) ===================== */
    const todaySalesRaw = useMemo(() => {
        const hasSelectedRange = selectedStartDay != null && selectedEndDay != null;
        const fullMtd = hasSelectedRange ? fullMtdBiPayloadCacheRef.current : null;
        const dailySeriesHome = comparisonPeriod === "last30"
            ? convertBiDailySeriesToHome(
                fullMtd?.payload?.daily_series ??
                    cachedMtdForRolling?.dailySeries ??
                    cachedMtdForRolling?.payload?.daily_series ??
                    null
            )
            : fullMtd?.dailySeriesHome ?? biDailySeriesHome;
        const points = (dailySeriesHome?.current_mtd ?? []).filter(isCurrentPointAllowed);
        // "Today" follows the latest date present in the displayed cache, which
        // can differ from the browser's current date near a marketplace midnight.
        const today = points.find((point) => point.date === salesChartEndISO);
        // Global country series can include a zero placeholder for today. Reconcile
        // the current-day remainder against that country's card total instead.
        if (today?.net_sales != null && !(platform === "global" && selectedMarketplace && toNumber(today.net_sales) === 0)) {
            return toNumber(today.net_sales);
        }

        // Some MTD responses omit today's daily row even though the cached MTD
        // total includes it. Reconcile the current-day remainder instead of
        // displaying yesterday's sales as today's value.
        const cachedPayload = fullMtd?.payload;
        const alignedCountryTotals = platform === "global" && selectedMarketplace
            ? cachedPayload?.[`aligned_totals_${selectedMarketplace}`]
            : null;
        const mtdTotals = fullMtd?.totals ?? (comparisonPeriod === "last30"
            ? cachedMtdForRolling?.totals
            : biAlignedTotals);
        const selectedCountryCardMtd = platform === "global" && selectedMarketplace && !hasSelectedRange
            ? data?.dashboard_card_metrics_by_country?.[selectedMarketplace]?.net_sales?.current
            : null;
        const mtdNetSales = toNumber(
            selectedCountryCardMtd
                ?? alignedCountryTotals?.total_current_net_sales
                ?? mtdTotals?.total_current_net_sales
        );
        if (!Number.isFinite(mtdNetSales)) return 0;

        const mtdNetSalesDisplay = convertToDisplayCurrency(
            mtdNetSales,
            platform === "global" ? "USD" : biSourceCurrency
        );
        const priorDaySales = points
            .filter((point) => point.date < salesChartEndISO)
            .reduce((total, point) => total + toNumber(point.net_sales), 0);
        return mtdNetSalesDisplay - priorDaySales;
    }, [
        biDailySeriesHome,
        cachedMtdForRolling,
        convertBiDailySeriesToHome,
        isCurrentPointAllowed,
        salesChartEndISO,
        comparisonPeriod,
        selectedStartDay,
        selectedEndDay,
        biAlignedTotals,
        data?.dashboard_card_metrics_by_country,
        platform,
        selectedMarketplace,
        convertToDisplayCurrency,
        biSourceCurrency,
    ]);


    const last30CurrentSkuTotal = useMemo(() => {
        if (comparisonPeriod !== "last30") return null;
        const rows = platform === "global"
            ? liveBiPayload?.skuwise_items_global
            : liveBiPayload?.skuwise_items;
        if (!Array.isArray(rows)) return null;
        return rows.find((row: any) => {
            const sku = String(row?.sku || "").trim().toUpperCase();
            const name = String(row?.product_name || "").trim().toLowerCase();
            return sku === "TOTAL" || sku === "GRAND_TOTAL" || name === "total" || name === "grand total";
        }) ?? null;
    }, [comparisonPeriod, liveBiPayload, platform]);

    const last30PreviousSkuTotal = useMemo(() => {
        if (comparisonPeriod !== "last30") return null;
        const rows = platform === "global"
            ? liveBiPayload?.previous_skuwise_items_global
            : liveBiPayload?.previous_skuwise_items;
        if (!Array.isArray(rows)) return null;
        return rows.find((row: any) => {
            const sku = String(row?.sku || "").trim().toUpperCase();
            const name = String(row?.product_name || "").trim().toLowerCase();
            return sku === "TOTAL" || sku === "GRAND_TOTAL" || name === "total" || name === "grand total";
        }) ?? null;
    }, [comparisonPeriod, liveBiPayload, platform]);

    const last30Cm2Metrics = useMemo(() => {
        const current = toNumber(liveBiPayload?.last30_totals?.total_cm2_profit ?? last30CurrentSkuTotal?.total_cm2_profit ?? last30CurrentSkuTotal?.cm2_profit);
        const previous = toNumber(last30PreviousSkuTotal?.total_cm2_profit ?? last30PreviousSkuTotal?.cm2_profit);
        const currentSales = toNumber(last30CurrentSkuTotal?.net_sales);
        const previousSales = toNumber(last30PreviousSkuTotal?.net_sales);
        return {
            current,
            previous,
            currentMargin: currentSales ? current / currentSales * 100 : 0,
            previousMargin: previousSales ? previous / previousSales * 100 : 0,
            delta: previous ? (current - previous) / Math.abs(previous) * 100 : 0,
        };
    }, [liveBiPayload, last30CurrentSkuTotal, last30PreviousSkuTotal]);

    const biCardKpis = useMemo(() => {
        const useLast30SkuTotals = comparisonPeriod === "last30" && last30CurrentSkuTotal;
        const rangeCurrent = biSelectedRangeTotals?.current;
        const rangePrevious = biSelectedRangeTotals?.previous;
        const last30Quantity = toNumber(
            last30CurrentSkuTotal?.total_quantity ??
            last30CurrentSkuTotal?.quantity ??
            last30CurrentSkuTotal?.net_quantity
        );
        const curr = {
            units: toNumber(
                rangeCurrent
                    ? rangeCurrent.units
                    : useLast30SkuTotals
                    ? last30CurrentSkuTotal?.total_quantity ?? last30CurrentSkuTotal?.quantity ?? last30CurrentSkuTotal?.net_quantity
                    : biAlignedTotals?.total_current_quantity
            ),
            netSales: toNumber(rangeCurrent ? rangeCurrent.netSales : useLast30SkuTotals ? last30CurrentSkuTotal?.net_sales : biAlignedTotals?.total_current_net_sales),
            netSalesPerUnit: toNumber(rangeCurrent
                ? rangeCurrent.netSalesPerUnit
                : useLast30SkuTotals
                ? last30CurrentSkuTotal?.net_sales_per_unit ?? (last30Quantity ? toNumber(last30CurrentSkuTotal?.net_sales) / last30Quantity : 0)
                : biAlignedTotals?.total_current_net_sales_per_unit),
            grossSales: toNumber(rangeCurrent ? rangeCurrent.grossSales : useLast30SkuTotals ? last30CurrentSkuTotal?.gross_sales : biAlignedTotals?.total_current_gross_sales),
            grossSalesPerUnit: toNumber(rangeCurrent
                ? rangeCurrent.grossSalesPerUnit
                : useLast30SkuTotals
                ? last30CurrentSkuTotal?.gross_sales_per_unit ?? (last30Quantity ? toNumber(last30CurrentSkuTotal?.gross_sales) / last30Quantity : 0)
                : biAlignedTotals?.total_current_gross_sales_per_unit),
            profit: toNumber(rangeCurrent ? rangeCurrent.cm2Profit : useLast30SkuTotals ? last30CurrentSkuTotal?.profit : biAlignedTotals?.total_current_profit),
            cm2Profit: toNumber(
                rangeCurrent
                    ? rangeCurrent.cm2Profit
                    : comparisonPeriod === "last30"
                    ? last30Cm2Metrics.current
                    : biAlignedTotals?.total_current_profit_cm2
            ),
            asp: toNumber(rangeCurrent ? rangeCurrent.netSalesPerUnit : useLast30SkuTotals ? last30CurrentSkuTotal?.asp : biAlignedTotals?.total_current_asp),
            profitPct: toNumber(
                rangeCurrent
                    ? rangeCurrent.cm2Margin
                    : comparisonPeriod === "last30"
                    ? last30Cm2Metrics.currentMargin
                    : biAlignedTotals?.total_current_profit_percentage
            ),
        };

        const prev = {
            units: toNumber(rangePrevious ? rangePrevious.units : last30PreviousSkuTotal?.total_quantity ?? last30PreviousSkuTotal?.net_quantity ?? last30PreviousSkuTotal?.quantity ?? biAlignedTotals?.total_previous_quantity),
            // Match the previous-period SKU source used by the per-unit displays.
            netSales: toNumber(rangePrevious ? rangePrevious.netSales : last30PreviousSkuTotal?.net_sales ?? biAlignedTotals?.total_previous_net_sales),
            netSalesPerUnit: toNumber(rangePrevious ? rangePrevious.netSalesPerUnit : last30PreviousSkuTotal?.net_sales_per_unit ?? biAlignedTotals?.total_previous_net_sales_per_unit),
            grossSales: toNumber(rangePrevious ? rangePrevious.grossSales : last30PreviousSkuTotal?.gross_sales ?? biAlignedTotals?.total_previous_gross_sales),
            grossSalesPerUnit: toNumber(rangePrevious ? rangePrevious.grossSalesPerUnit : last30PreviousSkuTotal?.gross_sales_per_unit ?? biAlignedTotals?.total_previous_gross_sales_per_unit),
            profit: toNumber(rangePrevious ? rangePrevious.cm2Profit : biAlignedTotals?.total_previous_profit ?? last30PreviousSkuTotal?.profit),
            cm2Profit: toNumber(rangePrevious ? rangePrevious.cm2Profit : comparisonPeriod === "last30" ? last30Cm2Metrics.previous : biAlignedTotals?.total_previous_profit_cm2),
            asp: toNumber(rangePrevious ? rangePrevious.netSalesPerUnit : last30PreviousSkuTotal?.asp ?? biAlignedTotals?.total_previous_asp),
            profitPct: toNumber(rangePrevious ? rangePrevious.cm2Margin : comparisonPeriod === "last30" ? last30Cm2Metrics.previousMargin : biAlignedTotals?.total_previous_profit_percentage),
        };
        const changePct = (current: number, previous: number) =>
            Number.isFinite(current) && Number.isFinite(previous) && previous !== 0
                ? ((current - previous) / Math.abs(previous)) * 100
                : 0;

        return {
            curr,
            prev,
            deltas: {
                units: comparisonPeriod === "last30" && prev.units !== 0
                    ? ((curr.units - prev.units) / Math.abs(prev.units)) * 100
                    : biSelectedRangeTotals ? biSelectedRangeTotals.deltas.units : toNumber(biAlignedTotals?.units_change_percentage),
                netSales: useLast30SkuTotals || biSelectedRangeTotals ? changePct(curr.netSales, prev.netSales) : toNumber(biAlignedTotals?.net_sales_change_percentage),
                grossSales: useLast30SkuTotals || biSelectedRangeTotals ? changePct(curr.grossSales, prev.grossSales) : toNumber(biAlignedTotals?.gross_sales_change_percentage),
                asp: useLast30SkuTotals || biSelectedRangeTotals ? changePct(curr.asp, prev.asp) : toNumber(biAlignedTotals?.asp_change_percentage),
                profit: comparisonPeriod === "last30"
                    ? changePct(curr.cm2Profit, prev.cm2Profit)
                    : biSelectedRangeTotals ? changePct(curr.cm2Profit, prev.cm2Profit) : toNumber(biAlignedTotals?.cm2_profit_change_percentage),
                profitPct: biSelectedRangeTotals ? changePct(curr.profitPct, prev.profitPct) : toNumber(biAlignedTotals?.cm2_margin_change_percentage),
            },
        };
    }, [biAlignedTotals, comparisonPeriod, last30CurrentSkuTotal, last30PreviousSkuTotal, last30Cm2Metrics, liveBiPayload, biSelectedRangeTotals]);

    const rangeActive = comparisonPeriod === "mtd" && selectedStartDay != null && selectedEndDay != null;
    const cacheFullMtdBiPayload = useCallback(() => {
        if (comparisonPeriod !== "mtd" || rangeActive || !biDailySeries?.current_mtd?.length) return;

        const payload = {
            ...(liveBiPayload ?? {}),
            daily_series: biDailySeries,
            periods: biPeriods ?? liveBiPayload?.periods,
            aligned_totals: biAlignedTotals ?? liveBiPayload?.aligned_totals,
        };
        const cacheEntry = { payload, totals: biAlignedTotals, dailySeriesHome: biDailySeriesHome };
        fullMtdBiPayloadCacheRef.current = cacheEntry;
        mtdPayloadCacheRef.current = cacheEntry;
    }, [comparisonPeriod, rangeActive, biDailySeries, liveBiPayload, biPeriods, biAlignedTotals, biDailySeriesHome]);
    const restoreFullMtdBiPayload = useCallback(() => {
        const cached = fullMtdBiPayloadCacheRef.current;
        if (!cached) return false;

        setLiveBiPayload(cached.payload);
        setBiAlignedTotals(cached.totals ?? cached.payload?.aligned_totals ?? null);
        setBiDailySeries(cached.payload?.daily_series ?? null);
        setBiPeriods(cached.payload?.periods ?? null);
        setBiStatus("ready");
        setBiLoading(false);
        setBiError(null);
        setLiveBiReady(true);
        mtdPayloadCacheRef.current = cached;
        return true;
    }, []);
    const hasSelectedPeriodBiData = rangeActive || comparisonPeriod === "last30";
    const useBiCm2 = showLiveBI && hasSelectedPeriodBiData;
    const cm2Ready = useBiCm2 && !biLoading && !!biAlignedTotals;
    const biCardsReady = hasSelectedPeriodBiData && !biLoading && !!biAlignedTotals;

    const biAlignedTotalsHome = useMemo(() => {
        if (!biCardsReady || !biAlignedTotals) return null;

        const conv = (v?: number) => {
            const n = Number(v || 0);

            // Global merged payload is already in USD
            if (platform === "global") {
                return convertToDisplayCurrency(n, "USD");
            }

            return convertToDisplayCurrency(n, biSourceCurrency);
        };

        return {
            total_current_net_sales: conv(biAlignedTotals.total_current_net_sales),
            total_previous_net_sales: conv(biAlignedTotals.total_previous_net_sales),
            total_current_net_sales_per_unit: conv(biAlignedTotals.total_current_net_sales_per_unit),
            total_previous_net_sales_per_unit: conv(biAlignedTotals.total_previous_net_sales_per_unit),
            total_previous_net_sales_full_month: conv(biAlignedTotals.total_previous_net_sales_full_month),

            total_current_gross_sales_per_unit: conv(biAlignedTotals.total_current_gross_sales_per_unit),
            total_previous_gross_sales_per_unit: conv(biAlignedTotals.total_previous_gross_sales_per_unit),

            total_current_advertising: conv(biAlignedTotals.total_current_advertising),
            total_previous_advertising: conv(biAlignedTotals.total_previous_advertising),

            total_current_platform_fees: conv(biAlignedTotals.total_current_platform_fees),
            total_previous_platform_fees: conv(biAlignedTotals.total_previous_platform_fees),

            total_current_profit: conv(biAlignedTotals.total_current_profit),
            total_previous_profit: conv(biAlignedTotals.total_previous_profit),

            total_current_rembursement_fee: conv(biAlignedTotals.total_current_rembursement_fee),
            total_previous_rembursement_fee: conv(biAlignedTotals.total_previous_rembursement_fee),
        };
    }, [biCardsReady, biAlignedTotals, convertToDisplayCurrency, biSourceCurrency, platform]);

    const globalUseBi = platform === "global" && showLiveBI && hasSelectedPeriodBiData;
    const globalCm2Ready = globalUseBi && !biLoading && !!biAlignedTotals;

    const shopifyNotConnected =
        !shopifyStore?.shop_name ||
        !shopifyStore?.access_token ||
        (shopifyError &&
            (shopifyError.toLowerCase().includes("shopify store not connected") ||
                shopifyError.toLowerCase().includes("no token")));

    const shopifyIntegrated = !shopifyNotConnected && !!shopify;

    const amazonIntegrated =
        Array.isArray(amazonConnections) && amazonConnections.length > 0;

    const noIntegrations = !amazonIntegrated && !shopifyIntegrated;

    /* ===================== GLOBAL / FX COMBINED (BASE USD DATA) ===================== */
    const amazonUK_USD = useMemo(() => {
        const amazonUK_GBP = toNumberSafe(uk.netSalesGBP);
        return amazonUK_GBP * gbpToUsd;
    }, [uk.netSalesGBP, gbpToUsd]);

    const combinedUSD = useMemo(() => {
        const aUK = amazonUK_USD;
        const shopifyUSD = toNumberSafe(shopifyDeriv?.netSales) * inrToUsd;
        return aUK + shopifyUSD;
    }, [amazonUK_USD, shopifyDeriv?.netSales, inrToUsd]);

    const prevAmazonMtdSalesGBP = toNumberSafe(data?.previous_period?.totals?.net_sales ?? 0);
    const prevAmazonMtdSalesUSD = prevAmazonMtdSalesGBP * gbpToUsd;

    const prevAmazonUKTotalUSD = useMemo(() => {
        const prevTotalGBP = toNumberSafe(data?.previous_month_total_net_sales?.total);
        if (prevTotalGBP > 0) return prevTotalGBP * gbpToUsd;
        const { todayDay, daysInPrevMonth } = getRegionDayInfo(activeDateRegion);
        if (!todayDay || !daysInPrevMonth) return 0;
        return (prevAmazonMtdSalesUSD * daysInPrevMonth) / todayDay;
    }, [data?.previous_month_total_net_sales?.total, gbpToUsd, prevAmazonMtdSalesUSD]);


    const amazonUK_Gross_USD = useMemo(() => {
        const grossGBP = toNumberSafe(totals?.gross_sales);
        return grossGBP * gbpToUsd;
    }, [totals?.gross_sales, gbpToUsd]);



    const combinedGrossUSD = useMemo(() => {
        const shopifyUSD = toNumberSafe(shopifyDeriv?.netSales) * inrToUsd;
        return amazonUK_Gross_USD + shopifyUSD;
    }, [amazonUK_Gross_USD, shopifyDeriv?.netSales, inrToUsd]);

    const prevAmazonGrossUSD = useMemo(() => {
        return toNumberSafe(prev.grossSales) * gbpToUsd;
    }, [prev.grossSales, gbpToUsd]);

    const prevGlobalGrossUSD = useMemo(() => {
        const prevShopifyUSD = toNumberSafe(shopifyPrevDeriv?.netSales) * inrToUsd;
        return prevAmazonGrossUSD + prevShopifyUSD;
    }, [prevAmazonGrossUSD, shopifyPrevDeriv?.netSales, inrToUsd]);


    const fallbackTargetUSD = useMemo(() => {
        return prevAmazonUKTotalUSD > 0 ? prevAmazonUKTotalUSD : 0;
    }, [prevAmazonUKTotalUSD]);


    const prevShopifyTotalUSD = useMemo(() => {
        const prevINRTotal = toNumberSafe(shopifyPrevDeriv?.netSales);
        return prevINRTotal * inrToUsd;
    }, [shopifyPrevDeriv, inrToUsd]);

    const globalPrevTotalUSD = prevShopifyTotalUSD + prevAmazonUKTotalUSD;

    const chooseLastMonthTotal = (manualUSD: number, computedUSD: number) =>
        USE_MANUAL_LAST_MONTH && manualUSD > 0 ? manualUSD : computedUSD;

    const prorateToDate = (lastMonthTotalUSD: number) => {
        const { todayDay, daysInPrevMonth } = getRegionDayInfo(activeDateRegion);
        return daysInPrevMonth > 0 ? (lastMonthTotalUSD * todayDay) / daysInPrevMonth : 0;
    };

    // ---------- NET SALES (DISPLAY CURRENCY) ----------

    const amazonCurrNetDisp = useMemo(
        () => convertToDisplayCurrency(uk.netSalesGBP ?? 0, amazonDataCurrency),
        [uk.netSalesGBP, amazonDataCurrency, convertToDisplayCurrency]
    );

    const amazonPrevNetDisp = useMemo(
        () => convertToDisplayCurrency(prev.netSales ?? 0, amazonDataCurrency),
        [prev.netSales, convertToDisplayCurrency]
    );

    const globalCurrNetDisp = useMemo(() => {
        const amazon = amazonCurrNetDisp;
        const shopify = convertToDisplayCurrency(
            shopifyDeriv?.netSales ?? 0,
            "INR"
        );
        return amazon + shopify;
    }, [amazonCurrNetDisp, shopifyDeriv?.netSales, convertToDisplayCurrency]);

    const globalPrevNetDisp = useMemo(() => {
        const amazon = amazonPrevNetDisp;
        const shopify = convertToDisplayCurrency(
            shopifyPrevDeriv?.netSales ?? 0,
            "INR"
        );
        return amazon + shopify;
    }, [amazonPrevNetDisp, shopifyPrevDeriv?.netSales, convertToDisplayCurrency]);



    const regions = useMemo(() => {
        const userMonthlyTargetForRegion = toNumberSafe(
            targetSummaries[
                targetSummaryCountry as keyof typeof targetSummaries
            ]?.target_sales ?? 0
        );
        const monthlyBiPayload = comparisonPeriod === "last30" ? cachedMtdForRolling?.payload : liveBiPayload;
        const backendGlobalUkTargetUsd = toNumberSafe(
            monthlyBiPayload?.target_context?.country_split?.uk?.target_sales_usd ?? 0
        );
        const globalUkTargetUsd = backendGlobalUkTargetUsd > 0
            ? backendGlobalUkTargetUsd
            : toNumberSafe(targetSummaries.uk?.target_sales_usd ?? 0);
        const globalUsTargetUsd = toNumberSafe(targetSummaries.us?.target_sales_usd ?? 0);

        const globalPrevFullMonthSales =
            globalPrevFullMonthNetSalesDisp > 0
                ? globalPrevFullMonthNetSalesDisp
                : globalPrevNetDisp;

        const globalTarget = userMonthlyTargetForRegion;

        const global: RegionMetrics = {
            mtdUSD: globalCurrNetDisp,
            lastMonthToDateUSD: globalPrevNetDisp,
            lastMonthTotalUSD: globalPrevFullMonthSales,
            targetUSD: globalTarget,
            decTargetUSD: globalTarget,
        };

        const prevTargetSummaryForRegion =
            prevTargetSummaries[
            targetSummaryCountry as keyof typeof prevTargetSummaries
            ];

        const prevTargetSummaryNetSales = toNumberSafe(
            prevTargetSummaryForRegion?.net_sales_total ?? 0
        );

        const prevTargetSummaryNetSalesDisp =
            prevTargetSummaryNetSales > 0
                ? convertToDisplayCurrency(
                    prevTargetSummaryNetSales,
                    currencyForCountry(targetSummaryCountry)
                )
                : 0;

        const ukPrevFullMonthSales =
            prevTargetSummaryNetSalesDisp > 0
                ? prevTargetSummaryNetSalesDisp
                : mtdPrevFullMonthNetSalesDisp > 0
                    ? mtdPrevFullMonthNetSalesDisp
                    : amazonPrevNetDisp;

        const ukTarget =
            (platform === "global" ? globalUkTargetUsd : userMonthlyTargetForRegion) > 0
                ? (platform === "global" ? globalUkTargetUsd : userMonthlyTargetForRegion)
                : ukPrevFullMonthSales;

        const ukRegion: RegionMetrics = {
            mtdUSD: amazonCurrNetDisp,
            lastMonthToDateUSD: amazonPrevNetDisp, // prev MTD
            lastMonthTotalUSD: ukPrevFullMonthSales, // ✅ Dec/prev full-month SALES (as-is)
            targetUSD: ukTarget, // ✅ Target from userData
            decTargetUSD: ukTarget,
        };

        const usLastMonthTotal = chooseLastMonthTotal(MANUAL_LAST_MONTH_USD_US, 0);
        const usRegion: RegionMetrics = {
            mtdUSD: 0,
            lastMonthToDateUSD: prorateToDate(usLastMonthTotal),
            lastMonthTotalUSD: usLastMonthTotal,
            targetUSD: platform === "global" && globalUsTargetUsd > 0 ? globalUsTargetUsd : usLastMonthTotal,
            decTargetUSD: platform === "global" && globalUsTargetUsd > 0 ? globalUsTargetUsd : usLastMonthTotal,
        };

        const caLastMonthTotal = chooseLastMonthTotal(MANUAL_LAST_MONTH_USD_CA, 0);
        const caRegion: RegionMetrics = {
            mtdUSD: 0,
            lastMonthToDateUSD: prorateToDate(caLastMonthTotal),
            lastMonthTotalUSD: caLastMonthTotal,
            targetUSD: caLastMonthTotal,
            decTargetUSD: caLastMonthTotal,
        };

        return {
            Global: global,
            UK: ukRegion,
            US: usRegion,
            CA: caRegion,
        } as Record<RegionKey, RegionMetrics>;
    }, [
        globalCurrNetDisp,
        globalPrevNetDisp,
        amazonCurrNetDisp,
        amazonPrevNetDisp,
        mtdPrevFullMonthNetSalesDisp,
        globalPrevFullMonthNetSalesDisp,
        targetSummaries,
        liveBiPayload,
        comparisonPeriod,
        cachedMtdForRolling,
        platform,
        prevTargetSummaries,
        gbpToUsd,
        targetSummaryCountry,
        convertToDisplayCurrency,
        chooseLastMonthTotal,
        prorateToDate,
    ]);



    const amazonTabs = useMemo<RegionKey[]>(() => {
        const tabs: RegionKey[] = [];
        (["UK", "US", "CA"] as RegionKey[]).forEach((key) => {
            const r = regions[key];
            if (!r) return;
            if (r.mtdUSD || r.lastMonthToDateUSD || r.lastMonthTotalUSD || r.targetUSD) tabs.push(key);
        });
        return tabs;
    }, [regions]);

    useEffect(() => {
        if (amazonTabs.length && !amazonTabs.includes(amazonRegion)) setAmazonRegion(amazonTabs[0]);
    }, [amazonTabs, amazonRegion]);

    const graphRegions = useMemo<RegionKey[]>(() => {
        const list: RegionKey[] = ["Global"];
        (["UK", "US", "CA"] as RegionKey[]).forEach((key) => {
            const r = regions[key];
            if (!r) return;
            if (r.mtdUSD || r.lastMonthToDateUSD || r.lastMonthTotalUSD || r.targetUSD) list.push(key);
        });
        return list;
    }, [regions]);

    useEffect(() => {
        if (!graphRegions.includes(graphRegion)) setGraphRegion("Global");
    }, [graphRegions, graphRegion]);

    const onlyAmazon = amazonIntegrated && !shopifyIntegrated;
    const onlyShopify = shopifyIntegrated && !amazonIntegrated;

    const buildMarketplaceFinancials = useCallback((period: ComparisonPeriod, biPayload: typeof liveBiPayload) => {
        if (!selectedMarketplace) return null;

        const isLast30 = period === "last30";
        const source = isLast30 ? biPayload : data;
        const currency = isLast30 ? currencyForCountry(selectedMarketplace) : "USD";
        const currentRows = source?.[`skuwise_items_${selectedMarketplace}`];
        const previousRows = isLast30
            ? source?.[`previous_skuwise_items_${selectedMarketplace}`]
            : previousSkuwiseGlobalData?.[`skuwise_items_${selectedMarketplace}`];

        const moneyFields = [
            "asp", "gross_sales", "gross_sales_per_unit", "refund_sales", "net_sales",
            "previous_net_sales", "net_sales_delta", "net_sales_per_unit", "promotional_rebates",
            "cogs", "fba_fees", "selling_fees", "amazon_fees", "marketplace_fees",
            "ads_spend", "total_ads", "advertising_total", "advertising_total_final",
            "advertising_fees", "cost_of_advertisement", "total_advertising_cost",
            "product_spend", "sponsored_product", "Sponsored_Product",
            "display_spend", "sponsored_display", "Sponsored_Display", "brand_spend",
            "sponsored_brand", "display_brand", "Display_brand", "Sponsored_Brand",
            "cm2_profit", "total_cm2_profit", "profit", "cm1_profit", "cm1_profit_per_unit",
            "unit_wise_profitability", "cm2_profit_per_unit", "tax", "net_taxes", "credits",
            "net_credits", "tax_and_credits", "other_transactions", "other_transaction_fees",
            "misc_transaction", "misc_transactions", "platform_fee", "platformfeenew",
            "platform_fee_inventory_storage", "lost_total", "other", "dealsvouchar_ads",
            "current_net_reimbursement", "debt_payment", "disbursement", "placement_fee",
            "placement_fees", "shipment_fees", "shipping_charges", "customs_fee", "customs_fees",
            "storage_fee", "storage_fees", "short_term_storage_fee", "long_term_storage_fee", "awd_storage_fee",
            "platform_management_fees", "other_adjustment", "fba_disposal",
        ];
        const convertRows = (rows: unknown) => Array.isArray(rows)
            ? rows.map((row) => {
                const sourceCurrency: CurrencyCode = row.currency === "USD" ? "USD" : currency;
                const result = { ...row, country: selectedMarketplace, currency: displayCurrency };
                for (const field of moneyFields) {
                    if (row[field] != null) result[field] = convertToDisplayCurrency(toNumber(row[field]), sourceCurrency);
                }
                return result;
            })
            : [];

        return {
            current: convertRows(currentRows),
            previous: convertRows(previousRows),
        };
    }, [selectedMarketplace, data, previousSkuwiseGlobalData, convertToDisplayCurrency, displayCurrency]);

    const marketplaceFinancials = useMemo(
        () => buildMarketplaceFinancials(comparisonPeriod, liveBiPayload),
        [buildMarketplaceFinancials, comparisonPeriod, liveBiPayload]
    );

    const pnlMarketplaceFinancials = pnlMarketplace ? marketplaceFinancials : null;

    const marketplaceCardMetrics = useMemo(() => {
        if (shouldShowDummyUi || (!selectedMarketplace && comparisonPeriod !== "last30")) return {};
        if (comparisonPeriod !== "last30") {
            if (biSelectedRangeTotals) {
                const { current, previous, deltas } = biSelectedRangeTotals;
                return {
                    units: { current: current.units, previous: previous.units, change_percentage: deltas.units },
                    asp: { current: current.netSalesPerUnit, previous: previous.netSalesPerUnit, change_percentage: deltas.asp },
                    gross_sales: { current: current.grossSales, previous: previous.grossSales, current_per_unit: current.grossSalesPerUnit, previous_per_unit: previous.grossSalesPerUnit, change_percentage: deltas.grossSales },
                    net_sales: { current: current.netSales, previous: previous.netSales, current_per_unit: current.netSalesPerUnit, previous_per_unit: previous.netSalesPerUnit, change_percentage: deltas.netSales },
                    cost_of_ads: { current: current.advertising, previous: previous.advertising, current_per_unit: current.advertisingPerUnit, previous_per_unit: previous.advertisingPerUnit, change_percentage: deltas.advertising },
                    tacos: { current: current.tacos, previous: previous.tacos },
                    cm2_profit: { current: current.cm2Profit, previous: previous.cm2Profit, current_percentage: current.cm2Margin, previous_percentage: previous.cm2Margin, change_percentage: deltas.cm2Profit },
                    promotions: { current: current.promotions, previous: previous.promotions, current_percentage: current.promotionsPct, previous_percentage: previous.promotionsPct, change_percentage: deltas.promotions },
                };
            }
            return selectedMarketplace ? data?.dashboard_card_metrics_by_country?.[selectedMarketplace] ?? {} : {};
        }

        const buildPeriodMetrics = (rows: any[]) => {
            const total = findSkuwiseTotalRow(rows) ?? {};
            const units = toNumber(total.total_quantity ?? total.net_quantity ?? total.quantity);
            const netSales = toNumber(total.net_sales);
            const ads = calculateTotalAdvertisingCost(total);
            const cm2 = toNumber(total.total_cm2_profit ?? total.cm2_profit);
            const promotions = toNumber(total.promotional_rebates);
            const tacos = calculateTacos(total);
            return {
                units: { value: units },
                asp: { value: toNumber(total.asp) },
                gross_sales: { value: toNumber(total.gross_sales) },
                net_sales: { value: netSales },
                cost_of_ads: { value: ads },
                tacos: { value: tacos },
                cm2_profit: {
                    value: cm2,
                    percentage: netSales ? cm2 / netSales * 100 : 0,
                },
                promotions: { value: Math.abs(promotions), percentage: toNumber(total.promotional_rebates_percentage) },
            };
        };

        const current = buildPeriodMetrics(marketplaceFinancials?.current ?? (platform === "global"
            ? liveBiPayload?.skuwise_items_global : liveBiPayload?.skuwise_items) ?? []);
        const previous = buildPeriodMetrics(marketplaceFinancials?.previous ?? (platform === "global"
            ? liveBiPayload?.previous_skuwise_items_global : liveBiPayload?.previous_skuwise_items) ?? []);
        return Object.fromEntries(Object.entries(current).map(([key, metric]) => {
            const prev = previous[key as keyof typeof previous];
            return [key, {
                current: metric.value,
                previous: prev.value,
                change_percentage: key === "tacos" ? undefined : safeDeltaPct(metric.value, prev.value),
                current_per_unit: current.units.value ? metric.value / current.units.value : 0,
                previous_per_unit: previous.units.value ? prev.value / previous.units.value : 0,
                current_percentage: "percentage" in metric ? metric.percentage : undefined,
                previous_percentage: "percentage" in prev ? prev.percentage : undefined,
            }];
        }));
    }, [selectedMarketplace, shouldShowDummyUi, comparisonPeriod, data, liveBiPayload, marketplaceFinancials, biSelectedRangeTotals, platform, biSourceCurrency, convertToDisplayCurrency]);

    const buildMonthlySkuwiseRows = useCallback((
        period: ComparisonPeriod,
        biPayload: typeof liveBiPayload,
        marketplaceRows: typeof pnlMarketplaceFinancials,
        allowMtdFallback = true
    ): MonthlySkuwiseRow[] => {
        const last30SkuwiseItems = period === "last30"
            ? (platform === "global"
                ? biPayload?.skuwise_items_global ?? biPayload?.skuwise_items
                : biPayload?.skuwise_items)
            : null;
        const items = marketplaceRows?.current ?? (Array.isArray(last30SkuwiseItems)
            ? last30SkuwiseItems
            : period === "last30" && !allowMtdFallback
                ? []
                : platform === "global"
                    ? (data as any)?.skuwise_items_global ?? []
                    : (data as any)?.skuwise_items ?? []);

        if (!Array.isArray(items)) return [];

        const body =
            platform === "global" && !pnlMarketplace
                ? items.filter((r: any) => {
                    const sku = String(r?.sku || "").toUpperCase();
                    const name = String(r?.product_name || "").trim().toLowerCase();

                    return (
                        sku !== "GRAND_TOTAL" && sku !== "TOTAL" &&
                        name !== "grand total" &&
                        name !== "total"
                    );
                })
                : items.filter((r: any) => {
                    const sku = String(r?.sku || "").toUpperCase();
                    const name = String(r?.product_name || "").trim().toLowerCase();
                    return r?.sku && sku !== "GRAND_TOTAL" && sku !== "TOTAL" && name !== "total" && name !== "grand total";
                });

        const total = items.find((r: any) => {
            const sku = String(r?.sku || "").toUpperCase();
            const name = String(r?.product_name || "").trim().toLowerCase();

            return sku === "GRAND_TOTAL" || sku === "TOTAL" || name === "grand total" || name === "total";
        });

        const previousSkuwiseItems = marketplaceRows?.previous ?? (period === "last30"
            ? (platform === "global"
                ? biPayload?.previous_skuwise_items_global ?? []
                : biPayload?.previous_skuwise_items ?? [])
            : []);
        const previousBySku = new Map<string, any>(
            (Array.isArray(previousSkuwiseItems) ? previousSkuwiseItems : [])
                .filter((row: any) => row?.sku || row?.product_name)
                .map((row: any) => [String(row.sku || row.product_name).trim().toUpperCase(), row])
        );
        const actionRows = !pnlMarketplace && Array.isArray(biPayload?.all_action_rows) ? biPayload.all_action_rows : [];
        const alignedTotals = pnlMarketplace ? null : biPayload?.aligned_totals;
        const actionBySku = new Map<string, any>(
            actionRows.filter((row: any) => row?.sku)
                .map((row: any) => [String(row.sku).trim().toUpperCase(), row])
        );
        const actionByProduct = new Map<string, any>(
            actionRows.filter((row: any) => row?.product_name)
                .map((row: any) => [String(row.product_name).trim().toUpperCase(), row])
        );

        const mapRow = (r: any, idx?: number, isTotal = false): MonthlySkuwiseRow => {
            const skuKey = String(r.sku || r.product_name || "").trim().toUpperCase();
            const previousRow = previousBySku.get(skuKey);
            const actionRow = actionBySku.get(skuKey);
            const cm2ActionRow = actionRow ?? (platform === "global"
                ? actionByProduct.get(String(r.product_name ?? "").trim().toUpperCase())
                : undefined);
            const useComparisonRows = period === "last30" || Boolean(pnlMarketplace);
            const previousCm2PerUnit = useComparisonRows
                ? previousRow?.cm2_profit_per_unit ?? previousRow?.cm2_profit_unit
                : r.cm2_profit_per_unit_prev ?? cm2ActionRow?.cm2_profit_per_unit_prev;
            const previousNetQuantity = previousRow?.total_quantity ?? previousRow?.net_quantity;
            const previousUnits = useComparisonRows
                ? previousNetQuantity ?? previousRow?.quantity
                : r.quantity_prev ?? cm2ActionRow?.quantity_prev;
            const resolvedProductName = [
                r.product_name,
                previousRow?.product_name,
                actionRow?.product_name,
            ].find((value) => !isMissingDisplayName(value));
            const previousNetSales =
                r.previous_net_sales ?? actionRow?.net_sales_prev ?? previousRow?.net_sales;
            const backendNetSalesDeltaPct =
                r.net_sales_delta_percentage ??
                actionRow?.["Net Sales Growth (%)"]?.value ??
                actionRow?.net_sales_growth_pct ??
                safeDeltaPct(r.net_sales, previousNetSales);
            const netSalesDelta =
                r.net_sales_delta ??
                actionRow?.net_sales_delta ??
                (previousNetSales == null
                    ? undefined
                    : Number(r.net_sales ?? 0) - Number(previousNetSales));
            const rawTax = Number(r.net_taxes ?? r.tax ?? 0);
            const tax = pnlCountryName === "uk" ? Math.abs(rawTax) : rawTax;
            const credits = Number(r.credits ?? r.net_credits ?? 0);
            const miscTransaction = Number(r.misc_transaction ?? r.misc_transactions ?? 0);

            const taxAndCredits = Number(
                r.other_transactions ??
                r.other_transaction_fees ??
                r.tax_and_credits ??
                tax + credits
            );

            return {
                ...r,
                sno: isTotal ? undefined : (idx ?? 0) + 1,
                sku: String(r.sku ?? ""),
                product_name: getSkuwiseDisplayProductName({ ...r, product_name: resolvedProductName }),
                ad_type: String(r.ad_type ?? r.adType ?? r.ad_types ?? r.adTypes ?? ""),

                quantity: Number(r.quantity ?? 0),

                return_quantity: Number(
                    r.return_quantity ??
                    r.returns_quantity ??
                    r.return_qty ??
                    r.refund_quantity ??
                    0
                ),

                total_quantity: Number(
                    r.total_quantity ??
                    r.net_quantity ??
                    (
                        Number(r.quantity ?? 0) -
                        Number(r.return_quantity ?? r.returns_quantity ?? r.return_qty ?? 0)
                    )
                ),
                previous_net_quantity: previousNetQuantity == null ? undefined : Number(previousNetQuantity),
                current_net_reimbursement: Number(r.current_net_reimbursement ?? 0),
                debt_payment: Number(r.debt_payment ?? 0),
                disbursement: Number(r.disbursement ?? 0),
                asp: Number(r.asp ?? 0),
                previous_asp: previousRow?.asp == null ? undefined : Number(previousRow.asp),
                gross_sales: Number(r.gross_sales ?? 0),
                refund_sales: Number(r.refund_sales ?? 0),
                net_sales_tax_and_credits: Number(r.tax_and_credits ?? 0),
                net_sales: Number(r.net_sales ?? 0),
                previous_net_sales: previousNetSales,
                net_sales_delta: netSalesDelta,
                net_sales_delta_percentage: backendNetSalesDeltaPct ?? null,

                promotional_rebates: Number(r.promotional_rebates ?? 0),
                promotional_rebates_percentage: Number(r.promotional_rebates_percentage ?? 0),

                cogs: Number(r.cogs ?? 0),
                fba_fees: Number(r.fba_fees ?? 0),
                selling_fees: Number(r.selling_fees ?? 0),
                amazon_fee_percentage: toNumber(r.amazon_fee_percentage),
                ads_spend: Number(r.ads_spend ?? actionRow?.ads_spend_curr ?? actionRow?.ads_spend ?? (isTotal ? alignedTotals?.total_current_advertising : 0) ?? 0),
                acos: Number(r.acos ?? actionRow?.ads_acos_curr ?? actionRow?.acos_curr ?? 0),
                cm2_profit: Number(r.cm2_profit ?? actionRow?.cm2_profit_curr ?? (isTotal ? alignedTotals?.total_current_profit_cm2 : 0) ?? 0),
                cm2_profit_growth_pct:
                    r.cm2_profit_growth_pct === undefined ||
                        r.cm2_profit_growth_pct === null
                        ? actionRow?.cm2_profit_growth_pct == null ? undefined : Number(actionRow.cm2_profit_growth_pct)
                        : Number(r.cm2_profit_growth_pct),

                tax,
                credits,
                tax_and_credits: taxAndCredits,
                net_taxes: tax,
                other_transactions: taxAndCredits,
                misc_transaction: miscTransaction,

                cm1_profit_per: Number(r.cm1_profit_per ?? actionRow?.profit_pct_curr ?? 0),
                cm1_profit_per_unit: Number(r.cm1_profit_per_unit ?? actionRow?.unit_wise_profitability_curr ?? r.unit_wise_profitability ?? 0),
                cm2_profit_per: Number(r.cm2_profit_per ?? actionRow?.cm2_margin_curr ?? 0),
                cm2_profit_per_unit: Number(r.cm2_profit_per_unit ?? r.cm2_profit_unit ??
                    (useComparisonRows ? undefined : cm2ActionRow?.cm2_profit_per_unit_curr) ?? 0),
                cm2_profit_per_unit_prev: previousUnits != null && Number(previousUnits) === 0
                    ? null
                    : previousCm2PerUnit == null ? undefined : Number(previousCm2PerUnit),
                profit: Number(r.profit ?? actionRow?.profit_curr ?? 0),

                platform_fee: Number(r.platform_fee ?? 0),
                platform_fee_inventory_storage: Number(r.platform_fee_inventory_storage ?? 0),
                lost_total: Number(r.lost_total ?? 0),
                other: Number(r.other ?? 0),

                product_spend: Number(
                    r.product_spend ??
                    r.sponsored_product ??
                    r.Sponsored_Product ??
                    0
                ),

                display_spend: Number(
                    r.display_spend ??
                    r.sponsored_display ??
                    r.Sponsored_Display ??
                    0
                ),

                brand_spend: Number(
                    r.brand_spend ??
                    r.display_brand ??
                    r.Display_brand ??
                    r.sponsored_brand ??
                    r.Sponsored_Brand ??
                    0
                ),
                dealsvouchar_ads: Number(r.dealsvouchar_ads ?? 0),
                platformfeenew: Number(r.platformfeenew ?? 0),

                isTotal,
            };
        };

        const mapped = body.map((r: any, idx: number) => mapRow(r, idx, false));
        if (total) {
            const totalRow = mapRow(total, undefined, true);
            mapped.push(totalRow);
        }
        return mapped;
    }, [pnlCountryName, pnlMarketplace, data, platform]);

    const monthlySkuwiseRows = useMemo(
        () => buildMonthlySkuwiseRows(comparisonPeriod, liveBiPayload, pnlMarketplaceFinancials),
        [buildMonthlySkuwiseRows, comparisonPeriod, liveBiPayload, pnlMarketplaceFinancials]
    );


    const PRODUCTWISE_MONEY_KEYS: ProductwiseMoneyKey[] = [
        "asp",
        "gross_sales",
        "refund_sales",
        "net_sales",
        "promotional_rebates",
        "promotional_rebates_percentage",
        "net_taxes",
        "other_transactions",
        "cogs",
        "fba_fees",
        "selling_fees",
        "ads_spend",
        "cm2_profit",
        "tax",
        "credits",
        "tax_and_credits",
        "cm1_profit_per_unit",
        "cm2_profit_per_unit",
        "profit",
        "platform_fee",
        "platform_fee_inventory_storage",
        "lost_total",
        "other",
        "product_spend",
        "display_spend",
        "brand_spend",
        "dealsvouchar_ads",
        "platformfeenew",
        "debt_payment",
        "disbursement",
    ];

    const normalizeProductwiseRow = (raw: any): MonthlySkuwiseRow => {
        const rawTax = toNumberSafe(raw?.tax ?? raw?.net_taxes);
        const tax = countryName === "uk" ? Math.abs(rawTax) : rawTax;
        const credits = toNumberSafe(raw?.credits ?? raw?.net_credits);
        const miscTransaction = toNumberSafe(raw?.misc_transaction ?? raw?.misc_transactions);

        const taxAndCredits = toNumberSafe(
            raw?.tax_and_credits ??
            raw?.taxes_and_credits ??
            raw?.tex_and_credits ??
            tax + credits
        );
        const otherTransactions = toNumberSafe(
            raw?.other_transactions ??
            raw?.other_transaction_fees ??
            taxAndCredits
        );

        // ✅ Add this here, before return
        const productSpend = toNumberSafe(
            raw?.product_spend ??
            raw?.sponsored_product ??
            raw?.Sponsored_Product ??
            0
        );

        const displaySpend = toNumberSafe(
            raw?.display_spend ??
            raw?.sponsored_display ??
            raw?.Sponsored_Display ??
            0
        );

        const brandSpend = toNumberSafe(
            raw?.brand_spend ??
            raw?.display_brand ??
            raw?.Display_brand ??
            raw?.sponsored_brand ??
            raw?.Sponsored_Brand ??
            0
        );

        return {
            ...raw,

            quantity: toNumberSafe(raw?.quantity),

            return_quantity: toNumberSafe(
                raw?.return_quantity ??
                raw?.returns_quantity ??
                raw?.return_qty
            ),

            total_quantity: toNumberSafe(
                raw?.total_quantity ??
                raw?.net_quantity ??
                (
                    toNumberSafe(raw?.quantity) -
                    toNumberSafe(raw?.return_quantity ?? raw?.returns_quantity ?? raw?.return_qty)
                )
            ),

            asp: toNumberSafe(raw?.asp),
            gross_sales: toNumberSafe(raw?.gross_sales),
            refund_sales: toNumberSafe(raw?.refund_sales),
            net_sales_tax_and_credits: taxAndCredits,
            net_sales: toNumberSafe(raw?.net_sales),

            promotional_rebates: toNumberSafe(raw?.promotional_rebates),
            promotional_rebates_percentage: toNumberSafe(raw?.promotional_rebates_percentage),

            tax,
            credits,
            tax_and_credits: taxAndCredits,
            net_taxes: tax,
            other_transactions: otherTransactions,
            misc_transaction: miscTransaction,

            cogs: toNumberSafe(raw?.cogs),
            fba_fees: toNumberSafe(raw?.fba_fees),
            selling_fees: toNumberSafe(raw?.selling_fees),

            product_spend: productSpend,
            display_spend: displaySpend,
            brand_spend: brandSpend,

            // ✅ Total Ads = SP + SD + SB
            ads_spend: productSpend + displaySpend + brandSpend,

            acos: toNumberSafe(raw?.acos),
            cm2_profit: toNumberSafe(raw?.cm2_profit),
            cm1_profit_per: toNumberSafe(raw?.cm1_profit_per),
            cm1_profit_per_unit: toNumberSafe(raw?.cm1_profit_per_unit),
            cm2_profit_per: toNumberSafe(raw?.cm2_profit_per),
            cm2_profit_per_unit: toNumberSafe(raw?.cm2_profit_per_unit),
            profit: toNumberSafe(raw?.profit),

            platform_fee: toNumberSafe(raw?.platform_fee),
            platform_fee_inventory_storage: toNumberSafe(raw?.platform_fee_inventory_storage),
            lost_total: toNumberSafe(raw?.lost_total),
            other: toNumberSafe(raw?.other),

            dealsvouchar_ads: toNumberSafe(raw?.dealsvouchar_ads),
            platformfeenew: toNumberSafe(raw?.platformfeenew),
        };
    };

    const convertProductwiseRowToUsd = (
        rawRow: MonthlySkuwiseRow,
        country: "uk" | "us"
    ): MonthlySkuwiseRow => {
        const row = normalizeProductwiseRow(rawRow);
        const fx = country === "uk" ? gbpToUsd : 1;

        const converted: MonthlySkuwiseRow = {
            ...row,
            quantity: toNumberSafe(row.quantity),
            return_quantity: toNumberSafe(row.return_quantity),
            total_quantity: toNumberSafe(
                row.total_quantity ??
                (toNumberSafe(row.quantity) - toNumberSafe(row.return_quantity))
            ),
        };

        PRODUCTWISE_MONEY_KEYS.forEach((key) => {
            (converted as any)[key] = toNumberSafe((row as any)[key]) * fx;
        });

        converted.tax = toNumberSafe(row.tax) * fx;
        converted.credits = toNumberSafe(row.credits) * fx;
        converted.net_taxes = toNumberSafe(row.net_taxes ?? row.tax) * fx;

        converted.tax_and_credits = toNumberSafe(row.tax_and_credits) * fx;
        converted.other_transactions = toNumberSafe(row.other_transactions) * fx;

        return converted;
    };

    const mergeProductwiseRowsGlobal = (
        ukRows: MonthlySkuwiseRow[] = [],
        usRows: MonthlySkuwiseRow[] = []
    ): MonthlySkuwiseRow[] => {
        const map = new Map<string, MonthlySkuwiseRow>();

        const addRows = (rows: MonthlySkuwiseRow[], country: "uk" | "us") => {
            rows
                .filter((r) => !r?.isTotal && !r?.isOthers)
                .forEach((raw) => {
                    const row = convertProductwiseRowToUsd(raw, country);
                    const key = String(row.sku || row.product_name || "").trim();

                    if (!key) return;

                    const existing = map.get(key);

                    if (!existing) {
                        map.set(key, {
                            ...row,
                            amazon_fee_percentage: row.amazon_fee_percentage ?? calculateAmazonFeesPercentage(row),
                            sno: map.size + 1,
                        });
                        return;
                    }

                    const quantity =
                        toNumberSafe(existing.quantity) + toNumberSafe(row.quantity);

                    const merged: MonthlySkuwiseRow = {
                        ...existing,
                        quantity,
                        product_name: existing.product_name || row.product_name,
                        ad_type: existing.ad_type || row.ad_type,
                    };

                    PRODUCTWISE_MONEY_KEYS.forEach((moneyKey) => {
                        if (moneyKey === "asp") return;

                        (merged as any)[moneyKey] =
                            toNumberSafe((existing as any)[moneyKey]) +
                            toNumberSafe((row as any)[moneyKey]);
                    });

                    const existingAsp = toNumberSafe(existing.asp);
                    const rowAsp = toNumberSafe(row.asp);
                    const aspValues = [existingAsp, rowAsp].filter((v) => v > 0);

                    merged.asp =
                        aspValues.length > 0
                            ? aspValues.reduce((s, v) => s + v, 0) / aspValues.length
                            : 0;

                    merged.tax =
                        toNumberSafe(existing.tax) + toNumberSafe(row.tax);

                    merged.credits =
                        toNumberSafe(existing.credits) + toNumberSafe(row.credits);
                    merged.net_taxes =
                        toNumberSafe(existing.net_taxes) + toNumberSafe(row.net_taxes);

                    merged.tax_and_credits =
                        toNumberSafe(existing.tax_and_credits) + toNumberSafe(row.tax_and_credits);

                    merged.other_transactions =
                        toNumberSafe(existing.other_transactions) + toNumberSafe(row.other_transactions);

                    merged.acos =
                        toNumberSafe(merged.net_sales) > 0
                            ? (Math.abs(toNumberSafe(merged.ads_spend)) /
                                Math.abs(toNumberSafe(merged.net_sales))) * 100
                            : 0;

                    merged.cm1_profit_per =
                        toNumberSafe(merged.net_sales) > 0
                            ? (toNumberSafe(merged.profit) / toNumberSafe(merged.net_sales)) * 100
                            : 0;

                    merged.cm1_profit_per_unit =
                        quantity > 0 ? toNumberSafe(merged.profit) / quantity : 0;

                    merged.cm2_profit_per =
                        toNumberSafe(merged.net_sales) > 0
                            ? (toNumberSafe(merged.cm2_profit) / toNumberSafe(merged.net_sales)) * 100
                            : 0;

                    merged.amazon_fee_percentage = calculateAmazonFeesPercentage(merged);

                    merged.cm2_profit_per_unit =
                        quantity > 0 ? toNumberSafe(merged.cm2_profit) / quantity : 0;

                    map.set(key, merged);
                });
        };

        addRows(ukRows, "uk");
        addRows(usRows, "us");

        const rows = Array.from(map.values()).map((row, idx) => ({
            ...row,
            sno: idx + 1,
        }));

        const totalQuantity = rows.reduce((s, r) => s + toNumberSafe(r.quantity), 0);
        const totalNetSales = rows.reduce((s, r) => s + toNumberSafe(r.net_sales), 0);
        const totalProfit = rows.reduce((s, r) => s + toNumberSafe(r.profit), 0);
        const totalCm2Profit = rows.reduce((s, r) => s + toNumberSafe(r.cm2_profit), 0);
        const totalAdsSpend = rows.reduce((s, r) => s + toNumberSafe(r.ads_spend), 0);
        const totalTax = rows.reduce((s, r) => s + toNumberSafe(r.tax), 0);
        const totalCredits = rows.reduce((s, r) => s + toNumberSafe(r.credits), 0);
        const totalMiscTransaction = rows.reduce(
            (s, r) => s + toNumberSafe(r.misc_transaction),
            0
        );
        const totalTaxAndCredits = rows.reduce(
            (s, r) => s + toNumberSafe(r.tax_and_credits),
            0
        );

        const totalAspValues = rows
            .map((r) => toNumberSafe(r.asp))
            .filter((v) => v > 0);

        const totalRow: MonthlySkuwiseRow = {
            sno: undefined,
            sku: "GRAND_TOTAL",
            product_name: "Grand Total",
            quantity: totalQuantity,

            return_quantity: rows.reduce(
                (s, r) => s + toNumberSafe(r.return_quantity),
                0
            ),

            total_quantity: rows.reduce(
                (s, r) =>
                    s +
                    toNumberSafe(
                        r.total_quantity ??
                        (toNumberSafe(r.quantity) - toNumberSafe(r.return_quantity))
                    ),
                0
            ),

            asp:
                totalAspValues.length > 0
                    ? totalAspValues.reduce((s, v) => s + v, 0) / totalAspValues.length
                    : 0,
            net_sales: totalNetSales,
            cogs: rows.reduce((s, r) => s + toNumberSafe(r.cogs), 0),
            fba_fees: rows.reduce((s, r) => s + toNumberSafe(r.fba_fees), 0),
            selling_fees: rows.reduce((s, r) => s + toNumberSafe(r.selling_fees), 0),
            ads_spend: totalAdsSpend,
            acos:
                totalNetSales > 0
                    ? (Math.abs(totalAdsSpend) / Math.abs(totalNetSales)) * 100
                    : 0,
            cm2_profit: totalCm2Profit,

            tax: totalTax,
            credits: totalCredits,
            tax_and_credits: totalTaxAndCredits,
            net_taxes: totalTax,
            other_transactions: totalTaxAndCredits,
            misc_transaction: totalMiscTransaction,

            cm1_profit_per:
                totalNetSales > 0 ? (totalProfit / totalNetSales) * 100 : 0,
            cm1_profit_per_unit:
                totalQuantity > 0 ? totalProfit / totalQuantity : 0,
            cm2_profit_per:
                totalNetSales > 0 ? (totalCm2Profit / totalNetSales) * 100 : 0,
            cm2_profit_per_unit:
                totalQuantity > 0 ? totalCm2Profit / totalQuantity : 0,
            profit: totalProfit,

            platform_fee: rows.reduce((s, r) => s + toNumberSafe(r.platform_fee), 0),
            platform_fee_inventory_storage: rows.reduce(
                (s, r) => s + toNumberSafe(r.platform_fee_inventory_storage),
                0
            ),
            lost_total: rows.reduce((s, r) => s + toNumberSafe(r.lost_total), 0),
            other: rows.reduce((s, r) => s + toNumberSafe(r.other), 0),
            product_spend: rows.reduce((s, r) => s + toNumberSafe(r.product_spend), 0),
            display_spend: rows.reduce((s, r) => s + toNumberSafe(r.display_spend), 0),
            brand_spend: rows.reduce((s, r) => s + toNumberSafe(r.brand_spend), 0),
            dealsvouchar_ads: rows.reduce((s, r) => s + toNumberSafe(r.dealsvouchar_ads), 0),
            platformfeenew: rows.reduce((s, r) => s + toNumberSafe(r.platformfeenew), 0),

            isTotal: true,
        };

        totalRow.amazon_fee_percentage = calculateAmazonFeesPercentage(totalRow);
        return [...rows, totalRow];
    };

    const monthlySkuwiseRowsDisplay = useMemo<MonthlySkuwiseRow[]>(() => {
        return (monthlySkuwiseRows || []).map((row: any) => ({
            ...row,
            product_name:
                row?.isTotal ||
                    String(row?.sku || "").toUpperCase() === "GRAND_TOTAL" ||
                    String(row?.product_name || "").trim().toLowerCase() === "grand total"
                    ? "Total"
                    : getSkuwiseDisplayProductName(row),
        }));
    }, [monthlySkuwiseRows]);

    const grandTotalRowDisplay = useMemo(() => {
        return (
            monthlySkuwiseRowsDisplay.find((item: any) => item.sku === "GRAND_TOTAL") ??
            monthlySkuwiseRowsDisplay.find((item: any) => item.isTotal) ??
            monthlySkuwiseRowsDisplay.find((item: any) =>
                ["grand total", "total"].includes(
                    String(item.product_name || "").trim().toLowerCase()
                )
            ) ??
            null
        );
    }, [monthlySkuwiseRowsDisplay]);

    // Source the country dashboard's sales cards from the same selected-period
    // total row as the P&L breakdown, so MTD and Last 30 days stay in sync.
    const productwiseCardTotals = useMemo(() => {
        if (!grandTotalRowDisplay) return null;
        const row = grandTotalRowDisplay as any;
        return {
            asp: toNumberSafe(row.asp),
            grossSales: toNumberSafe(row.gross_sales),
            grossSalesPerUnit: row.gross_sales_per_unit == null ? null : toNumberSafe(row.gross_sales_per_unit),
            netSales: toNumberSafe(row.net_sales),
            netSalesPerUnit: row.net_sales_per_unit == null ? null : toNumberSafe(row.net_sales_per_unit),
        };
    }, [grandTotalRowDisplay]);

    const marketplaceFeesFromTable = useMemo(() => {
        const fba = Number(grandTotalRowDisplay?.fba_fees ?? 0);
        const selling = Number(grandTotalRowDisplay?.selling_fees ?? 0);
        return Math.abs(fba + selling);
    }, [grandTotalRowDisplay]);

    const getProductwiseOtherTransactionsTotal = useCallback(
        (row: Partial<MonthlySkuwiseRow>) => {
            const fallback = toNumber(
                (row as any).other_transactions ??
                (row as any).other_transaction_fees ??
                (row as any).tax_and_credits
            );

            if (!isUsPnlSkuLayout) return fallback;

            const computed =
                toNumber((row as any).credits ?? (row as any).net_credits) +
                toNumber((row as any).misc_transaction ?? (row as any).misc_transactions) -
                Math.abs(toNumber((row as any).tax ?? (row as any).net_taxes));

            return computed !== 0 || fallback === 0 ? computed : fallback;
        },
        [isUsPnlSkuLayout]
    );

    const grandTotalRowRaw = useMemo<GrandTotalSkuwiseRow | null>(() => {
        return (
            monthlySkuwiseRows.find((item: any) => item.sku === "GRAND_TOTAL") ??
            monthlySkuwiseRows.find((item: any) => item.isTotal) ??
            monthlySkuwiseRows.find((item: any) =>
                ["grand total", "total"].includes(
                    String(item.product_name || "").trim().toLowerCase()
                )
            ) ??
            null
        );
    }, [monthlySkuwiseRows]);

    const getNetUnits = (row: any) =>
        toNumber(
            row?.total_quantity ??
            row?.net_quantity ??
            (
                toNumber(row?.quantity) -
                toNumber(row?.return_quantity ?? row?.returns_quantity ?? row?.return_qty)
            )
        );

    const mtdUnitsCurrent = useMemo(() => {
        return toNumber(backendDashboardMetric("units").current);
    }, [backendDashboardMetric]);

    const mtdUnitsPrevious = useMemo(() => {
        return toNumber(backendDashboardMetric("units").previous);
    }, [backendDashboardMetric]);

    const mtdUnitsDelta = toNumber(backendDashboardMetric("units").change_percentage);

    const plSummaryTotals = useMemo<PlSummaryTotals>(() => {
        if (pnlMarketplaceFinancials) {
            return computePlSummaryTotalsFromSkuwise(pnlMarketplaceFinancials.current);
        }

        const isLast30Days = comparisonPeriod === "last30";
        return computePlSummaryTotals(
            isLast30Days ? liveBiPayload : data,
            monthlySkuwiseRows,
            platform,
            isLast30Days
        );
    }, [pnlMarketplaceFinancials, data, liveBiPayload, monthlySkuwiseRows, platform, comparisonPeriod]);

    const pnlLast30Totals = comparisonPeriod === "last30" && !pnlMarketplace
        ? liveBiPayload?.last30_totals
        : null;
    const totalRowCm2Profit = useMemo(() => {
        // Last 30 days has a dedicated account total. aligned_totals is for
        // the aligned comparison window and can include a different CM2 value.
        if (pnlLast30Totals?.total_cm2_profit != null) {
            return convertToDisplayCurrency(
                toNumber(pnlLast30Totals.total_cm2_profit),
                biSourceCurrency
            );
        }

        return toNumber(
            grandTotalRowRaw?.total_cm2_profit ??
            grandTotalRowDisplay?.total_cm2_profit ??
            plSummaryTotals.cm2_profit ??
            grandTotalRowRaw?.cm2_profit ??
            grandTotalRowDisplay?.cm2_profit ??
            0
        );
    }, [
        grandTotalRowRaw?.total_cm2_profit,
        grandTotalRowDisplay?.total_cm2_profit,
        plSummaryTotals.cm2_profit,
        grandTotalRowRaw?.cm2_profit,
        grandTotalRowDisplay?.cm2_profit,
        pnlLast30Totals,
        convertToDisplayCurrency,
        biSourceCurrency,
    ]);

    const totalRowCm2Margins = useMemo(() => {
        const totalNetSales = toNumber(
            pnlLast30Totals?.net_sales ??
            grandTotalRowRaw?.net_sales ??
            grandTotalRowDisplay?.net_sales ??
            plSummaryTotals.net_sales
        );

        if (totalNetSales !== 0) {
            return (totalRowCm2Profit / totalNetSales) * 100;
        }

        return toNumber(
            grandTotalRowRaw?.total_cm2_margins ??
            grandTotalRowDisplay?.total_cm2_margins ??
            plSummaryTotals.cm2_margins ??
            0
        );
    }, [
        totalRowCm2Profit,
        pnlLast30Totals,
        grandTotalRowRaw?.net_sales,
        grandTotalRowDisplay?.net_sales,
        plSummaryTotals.net_sales,
        grandTotalRowRaw?.total_cm2_margins,
        grandTotalRowDisplay?.total_cm2_margins,
        plSummaryTotals.cm2_margins,
    ]);

    // ===================== SKUWISE API FIELD MAPPING =====================
    // These replace the old frontend-calculated variables.
    // Source: backend skuwise_items / skuwise_items_global grand total row.

    const rawAdsSpend = toNumber(
        grandTotalRowRaw?.ads_spend ??
        grandTotalRowRaw?.total_ads ??
        grandTotalRowRaw?.advertising_total ??
        grandTotalRowRaw?.advertising_fees ??
        plSummaryTotals?.advertising_total ??
        0
    );

    const rawSponsoredProductsSpend = toNumber(
        grandTotalRowRaw?.product_spend ??
        plSummaryTotals?.visible_ads ??
        0
    );

    const rawSponsoredBrandSpend = toNumber(
        grandTotalRowRaw?.brand_spend ??
        0
    );

    const rawDealVouchers = toNumber(
        grandTotalRowRaw?.dealsvouchar_ads ??
        plSummaryTotals?.dealsvouchar_ads ??
        0
    );

    const rawPlatformFee = toNumber(
        grandTotalRowRaw?.platform_fee ??
        grandTotalRowRaw?.platformfeenew ??
        plSummaryTotals?.platform_fee ??
        0
    );

    const rawOtherPlatformFee = toNumber(
        grandTotalRowRaw?.platformfeenew ??
        grandTotalRowRaw?.platform_fee ??
        plSummaryTotals?.platform_fee ??
        0
    );

    const rawInventoryStorageFees = toNumber(
        grandTotalRowRaw?.platform_fee_inventory_storage ??
        plSummaryTotals?.platform_fee_inventory_storage ??
        0
    );

    const rawLostInventoryTotal = toNumber(
        grandTotalRowRaw?.lost_total ??
        plSummaryTotals?.lost_total ??
        plSummaryTotals?.reimbursement_lost_inventory_amount ??
        0
    );

    const rawProfit = toNumber(
        grandTotalRowRaw?.profit ??
        plSummaryTotals?.profit ??
        0
    );

    // Old UI logic used brand spend minus deals/vouchers as additional ad cost.
    const rawCostOfAds = Math.abs(rawSponsoredBrandSpend) + Math.abs(rawDealVouchers);

    // Prefer backend total ad value first.
    // Fallback to ads_spend + costOfAds if total_ads is missing.
    const rawAdsSpendTotal = Math.abs(
        toNumber(
            grandTotalRowRaw?.total_ads ??
            grandTotalRowRaw?.advertising_total ??
            grandTotalRowRaw?.advertising_fees ??
            plSummaryTotals?.advertising_total ??
            0
        ) || (rawAdsSpend + rawCostOfAds)
    );

    // Prefer backend CM2 first.
    // Fallback to old formula only if backend CM2 is missing.
    const rawCm2Profit = pnlLast30Totals?.total_cm2_profit != null
        ? toNumber(pnlLast30Totals.total_cm2_profit)
        :
        toNumber(
            grandTotalRowRaw?.total_cm2_profit ??
            grandTotalRowDisplay?.total_cm2_profit ??
            plSummaryTotals?.cm2_profit ??
            grandTotalRowRaw?.cm2_profit ??
            grandTotalRowDisplay?.cm2_profit ??
            0
        ) || (rawProfit - rawAdsSpendTotal - Math.abs(rawPlatformFee));

    const rawCm2Margins = toNumber(
        grandTotalRowRaw?.total_cm2_margins ??
        grandTotalRowRaw?.cm2_profit_per ??
        plSummaryTotals?.cm2_margins ??
        0
    );

    const pnlDisplayAmount = (value: number) => platform === "global" && !pnlMarketplace
        ? convertToDisplayCurrency(value, amazonDataCurrency)
        : value;
    const adsSpendTotal = pnlDisplayAmount(rawAdsSpendTotal);
    const costOfAds = pnlDisplayAmount(rawCostOfAds);
    const cm2Profit = pnlDisplayAmount(rawCm2Profit);

    const cm2Margins = rawCm2Margins;

    const platformFee = pnlDisplayAmount(Math.abs(rawPlatformFee));
    const sponsoredProductsSpend = pnlDisplayAmount(rawSponsoredProductsSpend);
    const sponsoredBrandSpend = pnlDisplayAmount(rawSponsoredBrandSpend);
    const dealVoucher = pnlDisplayAmount(rawDealVouchers);

    // Alias because your file uses both names.
    const dealVouchers = dealVoucher;

    const inventoryStorageFees = pnlDisplayAmount(rawInventoryStorageFees);
    const lost_inventory_total = pnlDisplayAmount(rawLostInventoryTotal);
    const otherPlatformFee = pnlDisplayAmount(rawOtherPlatformFee);


    const amazonPl = () => {
        const sourceCurrency = amazonDataCurrency;

        const toDisplay = (value: any) => {
            const n = toNumberSafe(value ?? 0);

            return platform === "global"
                ? n
                : convertToDisplayCurrency(n, sourceCurrency);
        };

        const sales = toDisplay(derived?.net_sales ?? 0);

        const cogs = toDisplay(totals?.cogs ?? grandTotalRowRaw?.cogs ?? 0);

        const fees = toDisplay(
            Math.abs(
                toNumberSafe(grandTotalRowRaw?.fba_fees ?? totals?.fba_fees ?? 0) +
                toNumberSafe(grandTotalRowRaw?.selling_fees ?? totals?.selling_fees ?? 0)
            )
        );

        const taxCredits = toDisplay(
            totals?.tax_and_credits ?? grandTotalRowRaw?.tax_and_credits ?? 0
        );

        const cm1 = toDisplay(
            derived?.profit ?? totals?.profit ?? grandTotalRowRaw?.profit ?? 0
        );

        const adv = toDisplay(
            derived?.advertising_fees ?? grandTotalRowRaw?.ads_spend ?? 0
        );

        const others = convertToDisplayCurrency(
            toNumberSafe(
                derived?.platform_fee ??
                grandTotalRowRaw?.platform_fee ??
                grandTotalRowRaw?.platform_fee_inventory_storage ??
                0
            ),
            sourceCurrency
        );

        const cm2 = convertToDisplayCurrency(
            toNumberSafe(
                grandTotalRowRaw?.total_cm2_profit ??
                grandTotalRowDisplay?.total_cm2_profit ??
                derived?.total_cm2_profit ??
                derived?.cm2_profit ??
                grandTotalRowRaw?.cm2_profit ??
                grandTotalRowDisplay?.cm2_profit ??
                0
            ),
            sourceCurrency
        );

        return [
            { label: "Net Sales", raw: sales, display: formatDisplayAmount(sales) },
            { label: "COGS", raw: cogs, display: formatDisplayAmount(cogs) },
            { label: "Marketplace Fees", raw: fees, display: formatDisplayAmount(fees) },
            { label: "Tax & Credits", raw: taxCredits, display: formatDisplayAmount(taxCredits) },
            { label: "CM1 Profit", raw: cm1, display: formatDisplayAmount(cm1) },
            { label: "Advertisements", raw: adv, display: formatDisplayAmount(adv) },
            { label: "Others", raw: others, display: formatDisplayAmount(others) },
            { label: "CM2 Profit", raw: cm2, display: formatDisplayAmount(cm2) },
        ];
    };

    /* ===================== P&L ITEMS (DISPLAY CURRENCY OUTPUT) ===================== */
    const plItems = useMemo(() => {
        const ukPl = () => {
            const sales = convertToDisplayCurrency(uk.netSalesGBP ?? 0, "GBP");
            const fees = marketplaceFeesFromTable;
            const cogs = convertToDisplayCurrency(uk.cogsGBP ?? 0, "GBP");
            const adv = convertToDisplayCurrency(uk.advertisingGBP ?? 0, "GBP");

            const others = convertToDisplayCurrency(uk.platformFeeGBP ?? 0, "GBP");
            const cm1 = convertToDisplayCurrency(uk.profitGBP ?? 0, "GBP");
            const cm2 = convertToDisplayCurrency(uk.cm2ProfitGBP ?? 0, "GBP");
            const taxCredits = convertToDisplayCurrency(
                toNumberSafe(totals?.tax_and_credits ?? 0),
                "GBP"
            );

            return [
                { label: "Net Sales", raw: sales, display: formatDisplayAmount(sales) },
                { label: "COGS", raw: cogs, display: formatDisplayAmount(cogs) },
                { label: "Marketplace Fees", raw: fees, display: formatDisplayAmount(Math.abs(fees)) },
                { label: "Tax & Credits", raw: taxCredits, display: formatDisplayAmount(taxCredits) },
                { label: "CM1 Profit", raw: cm1, display: formatDisplayAmount(cm1) },
                { label: "Advertisements", raw: adv, display: formatDisplayAmount(adv) },
                { label: "Others", raw: others, display: formatDisplayAmount(others) },
                { label: "CM2 Profit", raw: cm2, display: formatDisplayAmount(cm2) },
            ];
        };

        if (graphRegionToUse === "Global") {
            if (onlyAmazon) return ukPl();

            if (onlyShopify) {
                const sales = convertToDisplayCurrency(shopifyDeriv?.netSales ?? 0, "INR");
                return [
                    { label: "Net Sales", raw: sales, display: formatDisplayAmount(sales) },
                    { label: "Marketplace Fees", raw: 0, display: formatDisplayAmount(0) },
                    { label: "COGS", raw: 0, display: formatDisplayAmount(0) },
                    { label: "Advertisements", raw: 0, display: formatDisplayAmount(0) },
                    { label: "Other Charges", raw: 0, display: formatDisplayAmount(0) },
                    { label: "Profit", raw: 0, display: formatDisplayAmount(0) },
                ];
            }

            const sales = convertToDisplayCurrency(combinedUSD, "USD");
            return [
                { label: "Sales", raw: sales, display: formatDisplayAmount(sales) },
                { label: "Marketplace Fees", raw: 0, display: formatDisplayAmount(0) },
                { label: "COGS", raw: 0, display: formatDisplayAmount(0) },
                { label: "Advertisements", raw: 0, display: formatDisplayAmount(0) },
                { label: "Other Charges", raw: 0, display: formatDisplayAmount(0) },
                { label: "Profit", raw: 0, display: formatDisplayAmount(0) },
            ];
        }

        // if (graphRegionToUse === "UK") return ukPl();

        if (["UK", "US", "CA"].includes(graphRegionToUse)) {
            return amazonPl();
        }

        const zero = formatDisplayAmount(0);
        return [
            { label: "Sales", raw: 0, display: zero },
            { label: "Marketplace Fees", raw: 0, display: zero },
            { label: "COGS", raw: 0, display: zero },
            { label: "Advertisements", raw: 0, display: zero },
            { label: "Other Charges", raw: 0, display: zero },
            { label: "Profit", raw: 0, display: zero },
        ];
    }, [
        graphRegionToUse,
        derived?.net_sales,
        derived?.advertising_fees,
        derived?.platform_fee,
        derived?.profit,
        derived?.cm2_profit,
        totals?.cogs,
        totals?.tax_and_credits,
        grandTotalRowRaw,
        amazonDataCurrency
    ]);

    const chartItems = useMemo(() => plItems || [], [plItems]);

    const labels = useMemo(() => chartItems.map((i) => i.label), [chartItems]);
    const values = useMemo(() => chartItems.map((i) => Number(i.raw ?? 0)), [chartItems]);

    const allValuesZero = useMemo(
        () => values.length === 0 || values.every((v) => Math.abs(v) < 1e-9),
        [values]
    );


    const formatAdType = (adType?: string | null) => {
        if (!adType) return "-";

        return String(adType)
            .split(",")
            .map((t) =>
                t.trim().replace(/_/g, " ").replace(/\b\w/g, (c) => c.toUpperCase())
            )
            .filter(Boolean)
            .join(", ");
    };

    const monthlySkuwiseRowsForTable = useMemo<MonthlySkuwiseTableRow[]>(() => {
        if (!monthlySkuwiseRowsDisplay || monthlySkuwiseRowsDisplay.length === 0) return [];

        const isMtdTotalRow = (row: any) => {
            const name = String(row?.product_name || "").trim().toLowerCase();
            const sku = String(row?.sku || "").trim().toUpperCase();

            return (
                !!row?.isTotal ||
                sku === "GRAND_TOTAL" ||
                sku === "TOTAL" ||
                name === "grand total" ||
                name === "total"
            );
        };

        const normalizeTotalRow = (row: any): MonthlySkuwiseTableRow => ({
            ...row,
            sku: row?.sku || "GRAND_TOTAL",
            product_name: "Total",
            isTotal: true,
            isOthers: false,
            sno: undefined,
        });

        const totalRowRaw = monthlySkuwiseRowsDisplay.find(isMtdTotalRow) ?? null;
        const totalRow = totalRowRaw ? normalizeTotalRow(totalRowRaw) : null;

        const bodyRows = monthlySkuwiseRowsDisplay.filter((r) => !isMtdTotalRow(r));

        const getMarketplaceFees = (row: MonthlySkuwiseRow) => {
            const value =
                toNumber((row as any).amazon_fees) ||
                toNumber((row as any).marketplace_fees) ||
                toNumber(row.fba_fees) + toNumber(row.selling_fees);

            return Math.abs(value);
        };

        const getSortValue = (row: MonthlySkuwiseRow, key: string) => {
            switch (key) {
                case "marketplace_total":
                    return getMarketplaceFees(row);

                case "quantity":
                case "return_quantity":
                case "total_quantity":
                case "asp":
                case "gross_sales":
                case "refund_sales":
                case "net_sales_tax_and_credits":
                case "net_sales":
                case "promotional_rebates":
                case "promotional_rebates_percentage":
                case "cogs":
                case "tax":
                case "credits":
                case "tax_and_credits":
                case "misc_transaction":
                case "cm1_profit_per_unit":
                case "cm1_profit_per":
                case "profit":
                case "ads_spend":
                case "acos":
                case "cm2_profit_per_unit":
                case "cm2_profit_per":
                case "cm2_profit":
                    return toNumber((row as any)[key]);

                case "other_transactions":
                    return getProductwiseOtherTransactionsTotal(row);

                case "product_name":
                    return getSkuwiseDisplayProductName(row).toLowerCase();

                case "sku":
                    return String(row.sku || "").toLowerCase();
                case "product_spend":
                case "display_spend":
                case "brand_spend":
                    return toNumber((row as any)[key]);

                default:
                    return toNumber((row as any)[key]);
            }
        };

        const sorted = [...bodyRows].sort((a, b) => {
            // 1. Pin Discontinued SKUs to the bottom BEFORE slicing the top 9
            const aDisc = isDiscontinuedSkuRow(a);
            const bDisc = isDiscontinuedSkuRow(b);
            if (aDisc && !bDisc) return 1;
            if (!aDisc && bDisc) return -1;

            // 2. Normal sorting for all Active SKUs
            const aValue = getSortValue(a, plSortConfig.key);
            const bValue = getSortValue(b, plSortConfig.key);

            if (typeof aValue === "number" && typeof bValue === "number") {
                return plSortConfig.direction === "desc"
                    ? bValue - aValue
                    : aValue - bValue;
            }

            return plSortConfig.direction === "desc"
                ? String(bValue).localeCompare(String(aValue))
                : String(aValue).localeCompare(String(bValue));
        });

        if (showAllMtdProductwiseRows || sorted.length <= 9) {
            const out: MonthlySkuwiseTableRow[] = sorted.map((r, idx) => ({
                ...r,
                sno: idx + 1,
                isOthers: false,
                isTotal: false,
            }));

            if (totalRow) out.push(totalRow);

            return out;
        }

        const top9 = sorted.slice(0, 9).map((r, idx) => ({
            ...r,
            sno: idx + 1,
            isOthers: false,
            isTotal: false,
        }));

        const rest = sorted.slice(9);

        const sum = (key: keyof MonthlySkuwiseRow) =>
            rest.reduce((acc, r) => acc + (Number((r as any)[key]) || 0), 0);

        const average = (key: keyof MonthlySkuwiseRow) =>
            rest.length
                ? rest.reduce((acc, r) => acc + (Number((r as any)[key]) || 0), 0) / rest.length
                : 0;

        const othersQty = sum("quantity");
        const othersNetSales = sum("net_sales");
        const othersTotalQty = rest.reduce(
            (acc, r) =>
                acc +
                toNumber(
                    (r as any).total_quantity ??
                    (toNumber((r as any).quantity) - toNumber((r as any).return_quantity))
                ),
            0
        );
        const othersCm2Profit = sum("cm2_profit");

        const othersAsp =
            othersQty && Number.isFinite(othersQty) && othersQty !== 0
                ? othersNetSales / othersQty
                : rest.length
                    ? rest.reduce((acc, r) => acc + (Number(r.asp) || 0), 0) / rest.length
                    : 0;

        const othersProductSpend = rest.reduce(
            (acc, r) => acc + toNumberSafe(r.product_spend ?? 0),
            0
        );

        const othersDisplaySpend = rest.reduce(
            (acc, r) => acc + toNumberSafe(r.display_spend ?? 0),
            0
        );

        const othersAdsSpend = rest.reduce(
            (acc, r) => acc + toNumberSafe(r.ads_spend ?? 0),
            0
        );

        const othersRow: MonthlySkuwiseTableRow = {
            sno: 10,
            sku: "OTHERS",
            product_name: "Others",

            quantity: othersQty,

            return_quantity: sum("return_quantity" as keyof MonthlySkuwiseRow),

            total_quantity: othersTotalQty,

            asp: othersAsp,
            gross_sales: sum("gross_sales"),
            refund_sales: sum("refund_sales"),
            net_sales: othersNetSales,
            promotional_rebates: sum("promotional_rebates"),
            promotional_rebates_percentage: average("promotional_rebates_percentage"),

            cogs: sum("cogs"),
            fba_fees: sum("fba_fees"),
            selling_fees: sum("selling_fees"),

            tax: sum("tax"),
            credits: sum("credits"),
            tax_and_credits: sum("tax_and_credits"),
            misc_transaction: sum("misc_transaction"),
            other_transactions: rest.reduce(
                (acc, r) => acc + getProductwiseOtherTransactionsTotal(r),
                0
            ),

            cm1_profit_per: 0,
            cm1_profit_per_unit: 0,
            cm2_profit_per: othersNetSales !== 0 ? (othersCm2Profit / othersNetSales) * 100 : 0,
            // Others sums the displayed per-SKU CM2 per-unit amounts.
            cm2_profit_per_unit: rest.reduce(
                (acc, r) => acc + Math.round(Number(toNumber(r.cm2_profit_per_unit).toLocaleString("en-US", {
                    useGrouping: false,
                    minimumFractionDigits: 2,
                    maximumFractionDigits: 2,
                })) * 100),
                0
            ) / 100,

            ads_spend: othersAdsSpend,
            product_spend: othersProductSpend,
            display_spend: othersDisplaySpend,
            brand_spend: sum("brand_spend"),

            acos: othersNetSales
                ? (Math.abs(sum("ads_spend")) / Math.abs(othersNetSales)) * 100
                : 0,

            cm2_profit: othersCm2Profit,
            profit: sum("profit"),

            platform_fee: sum("platform_fee"),
            platform_fee_inventory_storage: sum("platform_fee_inventory_storage"),
            lost_total: sum("lost_total"),
            other: sum("other"),

            // product_spend: sum("product_spend"),
            // display_spend: sum("display_spend" as keyof MonthlySkuwiseRow),
            // brand_spend: sum("brand_spend"),
            dealsvouchar_ads: sum("dealsvouchar_ads"),
            platformfeenew: sum("platformfeenew"),

            total_ads: sum("total_ads"),
            advertising_fees: sum("advertising_fees"),
            amazon_fees: rest.reduce((acc, r) => acc + getMarketplaceFees(r), 0),

            isOthers: true,
            isTotal: false,
        };

        othersRow.amazon_fee_percentage = calculateAmazonFeesPercentage(othersRow);
        const out: MonthlySkuwiseTableRow[] = [...top9, othersRow];

        if (totalRow) out.push(totalRow);

        return out;
    }, [
        monthlySkuwiseRowsDisplay,
        plSortConfig,
        showAllMtdProductwiseRows,
        getProductwiseOtherTransactionsTotal,
        isDiscontinuedSkuRow,
    ]);

    const globalMtdCardData = useMemo(() => {
        const metrics = (data as any)?.dashboard_card_metrics || {};
        const metric = (key: string) => metrics[key] || {};

        return {
            units: toNumber(metric("units").current),
            prevUnits: toNumber(metric("units").previous),
            unitsDelta: toNumber(metric("units").change_percentage),
            grossSales: toNumber(metric("gross_sales").current),
            prevGrossSales: toNumber(metric("gross_sales").previous),
            grossSalesPerUnit: toNumber(metric("gross_sales").current_per_unit),
            prevGrossSalesPerUnit: toNumber(metric("gross_sales").previous_per_unit),
            grossSalesDelta: toNumber(metric("gross_sales").change_percentage),
            netSales: toNumber(metric("net_sales").current),
            prevNetSales: toNumber(metric("net_sales").previous),
            netSalesPerUnit: toNumber(metric("net_sales").current_per_unit),
            prevNetSalesPerUnit: toNumber(metric("net_sales").previous_per_unit),
            netSalesDelta: toNumber(metric("net_sales").change_percentage),
            asp: toNumber(metric("asp").current),
            prevAsp: toNumber(metric("asp").previous),
            aspDelta: toNumber(metric("asp").change_percentage),
            ads: toNumber(metric("cost_of_ads").current),
            prevAds: toNumber(metric("cost_of_ads").previous),
            adsPerUnit: toNumber(metric("cost_of_ads").current_per_unit),
            prevAdsPerUnit: toNumber(metric("cost_of_ads").previous_per_unit),
            adsDelta: toNumber(metric("cost_of_ads").change_percentage),
            tacos: toNumber(metric("tacos").current),
            prevTacos: toNumber(metric("tacos").previous),
            tacosDelta: toNumber(metric("tacos").change_percentage),
            cm2Profit: toNumber(metric("cm2_profit").current),
            prevCm2Profit: toNumber(metric("cm2_profit").previous),
            cm2ProfitDelta: toNumber(metric("cm2_profit").change_percentage),
            cm2Pct: toNumber(metric("cm2_profit").current_percentage),
            prevCm2Pct: toNumber(metric("cm2_profit").previous_percentage),
            promotions: toNumber(metric("promotions").current),
            prevPromotions: toNumber(metric("promotions").previous),
            promotionsDelta: toNumber(metric("promotions").change_percentage),
            promotionsPct: toNumber(metric("promotions").current_percentage),
            prevPromotionsPct: toNumber(metric("promotions").previous_percentage),
        };
    }, [data]);

    const stickyTableTotals = useMemo(() => {
        return {
            units: globalMtdCardData.units,
            grossSales: globalMtdCardData.grossSales,
            grossSalesPerUnit: globalMtdCardData.grossSalesPerUnit,
            netSales: globalMtdCardData.netSales,
            netSalesPerUnit: globalMtdCardData.netSalesPerUnit,
            asp: globalMtdCardData.asp,
            costOfAds: globalMtdCardData.ads,
            costOfAdsPerUnit: globalMtdCardData.adsPerUnit,
            tacos: globalMtdCardData.tacos,
            cm2Profit: globalMtdCardData.cm2Profit,
            cm2MarginPct: globalMtdCardData.cm2Pct,
            promotions: globalMtdCardData.promotions,
            promotionsPct: globalMtdCardData.promotionsPct,
        };
    }, [globalMtdCardData]);

    const stickyPreviousTotals = useMemo(() => {
        return {
            units: globalMtdCardData.prevUnits,
            grossSales: globalMtdCardData.prevGrossSales,
            grossSalesPerUnit: globalMtdCardData.prevGrossSalesPerUnit,
            netSales: globalMtdCardData.prevNetSales,
            netSalesPerUnit: globalMtdCardData.prevNetSalesPerUnit,
            asp: globalMtdCardData.prevAsp,
            costOfAds: globalMtdCardData.prevAds,
            costOfAdsPerUnit: globalMtdCardData.prevAdsPerUnit,
            tacos: globalMtdCardData.prevTacos,
            cm2Profit: globalMtdCardData.prevCm2Profit,
            cm2MarginPct: globalMtdCardData.prevCm2Pct,
            promotions: globalMtdCardData.prevPromotions,
            promotionsPct: globalMtdCardData.prevPromotionsPct,
        };
    }, [globalMtdCardData]);

    const globalTargetCardTotals = useMemo(() => {
        const prevAligned = previousSkuwiseGlobalData?.aligned_totals_global || {};
        const prevDerived = previousSkuwiseGlobalData?.derived_totals_global || {};
        const prevDashboard = previousSkuwiseGlobalData?.dashboard_totals_global || {};

        const currentNetSales = comparisonPeriod === "last30"
            ? toNumber(
                biAlignedTotalsHome?.total_current_net_sales ??
                convertToDisplayCurrency(toNumber(liveBiPayload?.last30_totals?.net_sales), "USD")
            )
            : toNumber(
                stickyTableTotals.netSales ??
                plSummaryTotals.net_sales ??
                (data as any)?.derived_totals?.net_sales
            );

        // Previous MTD / same selected period
        const previousNetSales = comparisonPeriod === "last30"
            ? toNumber(
                biAlignedTotalsHome?.total_previous_net_sales ??
                convertToDisplayCurrency(toNumber(liveBiPayload?.previous_last30_totals?.net_sales), "USD")
            )
            : toNumber(
                prevDashboard.net_sales ??
                (data as any)?.dashboard_card_metrics?.net_sales?.previous ??
                prevAligned.total_previous_net_sales ??
                prevDerived.net_sales
            );

        // Previous full-month net sales
        const previousNetSalesFullMonth = toNumber(
            prevDashboard.total_previous_net_sales_full_month ??
            prevAligned.total_previous_net_sales_full_month ??
            previousSkuwiseGlobalData?.aligned_totals_global?.total_previous_net_sales_full_month ??
            prevDerived.total_previous_net_sales_full_month
        );

        const currentReimbursement = toNumber(
            plSummaryTotals.net_reimbursement ??
            (data as any)?.derived_totals?.current_net_reimbursement ??
            (data as any)?.current_net_reimbursement
        );

        const previousReimbursement = toNumber(
            prevDashboard.previous_net_reimbursement ??
            prevAligned.total_previous_rembursement_fee ??
            prevAligned.total_previous_reimbursement_fee ??
            prevDerived.total_previous_rembursement_fee ??
            prevDerived.total_previous_reimbursement_fee
        );

        return {
            currentNetSales,
            previousNetSales,
            previousNetSalesFullMonth,
            currentReimbursement,
            previousReimbursement,
        };
    }, [
        data,
        comparisonPeriod,
        liveBiPayload?.last30_totals?.net_sales,
        liveBiPayload?.previous_last30_totals?.net_sales,
        convertToDisplayCurrency,
        biAlignedTotalsHome?.total_current_net_sales,
        biAlignedTotalsHome?.total_previous_net_sales,
        stickyTableTotals.netSales,
        plSummaryTotals.net_sales,
        plSummaryTotals.net_reimbursement,
        previousSkuwiseGlobalData,
    ]);

    const salesTargetBiAlignedTotals = useMemo(() => {
        if (platform !== "global") {
            return biAlignedTotalsHome;
        }

        const prevDashboard = previousSkuwiseGlobalData?.dashboard_totals_global;

        return {
            ...(biAlignedTotalsHome || {}),

            total_current_net_sales:
                globalTargetCardTotals.currentNetSales,

            total_previous_net_sales:
                globalTargetCardTotals.previousNetSales,

            total_previous_net_sales_full_month:
                comparisonPeriod === "last30"
                    ? biAlignedTotalsHome?.total_previous_net_sales_full_month
                    : globalTargetCardTotals.previousNetSalesFullMonth,

            total_current_rembursement_fee:
                globalTargetCardTotals.currentReimbursement,

            total_previous_rembursement_fee:
                globalTargetCardTotals.previousReimbursement,

            total_current_advertising:
                comparisonPeriod === "last30"
                    ? biAlignedTotalsHome?.total_current_advertising
                    : stickyTableTotals.costOfAds,

            total_previous_advertising:
                comparisonPeriod === "last30"
                    ? biAlignedTotalsHome?.total_previous_advertising
                    : prevDashboard?.advertising_fees ??
                    previousSkuwiseGlobalData?.aligned_totals_global?.total_previous_advertising ?? 0,

            total_current_profit:
                stickyTableTotals.cm2Profit,

            total_previous_profit:
                prevDashboard?.profit ??
                previousSkuwiseGlobalData?.aligned_totals_global?.total_previous_profit ?? 0,

            total_current_platform_fees: 0,

            total_previous_platform_fees:
                prevDashboard?.platform_fee ??
                previousSkuwiseGlobalData?.aligned_totals_global?.total_previous_platform_fees ?? 0,
        };
    }, [
        platform,
        comparisonPeriod,
        biAlignedTotalsHome,
        globalTargetCardTotals,
        stickyTableTotals.costOfAds,
        stickyTableTotals.cm2Profit,
        previousSkuwiseGlobalData,
    ]);

    const { SKUWISE_LEFT_COLS, SKUWISE_GROUPS, SKUWISE_SINGLE_COLS } = useMemo(
        () =>
            buildSkuwiseTableColumns(formatDisplayAmount, {
                isUsSkuLayout: isUsPnlSkuLayout,
                hideSku: pnlCountryName === "global",
                promotionsPlacement: "in_net_sales",
            }),
        [
            formatDisplayAmount,
            isUsPnlSkuLayout,
            pnlCountryName,
        ]
    );

    const PRODUCTWISE_GROUP_IDS = useMemo(
        () => [
            "quantity",
            "sales",
            ...(isUsPnlSkuLayout &&
            dashboardPromotionsPlacement.stage === "in_net_sales"
                ? []
                : ["promotions"]),
            "marketplace_fees",
            "other_transactions",
            "profit",
            "ads_spend",
            "cm2_profit",
        ],
        [isUsPnlSkuLayout, dashboardPromotionsPlacement.stage]
    );

    const productwiseHasExpandedGroups = useMemo(() => {
        return PRODUCTWISE_GROUP_IDS.some(
            (groupId) => productwiseCollapsed[groupId] === false
        );
    }, [productwiseCollapsed, PRODUCTWISE_GROUP_IDS]);

    const buildProductwiseCollapsedState = useCallback(
        (collapsedValue: boolean) => {
            return PRODUCTWISE_GROUP_IDS.reduce<Record<string, boolean>>(
                (acc, groupId) => {
                    acc[groupId] = collapsedValue;
                    return acc;
                },
                {}
            );
        },
        [PRODUCTWISE_GROUP_IDS]
    );

    const handleToggleProductwiseAllColumns = useCallback(() => {
        setProductwiseCollapsed((prev) => {
            const currentlyAllExpanded =
                PRODUCTWISE_GROUP_IDS.length > 0 &&
                PRODUCTWISE_GROUP_IDS.every((groupId) => prev[groupId] === false);

            const nextExpanded = !currentlyAllExpanded;
            const next = buildProductwiseCollapsedState(!nextExpanded);

            setProductwiseAllColumnsExpanded(nextExpanded);
            return next;
        });
    }, [PRODUCTWISE_GROUP_IDS, buildProductwiseCollapsedState]);

    useEffect(() => {
        setProductwiseCollapsed(buildProductwiseCollapsedState(true));
        setProductwiseAllColumnsExpanded(false);
    }, [platform, globalMtdView, buildProductwiseCollapsedState]);

    const prevValues = useMemo(() => {
        const getPrev = (label: string) => {
            switch (label) {
                case "Net Sales":
                    return globalUseBi
                        ? (biCardKpis.prev.netSales ?? 0)
                        : convertToDisplayCurrency(prev.netSales ?? 0, amazonDataCurrency);

                case "COGS":
                    return convertToDisplayCurrency(
                        toNumberSafe(data?.previous_period?.totals?.cogs ?? 0),
                        amazonDataCurrency
                    );

                case "Marketplace Fees":
                    return convertToDisplayCurrency(
                        toNumberSafe(data?.previous_period?.totals?.amazon_fees ?? 0),
                        amazonDataCurrency
                    );

                case "Tax & Credits":
                    return convertToDisplayCurrency(
                        toNumberSafe(data?.previous_period?.totals?.tax_and_credits ?? 0),
                        amazonDataCurrency
                    );

                case "Advertisements":
                    return convertToDisplayCurrency(
                        toNumberSafe(data?.previous_period?.totals?.advertising_fees ?? 0),
                        amazonDataCurrency
                    );

                case "Others":
                    return convertToDisplayCurrency(
                        toNumberSafe(data?.previous_period?.totals?.platform_fee ?? 0),
                        amazonDataCurrency
                    );

                case "CM1 Profit":
                    return convertToDisplayCurrency(
                        toNumberSafe(data?.previous_period?.totals?.profit ?? 0),
                        amazonDataCurrency
                    );

                case "CM2 Profit":
                    return globalUseBi
                        ? (cm2Ready ? convertToDisplayCurrency(biAlignedTotals?.previous_cm2_profit ?? 0, biSourceCurrency) : 0)
                        : convertToDisplayCurrency(prev.cm2Profit ?? 0, amazonDataCurrency);

                default:
                    return 0;
            }
        };

        // return labels.map(getPrev);

        const mappedPrevValues = labels.map(getPrev);

        return mappedPrevValues;

    }, [
        labels,
        data?.previous_period?.totals,
        prev.netSales,
        prev.cm2Profit,
        amazonDataCurrency,
        convertToDisplayCurrency,
        globalUseBi,
        biCardKpis,
        cm2Ready,
        biAlignedTotals,
        biSourceCurrency,
    ]);


    const colorMapping: Record<string, string> = {
        "Net Sales": "#75BBDA",
        "Marketplace Fees": "#B75A5A",
        COGS: "#FDD36F",
        Advertisements: "#C49466",
        "Tax & Credits": "#ED9F50",
        Others: "#3A8EA4",
        "CM1 Profit": "#7B9A6D",
        "CM2 Profit": "#B8C78C",

    };

    const colors = labels.map((label) => colorMapping[label] || "#75BBDA");

    /* ===================== EXCEL EXPORT (USES displayCurrency symbol) ===================== */

    const shortMonForGraph = new Date(`${currMonthName} 1, ${currYear}`).toLocaleString("en-US", {
        month: "short",
        timeZone: getTimezoneForRegion(activeDateRegion),
    });

    // const formattedMonthYear = `${shortMonForGraph}'${String(currYear).slice(-2)}`;

    const getFormattedMonthYearByRegion = (region: RegionKey) => {
        const tz = getTimezoneForRegion(region);

        const now = new Date(
            new Date().toLocaleString("en-US", { timeZone: tz })
        );

        const monthShort = now.toLocaleString("en-US", {
            month: "short",
            timeZone: tz,
        });

        const yearShort = String(now.getFullYear()).slice(-2);

        return `${monthShort}'${yearShort}`;
    };

    // const formattedMonthYear = getFormattedMonthYearByRegion(activeDateRegion);

    const countryNameForGraph =
        graphRegionToUse === "Global" ? "global" : graphRegionToUse.toLowerCase();

    const todaySalesFromBI = useMemo(() => {
        const points = biDailySeries?.current_mtd || [];
        if (!points.length) return 0;
        const pts = rangeActive
            ? sliceByDayRange(points, selectedStartDay, selectedEndDay)
            : points;

        if (!pts.length) return 0;

        const last = [...pts].sort((a, b) => a.date.localeCompare(b.date)).at(-1);

        return Number(last?.net_sales) || 0;
    }, [biDailySeries, rangeActive, selectedStartDay, selectedEndDay]);

    const useBiForAmazonCards =
        showLiveBI && hasSelectedPeriodBiData && (isCountryMode || platform === "global");

    /* ===================== ✅ GLOBAL CARD: prev/current + deltas ===================== */

    // Global Units
    const globalCurrUnits = useMemo(() => {
        return toNumberSafe(totals?.quantity ?? 0) + toNumberSafe(shopifyDeriv?.totalOrders ?? 0);
    }, [totals?.quantity, shopifyDeriv?.totalOrders]);

    const globalPrevUnits = useMemo(() => {
        return toNumberSafe(prev.quantity ?? 0) + toNumberSafe(shopifyPrevDeriv?.totalOrders ?? 0);
    }, [prev.quantity, shopifyPrevDeriv?.totalOrders]);

    const globalCurrNetSalesDisp = useMemo(() => {
        if (onlyAmazon) return convertToDisplayCurrency(uk.netSalesGBP ?? 0, "GBP");
        return convertToDisplayCurrency(combinedUSD, "USD");
    }, [onlyAmazon, uk.netSalesGBP, combinedUSD, convertToDisplayCurrency]);

    const globalPrevNetSalesDisp = useMemo(() => {
        if (onlyAmazon) return convertToDisplayCurrency(prev.netSales ?? 0, "GBP");

        return convertToDisplayCurrency(globalPrevTotalUSD, "USD");
    }, [onlyAmazon, prev.netSales, globalPrevTotalUSD, convertToDisplayCurrency]);

    const globalCurrAdsDisp = useMemo(() => {
        const ads = toNumberSafe(derived?.advertising_fees ?? 0);
        return convertToDisplayCurrency(ads, amazonDataCurrency);
    }, [derived?.advertising_fees, convertToDisplayCurrency, amazonDataCurrency]);

    const globalPrevAdsDisp = useMemo(() => {
        const ads = toNumberSafe(data?.previous_period?.totals?.advertising_fees ?? 0);
        return convertToDisplayCurrency(ads, amazonDataCurrency);
    }, [data?.previous_period?.totals?.advertising_fees, convertToDisplayCurrency, amazonDataCurrency]);

    const globalCurrRoasPct = useMemo(() => {
        const ads = toNumberSafe(derived?.advertising_fees ?? 0);
        const amazonSales = toNumberSafe(derived?.net_sales ?? 0);
        const shopifySales = toNumberSafe(shopifyDeriv?.netSales ?? 0);

        const amazonSalesUsd =
            amazonDataCurrency === "GBP" ? amazonSales * gbpToUsd :
                amazonDataCurrency === "CAD" ? amazonSales * cadToUsd :
                    amazonSales;

        const shopifySalesUsd = shopifySales * inrToUsd;
        const globalSalesUsd = onlyAmazon ? amazonSalesUsd : (amazonSalesUsd + shopifySalesUsd);

        const adsUsd =
            amazonDataCurrency === "GBP" ? ads * gbpToUsd :
                amazonDataCurrency === "CAD" ? ads * cadToUsd :
                    ads;

        return globalSalesUsd > 0 ? (adsUsd / globalSalesUsd) * 100 : 0;
    }, [
        derived?.advertising_fees,
        derived?.net_sales,
        shopifyDeriv?.netSales,
        onlyAmazon,
        amazonDataCurrency,
        gbpToUsd,
        cadToUsd,
        inrToUsd,
    ]);

    const costOfAdsForSummary = useMemo(() => {
        if (useBiForAmazonCards) {
            if (!cm2Ready) return 0;
            return convertToDisplayCurrency(
                biAlignedTotals?.total_current_advertising ?? 0,
                biSourceCurrency
            );
        }
        return toNumber(amazonCurrAdsDisp);
    }, [
        useBiForAmazonCards,
        cm2Ready,
        biAlignedTotals,
        biSourceCurrency,
        convertToDisplayCurrency,
        amazonCurrAdsDisp,
    ]);


    const globalCurrAspDisp = useMemo(() => {
        return globalCurrUnits > 0 ? globalCurrNetSalesDisp / globalCurrUnits : 0;
    }, [globalCurrUnits, globalCurrNetSalesDisp]);

    const globalPrevAspDisp = useMemo(() => {
        return globalPrevUnits > 0 ? globalPrevNetSalesDisp / globalPrevUnits : 0;
    }, [globalPrevUnits, globalPrevNetSalesDisp]);


    const globalCurrGrossDisp = useMemo(() => {
        return convertToDisplayCurrency(combinedGrossUSD, "USD");
    }, [combinedGrossUSD, convertToDisplayCurrency]);

    const globalPrevGrossDisp = useMemo(() => {
        const prevAmazonGrossUSD = toNumberSafe(prev.grossSales) * gbpToUsd;
        const prevShopifyUSD = toNumberSafe(shopifyPrevDeriv?.netSales) * inrToUsd;
        return convertToDisplayCurrency(prevAmazonGrossUSD + prevShopifyUSD, "USD");
    }, [prev.grossSales, gbpToUsd, shopifyPrevDeriv?.netSales, inrToUsd, convertToDisplayCurrency]);

    /* ===================== RENDER FLAGS ===================== */
    const hasAnyGraphData = amazonIntegrated || shopifyIntegrated;
    const hasGlobalCard = shouldShowDummyUi ? true : !noIntegrations;
    const hasAmazonCard = shouldShowDummyUi ? true : amazonIntegrated;
    const hasShopifyCard = !shopifyNotConnected;
    const leftColumnHeightClass = !hasShopifyCard ? "lg:min-h-[520px]" : "";
    const prevShort = getShort(biPeriods?.previous?.label);
    const currShort = getShort(biPeriods?.current_mtd?.label);
    const rangeCurrency = currencyForCountry(countryName);
    const identityConvert = useCallback((v: number, _from?: any) => v, []);
    const reimbursementHome = useMemo(() => {
        const currRaw = toNumberSafe(derived?.current_net_reimbursement ?? 0);
        const prevRaw = toNumberSafe(
            data?.previous_period?.totals?.previous_net_reimbursement ?? 0
        );

        return {
            current: convertToDisplayCurrency(currRaw, amazonDataCurrency),
            previous: convertToDisplayCurrency(prevRaw, amazonDataCurrency),
        };
    }, [
        derived?.current_net_reimbursement,
        data?.previous_period?.totals?.previous_net_reimbursement,
        convertToDisplayCurrency,
        amazonDataCurrency,
    ]);

    // const targetData = regions[targetRegion] || regions.Global;

    // const stats_mtdHome = identityConvert(targetData.mtdUSD ?? 0);
    // const stats_lastMtdHome = identityConvert(targetData.lastMonthToDateUSD ?? 0);
    // const stats_lastMonthTotalHome = identityConvert(targetData.lastMonthTotalUSD ?? 0);
    // const stats_targetHome = identityConvert(targetData.targetUSD ?? 0);

    const selectedTargetRegionKey: RegionKey = platform === "global" && comparisonPeriod === "last30" && !selectedMarketplace
        ? "Global"
        : isCountryMode ? forcedRegion : targetRegion;

    const selectedTargetRegion =
        regions[selectedTargetRegionKey] ||
        regions[forcedRegion] ||
        regions.Global;

    const resolvedMtdHome =
        selectedTargetRegion?.mtdUSD ||
        amazonCurrNetDisp ||
        0;

    const resolvedLastMonthToDateHome =
        selectedTargetRegion?.lastMonthToDateUSD ||
        amazonPrevNetDisp ||
        0;

    const resolvedLastMonthTotalHome =
        selectedTargetRegion?.lastMonthTotalUSD ||
        prevFullMonthNetSalesDisp ||
        amazonPrevNetDisp ||
        0;

    // ✅ Main fix: if current target is missing, use previous full-month net sales
    const resolvedTargetHome =
        selectedTargetRegion?.targetUSD && selectedTargetRegion.targetUSD > 0
            ? selectedTargetRegion.targetUSD
            : userMonthlyTargetHome && userMonthlyTargetHome > 0
                ? userMonthlyTargetHome
                : resolvedLastMonthTotalHome;

    const targetData: RegionMetrics = {
        mtdUSD: resolvedMtdHome,
        lastMonthToDateUSD: resolvedLastMonthToDateHome,
        lastMonthTotalUSD: resolvedLastMonthTotalHome,
        targetUSD: resolvedTargetHome,
        decTargetUSD: resolvedTargetHome,
    };

    const stats_mtdHome = targetData.mtdUSD;
    const stats_lastMtdHome = targetData.lastMonthToDateUSD;
    const stats_lastMonthTotalHome = targetData.lastMonthTotalUSD;
    const stats_targetHome = targetData.targetUSD;

    // const grandTotalRow = data?.skuwise_items?.find(
    //     (item: any) =>
    //         item.product_name === "Grand Total" ||
    //         item.sku === "GRAND_TOTAL"
    // );

    // const row = grandTotalRowRaw;

    // const rawAdsSpend = toNumber(row?.ads_spend ?? 0);
    // const rawBrandSpend = toNumber(row?.brand_spend ?? 0);
    // const rawDealVouchers = toNumber(row?.dealsvouchar_ads ?? 0);
    // const rawPlatformFee = toNumber(row?.platform_fee ?? 0);
    // const rawProfit = toNumber(row?.profit ?? 0);

    // const rawCostOfAds = Math.abs(rawBrandSpend - rawDealVouchers);
    // const rawAdsSpendTotal = Math.abs(rawAdsSpend + rawCostOfAds);

    // const rawCm2Profit = rawProfit - rawAdsSpendTotal - Math.abs(rawPlatformFee);

    const globalBottomCards = useMemo(() => {
        const currentCostOfAds = costOfAds;
        const currentCm2Profit = cm2Profit;

        const salesBase =
            platform === "global"
                ? globalCurrNetSalesDisp
                : convertToDisplayCurrency(uk.netSalesGBP ?? 0, "GBP");

        const currentTacos = salesBase > 0 ? (currentCostOfAds / salesBase) * 100 : 0;
        const currentCm2Pct = salesBase > 0 ? (currentCm2Profit / salesBase) * 100 : 0;

        return {
            currentCostOfAds,
            currentTacos,
            currentCm2Profit,
            currentCm2Pct,
        };
    }, [
        costOfAds,
        cm2Profit,
        platform,
        globalCurrNetSalesDisp,
        uk.netSalesGBP,
        convertToDisplayCurrency,
    ]);

    const tacosPctForSummary = useMemo(() => {
        const salesBase =
            platform === "global"
                ? globalCurrNetSalesDisp
                : convertToDisplayCurrency(uk.netSalesGBP ?? 0, "GBP");

        return salesBase > 0 ? (adsSpendTotal / salesBase) * 100 : 0;
    }, [
        platform,
        adsSpendTotal,
        globalCurrNetSalesDisp,
        uk.netSalesGBP,
        convertToDisplayCurrency,
    ]);

    const buildDashboardCachePayload = useCallback(() => {
        const finalLastRefreshAt = lastRefreshAt ?? Date.now();
        const globalPeriodSource = comparisonPeriod === "last30" ? liveBiPayload : data;
        const globalTotal = pnlMarketplace
            ? findSkuwiseTotalRow(globalPeriodSource?.skuwise_items_global) ?? {}
            : null;
        const globalSummary = pnlMarketplace
            ? globalPeriodSource?.last30_totals ?? data?.derived_totals_global
            : null;

        return {
            schemaVersion: DASHBOARD_CACHE_SCHEMA_VERSION,
            complete: true,
            source: "dashboard_client",
            data,
            adsSpendTotal: globalTotal
                ? convertToDisplayCurrency(toNumber(globalTotal.total_ads ?? globalSummary?.advertising_fees), "USD")
                : adsSpendTotal,
            cm2Profit: globalTotal
                ? convertToDisplayCurrency(toNumber(globalSummary?.total_cm2_profit ?? globalTotal.total_cm2_profit ?? globalTotal.cm2_profit), "USD")
                : cm2Profit,
            grandTotalProfit: toNumber(globalTotal ? globalTotal.profit : grandTotalRowDisplay?.profit),
            grandTotalPlatformFee: toNumber(globalTotal ? globalTotal.platform_fee : grandTotalRowDisplay?.platform_fee),
            shipmentCharges: toNumber(globalTotal ? globalSummary?.shipment_fees ?? globalTotal.shipment_fees : plSummaryTotals?.shipment_charges),

            biDailySeries: comparisonPeriod === "last30"
                ? mtdPayloadCacheRef.current?.dailySeries ?? mtdPayloadCacheRef.current?.payload?.daily_series ?? null
                : biDailySeries,
            biPeriods: comparisonPeriod === "last30"
                ? mtdPayloadCacheRef.current?.periods ?? mtdPayloadCacheRef.current?.payload?.periods ?? null
                : biPeriods,
            liveBiPayload: comparisonPeriod === "last30" ? mtdPayloadCacheRef.current?.payload ?? null : liveBiPayload,
            biAlignedTotals: comparisonPeriod === "last30" ? mtdPayloadCacheRef.current?.totals ?? null : biAlignedTotals,
            last30BiPayload: last30PayloadCacheRef.current?.payload ?? null,

            invRows,
            inventoryAlerts,
            inventorySyncWarnings,

            inventoryInsightsData,
            inventoryInsightsRequestKey,
            inventoryInsightResponses,
            inventoryAgeSummaryResponses,
            inventoryInsightsError,
            inventoryUnavailableNotice,
            selectedAgeingTrendBucket,

            monthlySpRows,
            monthlySpTotalSpend,

            targetSummaries,
            prevTargetSummaries,
            shopifyRows,
            shopifyPrevRows,
            previousSkuwiseGlobalData,
            globalCountryPayloads,
            dashboardActionItems: hasActionItemsSnapshot ? dashboardActionItems : undefined,
            globalInventoryCountryMetrics,
            backendInventorySummaryOverview,
            dashboardActionSourceMetrics,
            dashboardActionItemsError,

            liveBiReady,
            biStatus,

            lastRefreshAt: finalLastRefreshAt,
            savedAt: Date.now(),
        };
    }, [
        data,
        pnlMarketplace,
        comparisonPeriod,
        convertToDisplayCurrency,
        adsSpendTotal,
        cm2Profit,
        grandTotalRowDisplay?.profit,
        grandTotalRowDisplay?.platform_fee,
        plSummaryTotals?.shipment_charges,
        biDailySeries,
        biPeriods,
        liveBiPayload,
        biAlignedTotals,
        invRows,
        inventoryAlerts,
        inventorySyncWarnings,
        inventoryInsightsData,
        inventoryInsightsRequestKey,
        inventoryInsightResponses,
        inventoryAgeSummaryResponses,
        inventoryInsightsError,
        inventoryUnavailableNotice,
        selectedAgeingTrendBucket,
        monthlySpRows,
        monthlySpTotalSpend,
        targetSummaries,
        prevTargetSummaries,
        shopifyRows,
        shopifyPrevRows,
        previousSkuwiseGlobalData,
        globalCountryPayloads,
        dashboardActionItems,
        hasActionItemsSnapshot,
        globalInventoryCountryMetrics,
        backendInventorySummaryOverview,
        dashboardActionSourceMetrics,
        dashboardActionItemsError,
        liveBiReady,
        biStatus,
        lastRefreshAt,
    ]);

    // const saveLiveCacheToLocalStorage = useCallback((cachePayload?: any) => {
    //     if (typeof window === "undefined") return;

    //     const payloadToSave = cachePayload ?? buildDashboardCachePayload();

    //     localStorage.setItem(
    //         liveCacheKey,
    //         JSON.stringify({
    //             ...payloadToSave,
    //             savedAt: Date.now(),
    //         })
    //     );
    // }, [buildDashboardCachePayload, liveCacheKey]);

    // useEffect(() => {
    //     if (typeof window === "undefined") return;
    //     if (platform !== "global") return;

    //     localStorage.removeItem(liveCacheKey);
    //     localStorage.removeItem("live-dashboard-cache:global:Global");
    // }, [platform, liveCacheKey]);


    // useEffect(() => {
    //     if (!shouldPostCacheRef.current || !isManualRefreshRef.current) return;
    //     if (!data && !liveBiPayload && !invRows.length) return;

    //     const shouldPersist =
    //         !pageLoading &&
    //         !dashboardBusy &&
    //         !loading &&
    //         !biLoading &&
    //         !invLoading &&
    //         !monthlySpLoading &&
    //         !shopifyLoading;

    //     if (!shouldPersist) return;

    //     const payload = buildDashboardCachePayload();

    //     try {
    //         localStorage.setItem(
    //             liveCacheKey,
    //             JSON.stringify({
    //                 ...payload,
    //                 savedAt: Date.now(),
    //             })
    //         );

    //         localStorage.setItem("live-dashboard-cache-init", "initialized");
    //     } catch (e) {
    //         console.error("Failed to write local cache:", e);
    //     }

    //     saveDashboardCacheToBackend(payload)
    //         .then(() => {
    //             shouldPostCacheRef.current = false;
    //             isManualRefreshRef.current = false;
    //         })
    // }, [
    //     buildDashboardCachePayload,
    //     saveDashboardCacheToBackend,
    //     liveCacheKey,
    //     lastRefreshKey,
    //     pageLoading,
    //     dashboardBusy,
    //     loading,
    //     biLoading,
    //     invLoading,
    //     monthlySpLoading,
    //     shopifyLoading,
    //     data,
    //     liveBiPayload,
    //     invRows,
    //     monthlySpRows,
    //     monthlySpTotalSpend,
    //     cacheSaveTick,
    // ]);


    const handleHardRefresh = useCallback(async () => {
        if (isMonthYearNA || refreshStatusChecking || refreshStatusError ||
            verifiedRefreshScope !== refreshStorageKey || isRefreshing || last30Loading || queueingRefreshRef.current) return;
        if (!hasSelectedDayRange && cacheState?.scope !== dashboardCacheScope) return;

        const token = localStorage.getItem("jwtToken");
        if (!token) return;

        const scope = refreshStorageKey;
        const isCurrentScope = () => currentRefreshScopeRef.current === scope && localStorage.getItem("jwtToken") === token;
        const controller = new AbortController();
        let runId: string | null = null;
        let globalRefreshTimeout: number | undefined;
        queueingRefreshRef.current = true;
        shouldPostCacheRef.current = false;
        isManualRefreshRef.current = false;
        setRefreshStarting(true);
        setRefreshStatus({ status: "running", message: "Starting refresh…" });

        const adoptRun = (result: any) => {
            const id = String(result?.refresh_id ?? "");
            if (!id) throw new Error("Refresh did not return a run ID");
            if (isCurrentScope()) {
                observedRefreshRef.current = { scope, id };
                refreshPollingActiveRef.current = true;
                setTrackedRefreshId(id);
                setRefreshStatus({
                    status: "running",
                    message: result.current_step
                        ? `Updating ${String(result.current_step).replace(/_/g, " ")}…`
                        : "Refresh in progress…",
                    completed: result.completed,
                    total: result.total,
                    refreshId: id,
                });
            }
            localStorage.setItem(scope, id);
            localStorage.setItem("live-dashboard-refresh-scope", JSON.stringify(refreshScope));
            return id;
        };

        try {
            const countryWorker = platform === "amazon-uk" || platform === "amazon-us";
            const hasTemplate = !hasSelectedDayRange && cacheState?.scope === dashboardCacheScope && cacheState.hasTemplate;
            if (countryWorker && hasTemplate) {
                const response = await fetch(`${baseURL}/amazon_api/live-dashboard/refresh/background`, {
                    method: "POST",
                    headers: { Authorization: `Bearer ${token}`, Accept: "application/json", "Content-Type": "application/json" },
                    body: JSON.stringify(refreshScope),
                    cache: "no-store",
                });
                const result = await response.json().catch(() => null);
                if (response.status === 409) {
                    const active = await refreshRequest("GET", refreshScope);
                    if (active.status !== "running" && active.status !== "saving") {
                        throw new Error("The previous refresh ended. Click Refresh to start another.");
                    }
                    adoptRun(active);
                } else {
                    if (!response.ok || result?.success !== true) {
                        throw new Error(result?.error || `Could not start refresh (${response.status})`);
                    }
                    adoptRun(result);
                }
                return;
            }

            browserRefreshRef.current = controller;
            const steps = ["mtd_transactions", "inventory_current", ...(showLiveBI ? ["live_mtd_bi"] : [])];
            try {
                const result = await refreshRequest("POST", { ...refreshScope, steps });
                runId = adoptRun(result);
            } catch (error) {
                if (!(error instanceof Error) || !error.message.includes("Refresh already in progress")) throw error;
                const active = await refreshRequest("GET", refreshScope);
                if (active.status !== "running" && active.status !== "saving") throw error;
                adoptRun(active);
                return;
            }

            refreshIdRef.current = runId;
            refreshStepRef.current.clear();
            if (platform === "global") {
                globalRefreshTimeout = window.setTimeout(() => controller.abort(new Error(
                    "Global refresh timed out. Your saved dashboard has been kept. Please try Refresh again."
                )), 180_000);
            }

            const draft = cacheState?.scope === dashboardCacheScope ? buildDashboardCachePayload() : {
                ...buildDashboardCachePayload(),
                data: null,
                liveBiPayload: null,
                last30BiPayload: null,
                dashboardActionItems: undefined,
                inventoryInsightsData: null,
            };
            await runDashboardRefresh(draft, controller.signal, updateRefreshStep);
            try {
                const actionData = await fetchDashboardActionItems(controller.signal);
                if (actionData) Object.assign(draft, actionData);
            } catch (error) {
                draft.dashboardActionItemsError = error instanceof Error ? error.message : "Failed to refresh action items";
            }

            if (controller.signal.aborted || localStorage.getItem("jwtToken") !== token) {
                throw new Error(DASHBOARD_LOAD_CANCELLED_ERROR);
            }
            draft.lastRefreshAt = Date.now();
            draft.savedAt = draft.lastRefreshAt;
            await saveDashboardCacheToBackend(draft, runId);
            if (isCurrentScope()) {
                // Use the same final cache read as a worker refresh.
                setRefreshStatus({ status: "completed", message: "Dashboard updated", refreshId: runId });
            }
        } catch (error) {
            const message = error instanceof Error ? error.message : "Refresh failed";
            if (runId && localStorage.getItem("jwtToken") === token) {
                try {
                    await updateRefreshStep(refreshStepRef.current.values().next().value ?? "mtd_transactions", "failed", message);
                } catch (trackingError) {
                    console.error("Could not record failed dashboard refresh:", trackingError);
                }
            }
            if (isCurrentScope()) setRefreshStatus({ status: "failed", message });
        } finally {
            if (globalRefreshTimeout !== undefined) window.clearTimeout(globalRefreshTimeout);
            if (browserRefreshRef.current === controller) browserRefreshRef.current = null;
            if (runId) {
                if (localStorage.getItem(scope) === runId) localStorage.removeItem(scope);
                refreshIdRef.current = null;
                refreshStepRef.current.clear();
                if (isCurrentScope()) {
                    refreshPollingActiveRef.current = false;
                    setTrackedRefreshId(null);
                }
            }
            queueingRefreshRef.current = false;
            setRefreshStarting(false);
        }
    }, [
        isMonthYearNA, refreshStatusChecking, refreshStatusError, verifiedRefreshScope, refreshStorageKey,
        isRefreshing, last30Loading, hasSelectedDayRange, dashboardCacheScope, cacheState, platform, refreshScope, refreshRequest,
        showLiveBI, buildDashboardCachePayload, runDashboardRefresh, fetchDashboardActionItems, updateRefreshStep,
        saveDashboardCacheToBackend,
    ]);

    useEffect(() => () => browserRefreshRef.current?.abort(), []);

    useEffect(() => {
        if (!shouldPostCacheRef.current || !isManualRefreshRef.current || queueingRefreshRef.current) return;
        if (!data && !liveBiPayload && !invRows.length) return;

        const shouldPersist =
            !pageLoading &&
            !loading &&
            !biLoading &&
            !invLoading &&
            !monthlySpLoading &&
            !shopifyLoading &&
            !dashboardActionItemsLoading;

        if (!shouldPersist) return;

        shouldPostCacheRef.current = false;
        isManualRefreshRef.current = false;
        void saveDashboardCacheToBackend(buildDashboardCachePayload())
            .catch((error) => console.error("Failed to save dashboard cache:", error));
    }, [
        buildDashboardCachePayload,
        saveDashboardCacheToBackend,
        pageLoading,
        loading,
        biLoading,
        invLoading,
        monthlySpLoading,
        shopifyLoading,
        data,
        liveBiPayload,
        invRows,
        monthlySpRows,
        monthlySpTotalSpend,
        dashboardActionItems,
        dashboardActionItemsError,
        dashboardActionItemsLoading,
        cacheSaveTick,
    ]);

    const { todayDay: statsTodayDay } = getRegionDayInfo(activeDateRegion);

    const stats_todayHome =
        typeof todaySalesRaw === "number" && !Number.isNaN(todaySalesRaw)
            ? todaySalesRaw
            : statsTodayDay > 0
                ? stats_mtdHome / statsTodayDay
                : 0;

    const todayByRegion = dashboardAllowedDay;
    const daysInMonthByRegion = dashboardDaysInMonth;

    const proratedTargetToDate = (daysInMonthByRegion > 0)
        ? (todayByRegion / daysInMonthByRegion) * stats_targetHome  // x
        : 0;

    const ADS_SIGN_PLUS = new Set([
        "gross_sales",
        "net_sales",
        "credits",
        "tax_and_credits",
        "misc_transaction",
        "other_transactions",
        "quantity",
        "total_quantity",
    ]);

    const ADS_SIGN_MINUS = new Set([
        "return_quantity",
        "ads_spend",
        "product_spend",
        "display_spend",
        "brand_spend",
        "refund_sales",
        "net_sales_tax_and_credits",
        "promotional_rebates",
        "cogs",
        "fba_fees",
        "selling_fees",
        "marketplace_total",
        "tax",
    ]);

    const getAdsSignForCol = useCallback((colKey: string) => {
        if (ADS_SIGN_PLUS.has(colKey)) return { text: "(+)", className: "text-green-700" };
        if (ADS_SIGN_MINUS.has(colKey)) return { text: "(-)", className: "text-[#ff5c5c]" };
        return null;
    }, []);


    const skuwiseItems = useMemo(() => {
        const items = (data as any)?.skuwise_items;
        return Array.isArray(items) ? items : [];
    }, [data]);

    const idxAds = useMemo(() => labels.findIndex((l) => l === "Advertisements"), [labels]);
    const idxOthers = useMemo(() => labels.findIndex((l) => l === "Others"), [labels]);
    const idxCm2 = useMemo(() => labels.findIndex((l) => l === "CM2 Profit"), [labels]);

    const idxNetSales = useMemo(() => labels.findIndex((l) => l === "Net Sales"), [labels]);
    const idxCogs = useMemo(() => labels.findIndex((l) => l === "COGS"), [labels]);

    const idxTax = useMemo(() => labels.findIndex((l) => l === "Tax"), [labels]);
    const idxCredits = useMemo(() => labels.findIndex((l) => l === "Credits"), [labels]);
    const idxTaxAndCredits = useMemo(
        () => labels.findIndex((l) => l === "Tax & Credits" || l === "Taxes & Credits"),
        [labels]
    );
    const idxCm1Profit = useMemo(() => labels.findIndex((l) => l === "CM1 Profit"), [labels]);

    const valuesPatched = useMemo(() => {
        const copy = [...values];

        const totalRow =
            monthlySkuwiseRowsDisplay.find((r) => r.isTotal) ??
            monthlySkuwiseRowsDisplay.find((r) => String(r.sku || "").toUpperCase() === "GRAND_TOTAL") ??
            monthlySkuwiseRowsDisplay.find((r) => String(r.sku || "").toUpperCase() === "TOTAL") ??
            monthlySkuwiseRowsDisplay.find(
                (r) => String(r.product_name || "").trim().toLowerCase() === "grand total"
            ) ??
            monthlySkuwiseRowsDisplay.find(
                (r) => String(r.product_name || "").trim().toLowerCase() === "total"
            ) ??
            monthlySkuwiseRowsDisplay[monthlySkuwiseRowsDisplay.length - 1];

        if (idxNetSales !== -1) {
            copy[idxNetSales] = toNumberSafe(totalRow?.net_sales ?? 0);
        }

        if (idxCogs !== -1) {
            copy[idxCogs] = Math.abs(toNumberSafe(totalRow?.cogs ?? 0));
        }

        if (idxTax !== -1) {
            copy[idxTax] = Math.abs(toNumberSafe(totalRow?.tax ?? 0));
        }

        if (idxCredits !== -1) {
            copy[idxCredits] = Math.abs(toNumberSafe(totalRow?.credits ?? 0));
        }

        if (idxTaxAndCredits !== -1) {
            copy[idxTaxAndCredits] = Math.abs(toNumberSafe(totalRow?.tax_and_credits ?? 0));
        }

        if (idxCm1Profit !== -1) {
            copy[idxCm1Profit] = toNumberSafe(totalRow?.profit ?? 0);
        }

        if (idxAds !== -1) copy[idxAds] = Number(adsSpendTotal ?? 0);
        if (idxOthers !== -1) copy[idxOthers] = Math.abs(Number(platformFee ?? 0));
        if (idxCm2 !== -1) {
            copy[idxCm2] = Number(
                toNumberSafe(
                    comparisonPeriod === "last30"
                        ? liveBiPayload?.last30_totals?.total_cm2_profit ?? totalRowCm2Profit
                        : totalRow?.total_cm2_profit ??
                            grandTotalRowRaw?.total_cm2_profit ??
                            grandTotalRowDisplay?.total_cm2_profit ??
                            cm2Profit ??
                            totalRow?.cm2_profit ??
                    0
                )
            );
        }

        return copy;
    }, [
        values,
        monthlySkuwiseRowsDisplay,
        idxNetSales,
        idxCogs,
        idxTax,
        idxCredits,
        idxTaxAndCredits,
        idxCm1Profit,
        idxAds,
        idxOthers,
        idxCm2,
        comparisonPeriod,
        liveBiPayload?.last30_totals?.total_cm2_profit,
        totalRowCm2Profit,
        adsSpendTotal,
        platformFee,
        cm2Profit,
        grandTotalRowRaw?.total_cm2_profit,
        grandTotalRowDisplay?.total_cm2_profit,
    ]);

    const targetKpisFromBi = useMemo(() => {
        if (!rangeActive) return null;

        const rangeCurrentSales = biSelectedRangeTotals
            ? convertToDisplayCurrency(
                biSelectedRangeTotals.current.netSales,
                platform === "global" ? "USD" : biSourceCurrency
            )
            : liveBiPayload?.period_sales_home;
        const rangePreviousSales = biSelectedRangeTotals
            ? convertToDisplayCurrency(
                biSelectedRangeTotals.previous.netSales,
                platform === "global" ? "USD" : biSourceCurrency
            )
            : liveBiPayload?.last_month_to_date_home;
        if (!liveBiPayload && !biSelectedRangeTotals) return null;

        return {
            todayHome: liveBiPayload?.today_sales_home ?? 0,
            mtdHome: rangeCurrentSales ?? 0,
            lastMonthTotalHome: liveBiPayload?.last_month_total_home ?? 0,
            lastMonthToDateHome: rangePreviousSales ?? 0,

            reimbursement: {
                current: liveBiPayload?.reimbursement_current_home ?? 0,
                previous: liveBiPayload?.reimbursement_previous_home ?? 0,
            },
        };
    }, [
        rangeActive,
        liveBiPayload,
        biSelectedRangeTotals,
        convertToDisplayCurrency,
        platform,
        biSourceCurrency,
    ]);

    const readCountryCache = useCallback(
        (country: "uk" | "us") => {
            const fromState = globalCountryPayloads[country];
            if (fromState) return fromState;

            if (typeof window === "undefined") return null;

            const key = `live-dashboard-cache:${country}:${country.toUpperCase()}:${selectedStartDay ?? "na"}:${selectedEndDay ?? "na"}`;
            const raw = localStorage.getItem(key);

            if (!raw) return null;

            try {
                return JSON.parse(raw);
            } catch {
                return null;
            }
        },
        [globalCountryPayloads, selectedStartDay, selectedEndDay]
    );

    // const targets_todayHome = stats_todayHome;
    // const targets_mtdHome = targetKpisFromBi ? targetKpisFromBi.mtdHome : stats_mtdHome;
    // const targets_lastMonthTotalHome = targetKpisFromBi ? targetKpisFromBi.lastMonthTotalHome : stats_lastMonthTotalHome;
    // const targets_lastMonthToDateHome = targetKpisFromBi ? targetKpisFromBi.lastMonthToDateHome : stats_lastMtdHome;

    // const targets_reimbursement = targetKpisFromBi ? targetKpisFromBi.reimbursement : reimbursementHome;

    const targets_todayHome = stats_todayHome;

    const targets_mtdHome =
        platform === "global"
            ? globalTargetCardTotals.currentNetSales
            : targetKpisFromBi?.mtdHome ?? stats_mtdHome;

    const targets_lastMonthTotalHome =
        platform === "global"
            ? globalTargetCardTotals.previousNetSalesFullMonth
            : targetKpisFromBi?.lastMonthTotalHome || stats_lastMonthTotalHome;

    const targets_lastMonthToDateHome =
        platform === "global"
            ? globalTargetCardTotals.previousNetSales
            : targetKpisFromBi?.lastMonthToDateHome ?? stats_lastMtdHome;

    const targets_reimbursement = useMemo(() => {
        if (platform === "global") {
            return {
                current: globalTargetCardTotals.currentReimbursement,
                previous: globalTargetCardTotals.previousReimbursement,
            };
        }

        return targetKpisFromBi?.reimbursement || reimbursementHome;
    }, [
        platform,
        targetKpisFromBi,
        reimbursementHome,
        globalTargetCardTotals.currentReimbursement,
        globalTargetCardTotals.previousReimbursement,
    ]);

    const cm2MarginPctForSummary = useMemo(() => {
        return totalRowCm2Margins;
    }, [totalRowCm2Margins]);

    // Use the exact same TACoS source as Business Scenario + Action Items.
    // /dashboard/action-items returns this from the DB-backed monthly totals,
    // so the P&L summary must not recalculate TACoS independently.
    const tacosFromDisplayedCardsForSummary = useMemo(() => {
        if (pnlMarketplace) return toNumber(marketplaceCardMetrics.tacos?.current);

        if (comparisonPeriod === "last30") {
            if (last30CurrentSkuTotal) {
                const netSales = toNumber(last30CurrentSkuTotal.net_sales);
                if (netSales) return calculateTacos(last30CurrentSkuTotal);
            }
            const totalsTacos = liveBiPayload?.last30_totals?.tacos_total_advertising_cost_of_sale;
            if (totalsTacos != null) return toNumber(totalsTacos);
            if (biAlignedTotals?.total_current_tacos != null) return toNumber(biAlignedTotals.total_current_tacos);
            const netSales = toNumber(liveBiPayload?.last30_totals?.net_sales);
            return netSales
                ? (toNumber(liveBiPayload?.last30_totals?.advertising_total) / netSales) * 100
                : 0;
        }

        if (biSelectedRangeTotals) return biSelectedRangeTotals.current.tacos;

        if (dashboardPromotionsPlacement.stage === "in_ads_spend") {
            const placedTacos =
                grandTotalRowRaw?.tacos_total_advertising_cost_of_sale ??
                (data as any)?.derived_totals?.tacos_total_advertising_cost_of_sale ??
                (data as any)?.tacos_total_advertising_cost_of_sale;
            if (placedTacos != null) return toNumber(placedTacos);
        }

        // Primary source:
        // exact same DB-backed TACoS returned by /dashboard/action-items
        if (dashboardActionSourceMetrics?.tacos != null) {
            return toNumber(dashboardActionSourceMetrics.tacos);
        }

        // Fallback while Action Items API is still loading.
        // This comes from the P&L GRAND TOTAL / DB value,
        // not from a frontend Ads / Net Sales recalculation.
        return toNumber(
            plSummaryTotals.acos ??
            (data as any)?.derived_totals?.tacos_total_advertising_cost_of_sale ??
            (data as any)?.derived_totals?.tacos ??
            (data as any)?.tacos_total_advertising_cost_of_sale ??
            0
        );
    }, [
        pnlMarketplace,
        marketplaceCardMetrics,
        comparisonPeriod,
        dashboardPromotionsPlacement.stage,
        biSelectedRangeTotals,
        grandTotalRowRaw?.tacos_total_advertising_cost_of_sale,
        last30CurrentSkuTotal,
        liveBiPayload?.last30_totals?.tacos_total_advertising_cost_of_sale,
        liveBiPayload?.last30_totals?.advertising_total,
        liveBiPayload?.last30_totals?.net_sales,
        biAlignedTotals?.total_current_tacos,
        dashboardActionSourceMetrics?.tacos,
        plSummaryTotals.acos,
        data,
    ]);

    const reimbursementForSummary = useMemo(() => {
        if (comparisonPeriod === "last30") {
            return toNumber(plSummaryTotals.net_reimbursement);
        }

        if (platform === "global") {
            return toNumber(
                plSummaryTotals.net_reimbursement ??
                (data as any)?.derived_totals?.current_net_reimbursement ??
                (data as any)?.current_net_reimbursement
            );
        }

        return toNumber(targets_reimbursement?.current);
    }, [
        comparisonPeriod,
        platform,
        plSummaryTotals.net_reimbursement,
        data,
        targets_reimbursement?.current,
    ]);

    const reimbursementVsCm2PctForSummary = useMemo(() => {
        if (pnlMarketplace) {
            return totalRowCm2Profit ? (reimbursementForSummary / totalRowCm2Profit) * 100 : 0;
        }

        if (comparisonPeriod === "last30") {
            const last30Value = liveBiPayload?.last30_totals?.reimbursement_vs_cm2_margins;
            if (last30Value != null) return toNumber(last30Value);
            const cm2 = toNumber(liveBiPayload?.last30_totals?.total_cm2_profit ?? plSummaryTotals.cm2_profit);
            return cm2 ? (reimbursementForSummary / cm2) * 100 : 0;
        }

        if (platform === "global") {
            return toNumber(
                plSummaryTotals.rembursment_vs_cm2_margins ??
                (data as any)?.derived_totals?.reimbursement_vs_cm2_margins ??
                (data as any)?.reimbursement_vs_cm2_margins
            );
        }

        const cm2 = toNumber(cm2Profit);
        return cm2 ? (reimbursementForSummary / cm2) * 100 : 0;
    }, [
        pnlMarketplace,
        totalRowCm2Profit,
        comparisonPeriod,
        platform,
        liveBiPayload?.last30_totals?.reimbursement_vs_cm2_margins,
        liveBiPayload?.last30_totals?.total_cm2_profit,
        plSummaryTotals.rembursment_vs_cm2_margins,
        plSummaryTotals.cm2_profit,
        data,
        reimbursementForSummary,
        cm2Profit,
    ]);

    const reimbursementVsSalesPctForSummary = useMemo(() => {
        if (pnlMarketplace) {
            return plSummaryTotals.net_sales
                ? (reimbursementForSummary / plSummaryTotals.net_sales) * 100
                : 0;
        }

        if (comparisonPeriod === "last30") {
            const last30Value = liveBiPayload?.last30_totals?.reimbursement_vs_sales;
            if (last30Value != null) return toNumber(last30Value);
            const netSales = toNumber(liveBiPayload?.last30_totals?.net_sales ?? plSummaryTotals.net_sales);
            return netSales ? (reimbursementForSummary / netSales) * 100 : 0;
        }

        if (platform === "global") {
            return toNumber(
                plSummaryTotals.reimbursement_vs_sales ??
                (data as any)?.derived_totals?.reimbursement_vs_sales ??
                (data as any)?.reimbursement_vs_sales
            );
        }

        const netSales = toNumber(plSummaryTotals.net_sales) || toNumber(stats_mtdHome);
        return netSales ? (reimbursementForSummary / netSales) * 100 : 0;
    }, [
        pnlMarketplace,
        comparisonPeriod,
        platform,
        liveBiPayload?.last30_totals?.reimbursement_vs_sales,
        liveBiPayload?.last30_totals?.net_sales,
        plSummaryTotals.reimbursement_vs_sales,
        plSummaryTotals.net_sales,
        data,
        stats_mtdHome,
        reimbursementForSummary,
    ]);

    const rangeCompletedPct = useMemo(() => {
        if (comparisonPeriod === "mtd" && selectedStartDay && selectedEndDay) {
            const safeEndDay = Math.min(selectedEndDay, dashboardAllowedDay);
            const safeStartDay = Math.min(selectedStartDay, safeEndDay);
            const completedDays = safeEndDay - safeStartDay + 1;

            return dashboardDaysInMonth > 0
                ? (completedDays / dashboardDaysInMonth) * 100
                : 0;
        }

        return dashboardDaysInMonth > 0
            ? (dashboardAllowedDay / dashboardDaysInMonth) * 100
            : 0;
    }, [
        selectedStartDay,
        selectedEndDay,
        comparisonPeriod,
        dashboardAllowedDay,
        dashboardDaysInMonth,
    ]);

    type TopTab =
        | "action"
        | "live"
        | "productwise"
        | "summary"
        | "inventory"
        | "reviews";

    const TOP_TABS: { id: TopTab; label: string }[] = [
        { id: "action", label: "Business Scenario" },
        { id: "summary", label: "AI Insights & Recommendations" },
        { id: "live", label: comparisonPeriod === "last30" ? "Last 30 Days Sales" : "MTD Sales" },
        { id: "productwise", label: "P&L Breakdown" },
        { id: "inventory", label: "Inventory Insights" },

        ...(countryName !== "global"
            ? [{ id: "reviews" as TopTab, label: "Customer Reviews" }]
            : []),
    ];

    const HASH_TO_TAB: Record<string, TopTab> = {
        "business-scenario": "action",

        // old links ko bhi break nahi hone denge
        "action-items": "action",
        "business-analysis": "action",

        "live-sales": "live",
        "ai-insights": "summary",
        "pnl-mtd": "productwise",
        "inventory-insights": "inventory",
        "customer-reviews": "reviews",
    };

    const TAB_TO_HASH: Record<TopTab, string> = {
        action: "business-scenario",
        live: "live-sales",
        summary: "ai-insights",
        productwise: "pnl-mtd",
        inventory: "inventory-insights",
        reviews: "customer-reviews",
    };

    const handleConnectAmazonPreview = () => {
        router.push(`/profile/${countryName}/NA/NA`);
    };

    const handleHashNavigation = useCallback((rawHash?: string) => {
        if (typeof window === "undefined") return;

        const hash = (rawHash ?? window.location.hash).replace("#", "");
        if (!hash) return;

        const targetTab = HASH_TO_TAB[hash];
        if (!targetTab) return;

        // Hash-based navigation (including Action Items) should only switch
        // the dashboard tab. The destination section itself handles focused
        // scrolling after it has rendered, so we do not reset the page to top.
        setActiveTab(targetTab);
        setShowDashboardDetails(true);
    }, []);

    useEffect(() => {
        if (typeof window === "undefined") return;

        const onHashChange = () => {
            handleHashNavigation(window.location.hash);
        };

        const onCustomHashNavigate = (event: Event) => {
            const customEvent = event as CustomEvent<{ hash?: string }>;
            if (!customEvent.detail?.hash) return;
            handleHashNavigation(`#${customEvent.detail.hash}`);
        };

        handleHashNavigation(window.location.hash);

        window.addEventListener("hashchange", onHashChange);
        window.addEventListener("page-hash-navigate", onCustomHashNavigate as EventListener);

        return () => {
            window.removeEventListener("hashchange", onHashChange);
            window.removeEventListener("page-hash-navigate", onCustomHashNavigate as EventListener);
        };
    }, [handleHashNavigation]);



    const syncTabToHash = useCallback((tab: TopTab) => {
        if (typeof window === "undefined") return;

        const hash = TAB_TO_HASH[tab];
        if (!hash) return;

        const nextUrl = `${window.location.pathname}#${hash}`;

        // Only update URL. Do not trigger scroll on manual tab switch.
        window.history.replaceState(null, "", nextUrl);
    }, []);

    const returnToOverview = useCallback(() => {
        setShowDashboardDetails(false);
        setActiveTab("action");

        if (typeof window === "undefined") return;

        window.history.replaceState(
            null,
            "",
            `${window.location.pathname}${window.location.search}`
        );

        window.requestAnimationFrame(() => {
            window.scrollTo({ top: 0, left: 0, behavior: "auto" });
        });
    }, []);

    const navigateFromOverview = useCallback(
        (destination: SummaryDestination) => {
            const destinationTab: Record<SummaryDestination, TopTab> = {
                graphs: "live",
                skuBreakdown: "productwise",
                cashFlow: "productwise",
                skuwiseProfit: "productwise",
                businessSummary: "summary",
                inventoryInsights: "inventory",
            };

            const nextTab = destinationTab[destination];
            shouldScrollTabTopRef.current = true;
            setShowDashboardDetails(true);
            setActiveTab(nextTab);
            syncTabToHash(nextTab);
        },
        [syncTabToHash]
    );

    useEffect(() => {
        if (typeof window !== "undefined" && window.location.hash) return;
        setActiveTab("action");
        setShowDashboardDetails(false);
    }, [countryName]);

    const scrollDashboardPageToTop = useCallback(() => {
        if (typeof window === "undefined") return;

        const target = tabTopRef.current || pageTopRef.current;

        const scrollParents: HTMLElement[] = [];

        let parent = target?.parentElement || null;

        while (parent) {
            const style = window.getComputedStyle(parent);
            const overflowY = style.overflowY;

            const canScroll =
                (overflowY === "auto" || overflowY === "scroll") &&
                parent.scrollHeight > parent.clientHeight;

            if (canScroll) {
                scrollParents.push(parent);
            }

            parent = parent.parentElement;
        }

        window.scrollTo({
            top: 0,
            left: 0,
            behavior: "auto",
        });

        document.documentElement.scrollTop = 0;
        document.body.scrollTop = 0;

        scrollParents.forEach((el) => {
            el.scrollTop = 0;
        });
    }, []);

    useEffect(() => {
        if (!shouldScrollTabTopRef.current) return;

        shouldScrollTabTopRef.current = false;

        const scrollNow = () => {
            scrollDashboardPageToTop();
        };

        scrollNow();

        const r1 = requestAnimationFrame(scrollNow);
        const t1 = window.setTimeout(scrollNow, 50);
        const t2 = window.setTimeout(scrollNow, 150);
        const t3 = window.setTimeout(scrollNow, 350);

        return () => {
            cancelAnimationFrame(r1);
            window.clearTimeout(t1);
            window.clearTimeout(t2);
            window.clearTimeout(t3);
        };
    }, [activeTab, scrollDashboardPageToTop]);

    const isStickyGlobal = platform === "global";
    type BackendTacosMetric = "sticky_tacos" | "marketplace_tacos";
    const [backendCardDeltaResult, setBackendCardDeltaResult] = useState<{
        deltas: Record<string, number | null>;
        tacosInputs: Record<BackendTacosMetric, { current: number; previous: number }>;
    } | null>(null);
    const backendCardDeltas = backendCardDeltaResult?.deltas ?? {};
    const last30DeltaPct = (current: unknown, previous: unknown) => {
        const currentValue = toNumber(current);
        const previousValue = toNumber(previous);
        return previousValue !== 0
            ? ((currentValue - previousValue) / Math.abs(previousValue)) * 100
            : 0;
    };

    const roundedMoneyFormatter = (value: number) => {
        const rounded = Math.round(Number(value) || 0);
        return `$${rounded.toLocaleString()}`;
    };

    const stickyTargetHome =
        stats_targetHome && stats_targetHome > 0
            ? stats_targetHome
            : targets_lastMonthTotalHome && targets_lastMonthTotalHome > 0
                ? targets_lastMonthTotalHome
                : stats_lastMonthTotalHome && stats_lastMonthTotalHome > 0
                    ? stats_lastMonthTotalHome
                    : 0;

    const prevMonthTargetHome = useMemo(() => {
        return toNumberSafe(
            prevTargetSummaries[
                targetSummaryCountry as keyof typeof prevTargetSummaries
            ]?.target_sales ?? 0
        );
    }, [prevTargetSummaries, targetSummaryCountry]);

    const stickyPreviousTargetHome =
        prevMonthTargetHome && prevMonthTargetHome > 0
            ? prevMonthTargetHome
            : targets_lastMonthTotalHome && targets_lastMonthTotalHome > 0
                ? targets_lastMonthTotalHome
                : stats_lastMonthTotalHome && stats_lastMonthTotalHome > 0
                    ? stats_lastMonthTotalHome
                    : 0;

    const mtdGrossSalesCurrentPerUnitDisplay = shouldShowDummyUi
        ? dummyStatData.grossSales.currentPerUnit
        : biSelectedRangeTotals
            ? biSelectedRangeTotals.current.grossSalesPerUnit
        : comparisonPeriod === "last30" && last30CurrentSkuTotal
            ? amountPerPeriodUnit(last30CurrentSkuTotal.gross_sales, last30CurrentSkuTotal)
        : hasSelectedPeriodBiData
            ? toNumber(biAlignedTotals?.total_current_gross_sales_per_unit)
            : toNumber(backendDashboardMetric("gross_sales").current_per_unit);

    const mtdGrossSalesPreviousPerUnitDisplay = shouldShowDummyUi
        ? dummyStatData.grossSales.previousPerUnit
        : biSelectedRangeTotals
            ? biSelectedRangeTotals.previous.grossSalesPerUnit
        : comparisonPeriod === "last30" && last30PreviousSkuTotal
            ? amountPerPeriodUnit(last30PreviousSkuTotal.gross_sales, last30PreviousSkuTotal)
        : hasSelectedPeriodBiData
            ? toNumber(biAlignedTotals?.total_previous_gross_sales_per_unit)
            : toNumber(backendDashboardMetric("gross_sales").previous_per_unit);

    const mtdNetSalesCurrentPerUnitDisplay = shouldShowDummyUi
        ? dummyStatData.netSales.currentPerUnit
        : biSelectedRangeTotals
            ? biSelectedRangeTotals.current.netSalesPerUnit
        : comparisonPeriod === "last30" && last30CurrentSkuTotal
            ? amountPerPeriodUnit(last30CurrentSkuTotal.net_sales, last30CurrentSkuTotal)
        : hasSelectedPeriodBiData
            ? toNumber(biAlignedTotals?.total_current_net_sales_per_unit)
            : toNumber(backendDashboardMetric("net_sales").current_per_unit);

    const mtdNetSalesPreviousPerUnitDisplay = shouldShowDummyUi
        ? dummyStatData.netSales.previousPerUnit
        : biSelectedRangeTotals
            ? biSelectedRangeTotals.previous.netSalesPerUnit
        : comparisonPeriod === "last30" && last30PreviousSkuTotal
            ? amountPerPeriodUnit(last30PreviousSkuTotal.net_sales, last30PreviousSkuTotal)
        : hasSelectedPeriodBiData
            ? toNumber(biAlignedTotals?.total_previous_net_sales_per_unit)
            : toNumber(backendDashboardMetric("net_sales").previous_per_unit);

    const mtdCostOfAdsCurrentDisplay = shouldShowDummyUi
        ? dummyStatData.costOfAds.current
        : biSelectedRangeTotals
            ? biSelectedRangeTotals.current.advertising
        : comparisonPeriod === "last30" && last30CurrentSkuTotal
            ? toNumber(last30CurrentSkuTotal.total_advertising_cost ?? last30CurrentSkuTotal.advertising_total_final ?? last30CurrentSkuTotal.total_ads ?? last30CurrentSkuTotal.advertising_total ?? last30CurrentSkuTotal.ads_spend)
        : dashboardPromotionsPlacement.stage === "in_ads_spend"
            ? toNumber(backendDashboardMetric("cost_of_ads").current)
        : hasSelectedPeriodBiData
            ? toNumber(biAlignedTotals?.total_current_advertising)
            : adsSpendTotal;

    const mtdCostOfAdsPreviousDisplay = shouldShowDummyUi
        ? dummyStatData.costOfAds.previous
        : biSelectedRangeTotals
            ? biSelectedRangeTotals.previous.advertising
        : comparisonPeriod === "last30" && last30PreviousSkuTotal
            ? toNumber(last30PreviousSkuTotal.total_advertising_cost ?? last30PreviousSkuTotal.advertising_total_final ?? last30PreviousSkuTotal.total_ads ?? last30PreviousSkuTotal.advertising_total ?? last30PreviousSkuTotal.ads_spend)
        : hasSelectedPeriodBiData
            ? toNumber(biAlignedTotals?.total_previous_advertising)
            : amazonPrevAdsDisp;

    const mtdCostOfAdsCurrentPerUnitDisplay = shouldShowDummyUi
        ? dummyStatData.costOfAds.currentPerUnit
        : biSelectedRangeTotals
            ? biSelectedRangeTotals.current.advertisingPerUnit
        : comparisonPeriod === "last30" && last30CurrentSkuTotal
            ? amountPerPeriodUnit(mtdCostOfAdsCurrentDisplay, last30CurrentSkuTotal)
        : dashboardPromotionsPlacement.stage === "in_ads_spend"
            ? toNumber(backendDashboardMetric("cost_of_ads").current_per_unit)
        : hasSelectedPeriodBiData
            ? toNumber(biAlignedTotals?.total_current_cost_of_ads_per_unit)
            : toNumber(backendDashboardMetric("cost_of_ads").current_per_unit);

    const mtdCostOfAdsPreviousPerUnitDisplay = shouldShowDummyUi
        ? dummyStatData.costOfAds.previousPerUnit
        : biSelectedRangeTotals
            ? biSelectedRangeTotals.previous.advertisingPerUnit
        : comparisonPeriod === "last30" && last30PreviousSkuTotal
            ? amountPerPeriodUnit(mtdCostOfAdsPreviousDisplay, last30PreviousSkuTotal)
        : hasSelectedPeriodBiData
            ? toNumber(biAlignedTotals?.total_previous_cost_of_ads_per_unit)
            : toNumber(backendDashboardMetric("cost_of_ads").previous_per_unit);

    const mtdCostOfAdsDelta = shouldShowDummyUi
        ? dummyStatData.costOfAds.deltaPct
        : comparisonPeriod === "last30"
            ? last30CurrentSkuTotal
                ? last30DeltaPct(
                    mtdCostOfAdsCurrentDisplay,
                    mtdCostOfAdsPreviousDisplay
                )
                : toNumber(biAlignedTotals?.advertising_change_percentage)
            : backendCardDeltas.mtd_cost_of_ads ?? null;

    const mtdTacosCurrent = shouldShowDummyUi
        ? dummyStatData.tacos.current
        : biSelectedRangeTotals
            ? biSelectedRangeTotals.current.tacos
        : comparisonPeriod === "last30"
            ? last30CurrentSkuTotal
                ? calculateTacos(last30CurrentSkuTotal)
                : toNumber(biAlignedTotals?.total_current_tacos)
            : dashboardPromotionsPlacement.stage === "in_ads_spend" &&
                grandTotalRowRaw?.tacos_total_advertising_cost_of_sale != null
            ? toNumber(grandTotalRowRaw.tacos_total_advertising_cost_of_sale)
            : dashboardActionSourceMetrics?.tacos != null
            ? toNumber(dashboardActionSourceMetrics.tacos)
            : hasSelectedPeriodBiData
                ? toNumber(biAlignedTotals?.total_current_tacos)
                : toNumber(
                    grandTotalRowRaw?.tacos_total_advertising_cost_of_sale ??
                    plSummaryTotals.acos ??
                    0
                );

    const mtdTacosPrevious = shouldShowDummyUi
        ? dummyStatData.tacos.previous
        : biSelectedRangeTotals
            ? biSelectedRangeTotals.previous.tacos
        : comparisonPeriod === "last30" && last30PreviousSkuTotal
            ? calculateTacos(last30PreviousSkuTotal)
        : hasSelectedPeriodBiData
            ? toNumber(biAlignedTotals?.total_previous_tacos)
            : toNumber(backendDashboardMetric("tacos").previous);

    const mtdCm2ProfitCurrentForDelta = comparisonPeriod === "last30"
        ? convertToDisplayCurrency(last30Cm2Metrics.current, platform === "global" ? "USD" : biSourceCurrency)
        : hasSelectedPeriodBiData
        ? toNumber(
            biSelectedRangeTotals
                ? biSelectedRangeTotals.current.cm2Profit
                : biAlignedTotals?.total_current_profit_cm2
        )
        : totalRowCm2Profit;

    const mtdCm2ProfitPreviousForDelta = comparisonPeriod === "last30"
        ? convertToDisplayCurrency(last30Cm2Metrics.previous, platform === "global" ? "USD" : biSourceCurrency)
        : hasSelectedPeriodBiData
        ? toNumber(biSelectedRangeTotals?.previous.cm2Profit ?? biAlignedTotals?.total_previous_profit_cm2)
        : convertToDisplayCurrency(prev.cm2Profit ?? 0, amazonDataCurrency);

    const useGlobalLast30Totals = isStickyGlobal && comparisonPeriod === "last30";
    const stickyTacosCurrent = useGlobalLast30Totals
        ? mtdTacosCurrent
        : tacosFromDisplayedCardsForSummary;
    const stickyTacosPrevious = isStickyGlobal && comparisonPeriod !== "last30"
        ? stickyPreviousTotals.tacos
        : mtdTacosPrevious;
    const marketplaceTacosCurrent = toNumber(marketplaceCardMetrics.tacos?.current);
    const marketplaceTacosPrevious = toNumber(marketplaceCardMetrics.tacos?.previous);

    useEffect(() => {
        if (shouldShowDummyUi) {
            setBackendCardDeltaResult(null);
            return;
        }

        const token =
            typeof window !== "undefined" ? localStorage.getItem("jwtToken") : null;
        if (!token) return;

        const controller = new AbortController();

        const metrics = {
            mtd_cost_of_ads: {
                current: mtdCostOfAdsCurrentDisplay,
                previous: mtdCostOfAdsPreviousDisplay,
                round_inputs: true,
            },
            mtd_cm2_profit: {
                current: mtdCm2ProfitCurrentForDelta,
                previous: mtdCm2ProfitPreviousForDelta,
                round_inputs: true,
            },
            mtd_tacos: {
                current: mtdTacosCurrent,
                previous: mtdTacosPrevious,
            },
            sticky_tacos: {
                current: stickyTacosCurrent,
                previous: stickyTacosPrevious,
            },
            marketplace_tacos: {
                current: marketplaceTacosCurrent,
                previous: marketplaceTacosPrevious,
            },
            sticky_target: {
                current: stickyTargetHome,
                previous: stickyPreviousTargetHome,
            },
            sticky_target_trend: {
                current: targets_mtdHome,
                previous: targets_lastMonthToDateHome,
                basis: stickyTargetHome,
                mode: "basis_percentage",
            },
            sticky_target_trend_current: {
                current: targets_mtdHome,
                previous: 0,
                basis: stickyTargetHome,
                completion_percentage: rangeCompletedPct,
                mode: "target_trend",
            },
            sticky_target_trend_previous: {
                current: targets_lastMonthToDateHome,
                previous: 0,
                basis: stickyTargetHome,
                completion_percentage: rangeCompletedPct,
                mode: "target_trend",
            },
            sales_metrics_sales_trend: {
                current: targets_mtdHome,
                previous: targets_lastMonthToDateHome,
            },
            sales_metrics_target_trend: {
                current: targets_mtdHome,
                previous: proratedTargetToDate,
                basis: stats_targetHome,
                mode: "basis_percentage",
            },
            target_reimbursement: {
                current: targets_reimbursement.current,
                previous: targets_reimbursement.previous,
            },
            shopify_units: {
                current: toNumber(shopifyDeriv?.totalOrders),
                previous: toNumber(shopifyPrevDeriv?.totalOrders),
            },
            shopify_sales: {
                current: toNumber(shopifyDeriv?.netSales),
                previous: toNumber(shopifyPrevDeriv?.netSales),
            },
        };

        void fetch(DASHBOARD_CARD_DELTAS_ENDPOINT, {
            method: "POST",
            headers: {
                Accept: "application/json",
                "Content-Type": "application/json",
                Authorization: `Bearer ${token}`,
            },
            body: JSON.stringify({ metrics }),
            signal: controller.signal,
        })
            .then(async (response) => {
                const payload = await response.json().catch(() => null);
                if (!response.ok || !payload?.deltas) {
                    throw new Error(payload?.error || `Card delta request failed: ${response.status}`);
                }
                if (controller.signal.aborted) return;
                setBackendCardDeltaResult({
                    deltas: payload.deltas,
                    tacosInputs: {
                        sticky_tacos: metrics.sticky_tacos,
                        marketplace_tacos: metrics.marketplace_tacos,
                    },
                });
            })
            .catch(() => {
                if (controller.signal.aborted) return;
                setBackendCardDeltaResult(null);
            });

        return () => controller.abort();
    }, [
        shouldShowDummyUi,
        mtdCostOfAdsCurrentDisplay,
        mtdCostOfAdsPreviousDisplay,
        mtdCm2ProfitCurrentForDelta,
        mtdCm2ProfitPreviousForDelta,
        mtdTacosCurrent,
        mtdTacosPrevious,
        stickyTacosCurrent,
        stickyTacosPrevious,
        marketplaceTacosCurrent,
        marketplaceTacosPrevious,
        stickyTargetHome,
        stickyPreviousTargetHome,
        targets_mtdHome,
        targets_lastMonthToDateHome,
        rangeCompletedPct,
        stats_mtdHome,
        stats_lastMtdHome,
        proratedTargetToDate,
        stats_targetHome,
        targets_reimbursement.current,
        targets_reimbursement.previous,
        shopifyDeriv?.totalOrders,
        shopifyPrevDeriv?.totalOrders,
        shopifyDeriv?.netSales,
        shopifyPrevDeriv?.netSales,
    ]);

    const getBackendTacosDelta = (key: BackendTacosMetric, current: number, previous: number) => {
        const inputs = backendCardDeltaResult?.tacosInputs[key];
        return inputs?.current === current && inputs.previous === previous
            ? backendCardDeltas[key] ?? null
            : null;
    };
    const stickyTacosDelta = comparisonPeriod === "last30"
        ? last30DeltaPct(stickyTacosCurrent, stickyTacosPrevious)
        : getBackendTacosDelta("sticky_tacos", stickyTacosCurrent, stickyTacosPrevious);

    const mtdTacosDelta = shouldShowDummyUi
        ? dummyStatData.tacos.deltaPct
        : biSelectedRangeTotals
            ? biSelectedRangeTotals.deltas.tacos
        : comparisonPeriod === "last30"
            ? last30DeltaPct(mtdTacosCurrent, mtdTacosPrevious)
        : backendCardDeltas.mtd_tacos ?? null;

    const stickyKpiPreviousLabel = comparisonPeriod === "last30" ? "Previous 30 days" : prevLabel;
    const stickyKpiItems = [
        {
            label: "Units",
            current: shouldShowDummyUi
                ? dummyStatData.units.current
                : useGlobalLast30Totals
                    ? biCardKpis.curr.units
                : isStickyGlobal && comparisonPeriod !== "last30"
                    ? stickyTableTotals.units
                    : (useBiForAmazonCards ? biCardKpis.curr.units : mtdUnitsCurrent),

            previous: shouldShowDummyUi
                ? dummyStatData.units.previous
                : useGlobalLast30Totals
                    ? biCardKpis.prev.units
                : isStickyGlobal && comparisonPeriod !== "last30"
                    ? stickyPreviousTotals.units
                    : (useBiForAmazonCards ? biCardKpis.prev.units : mtdUnitsPrevious),

            deltaPct: shouldShowDummyUi
                ? dummyStatData.units.deltaPct
                : useGlobalLast30Totals
                    ? biCardKpis.deltas.units
                : isStickyGlobal && comparisonPeriod !== "last30"
                    ? globalMtdCardData.unitsDelta
                    : (useBiForAmazonCards ? biCardKpis.deltas.units : mtdUnitsDelta),

            loading: !shouldShowDummyUi && (
                isStickyGlobal
                    ? (loading || shopifyLoading || biLoading || previousSkuwiseGlobalLoading)
                    : (loading || biLoading)
            ),
            formatter: fmtInt,
            bottomLabel: stickyKpiPreviousLabel,
            className: "bg-white border-[#FDD36F] border-t-4 border-t-[#FDD36F]",
        },
        {
            label: "ASP",
            current: shouldShowDummyUi
                ? dummyStatData.asp.current
                : useGlobalLast30Totals
                    ? biCardKpis.curr.asp
                : isStickyGlobal && comparisonPeriod !== "last30"
                    ? stickyTableTotals.asp
                    : (!isStickyGlobal && productwiseCardTotals
                        ? productwiseCardTotals.asp
                        : showLiveBI && hasSelectedPeriodBiData
                            ? biCardKpis.curr.asp
                            : convertToDisplayCurrency(uk.aspGBP ?? 0, amazonDataCurrency)),

            previous: shouldShowDummyUi
                ? dummyStatData.asp.previous
                : useGlobalLast30Totals
                    ? biCardKpis.prev.asp
                : isStickyGlobal && comparisonPeriod !== "last30"
                    ? stickyPreviousTotals.asp
                    : (showLiveBI && hasSelectedPeriodBiData
                        ? biCardKpis.prev.asp
                        : convertToDisplayCurrency(prev.asp ?? 0, amazonDataCurrency)),

            deltaPct: shouldShowDummyUi
                ? dummyStatData.asp.deltaPct
                : useGlobalLast30Totals
                    ? biCardKpis.deltas.asp
                : isStickyGlobal && comparisonPeriod !== "last30"
                    ? globalMtdCardData.aspDelta
                    : (useBiForAmazonCards
                        ? biCardKpis.deltas.asp
                        : deltas.aspPct),

            loading: !shouldShowDummyUi && (
                isStickyGlobal
                    ? (loading || shopifyLoading || biLoading || previousSkuwiseGlobalLoading)
                    : (loading || biLoading)
            ),
            formatter: formatDisplayAmount,
            previousFormatter: formatDisplayAmount,
            bottomLabel: stickyKpiPreviousLabel,
            className: "bg-white border-[#B75A5A] border-t-4 border-t-[#B75A5A]",
        },
        {
            label: "Net Sales",
            current: shouldShowDummyUi
                ? dummyStatData.netSales.current
                : useGlobalLast30Totals
                    ? biCardKpis.curr.netSales
                : isStickyGlobal && comparisonPeriod !== "last30"
                    ? stickyTableTotals.netSales
                    : (!isStickyGlobal && productwiseCardTotals
                        ? productwiseCardTotals.netSales
                        : showLiveBI && hasSelectedPeriodBiData
                            ? biCardKpis.curr.netSales
                            : convertToDisplayCurrency(uk.netSalesGBP ?? 0, amazonDataCurrency)),

            previous: shouldShowDummyUi
                ? dummyStatData.netSales.previous
                : useGlobalLast30Totals
                    ? biCardKpis.prev.netSales
                : isStickyGlobal && comparisonPeriod !== "last30"
                    ? stickyPreviousTotals.netSales
                    : (showLiveBI && hasSelectedPeriodBiData
                        ? biCardKpis.prev.netSales
                        : convertToDisplayCurrency(prev.netSales ?? 0, amazonDataCurrency)),

            deltaPct: shouldShowDummyUi
                ? dummyStatData.netSales.deltaPct
                : useGlobalLast30Totals
                    ? biCardKpis.deltas.netSales
                : isStickyGlobal && comparisonPeriod !== "last30"
                    ? globalMtdCardData.netSalesDelta
                    : (useBiForAmazonCards
                        ? biCardKpis.deltas.netSales
                        : deltas.netSalesPct),

            loading: !shouldShowDummyUi && (
                isStickyGlobal
                    ? (loading || shopifyLoading || biLoading || previousSkuwiseGlobalLoading)
                    : (loading || biLoading)
            ),
            formatter: (val: number) => formatDisplayAmount(val, "Net Sales"),
            previousFormatter: (val: number) => formatDisplayAmount(val, "Net Sales"),
            currentPerUnit: isStickyGlobal && comparisonPeriod !== "last30"
                ? stickyTableTotals.netSalesPerUnit
                : useGlobalLast30Totals
                    ? mtdNetSalesCurrentPerUnitDisplay
                : (!isStickyGlobal && productwiseCardTotals?.netSalesPerUnit != null
                    ? productwiseCardTotals.netSalesPerUnit
                    : mtdNetSalesCurrentPerUnitDisplay),
            previousPerUnit: isStickyGlobal && comparisonPeriod !== "last30"
                ? stickyPreviousTotals.netSalesPerUnit
                : useGlobalLast30Totals
                    ? mtdNetSalesPreviousPerUnitDisplay
                : mtdNetSalesPreviousPerUnitDisplay,
            perUnitFormatter: formatDisplayAmountNoDecimals,
            bottomLabel: stickyKpiPreviousLabel,
            className: "bg-white border-[#75BBDA] border-t-4 border-t-[#75BBDA]",
        },
        {
            label: "Cost of Ads",
            current: shouldShowDummyUi
                ? dummyStatData.costOfAds.current
                : useGlobalLast30Totals
                    ? mtdCostOfAdsCurrentDisplay
                : isStickyGlobal && comparisonPeriod !== "last30"
                    ? stickyTableTotals.costOfAds
                    : mtdCostOfAdsCurrentDisplay,

            previous: shouldShowDummyUi
                ? dummyStatData.costOfAds.previous
                : useGlobalLast30Totals
                    ? mtdCostOfAdsPreviousDisplay
                : isStickyGlobal && comparisonPeriod !== "last30"
                    ? stickyPreviousTotals.costOfAds
                    : mtdCostOfAdsPreviousDisplay,

            deltaPct: shouldShowDummyUi
                ? dummyStatData.costOfAds.deltaPct
                : useGlobalLast30Totals
                    ? mtdCostOfAdsDelta
                : isStickyGlobal && comparisonPeriod !== "last30"
                    ? globalMtdCardData.adsDelta
                    : mtdCostOfAdsDelta,

            inverseDelta: true,
            currentPerUnit: shouldShowDummyUi
                ? dummyStatData.costOfAds.currentPerUnit
                : useGlobalLast30Totals
                    ? mtdCostOfAdsCurrentPerUnitDisplay
                : isStickyGlobal && comparisonPeriod !== "last30"
                    ? stickyTableTotals.costOfAdsPerUnit
                    : mtdCostOfAdsCurrentPerUnitDisplay,
            previousPerUnit: shouldShowDummyUi
                ? dummyStatData.costOfAds.previousPerUnit
                : useGlobalLast30Totals
                    ? mtdCostOfAdsPreviousPerUnitDisplay
                : isStickyGlobal && comparisonPeriod !== "last30"
                    ? stickyPreviousTotals.costOfAdsPerUnit
                    : mtdCostOfAdsPreviousPerUnitDisplay,
            perUnitFormatter: formatDisplayAmountNoDecimals,
            loading: !shouldShowDummyUi && (
                isStickyGlobal
                    ? (loading || shopifyLoading || previousSkuwiseGlobalLoading)
                    : (loading || (hasSelectedPeriodBiData ? biLoading : false))
            ),
            formatter: (val: number) => formatDisplayAmount(val, "Cost of Ads"),
            previousFormatter: (val: number) => formatDisplayAmount(val, "Cost of Ads"),
            bottomLabel: stickyKpiPreviousLabel,
            className: "bg-white border-[#C49466] border-t-4 border-t-[#C49466]",
        },

        {
            label: "TACoS",
            current: shouldShowDummyUi ? dummyStatData.tacos.current : stickyTacosCurrent,
            previous: shouldShowDummyUi ? dummyStatData.tacos.previous : stickyTacosPrevious,
            deltaPct: shouldShowDummyUi
                ? dummyStatData.tacos.deltaPct
                : stickyTacosDelta,

            inverseDelta: true,
            loading: !shouldShowDummyUi && (
                isStickyGlobal
                    ? (loading || shopifyLoading || previousSkuwiseGlobalLoading)
                    : (loading || (hasSelectedPeriodBiData ? biLoading : false))
            ),
            formatter: fmtPct2,
            previousFormatter: fmtPct2,
            bottomLabel: stickyKpiPreviousLabel,
            className: "bg-white border-[#3A8EA4] border-t-4 border-t-[#3A8EA4]",
        },

        {
            label: "CM2 Profit",
            current: shouldShowDummyUi
                ? dummyStatData.cm2Profit.current
                : comparisonPeriod === "last30"
                    ? mtdCm2ProfitCurrentForDelta
                : biSelectedRangeTotals
                    ? convertToDisplayCurrency(biSelectedRangeTotals.current.cm2Profit, biSourceCurrency)
                : isStickyGlobal
                    ? stickyTableTotals.cm2Profit
                    : totalRowCm2Profit,

            previous: shouldShowDummyUi
                ? dummyStatData.cm2Profit.previous
                : comparisonPeriod === "last30"
                    ? mtdCm2ProfitPreviousForDelta
                : biSelectedRangeTotals
                    ? convertToDisplayCurrency(biSelectedRangeTotals.previous.cm2Profit, biSourceCurrency)
                : isStickyGlobal
                    ? stickyPreviousTotals.cm2Profit
                    : convertToDisplayCurrency(prev.cm2Profit ?? 0, amazonDataCurrency),

            deltaPct: shouldShowDummyUi
                ? dummyStatData.cm2Profit.deltaPct
                : comparisonPeriod === "last30"
                    ? last30Cm2Metrics.delta
                : isStickyGlobal
                    ? globalMtdCardData.cm2ProfitDelta
                    : backendCardDeltas.mtd_cm2_profit ?? null,

            loading: !shouldShowDummyUi && (
                isStickyGlobal
                    ? (loading || shopifyLoading || previousSkuwiseGlobalLoading)
                    : loading
            ),

            formatter: (val: number) =>
                formatCurrentAmountWithPct(
                    val,
                    shouldShowDummyUi
                        ? dummyStatData.cm2ProfitPct.current
                        : comparisonPeriod === "last30"
                            ? last30Cm2Metrics.currentMargin
                        : isStickyGlobal
                            ? stickyTableTotals.cm2MarginPct
                            : hasSelectedPeriodBiData
                                ? toNumber(biAlignedTotals?.total_current_profit_percentage)
                                : toNumber(backendDashboardMetric("cm2_profit").current_percentage),
                    "CM2 Profit"
                ),
            previousFormatter: (val: number) =>
                formatAmountWithPct(
                    val,
                    shouldShowDummyUi
                        ? dummyStatData.cm2ProfitPct.previous
                        : comparisonPeriod === "last30"
                            ? last30Cm2Metrics.previousMargin
                        : isStickyGlobal
                            ? stickyPreviousTotals.cm2MarginPct
                            : hasSelectedPeriodBiData
                                ? toNumber(biAlignedTotals?.total_previous_profit_percentage)
                                : toNumber(backendDashboardMetric("cm2_profit").previous_percentage),
                    "CM2 Profit"
                ),
            bottomLabel: stickyKpiPreviousLabel,
            className: "bg-white border-[#B8C78C] border-t-4 border-t-[#B8C78C]",
        },

        {
            label: "Target",
            current: shouldShowDummyUi
                ? 0
                : stickyTargetHome,

            previous: shouldShowDummyUi
                ? 0
                : stickyPreviousTargetHome,

            deltaPct: shouldShowDummyUi
                ? null
                : backendCardDeltas.sticky_target ?? null,

            loading: !shouldShowDummyUi && loading,

            formatter: (val: number) =>
                formatDisplayAmount(Math.round(val), "Net Sales"),

            previousFormatter: (val: number) =>
                formatDisplayAmount(Math.round(val), "Net Sales"),

            bottomLabel: prevLabel,
            className: "bg-white border-[#7B9A6D] border-t-4 border-t-[#7B9A6D]",
        },

        {
            label: "Target Trend",

            current: shouldShowDummyUi
                ? dummySalesTargetStats.targetTrendPct
                : backendCardDeltas.sticky_target_trend_current ?? 0,

            previous: shouldShowDummyUi
                ? 0
                : backendCardDeltas.sticky_target_trend_previous ?? 0,

            deltaPct: shouldShowDummyUi
                ? dummySalesTargetStats.targetTrendPct
                : backendCardDeltas.sticky_target_trend ?? null,

            loading: !shouldShowDummyUi && loading,

            formatter: fmtPct,
            previousFormatter: fmtPct,

            bottomLabel: prevLabel,
            className: "bg-white border-[#ED9F50] border-t-4 border-t-[#ED9F50]",
        },
    ];


    const finalBarLabels = shouldShowDummyUi ? dummyBarLabels : labels;

    const getPnlGraphValues = (grand: GrandTotalSkuwiseRow) => {
        const currentPlatformFee = toNumber(
            grand?.platform_fee ??
            grand?.platformfeenew ??
            grand?.other_transactions ??
            grand?.other
        );

        return {
            "Net Sales": toNumber(grand?.net_sales),

            "COGS": toNumber(grand?.cogs),

            "Marketplace Fees": toNumber(
                grand?.amazon_fees ??
                (
                    toNumber(grand?.fba_fees) +
                    toNumber(grand?.selling_fees)
                )
            ),

            "Tax & Credits": toNumber(
                grand?.tax_and_credits ??
                (
                    toNumber(grand?.tax) +
                    toNumber(grand?.credits)
                )
            ),

            "Advertisements": toNumber(
                grand?.total_ads ??
                grand?.advertising_fees ??
                grand?.ads_spend
            ),

            // ✅ use platform_fee for current Other Transactions bar
            "Other Transactions": currentPlatformFee,
            "Others": currentPlatformFee,
            "Other Charges": currentPlatformFee,

            "CM1 Profit": toNumber(
                grand?.profit ??
                grand?.cm1_profit_per
            ),

            "CM2 Profit": toNumber(
                grand?.total_cm2_profit ??
                grand?.cm2_profit
            ),
        } as Record<string, number>;
    };

    const globalCurrentGraphValues = useMemo(() => {
        const rows =
            platform === "global" && Array.isArray(data?.skuwise_items_global)
                ? data.skuwise_items_global
                : Array.isArray(data?.skuwise_items)
                    ? data.skuwise_items
                    : monthlySkuwiseRows || [];

        return getPnlGraphValues(getGrandTotalRow(rows));
    }, [platform, data, monthlySkuwiseRows]);

    const finalBarValues = useMemo(() => {
        if (shouldShowDummyUi) {
            return dummyBarValues;
        }

        if (pnlMarketplaceFinancials) {
            const totals = getPnlGraphValues(findSkuwiseTotalRow(pnlMarketplaceFinancials.current) ?? {});
            return finalBarLabels.map((label) => Math.round(toNumber(totals[label])));
        }

        if (comparisonPeriod === "last30") {
            const totals = getPnlGraphValues(last30CurrentSkuTotal ?? {});
            return finalBarLabels.map((label) => Math.round(convertToDisplayCurrency(
                toNumber(totals[label]), platform === "global" ? "USD" : biSourceCurrency
            )));
        }

        if (platform === "global") {
            return finalBarLabels.map((label) =>
                Math.round(toNumber(globalCurrentGraphValues[label]))
            );
        }

        return valuesPatched;
    }, [
        shouldShowDummyUi,
        dummyBarValues,
        pnlMarketplaceFinancials,
        platform,
        finalBarLabels,
        globalCurrentGraphValues,
        valuesPatched,
        comparisonPeriod,
        last30CurrentSkuTotal,
        convertToDisplayCurrency,
        biSourceCurrency,
    ]);

    const globalPreviousGraphValues = useMemo(() => {
        const prevAligned = previousSkuwiseGlobalData?.aligned_totals_global || {};
        const prevDerived = previousSkuwiseGlobalData?.derived_totals_global || {};
        const prevDashboard = previousSkuwiseGlobalData?.dashboard_totals_global || {};

        const previousNetSales = toNumber(
            prevDashboard.net_sales ??
            prevAligned.total_previous_net_sales ??
            prevDerived.net_sales
        );

        const previousAdvertising = toNumber(
            prevDashboard.advertising_fees ??
            prevAligned.total_previous_advertising ??
            prevDerived.advertising_fees
        );

        const previousPlatformFees = toNumber(
            prevDashboard.platform_fee ??
            prevAligned.total_previous_platform_fees ??
            prevDerived.platform_fee ??
            prevDerived.platformfeenew
        );

        const previousCm1Profit = toNumber(
            prevDashboard.profit ??
            prevAligned.total_previous_profit ??
            prevDerived.profit ??
            prevDerived.cm1_profit
        );

        const previousCm2Profit = toNumber(
            prevDashboard.cm2_profit ??
            prevAligned.total_previous_profit_cm2 ??
            prevDerived.cm2_profit
        );

        const previousCogs = toNumber(
            prevDashboard.cogs ??
            prevDerived.cogs ??
            prevDerived.cost_of_unit_sold
        );

        const previousMarketplaceFees = toNumber(
            prevDashboard.amazon_fees ??
            prevDerived.amazon_fees ??
            prevDerived.marketplace_fees ??
            (
                toNumber(prevDerived.fba_fees) +
                toNumber(prevDerived.selling_fees)
            )
        );

        const previousTaxAndCredits = toNumber(
            prevDashboard.tax_and_credits ??
            prevDerived.tax_and_credits ??
            prevDerived.tex_and_credits ??
            (
                toNumber(prevDerived.tax) +
                toNumber(prevDerived.credits)
            )
        );

        return {
            "Net Sales": previousNetSales,
            "COGS": previousCogs,
            "Marketplace Fees": previousMarketplaceFees,
            "Tax & Credits": previousTaxAndCredits,
            "Advertisements": previousAdvertising,
            "Others": previousPlatformFees,
            "Other Charges": previousPlatformFees,
            "CM1 Profit": previousCm1Profit,
            "CM2 Profit": previousCm2Profit,
        } as Record<string, number>;
    }, [previousSkuwiseGlobalData]);

    const finalPrevBarValues = useMemo(() => {
        if (shouldShowDummyUi) {
            return dummyPrevBarValues;
        }

        if (pnlMarketplaceFinancials) {
            const totals = getPnlGraphValues(findSkuwiseTotalRow(pnlMarketplaceFinancials.previous) ?? {});
            return finalBarLabels.map((label) => Math.round(toNumber(totals[label])));
        }

        if (comparisonPeriod === "last30") {
            const totals = getPnlGraphValues(last30PreviousSkuTotal ?? {});
            return finalBarLabels.map((label) => Math.round(convertToDisplayCurrency(
                toNumber(totals[label]), platform === "global" ? "USD" : biSourceCurrency
            )));
        }

        if (platform === "global") {
            return finalBarLabels.map((label) =>
                Math.round(toNumber(globalPreviousGraphValues[label]))
            );
        }

        return prevValues;
    }, [
        shouldShowDummyUi,
        dummyPrevBarValues,
        pnlMarketplaceFinancials,
        platform,
        finalBarLabels,
        globalPreviousGraphValues,
        prevValues,
        comparisonPeriod,
        last30PreviousSkuTotal,
        convertToDisplayCurrency,
        biSourceCurrency,
    ]);

    const finalAllValuesZero = shouldShowDummyUi ? false : pnlMarketplace
        ? [...finalBarValues, ...finalPrevBarValues].every((value) => value === 0)
        : allValuesZero;

    const finalBiDailySeriesHome: GraphDailySeries | null = shouldShowDummyUi
        ? (dummyBiDailySeriesHome as GraphDailySeries)
        : biDailySeriesHome;

    const finalBiPeriods = shouldShowDummyUi ? dummyBiPeriods : biPeriods;

    // const finalMonthlySkuwiseRowsForTable = shouldShowDummyUi
    //     ? dummyMonthlySkuwiseRowsForTable
    //     : monthlySkuwiseRowsForTable;


    const liveBiGraphLoading =
        !shouldShowDummyUi &&
        biUiLoading &&
        !finalBiDailySeriesHome;

    const previousSkuwiseRowsForDelta = useMemo(() => {
        if (platform === "global") {
            return Array.isArray(previousSkuwiseGlobalData?.skuwise_items_global)
                ? previousSkuwiseGlobalData.skuwise_items_global
                : [];
        }

        return Array.isArray((data as any)?.previous_period?.sku_metrics)
            ? (data as any).previous_period.sku_metrics
            : [];
    }, [platform, previousSkuwiseGlobalData, data]);

    const finalMonthlySkuwiseRowsForTable = useMemo<MonthlySkuwiseTableRow[]>(() => {
        if (shouldShowDummyUi) {
            return dummyMonthlySkuwiseRowsForTable;
        }

        return monthlySkuwiseRowsForTable;
    }, [
        shouldShowDummyUi,
        dummyMonthlySkuwiseRowsForTable,
        monthlySkuwiseRowsForTable,
    ]);

    const dashboardHasFetchedCurrentSalesData = useMemo(() => {
        if (shouldShowDummyUi) return false;

        return Boolean(
            data ||
            liveBiPayload ||
            biDailySeries ||
            biAlignedTotals ||
            monthlySkuwiseRows.length ||
            finalMonthlySkuwiseRowsForTable.length
        );
    }, [
        shouldShowDummyUi,
        data,
        liveBiPayload,
        biDailySeries,
        biAlignedTotals,
        monthlySkuwiseRows.length,
        finalMonthlySkuwiseRowsForTable.length,
    ]);

    const hasCurrentMonthSalesData = useMemo(() => {
        if (shouldShowDummyUi) return true;

        const hasRowsFromApi = CURRENT_SALES_ROW_COLLECTION_KEYS.some((key) =>
            hasCurrentSalesRows((data as any)?.[key])
        );

        return (
            hasRowsFromApi ||
            hasCurrentSalesRows(monthlySkuwiseRows) ||
            hasCurrentSalesRows(finalMonthlySkuwiseRowsForTable) ||
            hasCurrentSalesTotals(
                (data as any)?.totals,
                (data as any)?.derived_totals,
                (data as any)?.derived_totals_global,
                (data as any)?.derived_totals_uk,
                (data as any)?.derived_totals_us,
                (data as any)?.derived_totals_ca,
                liveBiPayload,
                liveBiPayload?.aligned_totals,
                biAlignedTotals
            ) ||
            hasCurrentSalesInDailySeries(biDailySeries) ||
            hasCurrentSalesInDailySeries(liveBiPayload?.daily_series)
        );
    }, [
        shouldShowDummyUi,
        data,
        monthlySkuwiseRows,
        finalMonthlySkuwiseRowsForTable,
        liveBiPayload,
        biAlignedTotals,
        biDailySeries,
    ]);

    const salesDelayNoticeKey = useMemo(
        () =>
            [
                liveDashboardCountry,
                activeDateRegion,
                currentDisplayMonth.monthName,
                currentDisplayMonth.year,
                dashboardAllowedEndISO,
                selectedStartDay ?? "na",
                selectedEndDay ?? "na",
            ].join(":"),
        [
            liveDashboardCountry,
            activeDateRegion,
            currentDisplayMonth.monthName,
            currentDisplayMonth.year,
            dashboardAllowedEndISO,
            selectedStartDay,
            selectedEndDay,
        ]
    );

    const shouldShowSalesDelayNotice =
        !shouldShowDummyUi &&
        !unauthorized &&
        amazonIntegrated &&
        dashboardAllowedDay === 1 &&
        dashboardHasFetchedCurrentSalesData &&
        !hasCurrentMonthSalesData &&
        !pageLoading &&
        !error &&
        !biError &&
        dismissedSalesDelayNoticeKey !== salesDelayNoticeKey;

    useEffect(() => {
        if (
            hasCurrentMonthSalesData ||
            dashboardAllowedDay !== 1 ||
            !dashboardHasFetchedCurrentSalesData
        ) {
            setDismissedSalesDelayNoticeKey(null);
        }
    }, [
        hasCurrentMonthSalesData,
        dashboardAllowedDay,
        dashboardHasFetchedCurrentSalesData,
        salesDelayNoticeKey,
    ]);

    const handleExploreOtherTabsFromSalesDelay = useCallback(() => {
        setDismissedSalesDelayNoticeKey(salesDelayNoticeKey);

        const nextTab: TopTab = activeTab === "inventory" ? "summary" : "inventory";
        shouldScrollTabTopRef.current = true;
        setActiveTab(nextTab);
        syncTabToHash(nextTab);
    }, [activeTab, salesDelayNoticeKey, syncTabToHash]);

    const handleDownloadPlProductwiseMtd = useCallback(() => {
        try {

            const isTotalExportRow = (row: any) =>
                !!row?.isTotal ||
                String(row?.sku || "").trim().toUpperCase() === "GRAND_TOTAL" ||
                String(row?.sku || "").trim().toUpperCase() === "TOTAL" ||
                ["grand total", "total"].includes(
                    String(row?.product_name || "").trim().toLowerCase()
                );

            const sourceRows = (monthlySkuwiseRowsDisplay || []).filter((row: any) =>
                !isTotalExportRow(row)
            );
            const getExportSortValue = (row: any) => {
                switch (plSortConfig.key) {
                    case "marketplace_total":
                        return Math.abs(
                            toNumber(row.amazon_fees) ||
                                toNumber(row.marketplace_fees) ||
                                toNumber(row.fba_fees) + toNumber(row.selling_fees)
                        );
                    case "product_name":
                        return getSkuwiseDisplayProductName(row).toLowerCase();
                    case "sku":
                        return String(row.sku || "").toLowerCase();
                    case "other_transactions":
                        return getProductwiseOtherTransactionsTotal(row);
                    default:
                        return toNumber((row as any)[plSortConfig.key]);
                }
            };
            const sortedExportRows = [...sourceRows].sort((a, b) => {
                const aDisc = isDiscontinuedSkuRow(a);
                const bDisc = isDiscontinuedSkuRow(b);
                if (aDisc !== bDisc) return aDisc ? 1 : -1;

                const aValue = getExportSortValue(a);
                const bValue = getExportSortValue(b);
                const direction = plSortConfig.direction === "desc" ? -1 : 1;
                return typeof aValue === "number" && typeof bValue === "number"
                    ? (aValue - bValue) * direction
                    : String(aValue).localeCompare(String(bValue)) * direction;
            });
            const allRowsToExport = [
                ...sortedExportRows.map((row: any, index: number) => ({
                    ...row,
                    sno: index + 1,
                    isOthers: false,
                    isTotal: false,
                })),
                ...monthlySkuwiseRowsDisplay.filter(isTotalExportRow).map((row: any) => ({
                    ...row,
                    product_name: "Total",
                    isTotal: true,
                    isOthers: false,
                })),
            ];

            const rowsToExport = allRowsToExport.filter((r: any) => {
                const sku = String(r?.sku || "").trim().toUpperCase();
                const pn = String(r?.product_name || "").trim().toLowerCase();

                // remove grouped/summary "Others"
                if (r?.isOthers || sku === "OTHERS" || pn === "others") return false;

                // keep real items and total row
                return sku || pn || r?.isTotal;
            });

            if (!rowsToExport.length) return;

            const periodLabel = formattedMonthYear;
            const titleCountry = pnlCountryName === "global" ? "Global" : pnlCountryName.toUpperCase();

            const companyName =
                (userData as any)?.companyName ||
                (userData as any)?.company_name ||
                (userData as any)?.company ||
                "";

            const n = (v: any) => Number(v ?? 0) || 0;

            const totalRow: any =
                rowsToExport.find((r: any) => r?.isTotal) ||
                rowsToExport.find((r: any) => String(r?.sku || "").toUpperCase() === "GRAND_TOTAL") ||
                rowsToExport.find((r: any) => String(r?.product_name || "").toLowerCase() === "total") ||
                {};

            const dataRows = rowsToExport.map((r: any) => {
                const netUnitsSold = n(
                    r.total_quantity ??
                    (toNumber(r.quantity) - toNumber(r.return_quantity))
                );
                const marketplaceTotal =
                    Math.abs(n(r.fba_fees)) + Math.abs(n(r.selling_fees));
                const otherTransactionsTotal = getProductwiseOtherTransactionsTotal(r);

                if (isUsPnlSkuLayout) {
                    return {
                        "Sno.": r.isTotal ? "" : r.sno ?? "",

                        "Product Name": r.isTotal
                            ? "Total"
                            : r.isOthers
                                ? "Others"
                                : r.product_name,

                        ...(platform !== "global"
                            ? {
                                "SKU": r.isOthers || r.isTotal ? "-" : r.sku || "-",
                            }
                            : {}),

                        "Units Sold": n(r.quantity),
                        "Return": n(r.return_quantity),
                        "Net Units Sold": netUnitsSold,
                        "ASP": n(r.asp),

                        "Gross Sales": n(r.gross_sales),
                        "Sales - Refund": n(r.refund_sales),
                        "Promotions": Math.abs(n(r.promotional_rebates)),
                        "Net Sales": n(r.net_sales),

                        "Promotions %": Math.abs(n(r.promotional_rebates_percentage)),

                        "COGS": n(r.cogs),

                        "Selling Fees": Math.abs(n(r.selling_fees)),
                        "FBA Fees": Math.abs(n(r.fba_fees)),
                        "Total Fees": marketplaceTotal,
                        "Amazon Fees %": n(r.amazon_fee_percentage),

                        "Net Taxes": Math.abs(n(r.tax ?? r.net_taxes)),
                        "Net Credits": n(r.credits ?? r.net_credits),
                        "Misc. Transactions": Math.abs(n(r.misc_transaction)),
                        "Other Transactions": otherTransactionsTotal,

                        "CM1 Profit": n(r.profit),
                        "CM1 Profit Per Unit": n(r.cm1_profit_per_unit),
                        "CM1 Profit %": n(r.cm1_profit_per),

                        "Sponsored Product": n(r.product_spend),
                        "Sponsored Display": n(r.display_spend),
                        "Ads Spend": n(r.ads_spend),

                        "ACOS %": n(r.acos),

                        "CM2 Profit": n(r.cm2_profit),
                        "CM2 Profit Per Unit": n(r.cm2_profit_per_unit),
                        "CM2 Profit %": n(r.cm2_profit_per),
                    };
                }

                return {
                    "S.No": r.isTotal ? "" : r.sno ?? "",
                    "Product Name": r.isTotal ? "Total" : r.isOthers ? "Others" : r.product_name,
                    "SKU": r.isOthers || r.isTotal ? "-" : r.sku || "-",

                    "Units Sold": n(r.quantity),
                    "Return": n(r.return_quantity),
                    "Total Units": netUnitsSold,
                    "ASP": n(r.asp),

                    "Gross Sales": n(r.gross_sales),
                    "Sales - Refund": n(r.refund_sales),
                    "Taxes and Credits": n(r.net_sales_tax_and_credits ?? r.tax_and_credits),
                    "Net Sales": n(r.net_sales),

                    "Promotions": Math.abs(n(r.promotional_rebates)),
                    "Promotions %": Math.abs(n(r.promotional_rebates_percentage)),

                    "COGS": n(r.cogs),

                    "Selling Fees": Math.abs(n(r.selling_fees)),
                    "FBA Fees": Math.abs(n(r.fba_fees)),

                    "Marketplace Fees": marketplaceTotal,
                    "Amazon Fees %": n(r.amazon_fee_percentage),
                    "Tax": n(r.tax),
                    "Credits": n(r.credits),
                    "Tax & Credits": n(r.tax_and_credits),

                    "CM1 Profit Per Unit": n(r.cm1_profit_per_unit),
                    "CM1 Profit %": n(r.cm1_profit_per),
                    "CM1 Profit": n(r.profit),

                    "Sponsored Product": n(r.product_spend),
                    "Sponsored Display": n(r.display_spend),
                    "Ads Spend": n(r.ads_spend),

                    "ACOS %": n(r.acos),

                    "CM2 Profit Per Unit": n(r.cm2_profit_per_unit),
                    "CM2 Profit %": n(r.cm2_profit_per),
                    "CM2 Profit": n(r.cm2_profit),
                };
            });

            const availableExportColumns = Object.keys(dataRows[0] || {});
            let exportColumnOrder = [...availableExportColumns];
            const promotionColumns = ["Promotions", "Promotions %"];
            const moveExportColumns = (
                columnsToMove: string[],
                anchorColumns: string[],
                side: "before" | "after"
            ) => {
                const moving = columnsToMove.filter((column) => exportColumnOrder.includes(column));
                if (!moving.length) return;
                exportColumnOrder = exportColumnOrder.filter((column) => !moving.includes(column));
                const anchorIndexes = anchorColumns
                    .map((column) => exportColumnOrder.indexOf(column))
                    .filter((index) => index >= 0);
                const insertAt = anchorIndexes.length
                    ? side === "before"
                        ? Math.min(...anchorIndexes)
                        : Math.max(...anchorIndexes) + 1
                    : exportColumnOrder.length;
                exportColumnOrder.splice(insertAt, 0, ...moving);
            };

            if (dashboardPromotionsPlacement.stage === "in_ads_spend") {
                moveExportColumns(promotionColumns, ["Ads Spend"], "before");
            } else if (
                dashboardPromotionsPlacement.stage !== "in_net_sales" &&
                dashboardPromotionsPlacement.stage !== "before_cm1" &&
                dashboardPromotionsPlacement.stage !== "after_cm1"
            ) {
                moveExportColumns(promotionColumns, ["COGS"], "before");
            } else if (
                dashboardPromotionsPlacement.stage === "before_cm1" ||
                dashboardPromotionsPlacement.stage === "after_cm1"
            ) {
                const promotionAnchorColumns: Record<string, string[]> = {
                    sales: ["Gross Sales", "Sales - Refund", "Net Sales"],
                    net_sales: ["Net Sales"],
                    cogs: ["COGS"],
                    marketplace_fees: ["Selling Fees", "FBA Fees", "Total Fees", "Marketplace Fees", "Amazon Fees %"],
                    other_transactions: ["Net Taxes", "Net Credits", "Misc. Transactions", "Other Transactions", "Tax", "Credits", "Tax & Credits"],
                    profit: ["CM1 Profit Per Unit", "CM1 Profit %", "CM1 Profit"],
                    ads_spend: ["Sponsored Product", "Sponsored Display", "Ads Spend"],
                    cm2_profit: ["CM2 Profit Per Unit", "CM2 Profit %", "CM2 Profit"],
                };
                const anchor = promotionAnchorColumns[dashboardPromotionsPlacement.anchor] || ["Net Sales"];
                const moving = promotionColumns.filter((column) => exportColumnOrder.includes(column));
                exportColumnOrder = exportColumnOrder.filter((column) => !moving.includes(column));
                const anchorIndexes = anchor
                    .map((column) => exportColumnOrder.indexOf(column))
                    .filter((index) => index >= 0);
                const salesEnd = ["Gross Sales", "Sales - Refund", "Net Sales"]
                    .map((column) => exportColumnOrder.indexOf(column))
                    .filter((index) => index >= 0);
                const profitIndexes = ["CM1 Profit Per Unit", "CM1 Profit %", "CM1 Profit"]
                    .map((column) => exportColumnOrder.indexOf(column))
                    .filter((index) => index >= 0);
                const requestedIndex = anchorIndexes.length
                    ? dashboardPromotionsPlacement.side === "before"
                        ? Math.min(...anchorIndexes)
                        : Math.max(...anchorIndexes) + 1
                    : exportColumnOrder.length;
                let insertion = Math.max(
                    requestedIndex,
                    salesEnd.length ? Math.max(...salesEnd) + 1 : 0
                );
                const cm2Index = exportColumnOrder.indexOf("CM2 Profit Per Unit") >= 0
                    ? exportColumnOrder.indexOf("CM2 Profit Per Unit")
                    : exportColumnOrder.indexOf("CM2 Profit");
                if (dashboardPromotionsPlacement.stage === "after_cm1") {
                    if (profitIndexes.length) insertion = Math.max(insertion, Math.max(...profitIndexes) + 1);
                    if (cm2Index >= 0) insertion = Math.min(insertion, cm2Index);
                } else if (profitIndexes.length) {
                    insertion = Math.min(insertion, Math.min(...profitIndexes));
                }
                exportColumnOrder.splice(insertion, 0, ...moving);
            }

            if (dashboardAmazonFeesPlacement.stage === "in_net_sales") {
                moveExportColumns(["Selling Fees", "FBA Fees", "Total Fees", "Marketplace Fees", "Amazon Fees %"], ["Net Sales"], "before");
                exportColumnOrder = exportColumnOrder.filter((column) => column !== "Total Fees" && column !== "Marketplace Fees");
            }

            const exportHeaderGroups: Record<string, string | null> = {};
            if (dashboardAmazonFeesPlacement.stage === "in_net_sales") {
                exportHeaderGroups["Selling Fees"] = "Sales";
                exportHeaderGroups["FBA Fees"] = "Sales";
                exportHeaderGroups["Amazon Fees %"] = "Sales";
            }
            if (dashboardPromotionsPlacement.stage === "in_ads_spend") {
                exportHeaderGroups["Promotions"] = "Ads Spend";
                exportHeaderGroups["Promotions %"] = "Ads Spend";
            } else if (dashboardPromotionsPlacement.stage === "in_net_sales") {
                if (isUsPnlSkuLayout) {
                    exportHeaderGroups["Promotions"] = "Sales";
                    exportHeaderGroups["Promotions %"] = null;
                } else {
                    exportHeaderGroups["Promotions"] = "Promotions";
                    exportHeaderGroups["Promotions %"] = "Promotions";
                }
            } else {
                exportHeaderGroups["Promotions"] = "Promotions";
                exportHeaderGroups["Promotions %"] = "Promotions";
            }

            const visibilityAds =
                n(totalRow?.brand_spend); // Visibility - Ads (-)

            const dealsVouchers =
                n(totalRow?.dealsvouchar_ads) ||
                n((plSummaryTotals as any)?.dealsvouchar_ads);

            const otherPlatformFees =
                n(totalRow?.platformfeenew) ||
                n(totalRow?.platform_fee) ||
                n((plSummaryTotals as any)?.platform_fee);

            const inventoryStorageFees =
                n(totalRow?.platform_fee_inventory_storage) ||
                n((plSummaryTotals as any)?.platform_fee_inventory_storage);

            const miscTransactions =
                n(totalRow?.misc_transaction) ||
                n(grandTotalRowRaw?.misc_transaction) ||
                n(grandTotalRowDisplay?.misc_transaction) ||
                n((plSummaryTotals as any)?.misc_transaction);

            const lostInventory =
                n(totalRow?.lost_total) ||
                n((plSummaryTotals as any)?.lost_total) ||
                n((plSummaryTotals as any)?.reimbursement_lost_inventory_amount);

            const shipmentCharges =
                n((plSummaryTotals as any)?.shipment_charges);

            // Keep the Excel summary aligned with the dashboard's CM2 summary
            // row, including the account-level Last 30 days value.
            const cm2ProfitLoss = totalRowCm2Profit;

            const shortTermStorageFee =
                n(totalRow?.short_term_storage_fee) ||
                n(grandTotalRowRaw?.short_term_storage_fee) ||
                n(grandTotalRowDisplay?.short_term_storage_fee) ||
                n((plSummaryTotals as any)?.short_term_storage_fee);

            const longTermStorageFee =
                n(totalRow?.long_term_storage_fee) ||
                n(grandTotalRowRaw?.long_term_storage_fee) ||
                n(grandTotalRowDisplay?.long_term_storage_fee) ||
                n((plSummaryTotals as any)?.long_term_storage_fee);

            const awdStorageFee =
                n(totalRow?.awd_storage_fee) ||
                n(grandTotalRowRaw?.awd_storage_fee) ||
                n(grandTotalRowDisplay?.awd_storage_fee) ||
                n((plSummaryTotals as any)?.awd_storage_fee);

            const fbaDisposal =
                n(totalRow?.fba_disposal) ||
                n(grandTotalRowRaw?.fba_disposal) ||
                n(grandTotalRowDisplay?.fba_disposal) ||
                n((plSummaryTotals as any)?.fba_disposal);

            const exportSources = [
                totalRow,
                grandTotalRowRaw,
                grandTotalRowDisplay,
                plSummaryTotals,
            ];

            const getOptionalExportNumber = (keys: string[]) => {
                for (const source of exportSources) {
                    const record =
                        source && typeof source === "object"
                            ? (source as Record<string, unknown>)
                            : null;

                    for (const key of keys) {
                        if (!record || !Object.prototype.hasOwnProperty.call(record, key)) continue;

                        const value = record[key];
                        if (value === undefined || value === null || value === "") continue;

                        const normalized =
                            typeof value === "number"
                                ? value
                                : String(value).replace(/,/g, "").trim();

                        if (
                            typeof normalized === "string" &&
                            (normalized === "-" ||
                                (normalized.length === 1 &&
                                    (normalized.charCodeAt(0) === 8211 || normalized.charCodeAt(0) === 8212)))
                        ) {
                            continue;
                        }

                        const parsed =
                            typeof normalized === "number" ? normalized : Number(normalized);

                        if (Number.isFinite(parsed)) return parsed;
                    }
                }

                return null;
            };

            const exportNonZeroOrNull = (value: unknown) => {
                const parsed = Number(String(value ?? "").replace(/,/g, "").trim());
                return Number.isFinite(parsed) && parsed !== 0 ? parsed : null;
            };

            const summaryExportValue = (value: number | null) => value === null ? "-" : value;
            const positiveSummaryExportValue = (value: number | null) =>
                value === null ? "-" : Math.abs(value);
            const spacerSummaryRow = () => ({ label: "", value: "" });

            const exportPlacementFees = getOptionalExportNumber(["placement_fee"]);
            const exportShippingCharges = getOptionalExportNumber(["shipment_fees"]);
            const exportCustomsFees = getOptionalExportNumber(["customs_fee"]);
            const exportShippingChargesTotal = getOptionalExportNumber(["shipping_charges"]);

            const exportShortTermStorage =
                getOptionalExportNumber(["short_term_storage_fee", "short_term_storage"]) ??
                exportNonZeroOrNull(shortTermStorageFee);
            const exportLongTermStorage =
                getOptionalExportNumber(["long_term_storage_fee", "long_term_storage"]) ??
                exportNonZeroOrNull(longTermStorageFee);
            const exportAwdStorage =
                getOptionalExportNumber(["awd_storage_fee"]) ??
                exportNonZeroOrNull(awdStorageFee);
            const exportStorageFees = getOptionalExportNumber(["storage_fee"]) ??
                ((exportShortTermStorage ?? 0) + (exportLongTermStorage ?? 0) + (exportAwdStorage ?? 0));

            const exportInventoryCharges =
                getOptionalExportNumber([
                    "inventory_charges",
                    "inventory_charge",
                    "inventory_fees",
                    "inventory_fee",
                    "fba_disposal",
                ]) ?? exportNonZeroOrNull(fbaDisposal);
            const exportReimbursementForLostInventory =
                getOptionalExportNumber([
                    "reimbursement_lost_inventory_amount",
                    "lost_inventory_reimbursement",
                    "lost_total",
                ]) ?? exportNonZeroOrNull(lostInventory);
            const exportInventoryChargesAndReimbursement =
                exportInventoryCharges !== null && exportReimbursementForLostInventory !== null
                    ? exportInventoryCharges - exportReimbursementForLostInventory
                    : getOptionalExportNumber([
                        "inventory_charges_and_reimbursement",
                        "inventory_charges_reimbursement",
                        "inventory_charges_reimbursement_total",
                    ]);

            const exportPlatformManagementFees = getOptionalExportNumber(["platform_management_fees"]);
            const exportOthers = getOptionalExportNumber(["other_adjustment"]);
            const exportOtherFees =
                exportPlatformManagementFees !== null || exportOthers !== null
                    ? Number(exportPlatformManagementFees ?? 0) - Number(exportOthers ?? 0)
                    : null;
            const reimbursementUnits = getOptionalExportNumber([
                "reimbursement_lost_inventory_units",
                "reimbursement_units",
                "lost_inventory_units",
            ]);

            const legacySummaryRows: { label: string; value: any; indent?: number; bold?: boolean }[] = [
                { label: "Cost of Advertisement", value: "" },
                { label: "Visibility - Ads (-)", value: visibilityAds, indent: 1 },
                { label: "Visibility - Deals, Vouchers and Reviews (-)", value: dealsVouchers, indent: 1 },

                { label: "Other Transactions", value: "" },
                { label: "Short Term Storage Fee (-)", value: shortTermStorageFee, indent: 1 },
                { label: "Long Term Storage Fee (-)", value: longTermStorageFee, indent: 1 },
                { label: "AWD Storage (-)", value: awdStorageFee, indent: 1 },
                { label: "FBA Disposal (-)", value: fbaDisposal, indent: 1 },
                { label: "Reimbursement for lost Inventory (+)", value: lostInventory, indent: 1 },
                {
                    label: "Misc. Transactions (+)",
                    value: formatSummaryValue(plSummaryTotals.misc_transaction, "misc_transaction"),
                    indent: 1
                },
                { label: "Other Platform Fees (-)", value: otherPlatformFees, indent: 1 },

                ...(countryName === "us" || countryName === "global"
                    ? [
                        {
                            label: "Shipment Charges (-)",
                            value: shipmentCharges,
                        },
                    ]
                    : []),

                { label: "CM2 Profit/Loss", value: cm2ProfitLoss, bold: true },
                { label: "CM2 Margins", value: Number(cm2MarginPctForSummary ?? 0) },
                { label: "TACoS (Total Advertising Cost of Sale)", value: Number(tacosFromDisplayedCardsForSummary ?? 0), bold: true },
                { label: "Net Reimbursement", value: Number(reimbursementForSummary ?? 0), bold: true },
                { label: "Reimbursement vs CM2 Margins", value: Number(reimbursementVsCm2PctForSummary ?? 0) },
                { label: "Reimbursement vs Sales", value: Number(reimbursementVsSalesPctForSummary ?? 0) },
            ];

            const usSummaryRows: { label: string; value: any; indent?: number; bold?: boolean }[] = [
                { label: "Cost of Advertisement (-)", value: costOfAds },
                { label: "Visibility - Ads (-)", value: visibilityAds, indent: 1 },
                { label: "Visibility - Deals, Vouchers and Reviews (-)", value: dealsVouchers, indent: 1 },
                spacerSummaryRow(),

                ...(!isUkPnlSkuLayout
                    ? [
                        { label: "Shipping Charges (-)", value: summaryExportValue(exportShippingChargesTotal) },
                        { label: "Placement Fees (-)", value: positiveSummaryExportValue(exportPlacementFees), indent: 1 },
                        { label: "Shipping Charges (-)", value: summaryExportValue(exportShippingCharges), indent: 1 },
                        { label: "Customs Fees (-)", value: positiveSummaryExportValue(exportCustomsFees), indent: 1 },
                        spacerSummaryRow(),
                    ]
                    : []),

                { label: "Storage Fees (-)", value: summaryExportValue(exportStorageFees) },
                { label: "Short Term Storage (-)", value: summaryExportValue(exportShortTermStorage), indent: 1 },
                { label: "Long Term Storage (-)", value: summaryExportValue(exportLongTermStorage), indent: 1 },
                { label: "AWD Storage (-)", value: summaryExportValue(exportAwdStorage), indent: 1 },
                spacerSummaryRow(),

                {
                    label: "Inventory Charges and Reimbursement",
                    value: positiveSummaryExportValue(exportInventoryChargesAndReimbursement),
                },
                { label: "Inventory Charges (-)", value: positiveSummaryExportValue(exportInventoryCharges), indent: 1 },
                {
                    label: `Reimbursement for lost Inventory${reimbursementUnits
                        ? ` - ${reimbursementUnits} Units`
                        : ""} (+)`,
                    value: summaryExportValue(exportReimbursementForLostInventory),
                    indent: 1,
                },
                spacerSummaryRow(),

                { label: "Other Fees (-)", value: summaryExportValue(exportOtherFees) },
                {
                    label: "Platform Management Fees (-)",
                    value: summaryExportValue(exportPlatformManagementFees),
                    indent: 1,
                },
                { label: "Others (+)", value: summaryExportValue(exportOthers), indent: 1 },
                spacerSummaryRow(),

                { label: "CM2 Profit", value: cm2ProfitLoss, bold: true },
                spacerSummaryRow(),
                { label: "CM2 Profit %", value: Number(cm2MarginPctForSummary ?? 0) },
                { label: "TACoS (Total Advertising Cost of Sale)", value: Number(tacosFromDisplayedCardsForSummary ?? 0), bold: true },
                { label: "Net Reimbursement", value: Number(reimbursementForSummary ?? 0), bold: true },
                { label: "Reimbursement vs Sales", value: Number(reimbursementVsSalesPctForSummary ?? 0) },
                { label: "Reimbursement vs CM2 Margins", value: Number(reimbursementVsCm2PctForSummary ?? 0) },
            ];

            const summaryRows = isUsPnlSkuLayout ? usSummaryRows : legacySummaryRows;

            exportPnLProductwiseBreakdownMtdExcel({
                filename: `Amazon-PnL-Productwise-MTD-${pnlMarketplace ? `${titleCountry}-` : ""}${periodLabel}.xlsx`,
                titleLine: `Amazon ${titleCountry} - P&L Productwise Breakdown MTD - ${periodLabel}`,
                countryName: pnlCountryName,
                titleCountry,
                platformLabel: "Phormula",
                periodLabel,
                companyName,
                brandName: String(brandName || ""),
                homeCurrencyCode: pnlMarketplace ? displayCurrency : profileHomeCurrency,
                isUsLayout: isUsPnlSkuLayout,
                columnOrder: exportColumnOrder,
                headerGroups: exportHeaderGroups,
                dataRows,
                summaryRows,
            });
        } catch (err) {
            console.error("Error exporting P&L Productwise Breakdown MTD", err);
        }
    }, [
        monthlySkuwiseRowsDisplay,
        plSortConfig,
        formattedMonthYear,
        pnlCountryName,
        pnlMarketplace,
        displayCurrency,
        platform,
        isUsPnlSkuLayout,
        isUkPnlSkuLayout,
        getProductwiseOtherTransactionsTotal,
        plSummaryTotals,
        cm2MarginPctForSummary,
        tacosFromDisplayedCardsForSummary,
        reimbursementForSummary,
        reimbursementVsCm2PctForSummary,
        reimbursementVsSalesPctForSummary,
        costOfAds,
        totalRowCm2Profit,
        grandTotalRowDisplay,
        grandTotalRowRaw,
        userData,
        brandName,
        profileHomeCurrency,
        dashboardPromotionsPlacement,
        dashboardAmazonFeesPlacement,
    ]);


    const cm2ProfitPieData = useMemo<Cm1PieSlice[]>(() => {
        const prevCm2ByName = buildPreviousProfitMap("cm2_profit");

        const toNullableNumber = (value: any): number | null => {
            if (value === undefined || value === null || value === "") return null;

            const n = Number(String(value).replace(/,/g, "").trim());
            return Number.isFinite(n) ? n : null;
        };

        const getFirstNumber = (...values: any[]): number | null => {
            for (const value of values) {
                const n = toNullableNumber(value);
                if (n !== null) return n;
            }

            return null;
        };

        const getFirstNonZeroNumber = (...values: any[]): number | null => {
            for (const value of values) {
                const n = toNullableNumber(value);
                if (n !== null && n !== 0) return n;
            }

            return null;
        };

        const isValidPieRow = (r: any) => {
            const name = String(r?.product_name || "").trim().toLowerCase();
            const sku = String(r?.sku || "").trim().toUpperCase();

            return (
                !r?.isTotal &&
                !r?.isOthers &&
                name !== "total" &&
                name !== "grand total" &&
                sku !== "GRAND_TOTAL" &&
                sku !== "TOTAL" &&
                sku !== "TOTAL_SEGMENT"
            );
        };

        const liveCm2Rows =
            Array.isArray(liveBiPayload?.all_action_rows) && liveBiPayload.all_action_rows.length > 0
                ? liveBiPayload.all_action_rows
                : Array.isArray(liveBiPayload?.focus_sku_rows) && liveBiPayload.focus_sku_rows.length > 0
                    ? liveBiPayload.focus_sku_rows
                    : [];

        const sourceRows: any[] =
            liveCm2Rows.length > 0
                ? liveCm2Rows
                : finalMonthlySkuwiseRowsForTable || [];

        const rows: Cm1PieSlice[] = sourceRows
            .filter(isValidPieRow)
            .map((r: any): Cm1PieSlice => {
                const name = normalizeProductDisplayName(
                    r?.product_name || r?.sku || "Unknown"
                );

                const normalizedName = normalizePieName(name);
                const normalizedSku = String(r?.sku || "").trim().toLowerCase();

                const currentValue =
                    getFirstNumber(
                        r?.cm2_profit_curr,
                        r?.cm2_profit,
                        r?.total_cm2_profit
                    ) ?? 0;

                /**
                 * Priority:
                 * 1. Real SKU-level cm2_profit_prev from /live_mtd_bi if backend sends it
                 * 2. /previous_skuwise_global map for global
                 * 3. profit_prev fallback for countrywise/current live response
                 */
                const apiPrevCm2 = getFirstNonZeroNumber(
                    r?.cm2_profit_prev,
                    r?.previous_cm2_profit
                );

                const prevFromGlobalMap =
                    prevCm2ByName.get(normalizedName) ??
                    (normalizedSku ? prevCm2ByName.get(normalizedSku) : undefined);

                const fallbackPrevProfit = getFirstNonZeroNumber(
                    r?.profit_prev,
                    r?.cm1_profit_prev
                );

                const prevValue =
                    apiPrevCm2 !== null
                        ? apiPrevCm2
                        : typeof prevFromGlobalMap === "number" &&
                            Number.isFinite(prevFromGlobalMap) &&
                            prevFromGlobalMap !== 0
                            ? prevFromGlobalMap
                            : fallbackPrevProfit ?? 0;

                const apiDelta = getFirstNonZeroNumber(
                    r?.cm2_profit_growth_pct,
                    r?.cm2_delta_pct,
                    r?.cm2_profit_delta_percentage
                );

                const deltaPct =
                    prevValue !== 0
                        ? apiDelta !== null
                            ? apiDelta
                            : safeDeltaPct(currentValue, prevValue)
                        : null;

                return {
                    name,
                    value: currentValue,
                    prevValue,
                    pct: 0,
                    deltaPct,
                };
            })
            .filter(
                (row: Cm1PieSlice) =>
                    Number(row.value || 0) !== 0 ||
                    Number(row.prevValue || 0) !== 0
            );

        const totalAbs = rows.reduce(
            (sum: number, row: Cm1PieSlice) =>
                sum + Math.abs(Number(row.value || 0)),
            0
        );

        return rows
            .sort(
                (a: Cm1PieSlice, b: Cm1PieSlice) =>
                    Math.abs(Number(b.value || 0)) -
                    Math.abs(Number(a.value || 0))
            )
            .map((row: Cm1PieSlice): Cm1PieSlice => ({
                ...row,
                pct: totalAbs ? (Math.abs(row.value) / totalAbs) * 100 : 0,
            }));
    }, [
        liveBiPayload,
        finalMonthlySkuwiseRowsForTable,
        buildPreviousProfitMap,
        normalizePieName,
    ]);

    const cm1ProfitPieData = useMemo<Cm1PieSlice[]>(() => {
        const isInvalidPieRow = (name: string, sku?: string) => {
            const n = String(name || "").trim().toLowerCase();
            const s = String(sku || "").trim().toUpperCase();

            return (
                !n ||
                n === "unknown" ||
                n === "total" ||
                n === "grand total" ||
                s === "TOTAL" ||
                s === "GRAND_TOTAL"
            );
        };

        const withPct = (rows: Cm1PieSlice[]) => {
            const total = rows.reduce((sum, r) => sum + Math.abs(Number(r.value || 0)), 0);

            if (!total) return [];

            return rows
                .sort((a, b) => Math.abs(b.value) - Math.abs(a.value))
                .map((r) => ({
                    ...r,
                    pct: (Math.abs(Number(r.value || 0)) / total) * 100,
                }));
        };

        // ✅ Countrywise: use the actual countrywise MTD response shape.
        // Your countrywise response has:
        // - data.skuwise_items[] for current profit
        // - data.previous_period.sku_metrics[] for previous profit
        if (platform !== "global") {
            const currentRows = Array.isArray((data as any)?.skuwise_items)
                ? (data as any).skuwise_items
                : finalMonthlySkuwiseRowsForTable || [];

            const previousRows = Array.isArray((data as any)?.previous_period?.sku_metrics)
                ? (data as any).previous_period.sku_metrics
                : [];

            const prevProfitByName = new Map<string, number>();
            const prevProfitBySku = new Map<string, number>();

            previousRows.forEach((row: any) => {
                const rawName = String(row?.product_name || row?.sku || "").trim();
                const sku = String(row?.sku || "").trim().toUpperCase();

                if (isInvalidPieRow(rawName, sku)) return;

                const profit = Number(row?.profit ?? row?.cm1_profit ?? 0);

                if (rawName) {
                    prevProfitByName.set(
                        normalizePieName(normalizeProductDisplayName(rawName)),
                        profit
                    );
                }

                if (sku) {
                    prevProfitBySku.set(sku, profit);
                }
            });

            const rows: Cm1PieSlice[] = currentRows
                .map((row: any) => {
                    const rawName = String(row?.product_name || row?.sku || "Unknown").trim();
                    const sku = String(row?.sku || "").trim().toUpperCase();

                    const name = normalizeProductDisplayName(rawName);

                    const value = Number(
                        row?.profit ??
                        row?.cm1_profit ??
                        row?.profit_curr ??
                        0
                    );

                    const prevValue =
                        prevProfitBySku.get(sku) ??
                        prevProfitByName.get(normalizePieName(name)) ??
                        Number(row?.profit_prev ?? 0);

                    return {
                        name,
                        value,
                        prevValue,
                        pct: 0,
                        deltaPct: safeDeltaPct(value, prevValue),
                    };
                })
                .filter((r: Cm1PieSlice) => {
                    return (
                        !isInvalidPieRow(r.name) &&
                        (Number(r.value || 0) !== 0 || Number(r.prevValue || 0) !== 0)
                    );
                });

            return withPct(rows);
        }

        // ✅ Global: keep your existing SKU-wise global previous map logic unchanged.
        const prevProfitByName = buildPreviousProfitMap("profit");

        const rows: Cm1PieSlice[] = (finalMonthlySkuwiseRowsForTable || [])
            .map((r: any) => {
                const name = normalizeProductDisplayName(
                    r?.product_name || r?.sku || "Unknown"
                );

                const value = Number(r?.profit ?? r?.cm1_profit ?? 0);
                const prevValue = prevProfitByName.get(normalizePieName(name)) ?? 0;

                return {
                    name,
                    value,
                    prevValue,
                    pct: 0,
                    deltaPct: safeDeltaPct(value, prevValue),
                };
            })
            .filter((r: Cm1PieSlice) => {
                return (
                    !isInvalidPieRow(r.name) &&
                    (Number(r.value || 0) !== 0 || Number(r.prevValue || 0) !== 0)
                );
            });

        return withPct(rows);
    }, [
        platform,
        data,
        finalMonthlySkuwiseRowsForTable,
        buildPreviousProfitMap,
    ]);

    const isUsingDummyData = shouldShowDummyUi;

    const finalCm1ProfitPieData = isUsingDummyData
        ? dummyCm1ProfitPieData
        : cm1ProfitPieData;

    const netSalesPieData = useMemo<Cm1PieSlice[]>(() => {
        const rows = Array.isArray(liveBiPayload?.compare_top5_net_sales)
            ? liveBiPayload.compare_top5_net_sales
            : [];

        const toNullableNumber = (value: any): number | null => {
            if (value === undefined || value === null || value === "") return null;

            const n = Number(String(value).replace(/,/g, "").trim());
            return Number.isFinite(n) ? n : null;
        };

        const getFirstNumber = (...values: any[]): number | null => {
            for (const value of values) {
                const n = toNullableNumber(value);
                if (n !== null) return n;
            }

            return null;
        };

        const isInvalidNetSalesPieRow = (name: string) => {
            const n = String(name || "").trim().toLowerCase();

            return (
                !n ||
                n === "unknown" ||
                n === "total" ||
                n === "grand total"
            );
        };

        type NetSalesPieRow = Cm1PieSlice & { hasPctFromApi: boolean };

        const mappedRows: NetSalesPieRow[] = rows
            .map((row: any): NetSalesPieRow => {
                const rawName = String(
                    row?.product ||
                    row?.name ||
                    row?.product_name ||
                    row?.sku ||
                    "Unknown"
                ).trim();

                const name = normalizeProductDisplayName(rawName);
                const value =
                    getFirstNumber(row?.current_net_sales, row?.net_sales_curr, row?.value) ?? 0;
                const prevValue =
                    getFirstNumber(row?.previous_net_sales, row?.net_sales_prev, row?.prevValue) ?? 0;
                const pctFromApi = getFirstNumber(
                    row?.current_sales_mix_percentage,
                    row?.sales_mix_curr,
                    row?.pct
                );
                const deltaPct =
                    getFirstNumber(row?.net_sales_delta_percentage, row?.deltaPct, row?.delta_pct) ??
                    safeDeltaPct(value, prevValue);

                return {
                    name,
                    value,
                    prevValue,
                    pct: pctFromApi ?? 0,
                    deltaPct,
                    hasPctFromApi: pctFromApi !== null,
                };
            })
            .filter((row: NetSalesPieRow) => {
                return (
                    !isInvalidNetSalesPieRow(row.name) &&
                    (Number(row.value || 0) !== 0 || Number(row.prevValue || 0) !== 0)
                );
            });

        const total = mappedRows.reduce(
            (sum: number, row: NetSalesPieRow) => sum + Math.abs(Number(row.value || 0)),
            0
        );

        return mappedRows
            .sort((a: NetSalesPieRow, b: NetSalesPieRow) =>
                Math.abs(Number(b.value || 0)) - Math.abs(Number(a.value || 0))
            )
            .map((row: NetSalesPieRow): Cm1PieSlice => {
                const { hasPctFromApi, ...pieRow } = row;

                return {
                    ...pieRow,
                    pct: hasPctFromApi
                        ? Number(pieRow.pct || 0)
                        : total
                            ? (Math.abs(Number(pieRow.value || 0)) / total) * 100
                            : 0,
                };
            });
    }, [liveBiPayload]);

    const finalNetSalesPieData = isUsingDummyData
        ? dummyCm1ProfitPieData
        : netSalesPieData;

    const marketplacePnlPies = useMemo(() => {
        const isLast30 = comparisonPeriod === "last30";
        if (!pnlMarketplaceFinancials && !isLast30) return null;
        const current = pnlMarketplaceFinancials?.current ?? (platform === "global"
            ? liveBiPayload?.skuwise_items_global
            : liveBiPayload?.skuwise_items) ?? [];
        const previous = pnlMarketplaceFinancials?.previous ?? (platform === "global"
            ? liveBiPayload?.previous_skuwise_items_global
            : liveBiPayload?.previous_skuwise_items) ?? [];
        // A sidebar switch can leave the grouped Global payload in state until the new market loads.
        if (!Array.isArray(current)) return null;
        // Marketplace rows are already in display currency; rolling country/global rows are not.
        const displayAmount = (amount: number) => pnlMarketplaceFinancials
            ? amount
            : convertToDisplayCurrency(amount, platform === "global" ? "USD" : biSourceCurrency);
        // Global rows are grouped by product name and intentionally have no SKU.
        const skuKey = (row: any) => String(row?.sku || row?.product_name || "").trim().toUpperCase();
        const previousBySku = new Map<string, any>((Array.isArray(previous) ? previous : []).map((row) => [skuKey(row), row]));
        const total = findSkuwiseTotalRow(current);
        const products = current.filter((row: any) =>
            row !== total && skuKey(row) && !["TOTAL", "GRAND_TOTAL", "TOTAL_SEGMENT"].includes(skuKey(row)) && !row.isOthers && !row.isTotal
        );

        const buildPie = (amount: (row: any) => number): Cm1PieSlice[] => {
            const slices = products.map((row: any) => {
                const value = displayAmount(amount(row));
                const prevValue = displayAmount(amount(previousBySku.get(skuKey(row))));
                return {
                    name: getSkuwiseDisplayProductName(row),
                    value,
                    prevValue,
                    deltaPct: safeDeltaPct(value, prevValue),
                };
            }).filter(({ value, prevValue }) => value !== 0 || prevValue !== 0);
            const totalAbs = slices.reduce((sum, { value }) => sum + Math.abs(value), 0);
            return slices
                .sort((a, b) => Math.abs(b.value) - Math.abs(a.value))
                .map((slice) => ({
                    ...slice,
                    pct: totalAbs ? (Math.abs(slice.value) / totalAbs) * 100 : 0,
                }));
        };

        return {
            netSales: buildPie((row) => toNumber(row?.net_sales)),
            cm1: buildPie((row) => toNumber(row?.profit ?? row?.cm1_profit)),
            cm2: buildPie((row) => toNumber(row?.total_cm2_profit ?? row?.cm2_profit)),
        };
    }, [pnlMarketplaceFinancials, comparisonPeriod, platform, liveBiPayload, convertToDisplayCurrency, biSourceCurrency]);



    const hasRealInventoryRows = Array.isArray(invRows) && invRows.length > 0;

    const finalInventoryRows = hasRealInventoryRows
        ? invRows
        : isUsingDummyData
            ? dummyInventoryRows
            : [];

    const finalInventoryAlerts = hasRealInventoryRows
        ? inventoryAlerts
        : isUsingDummyData
            ? dummyInventoryAlerts
            : {};

    const {
        downloadInventoryExcel,
        canDownloadInventoryExcel,
    } = useCurrentInventoryExcelExport({
        region: hasRealInventoryRows ? graphRegionToUse : "UK",
        invRows: finalInventoryRows,
        inventoryAlerts: finalInventoryAlerts,
        userData,
        convertToDisplayCurrency,
        selectedInventoryCountry: selectedGlobalInventoryCountry,
    });

    const finalTargetData = shouldShowDummyUi ? dummyTargetData : targetData;

    const finalTargetsTodayHome = shouldShowDummyUi
        ? dummySalesTargetStats.todayHome
        : targets_todayHome;

    const finalTargetsMtdHome = shouldShowDummyUi
        ? dummySalesTargetStats.mtdHome
        : targets_mtdHome;

    const salesMetricsMtdRegion = regions[isCountryMode ? forcedRegion : targetRegion];
    const finalStatsTargetHome = shouldShowDummyUi
        ? dummySalesTargetStats.targetHome
        : comparisonPeriod === "last30"
            ? [
                salesMetricsMtdRegion.targetUSD,
                userMonthlyTargetHome,
                salesMetricsMtdRegion.lastMonthTotalUSD,
                mtdPrevFullMonthNetSalesDisp,
                amazonPrevNetDisp,
                platform === "global"
                    ? globalTargetCardTotals.previousNetSalesFullMonth
                    : selectedStartDay != null && selectedEndDay != null
                        ? cachedMtdForRolling?.payload?.last_month_total_home
                        : undefined,
            ].map(toNumber).find((value) => value > 0) ?? 0
            : stickyTargetHome;

    const finalTargetsLastMonthTotalHome = shouldShowDummyUi
        ? dummySalesTargetStats.lastMonthTotalHome
        : targets_lastMonthTotalHome;

    const finalTargetsLastMonthToDateHome = shouldShowDummyUi
        ? dummySalesTargetStats.lastMonthToDateHome
        : targets_lastMonthToDateHome;

    const finalStatsSalesTrendPct = shouldShowDummyUi
        ? dummySalesTargetStats.salesTrendPct
        : comparisonPeriod === "last30"
            ? safeDeltaPct(biCardKpis.curr.netSales, biCardKpis.prev.netSales) ?? 0
            : backendCardDeltas.sales_metrics_sales_trend ?? 0;

    const finalStatsTargetTrendPct = shouldShowDummyUi
        ? dummySalesTargetStats.targetTrendPct
        : comparisonPeriod === "last30"
            ? finalStatsTargetHome > 0
                ? ((biCardKpis.curr.netSales / finalStatsTargetHome) * 100) - rangeCompletedPct
                : 0
            : backendCardDeltas.sales_metrics_target_trend ?? 0;

    const finalTargetsReimbursement = shouldShowDummyUi
        ? dummySalesTargetStats.reimbursement
        : targets_reimbursement;

    const finalRangeCompletedPct = shouldShowDummyUi
        ? dummySalesTargetStats.periodCompletedPct
        : rangeCompletedPct;

    const finalLiveBiPayload = shouldShowDummyUi
        ? dummyLiveBusinessClientData
        : liveBiPayload;

    const cleanDrawerPoint = (value: string) =>
        String(value || "")
            .replace(/^\s*[-•]\s*/, "")
            .replace(/^\s*\d+\.\s*-\s*/, "")
            .replace(/^\s*\d+\.\s*/, "")
            .trim();

    const toDrawerPoints = (value: unknown): string[] => {
        if (!value) return [];

        const rawItems = Array.isArray(value) ? value : [String(value)];

        return rawItems
            .flatMap((item) =>
                String(item || "")
                    .replace(/\\n/g, "\n")
                    .split(/\r?\n+/)
                    .flatMap((line) => line.split(/\s+(?=[-•]\s+)/g))
                    .flatMap((line) =>
                        line.split(
                            /(?<=[.!?])\s+(?=(?:From|Between|In|This|Long-term|ASP|Units|CM1|Net|Inventory)\b)/g
                        )
                    )
            )
            .map(cleanDrawerPoint)
            .filter(Boolean);
    };

    const extractDrawerSections = (text: string) => {
        const raw = String(text || "").trim();

        const getBlock = (label: string, nextLabels: string[]) => {
            const next = nextLabels
                .map((l) => l.replace(/[.*+?^${}()|[\]\\]/g, "\\$&"))
                .join("|");

            const re = new RegExp(
                `${label}\\s*:\\s*([\\s\\S]*?)(?=\\n\\s*(?:${next})\\s*:|$)`,
                "i"
            );

            const match = raw.match(re);
            return (match?.[1] || "").trim();
        };

        const journeyText = getBlock("Product\\s*Journey", [
            "Recommendation",
            "Advertising",
            "Inventory",
        ]);

        const recText = getBlock("Recommendation", [
            "Advertising",
            "Inventory",
            "Product\\s*Journey",
        ]);

        const adsText = getBlock("Advertising", [
            "Inventory",
            "Recommendation",
            "Product\\s*Journey",
        ]);

        const invText = getBlock("Inventory", [
            "Advertising",
            "Recommendation",
            "Product\\s*Journey",
        ]);

        return {
            journeyPoints: toDrawerPoints(journeyText),
            recommendationPoints: toDrawerPoints(recText),
            advertisingPoints: toDrawerPoints(adsText),
            inventoryPoints: toDrawerPoints(invText),
        };
    };

    const normalizeDrawerKey = (value: any) =>
        String(value || "")
            .trim()
            .toLowerCase()
            .replace(/\s*\+\s*/g, " + ")
            .replace(/\s+/g, " ");

    const getDrawerGrowth = (row: any, ...keys: string[]) => {
        for (const key of keys) {
            const raw = row?.[key];
            const value = typeof raw === "object" ? raw?.value : raw;
            const n = Number(value);
            if (Number.isFinite(n)) return n;
        }
        return 0;
    };

    const formatDrawerGrowth = (value: number) => {
        const sign = value > 0 ? "+" : "";
        return `${sign}${value.toFixed(2)}%`;
    };

    const formatDrawerValueWithGrowth = (mainValue: string, growthValue: number | null) =>
        growthValue == null ? mainValue : `${mainValue} (${formatDrawerGrowth(growthValue)})`;

    const formatDrawerMetricValue = (
        actualValue: number,
        growthValue: number | null,
        type: "money" | "number" = "money",
        sourceCurrencyForValue: CurrencyCode = platform === "global" ? "USD" : biSourceCurrency,
        noDecimals: boolean = false
    ) => {
        const convertedValue = convertToDisplayCurrency(
            Number(actualValue || 0),
            sourceCurrencyForValue
        );

        const mainValue =
            type === "number"
                ? Number(actualValue || 0).toLocaleString()
                : noDecimals
                    ? formatDisplayAmountNoDecimals(convertedValue)
                    : formatDisplayAmount(convertedValue);

        return formatDrawerValueWithGrowth(mainValue, growthValue);
    };

    const findLiveBiRowForPnlRow = useCallback(
        (row: MonthlySkuwiseTableRow, payload: typeof liveBiPayload) => {
            const sku = normalizeDrawerKey(row?.sku);
            const name = normalizeDrawerKey(getSkuwiseDisplayProductName(row));

            const categories = payload?.categorized_growth || {};
            const rows = [
                ...(categories.top_80_skus || []),
                ...(categories.new_skus || []),
                ...(categories.reviving_skus || []),
                ...(categories.new_or_reviving_skus || []),
                ...(categories.other_skus || []),
            ];

            // 1. Exact SKU match first
            if (sku && sku !== "others") {
                const bySku = rows.find((item: any) => {
                    const itemSku = normalizeDrawerKey(item?.sku);
                    return itemSku === sku;
                });

                if (bySku) return bySku;
            }

            // 2. Exact product name match only
            if (name) {
                const byName = rows.find((item: any) => {
                    const itemName = normalizeDrawerKey(item?.product_name);
                    return itemName === name;
                });

                if (byName) return byName;
            }

            return undefined;
        },
        []
    );

    const getPnlDrawerInventoryValues = (source: any) => {
        const currentInventory = Number(
            source?.current_inventory ??
            source?.currentInventory ??
            source?.["Current Inventory"] ??
            source?.["Available Inventory"] ??
            source?.["Available Quantity"] ??
            0
        );

        const stockCover = Number(
            source?.coverage_ratio_months ??
            source?.coverageRatioMonths ??
            source?.["Coverage Ratio (In Months)"] ??
            source?.["Stock Cover"] ??
            0
        );

        return {
            currentInventory: Number.isFinite(currentInventory) ? currentInventory : 0,
            stockCover: Number.isFinite(stockCover) ? stockCover : 0,
        };
    };

    const buildPnlDrawerInventoryMetrics = (source: any): MetricItem[] => {
        const { currentInventory, stockCover } = getPnlDrawerInventoryValues(source);

        return [
            {
                label: "Current Inventory",
                value: `${Math.round(currentInventory).toLocaleString()} units`,
            },
            {
                label: "Stock Cover (Months)",
                value: stockCover.toFixed(2),
            },
        ];
    };

    const buildDrawerMetricsForPnlRow = useCallback(
        (pnlRow: MonthlySkuwiseTableRow, liveRow: any, period: ComparisonPeriod): MetricItem[] => {
            const source = {
                ...(pnlRow || {}),
                ...(liveRow || {}),
            };

            const isLast30Days = period === "last30";
            const units = isLast30Days
                ? pnlRow.total_quantity ?? null
                : Number(
                    source?.quantity_curr ??
                    source?.quantity_month2 ??
                    source?.total_quantity ??
                    source?.quantity ??
                    0
                ) || 0;

            const netSales =
                Number(
                    source?.net_sales_curr ??
                    source?.net_sales_month2 ??
                    source?.net_sales ??
                    0
                ) || 0;

            const asp = isLast30Days
                ? pnlRow.asp ?? null
                : Number(source?.asp_curr ?? source?.asp_month2 ?? source?.asp ?? 0) || 0;

            const cm1Profit =
                Number(
                    source?.profit_curr ??
                    source?.profit_month2 ??
                    source?.profit ??
                    source?.cm1_profit ??
                    0
                ) || 0;

            const cm1ProfitPerUnit =
                Number(
                    source?.unit_wise_profitability_curr ??
                    source?.unit_wise_profitability_month2 ??
                    source?.unit_wise_profitability ??
                    source?.cm1_profit_per_unit ??
                    0
                ) || 0;

            const cm2Profit =
                Number(
                    source?.cm2_profit_curr ??
                    source?.total_cm2_profit ??
                    source?.cm2_profit_total ??
                    source?.cm2_profit ??
                    0
                ) || 0;

            const useComparisonRows = isLast30Days || Boolean(pnlMarketplace);
            const cm2ProfitPerUnit = Number(
                (!useComparisonRows ? source?.cm2_profit_per_unit_curr : undefined) ??
                pnlRow?.cm2_profit_per_unit ?? 0
            );
            const previousCm2ProfitPerUnit = pnlRow.cm2_profit_per_unit_prev !== undefined || useComparisonRows
                ? pnlRow.cm2_profit_per_unit_prev
                : liveRow?.quantity_prev != null && Number(liveRow.quantity_prev) === 0
                    ? null
                    : liveRow?.cm2_profit_per_unit_prev;

            const hasCm2 =
                source?.cm2_profit_curr !== undefined ||
                source?.total_cm2_profit !== undefined ||
                source?.cm2_profit_total !== undefined ||
                source?.cm2_profit !== undefined;

            const unitGrowth = isLast30Days
                ? units == null ? null : safeDeltaPct(units, pnlRow.previous_net_quantity ?? 0)
                : getDrawerGrowth(source, "Unit Growth", "Unit Growth (%)");
            const salesGrowth = getDrawerGrowth(
                source,
                "Sales Growth",
                "Net Sales Growth",
                "Net Sales Growth (%)"
            );
            const aspGrowth = asp == null
                ? null
                : isLast30Days
                    ? safeDeltaPct(asp, pnlRow.previous_asp ?? 0)
                    : getDrawerGrowth(source, "ASP Growth", "ASP Growth (%)");
            const cm1ProfitGrowth = getDrawerGrowth(
                source,
                "CM1 Profit Impact",
                "CM1 Profit Impact (%)"
            );

            const cm1ProfitPerUnitGrowth = getDrawerGrowth(
                source,
                "Profit Per Unit",
                "Profit Per Unit (%)"
            );

            const cm2ProfitGrowth =
                source?.cm2_profit_growth_pct !== undefined
                    ? Number(source.cm2_profit_growth_pct)
                    : 0;

            const valueCurrency = pnlMarketplace ? displayCurrency : biSourceCurrency;
            const aspValue = asp == null
                ? "—"
                : isLast30Days
                    ? formatDrawerValueWithGrowth(formatDisplayAmount(asp), aspGrowth)
                    : formatDrawerMetricValue(asp, aspGrowth, "money", valueCurrency);
            const hasPreviousCm2ProfitPerUnit = previousCm2ProfitPerUnit != null &&
                Number.isFinite(Number(previousCm2ProfitPerUnit));
            const cm2ProfitPerUnitGrowth = hasPreviousCm2ProfitPerUnit
                ? safeDeltaPct(cm2ProfitPerUnit, Number(previousCm2ProfitPerUnit))
                : null;

            return [
                {
                    label: "Units",
                    value: units == null ? "—" : formatDrawerMetricValue(units, unitGrowth, "number", valueCurrency),
                    color: (unitGrowth ?? 0) < 0 ? "#FF5C5C" : "#5EA68E",
                },
                {
                    label: "Net sales",
                    value: formatDrawerMetricValue(
                        netSales,
                        salesGrowth,
                        "money",
                        valueCurrency,
                        true
                    ),
                    color: salesGrowth < 0 ? "#FF5C5C" : "#5EA68E",
                },
                {
                    label: "ASP",
                    value: aspValue,
                    color: (aspGrowth ?? 0) < 0 ? "#FF5C5C" : "#5EA68E",
                },
                ...(hasCm2
                    ? [
                        {
                            label: "CM2 profit",
                            value: formatDrawerMetricValue(
                                cm2Profit,
                                cm2ProfitGrowth,
                                "money",
                                valueCurrency,
                                true
                            ),
                            color: cm2ProfitGrowth < 0 ? "#FF5C5C" : "#5EA68E",
                        },
                        {
                            label: "CM2 profit per unit",
                            value: formatDrawerMetricValue(
                                cm2ProfitPerUnit,
                                cm2ProfitPerUnitGrowth,
                                "money",
                                valueCurrency
                            ),
                            color: (cm2ProfitPerUnitGrowth ?? 0) < 0 ? "#FF5C5C" : "#5EA68E",
                        },
                    ]
                    : [
                        {
                            label: "CM1 profit",
                            value: formatDrawerMetricValue(
                                cm1Profit,
                                cm1ProfitGrowth,
                                "money",
                                valueCurrency,
                                true
                            ),
                            color: cm1ProfitGrowth < 0 ? "#FF5C5C" : "#5EA68E",
                        },
                        {
                            label: "CM1 profit per unit",
                            value: formatDrawerMetricValue(
                                Math.round(cm1ProfitPerUnit),
                                cm1ProfitPerUnitGrowth,
                                "money",
                                valueCurrency
                            ),
                            color: cm1ProfitPerUnitGrowth < 0 ? "#FF5C5C" : "#5EA68E",
                        },
                    ]),
                ...buildPnlDrawerInventoryMetrics(source),
            ];
        },
        [
            pnlMarketplace,
            displayCurrency,
            biSourceCurrency,
            convertToDisplayCurrency,
            formatDisplayAmount,
            formatDisplayAmountNoDecimals,
        ]
    );

    const findLiveBiInsightForPnlRow = useCallback(
        (row: MonthlySkuwiseTableRow, liveRow?: any) => {
            const payload: any = finalLiveBiPayload || {};
            const insights = payload.ai_insights || payload.insights || {};

            const sku = normalizeDrawerKey(row?.sku || liveRow?.sku);
            const name = normalizeDrawerKey(
                getSkuwiseDisplayProductName(row) || liveRow?.product_name
            );

            const directBySku = Object.entries(insights).find(([key]) => {
                return normalizeDrawerKey(key) === sku;
            });

            if (directBySku) return directBySku[1] as any;

            const byProductName = Object.values(insights).find((item: any) => {
                const product = normalizeDrawerKey(item?.product_name);
                return product === name;
            });

            if (byProductName) return byProductName as any;

            return null;
        },
        [finalLiveBiPayload]
    );

    const findRecommendedActionTextForPnlRow = useCallback(
        (row: MonthlySkuwiseTableRow, liveRow?: any) => {
            const payload: any = finalLiveBiPayload || {};
            const recommended = payload.recommended_actions_mtd || {};

            const targetName = normalizeDrawerKey(
                row?.product_name || liveRow?.product_name || row?.sku
            );

            const targetSku = normalizeDrawerKey(row?.sku || liveRow?.sku);

            const flattenActionValues = (value: any): string[] => {
                if (!value) return [];

                if (typeof value === "string") return [value];

                if (Array.isArray(value)) {
                    return value.flatMap(flattenActionValues);
                }

                if (typeof value === "object") {
                    return Object.values(value).flatMap(flattenActionValues);
                }

                return [];
            };

            const actionTexts = flattenActionValues(recommended);

            return (
                actionTexts.find((text) => {
                    const firstLine = String(text || "")
                        .split(/\r?\n/)
                        .map((line) => line.trim())
                        .filter(Boolean)[0];

                    const normalizedFirstLine = normalizeDrawerKey(firstLine);
                    const normalizedFullText = normalizeDrawerKey(text);

                    return (
                        (!!targetName && normalizedFirstLine === targetName) ||
                        (!!targetSku && normalizedFullText.includes(targetSku))
                    );
                }) || ""
            );
        },
        [finalLiveBiPayload]
    );

    const findGlobalJourneyForPnlRow = useCallback(
        (row: MonthlySkuwiseTableRow, liveRow?: any) => {
            const journeys = (finalLiveBiPayload as any)?.product_journey || {};
            const name = normalizeDrawerKey(row?.product_name || liveRow?.product_name);

            const direct = Object.entries(journeys).find(([key, value]: [string, any]) => {
                const keyName = normalizeDrawerKey(key);
                const productName = normalizeDrawerKey(value?.product_name);

                return keyName === name || productName === name;
            });

            return direct?.[1] as any;
        },
        [finalLiveBiPayload]
    );

    const getFirstCountryActionForDrawer = (journey: any, country: "uk" | "us" | "ca" | "india") => {
        const blocks = journey?.[country] || {};
        return Object.values(blocks || {})[0] as any;
    };

    const openPnlSkuDrawer = useCallback(
        (row: MonthlySkuwiseTableRow) => {
            const name = String(row?.product_name || "").trim().toLowerCase();
            const sku = String(row?.sku || "").trim().toUpperCase();

            if (
                row.isTotal ||
                row.isOthers ||
                sku === "GRAND_TOTAL" ||
                sku === "TOTAL" ||
                name === "grand total" ||
                name === "total" ||
                name === "others"
            ) {
                return;
            }

            setDrawerSelection({ row, period: comparisonPeriod });
            setDrawerComparisonPeriod(null);
        },
        [comparisonPeriod]
    );

    const buildPnlSkuDrawerMetrics = useCallback(
        (row: MonthlySkuwiseTableRow, liveRow: any, period: ComparisonPeriod) =>
            buildDrawerMetricsWithAds(
                buildDrawerMetricsForPnlRow(row, liveRow, period),
                {
                    ...liveRow,
                    ...row,
                    acos: row.acos,
                    ads_spend:
                        row.ads_spend ??
                        row.total_ads ??
                        row.advertising_fees ??
                        (row as any).advertising_total ??
                        liveRow?.ads_spend ??
                        liveRow?.ads_spend_curr ??
                        liveRow?.total_ads ??
                        liveRow?.advertising_fees,
                    ads_spend_growth_pct:
                        (row as any).ads_spend_growth_pct ??
                        liveRow?.ads_spend_growth_pct,
                }
            ),
        [buildDrawerMetricsForPnlRow, formatDisplayAmountNoDecimals]
    );

    const buildPnlSkuDrawer = useCallback(
        (row: MonthlySkuwiseTableRow, period: ComparisonPeriod, payload: typeof liveBiPayload): NonNullable<SelectedRec> => {
            const liveRow = pnlMarketplace ? null : findLiveBiRowForPnlRow(row, payload);
            const insight = findLiveBiInsightForPnlRow(row, liveRow);
            const productName =
                liveRow?.product_name ||
                insight?.product_name ||
                getSkuwiseDisplayProductName(row) ||
                row.sku ||
                "Details";

            let journeyPoints: string[] = [];
            let recommendationPoints: string[] = [];
            let advertisingPoints: string[] = [];
            let inventoryPoints: string[] = [];

            const recommendedActionText = findRecommendedActionTextForPnlRow(row, liveRow);
            const parsedRecommendedAction = extractDrawerSections(recommendedActionText);

            if (platform === "global") {
                const journey = insight?.raw_global_journey || findGlobalJourneyForPnlRow(row, liveRow);

                const countryActions = [
                    ["UK", getFirstCountryActionForDrawer(journey, "uk")],
                    ["US", getFirstCountryActionForDrawer(journey, "us")],
                    ["CA", getFirstCountryActionForDrawer(journey, "ca")],
                    ["India", getFirstCountryActionForDrawer(journey, "india")],
                ] as const;
                const selectedActions = pnlMarketplace
                    ? countryActions.filter(([country]) => country.toLowerCase() === pnlMarketplace)
                    : countryActions;

                journeyPoints = Array.isArray(journey?.journey_comparison)
                    ? journey.journey_comparison
                    : toDrawerPoints(insight?.product_journey);

                recommendationPoints = selectedActions
                    .map(([country, action]) =>
                        action?.recommendation ? `${country}: ${action.recommendation}` : ""
                    )
                    .filter(Boolean);

                advertisingPoints = selectedActions
                    .map(([country, action]) =>
                        action?.ads_recommendation ? `${country}: ${action.ads_recommendation}` : ""
                    )
                    .filter(Boolean);

                inventoryPoints = selectedActions
                    .map(([country, action]) =>
                        action?.inventory_recommendation
                            ? `${country}: ${action.inventory_recommendation}`
                            : ""
                    )
                    .filter(Boolean);

                // fallback from recommended_actions_mtd
                if (!journeyPoints.length) {
                    journeyPoints = parsedRecommendedAction.journeyPoints;
                }

                if (!recommendationPoints.length) {
                    recommendationPoints = parsedRecommendedAction.recommendationPoints;
                }

                if (!advertisingPoints.length) {
                    advertisingPoints = parsedRecommendedAction.advertisingPoints;
                }

                if (!inventoryPoints.length) {
                    inventoryPoints = parsedRecommendedAction.inventoryPoints;
                }
            } else {
                journeyPoints =
                    toDrawerPoints(insight?.product_journey).length > 0
                        ? toDrawerPoints(insight?.product_journey)
                        : parsedRecommendedAction.journeyPoints;

                recommendationPoints =
                    toDrawerPoints(insight?.recommendation).length > 0
                        ? toDrawerPoints(insight?.recommendation)
                        : parsedRecommendedAction.recommendationPoints;

                advertisingPoints =
                    toDrawerPoints(insight?.advertising).length > 0
                        ? toDrawerPoints(insight?.advertising)
                        : parsedRecommendedAction.advertisingPoints;

                inventoryPoints =
                    toDrawerPoints(insight?.inventory_recommendation).length > 0
                        ? toDrawerPoints(insight?.inventory_recommendation)
                        : parsedRecommendedAction.inventoryPoints;
            }

            return {
                productName,
                skuIdentity: platform === "global"
                    ? `product:${productName}`
                    : row.sku ? `sku:${row.sku}` : "",
                metrics: buildPnlSkuDrawerMetrics(row, liveRow, period),
                journeyPoints,
                recommendationPoints,
                advertisingPoints,
                inventoryPoints,
                showChart: true,
            };
        },
        [
            platform,
            pnlMarketplace,
            findLiveBiRowForPnlRow,
            findLiveBiInsightForPnlRow,
            findGlobalJourneyForPnlRow,
            findRecommendedActionTextForPnlRow,
            buildPnlSkuDrawerMetrics,
        ]
    );

    const getDrawerBiPayload = useCallback((period: ComparisonPeriod) => {
        if (period === comparisonPeriod) return finalLiveBiPayload;
        return period === "mtd" ? mtdPayloadCacheRef.current?.payload : last30PayloadCacheRef.current?.payload;
    }, [comparisonPeriod, finalLiveBiPayload]);

    const findDrawerProductRow = useCallback((row: MonthlySkuwiseTableRow, period: ComparisonPeriod) => {
        const sku = normalizeDrawerKey(row.sku);
        const name = normalizeDrawerKey(getSkuwiseDisplayProductName(row));
        const payload = getDrawerBiPayload(period);
        const periodRows = shouldShowDummyUi
            ? dummyMonthlySkuwiseRowsForTable
            : period === comparisonPeriod
                ? monthlySkuwiseRowsDisplay
                : buildMonthlySkuwiseRows(
                    period,
                    payload,
                    pnlMarketplace ? buildMarketplaceFinancials(period, payload) : null,
                    false
                );
        const productRows = periodRows.filter((item) => !item.isTotal && !item.isOthers);
        return (sku && productRows.find((item) => normalizeDrawerKey(item.sku) === sku)) ||
            productRows.find((item) =>
                (!sku || !normalizeDrawerKey(item.sku)) &&
                normalizeDrawerKey(item.product_name) === name
            );
    }, [
        comparisonPeriod,
        shouldShowDummyUi,
        monthlySkuwiseRowsDisplay,
        pnlMarketplace,
        getDrawerBiPayload,
        buildMarketplaceFinancials,
        buildMonthlySkuwiseRows,
    ]);

    const openedProduct = useMemo<SelectedRec>(() => {
        if (!drawerSelection) return null;

        const { row, period } = drawerSelection;
        const productRow = period === "last30" && row.total_quantity == null
            ? findDrawerProductRow(row, period) ?? row
            : row;
        return buildPnlSkuDrawer(productRow, period, getDrawerBiPayload(period));
    }, [drawerSelection, findDrawerProductRow, buildPnlSkuDrawer, getDrawerBiPayload]);

    const drawerMetricsPeriod = drawerComparisonPeriod ?? drawerSelection?.period ?? comparisonPeriod;
    const selectedRec = useMemo<SelectedRec>(() => {
        if (!openedProduct || !drawerSelection || drawerMetricsPeriod === drawerSelection.period) {
            return openedProduct;
        }

        const row = findDrawerProductRow(drawerSelection.row, drawerMetricsPeriod);
        const liveRow = row && !pnlMarketplace
            ? findLiveBiRowForPnlRow(row, getDrawerBiPayload(drawerMetricsPeriod))
            : null;
        return {
            ...openedProduct,
            metrics: row ? buildPnlSkuDrawerMetrics(row, liveRow, drawerMetricsPeriod) : [],
        };
    }, [
        openedProduct,
        drawerSelection,
        drawerMetricsPeriod,
        pnlMarketplace,
        findDrawerProductRow,
        findLiveBiRowForPnlRow,
        getDrawerBiPayload,
        buildPnlSkuDrawerMetrics,
    ]);

    const switchDrawerComparisonPeriod = (period: ComparisonPeriod) => {
        if (period === drawerMetricsPeriod) return true;
        if (period === "last30" && !shouldShowDummyUi && !getDrawerBiPayload(period)) return false;

        setDrawerComparisonPeriod(period);
        return true;
    };

    const handleHeatmapProductClick = useCallback(
        (heatmapRow: AgeingRiskHeatmapRow) => {
            if (!heatmapRow || heatmapRow.isTotalRow || heatmapRow.isOthersRow) {
                return;
            }

            const productName = String(heatmapRow.productName || "").trim();
            const sku = String(heatmapRow.sku || "").trim();

            if (!productName && !sku) {
                return;
            }

            const pnlRow = (sku && finalMonthlySkuwiseRowsForTable.find(
                (row) => !row.isTotal && !row.isOthers && normalizeDrawerKey(row.sku) === normalizeDrawerKey(sku)
            )) || finalMonthlySkuwiseRowsForTable.find(
                (row) => !row.isTotal && !row.isOthers &&
                    normalizeDrawerKey(row.product_name) === normalizeDrawerKey(productName)
            );
            openPnlSkuDrawer(pnlRow || {
                product_name: productName,
                sku,
            } as MonthlySkuwiseTableRow);
        },
        [openPnlSkuDrawer, finalMonthlySkuwiseRowsForTable]
    );

    const currentInventoryExportRows = useMemo(() => {
        const rowsToUse = finalInventoryRows || [];

        return rowsToUse
            .filter((row) => {
                const productName = String((row as any)["Product Name"] ?? "").trim();
                const sku = String((row as any)["SKU"] ?? "").trim();
                return productName || sku;
            })
            .filter((row) => !isInventoryTotalRow(row))
            .map((row, index) => {
                const sku = String((row as any)["SKU"] ?? "").trim();

                const currentInventory =
                    Number(
                        (row as any)["Current Inventory"] ??
                        (row as any)["Available Inventory"] ??
                        (row as any)["Available Quantity"] ??
                        0
                    ) || 0;

                const currentMonthUnitsSoldKey = Object.keys(row || {}).find((k) =>
                    String(k).toLowerCase().startsWith("current month units sold")
                );

                const currentMonthUnitsSold =
                    Number(
                        (row as any)["Current Month Units Sold"] ??
                        (currentMonthUnitsSoldKey ? (row as any)[currentMonthUnitsSoldKey] : 0) ??
                        0
                    ) || 0;

                const explicitDaysInHand = (row as any)["Days in Hand"];
                const computedDaysInHand =
                    currentMonthUnitsSold > 0
                        ? Math.round(currentInventory / currentMonthUnitsSold)
                        : "";

                const rawAlert = String(inventoryAlerts?.[sku]?.alert ?? "").toLowerCase();

                let status =
                    (row as any)["Status"] ??
                    (rawAlert.includes("high")
                        ? "High Alert"
                        : rawAlert.includes("low")
                            ? "Low Stock"
                            : "Healthy");

                return {
                    "Sno.": index + 1,
                    "SKU": sku,
                    "Product Name": (row as any)["Product Name"] ?? "",
                    "Current Inventory": currentInventory,
                    "Current Month Units Sold": currentMonthUnitsSold,
                    "Days in Hand":
                        explicitDaysInHand !== undefined && explicitDaysInHand !== null && explicitDaysInHand !== ""
                            ? explicitDaysInHand
                            : computedDaysInHand,
                    "Status": status,
                };
            });
    }, [finalInventoryRows, inventoryAlerts, isInventoryTotalRow]);

    const handleCurrentInventoryExport = useCallback(() => {
        const titleCountry =
            graphRegionToUse === "Global" ? "Global" : graphRegionToUse;

        exportCurrentInventoryExcel({
            filename: `Inventory_Insights_${titleCountry}_${formattedMonthYear}.xlsx`,
            titleLine: `Amazon ${titleCountry} - Inventory_Insights - ${formattedMonthYear}`,
            countryName: countryNameForGraph,
            titleCountry,
            platformLabel: "Phormula",
            periodLabel: formattedMonthYear,
            companyName,
            brandName: brandName || "",
            homeCurrencyCode: profileHomeCurrency,
            dataRows: currentInventoryExportRows,
        });
    }, [
        graphRegionToUse,
        formattedMonthYear,
        countryNameForGraph,
        companyName,
        brandName,
        profileHomeCurrency,
        currentInventoryExportRows,
    ]);

    const formatHeatmapCell = (value: any, showZero = false) => {
        if (value === null || value === undefined || value === "") return "-";

        const n = Number(String(value).replace(/,/g, ""));
        if (Number.isFinite(n)) {
            if (n === 0 && !showZero) return "-";
            return n;
        }

        return value;
    };

    const canDownloadInventoryInsightsExcel =
        !!inventoryInsightsData?.heatmapData?.length;

    const buildInventoryInsightsExcelRows = (
        rows: AgeingRiskHeatmapRow[],
        buckets: AgeingBucket[],
        inventoryAgeSummary?: InventoryCurrentApiResponse["inventory_age_summary"]
    ) => {
        const percentageRow = rows.find((row) => row.isPercentageRow);
        const productRows = rows.filter((row) => !row.isPercentageRow && !row.isTotalRow);

        const sortedRows = [...productRows].sort((a, b) => {
            const aUnitsSold = Number(a.salesLast30Days || 0);
            const bUnitsSold = Number(b.salesLast30Days || 0);
            return bUnitsSold - aUnitsSold;
        });

        const totalRow: AgeingRiskHeatmapRow = {
            productName: "Total",
            sku: "-",
            isTotalRow: true,
            zeroToNinety: 0,
            ninetyOneToOneEighty: 0,
            zeroToOneEighty: 0,
            oneEightyOneToTwoSeventy: 0,
            twoSeventyOneToThreeSixtyFive: 0,
            threeSixtyFivePlus: 0,
            available: 0,
            totalUnits: 0,
            inboundUnits: 0,
            unsellableUnits: 0,
            unitsSold: 0,
            salesRank: "",
            coverageRatio: undefined,
            inventoryAlert: "",
        };

        buckets.forEach((bucket) => {
            const apiColumnMap: Record<string, string> = {
                zeroToNinety: "inv-age-0-to-90-days",
                ninetyOneToOneEighty: "inv-age-91-to-180-days",
                zeroToOneEighty: "inv-age-0-to-180-days",
                oneEightyOneToTwoSeventy: "inv-age-181-to-270-days",
                twoSeventyOneToThreeSixtyFive: "inv-age-271-to-365-days",
                threeSixtyFivePlus: "inv-age-365-plus-days",
            };

            const apiColumn = apiColumnMap[bucket.key];

            totalRow[bucket.key] =
                inventoryAgeSummary?.columns?.[apiColumn]?.total ??
                sortedRows.reduce((sum, row) => sum + Number(row[bucket.key] || 0), 0);
        });

        totalRow.available =
            inventoryAgeSummary?.sellable_total ??
            sortedRows.reduce((sum, row) => sum + Number(row.available || 0), 0);

        totalRow.totalUnits = totalRow.available;

        totalRow.inboundUnits = sortedRows.reduce(
            (sum, row) => sum + Number(row.inboundUnits || 0),
            0
        );

        totalRow.unsellableUnits =
            inventoryAgeSummary?.unfulfillable_total ??
            sortedRows.reduce((sum, row) => sum + Number(row.unsellableUnits || 0), 0);

        totalRow.unitsSold =
            inventoryAgeSummary?.current_month_units_sold_total ??
            sortedRows.reduce((sum, row) => sum + Number(row.unitsSold || 0), 0);

        totalRow.salesLast30Days =
            sortedRows.reduce(
                (sum, row) => sum + Number(row.salesLast30Days || 0),
                0
            );

        return percentageRow
            ? [...sortedRows, totalRow, percentageRow]
            : [...sortedRows, totalRow];
    };

    const handleInventoryInsightsExcelDownload = useCallback(() => {
        const titleCountry =
            platform === "global"
                ? "GLOBAL"
                : countryName.toUpperCase();

        if (platform === "global") {
            const ukInventoryInsights = buildInventoryInsightsFromResponses(
                inventoryInsightResponses,
                inventoryAgeSummaryResponses,
                "global",
                profileHomeCurrency,
                selectedAgeingTrendBucket,
                "uk"
            );

            const usInventoryInsights = buildInventoryInsightsFromResponses(
                inventoryInsightResponses,
                inventoryAgeSummaryResponses,
                "global",
                profileHomeCurrency,
                selectedAgeingTrendBucket,
                "us"
            );

            exportGlobalAgeingRiskHeatmapExcel({
                filename: `Inventory_Insights_Global_${formattedMonthYear}.xlsx`,
                titleLine: `Amazon Global - Inventory Insights - ${formattedMonthYear}`,
                platformLabel: "Phormula",
                periodLabel: formattedMonthYear,
                companyName,
                brandName: brandName || "",
                homeCurrencyCode: profileHomeCurrency,
                buckets: inventoryInsightsData?.heatmapBuckets || [],
                ukRows: ukInventoryInsights.heatmapData || [],
                usRows: usInventoryInsights.heatmapData || [],
                showInventoryAlerts: true,
                salesLast30DaysLabel: inventoryInsightsSalesLabel,
                unitSalesDataKey: inventoryHeatmapUnitSalesDataKey,
                storageCostCurrencySymbol: currencySymbol,
            });

            return;
        }

        exportAgeingRiskHeatmapExcel({
            filename: `Inventory_Insights_${titleCountry}_${formattedMonthYear}.xlsx`,
            titleLine: `Amazon ${titleCountry} - Inventory Insights - ${formattedMonthYear}`,
            countryName,
            titleCountry,
            countryLabel: titleCountry,
            platformLabel: "Phormula",
            periodLabel: formattedMonthYear,
            companyName,
            brandName: brandName || "",
            homeCurrencyCode: profileHomeCurrency,
            buckets: inventoryInsightsData?.heatmapBuckets || [],
            dataRows: buildInventoryInsightsExcelRows(
                inventoryInsightsData?.heatmapData || [],
                inventoryInsightsData?.heatmapBuckets || [],
                inventoryInsightsData?.inventoryAgeSummary
            ),
            showInventoryAlerts: true,

            // ✅ ADD same label as UI
            salesLast30DaysLabel: inventoryInsightsSalesLabel,
            useCurrentInventoryTableLayout: showCurrentInventoryTableLayout,
            unitSalesDataKey: inventoryHeatmapUnitSalesDataKey,
            storageCostCurrencySymbol: currencySymbol,
        });
    }, [
        platform,
        countryName,
        formattedMonthYear,
        companyName,
        brandName,
        profileHomeCurrency,
        inventoryInsightsData?.heatmapBuckets,
        inventoryInsightsData?.heatmapData,
        inventoryInsightResponses,
        inventoryAgeSummaryResponses,
        selectedAgeingTrendBucket,
        inventoryInsightsSalesLabel,
        showCurrentInventoryTableLayout,
        inventoryHeatmapUnitSalesDataKey,
        currencySymbol,
    ]);

    const formatExcelDash = (value: any) => {
        if (value === null || value === undefined || value === "") return "-";
        if (Number(value) === 0) return "-";
        return value;
    };

    const inventoryInsightsExcelRows = useMemo(() => {
        const rows = inventoryInsightsData?.heatmapData || [];

        const bodyRows = rows
            .filter((row: any) => {
                const productName = String(row?.productName || "").trim();
                const sku = String(row?.sku || "").trim();

                const isTotal =
                    productName.toLowerCase() === "total" ||
                    sku.toLowerCase() === "total";

                return (productName || sku) && !isTotal;
            })
            .map((row: any, index: number) => ({
                "S.No.": index + 1,
                "Product Name": row.productName || "-",
                "SKU": row.sku || "-",
                "0–90 Days": formatExcelDash(row.zeroToNinety),
                "91–180 Days": formatExcelDash(row.ninetyOneToOneEighty),
                "181–270 Days": formatExcelDash(row.oneEightyOneToTwoSeventy),
                "271–365 Days": formatExcelDash(row.twoSeventyOneToThreeSixtyFive),
                "365+ Days": formatExcelDash(row.threeSixtyFivePlus),
                "Sellable Units": formatExcelDash(row.available ?? row.totalUnits),
                "Inbound Units": formatExcelDash(row.inboundUnits),
                "Sales Rank": formatExcelDash(row.salesRank),
                "Unfulfillable Units": formatExcelDash(row.unsellableUnits),
                "Units Sold": formatExcelDash(row.unitsSold),
                "Coverage Ratio (in Months)": formatExcelDash(row.coverageRatio),
                "Inventory Alerts": row.inventoryAlert || "-",
            }));

        const totals = bodyRows.reduce(
            (acc: any, row: any) => {
                acc.zeroToNinety += Number(row["0–90 Days"]) || 0;
                acc.ninetyOneToOneEighty += Number(row["91–180 Days"]) || 0;
                acc.oneEightyOneToTwoSeventy += Number(row["181–270 Days"]) || 0;
                acc.twoSeventyOneToThreeSixtyFive += Number(row["271–365 Days"]) || 0;
                acc.threeSixtyFivePlus += Number(row["365+ Days"]) || 0;
                acc.sellable += Number(row["Sellable Units"]) || 0;
                acc.inbound += Number(row["Inbound Units"]) || 0;
                acc.unfulfillable += Number(row["Unfulfillable Units"]) || 0;
                acc.unitsSold += Number(row["Units Sold"]) || 0;
                return acc;
            },
            {
                zeroToNinety: 0,
                ninetyOneToOneEighty: 0,
                oneEightyOneToTwoSeventy: 0,
                twoSeventyOneToThreeSixtyFive: 0,
                threeSixtyFivePlus: 0,
                sellable: 0,
                inbound: 0,
                unfulfillable: 0,
                unitsSold: 0,
            }
        );

        const ageingTotal =
            totals.zeroToNinety +
            totals.ninetyOneToOneEighty +
            totals.oneEightyOneToTwoSeventy +
            totals.twoSeventyOneToThreeSixtyFive +
            totals.threeSixtyFivePlus;

        return [
            ...bodyRows,
            {
                "S.No.": "",
                "Product Name": "Total",
                "SKU": "",
                "0–90 Days": formatExcelDash(totals.zeroToNinety),
                "91–180 Days": formatExcelDash(totals.ninetyOneToOneEighty),
                "181–270 Days": formatExcelDash(totals.oneEightyOneToTwoSeventy),
                "271–365 Days": formatExcelDash(totals.twoSeventyOneToThreeSixtyFive),
                "365+ Days": formatExcelDash(totals.threeSixtyFivePlus),
                "Sellable Units": formatExcelDash(totals.sellable),
                "Inbound Units": formatExcelDash(totals.inbound),
                "Sales Rank": "",
                "Unfulfillable Units": formatExcelDash(totals.unfulfillable),
                "Units Sold": formatExcelDash(totals.unitsSold),
                "Coverage Ratio (in Months)": "",
                "Inventory Alerts": "",
            },
            {
                "S.No.": "",
                "Product Name": "% of Total",
                "SKU": "",
                "0–90 Days": ageingTotal ? `${((totals.zeroToNinety / ageingTotal) * 100).toFixed(2)}%` : "-",
                "91–180 Days": ageingTotal ? `${((totals.ninetyOneToOneEighty / ageingTotal) * 100).toFixed(2)}%` : "-",
                "181–270 Days": ageingTotal ? `${((totals.oneEightyOneToTwoSeventy / ageingTotal) * 100).toFixed(2)}%` : "-",
                "271–365 Days": ageingTotal ? `${((totals.twoSeventyOneToThreeSixtyFive / ageingTotal) * 100).toFixed(2)}%` : "-",
                "365+ Days": ageingTotal ? `${((totals.threeSixtyFivePlus / ageingTotal) * 100).toFixed(2)}%` : "-",
                "Sellable Units": ageingTotal ? `${((totals.sellable / ageingTotal) * 100).toFixed(2)}%` : "-",
                "Inbound Units": "",
                "Sales Rank": "",
                "Unfulfillable Units": ageingTotal ? `${((totals.unfulfillable / ageingTotal) * 100).toFixed(2)}%` : "-",
                "Units Sold": "",
                "Coverage Ratio (in Months)": "",
                "Inventory Alerts": "",
            },
        ];
    }, [inventoryInsightsData?.heatmapData]);



    const mtdCm2ProfitCurrent = shouldShowDummyUi
        ? dummyStatData.cm2Profit.current
        : useBiForAmazonCards
            ? (cm2Ready
                ? (
                    Number(biAlignedTotals?.total_current_net_sales ?? 0) !== 0
                        ? (
                            (
                                Number(biAlignedTotals?.total_current_profit_cm2 ?? 0) /
                                Number(biAlignedTotals?.total_current_net_sales ?? 0)
                            ) *
                            Number(biAlignedTotals?.total_current_net_sales ?? 0)
                        )
                        : 0
                )
                : 0)
            : Number(uk?.cm2ProfitGBP ?? 0);


    const mtdCm2ProfitPrevious = shouldShowDummyUi
        ? dummyStatData.cm2Profit.previous
        : useBiForAmazonCards
            ? (cm2Ready
                ? (
                    Number(biAlignedTotals?.total_previous_net_sales ?? 0) !== 0
                        ? (
                            (
                                Number(biAlignedTotals?.total_previous_profit_cm2 ?? 0) /
                                Number(biAlignedTotals?.total_previous_net_sales ?? 0)
                            ) *
                            Number(biAlignedTotals?.total_previous_net_sales ?? 0)
                        )
                        : 0
                )
                : 0)
            : Number(prev?.cm2Profit ?? 0);

    const rangeCm2ProfitPctCurrent = comparisonPeriod === "last30"
        ? last30Cm2Metrics.currentMargin
        : toNumber(biSelectedRangeTotals?.current.cm2Margin ?? biAlignedTotals?.total_current_profit_percentage);

    const rangeCm2ProfitPctPrevious = comparisonPeriod === "last30"
        ? last30Cm2Metrics.previousMargin
        : toNumber(biSelectedRangeTotals?.previous.cm2Margin ?? biAlignedTotals?.total_previous_profit_percentage);

    const mtdCm2ProfitCurrentDisplay = shouldShowDummyUi
        ? dummyStatData.cm2Profit.current
        : mtdCm2ProfitCurrentForDelta;

    const mtdCm2ProfitPreviousDisplay = shouldShowDummyUi
        ? dummyStatData.cm2Profit.previous
        : mtdCm2ProfitPreviousForDelta;

    const mtdCm2ProfitDelta = shouldShowDummyUi
        ? dummyStatData.cm2Profit.deltaPct
        : comparisonPeriod === "last30"
            ? last30Cm2Metrics.delta
        : backendCardDeltas.mtd_cm2_profit ?? null;

    const mtdCm2ProfitPctCurrent = shouldShowDummyUi
        ? dummyStatData.cm2ProfitPct.current
        : comparisonPeriod === "last30" || hasSelectedPeriodBiData
            ? rangeCm2ProfitPctCurrent
            : toNumber(backendDashboardMetric("cm2_profit").current_percentage);

    const mtdCm2ProfitPctPrevious = shouldShowDummyUi
        ? dummyStatData.cm2ProfitPct.previous
        : comparisonPeriod === "last30" || hasSelectedPeriodBiData
            ? rangeCm2ProfitPctPrevious
            : toNumber(backendDashboardMetric("cm2_profit").previous_percentage);

    const rawMtdPromotionsCurrent = Math.abs(
        toNumber(backendDashboardMetric("promotions").current)
    );

    const rawMtdPromotionsPctCurrent = Math.abs(
        toNumber(backendDashboardMetric("promotions").current_percentage)
    );

    const mtdPromotionsCurrentDisplay = shouldShowDummyUi
        ? dummyStatData.promotions.current
        : biSelectedRangeTotals
            ? Math.abs(biSelectedRangeTotals.current.promotions)
        : comparisonPeriod === "last30" && last30CurrentSkuTotal
            ? Math.abs(toNumber(last30CurrentSkuTotal.promotional_rebates))
        : hasSelectedPeriodBiData
            ? Math.abs(toNumber(biAlignedTotals?.total_current_promotional_rebates))
            : rawMtdPromotionsCurrent;

    const mtdPromotionsPreviousDisplay = shouldShowDummyUi
        ? dummyStatData.promotions.previous
        : biSelectedRangeTotals
            ? Math.abs(biSelectedRangeTotals.previous.promotions)
        : comparisonPeriod === "last30" && last30PreviousSkuTotal
            ? Math.abs(toNumber(last30PreviousSkuTotal.promotional_rebates))
        : hasSelectedPeriodBiData
            ? Math.abs(toNumber(biAlignedTotals?.total_previous_promotional_rebates))
            : convertToDisplayCurrency(
                backendDashboardMetric("promotions").previous,
                amazonDataCurrency
            );

    const mtdPromotionsDelta = shouldShowDummyUi
        ? dummyStatData.promotions.deltaPct
        : biSelectedRangeTotals
            ? biSelectedRangeTotals.deltas.promotions
        : comparisonPeriod === "last30"
            ? last30DeltaPct(mtdPromotionsCurrentDisplay, mtdPromotionsPreviousDisplay)
        : hasSelectedPeriodBiData
            ? toNumber(biAlignedTotals?.promotions_change_percentage)
            : toNumber(backendDashboardMetric("promotions").change_percentage);

    const mtdPromotionsPctCurrent = shouldShowDummyUi
        ? dummyStatData.promotionsPct.current
        : biSelectedRangeTotals
            ? biSelectedRangeTotals.current.promotionsPct
        : comparisonPeriod === "last30"
            ? Math.abs(toNumber(last30CurrentSkuTotal?.promotional_rebates_percentage))
        : hasSelectedPeriodBiData
            ? Math.abs(toNumber(biAlignedTotals?.total_current_promotional_rebates_percentage))
            : rawMtdPromotionsPctCurrent;

    const mtdPromotionsPctPrevious = shouldShowDummyUi
        ? dummyStatData.promotionsPct.previous
        : biSelectedRangeTotals
            ? biSelectedRangeTotals.previous.promotionsPct
        : comparisonPeriod === "last30"
            ? Math.abs(toNumber(last30PreviousSkuTotal?.promotional_rebates_percentage))
        : hasSelectedPeriodBiData
            ? Math.abs(toNumber(biAlignedTotals?.total_previous_promotional_rebates_percentage))
            : Math.abs(toNumber(backendDashboardMetric("promotions").previous_percentage));

    const globalCm2ProfitCurrentRaw = globalUseBi
        ? (globalCm2Ready ? Number(biAlignedTotals?.total_current_profit_cm2 ?? 0) : 0)
        : Number(globalBottomCards.currentCm2Profit ?? 0);

    const globalCm2ProfitPreviousRaw = globalUseBi
        ? (globalCm2Ready ? Number(biAlignedTotals?.total_previous_profit_cm2 ?? 0) : 0)
        : Number(prev.cm2Profit ?? 0);

    const globalCm2ProfitCurrentDisplay = shouldShowDummyUi
        ? dummyStatData.cm2Profit.current
        : (globalUseBi
            ? convertToDisplayCurrency(globalCm2ProfitCurrentRaw, biSourceCurrency)
            : globalCm2ProfitCurrentRaw);

    const globalCm2ProfitPreviousDisplay = shouldShowDummyUi
        ? dummyStatData.cm2Profit.previous
        : (globalUseBi
            ? convertToDisplayCurrency(globalCm2ProfitPreviousRaw, biSourceCurrency)
            : convertToDisplayCurrency(prev.cm2Profit ?? 0, amazonDataCurrency));

    const globalCm2ProfitPctCurrent = shouldShowDummyUi
        ? dummyStatData.cm2ProfitPct.current
        : (() => {
            const sales = globalUseBi
                ? Number(biAlignedTotals?.total_current_net_sales ?? 0)
                : Number(globalCurrNetSalesDisp ?? 0);

            const profit = globalUseBi
                ? Number(biAlignedTotals?.total_current_profit_cm2 ?? 0)
                : Number(globalCm2ProfitCurrentDisplay ?? 0);

            return sales > 0 ? (profit / sales) * 100 : 0;
        })();

    const globalCm2ProfitPctPrevious = shouldShowDummyUi
        ? dummyStatData.cm2ProfitPct.previous
        : (() => {
            const sales = globalUseBi
                ? Number(biAlignedTotals?.total_previous_net_sales ?? 0)
                : Number(globalPrevNetSalesDisp ?? 0);

            const profit = globalUseBi
                ? Number(biAlignedTotals?.total_previous_profit_cm2 ?? 0)
                : Number(globalCm2ProfitPreviousDisplay ?? 0);

            return sales > 0 ? (profit / sales) * 100 : 0;
        })();

    const marketplaceCards: AmazonStatCardProps[] = selectedMarketplace || comparisonPeriod === "last30" ? [
        { key: "units", label: "Units", className: "border-[#FDD36F] border-t-4" },
        { key: "asp", label: "ASP", className: "border-[#B75A5A] border-t-4" },
        { key: "gross_sales", label: "Gross Sales", className: "border-[#ED9F50] border-t-4", perUnit: true },
        { key: "net_sales", label: "Net Sales", className: "border-[#6BBDE3] border-t-4", perUnit: true },
        { key: "cost_of_ads", label: "Cost of Ads", className: "border-[#C58A5A] border-t-4", perUnit: true, inverseDelta: true },
        { key: "tacos", label: "TACoS", className: "border-[#3A8EA4] border-t-4", inverseDelta: true },
        { key: "cm2_profit", label: "CM2 Profit", className: "border-[#A8BE7A] border-t-4", showPercentage: true },
        { key: "promotions", label: "Promotions", className: "border-[#7B9A6D] border-t-4", showPercentage: true, inverseDelta: true },
    ].map(({ key, label, className, perUnit, inverseDelta, showPercentage }) => {
        const metric = marketplaceCardMetrics[key] ?? {};
        const displayValue = (value: number) => {
            const numeric = toNumber(value);
            return comparisonPeriod === "last30" || key === "units" || key === "tacos"
                ? numeric
                : convertToDisplayCurrency(numeric, biSelectedRangeTotals
                    ? platform === "global" ? "USD" : biSourceCurrency
                    : "USD");
        };
        const formatter = key === "units" ? fmtInt : key === "tacos" ? fmtPct2 :
            (value: number) => formatDisplayAmount(value, label);
        const absolute = key === "promotions";
        const current = displayValue(metric.current);
        const previous = displayValue(metric.previous);
        const deltaPct = metric.change_percentage == null
            ? (key === "tacos" ? getBackendTacosDelta("marketplace_tacos", current, previous) : null)
            : toNumber(metric.change_percentage);

        return {
            label,
            current,
            previous,
            deltaPct,
            loading: !shouldShowDummyUi && (loading || biLoading || last30Loading),
            formatter: showPercentage
                ? (value: number) => formatCurrentAmountWithPct(value, toNumber(metric.current_percentage), label, absolute)
                : formatter,
            previousFormatter: showPercentage
                ? (value: number) => formatAmountWithPct(value, toNumber(metric.previous_percentage), label, absolute)
                : formatter,
            currentPerUnit: perUnit ? displayValue(metric.current_per_unit) : undefined,
            previousPerUnit: perUnit ? displayValue(metric.previous_per_unit) : undefined,
            perUnitFormatter: formatDisplayAmountNoDecimals,
            inverseDelta,
            bottomLabel: stickyKpiPreviousLabel,
            className,
        };
    }) : [];

    const renderCountryMtdCards = () => (
        <div className="grid grid-cols-2 sm:grid-cols-4 gap-2 2xl:gap-3 auto-rows-fr">
            {marketplaceCards.map((card) => <AmazonStatCard key={card.label} {...card} />)}
        </div>
    );

    const marketplaceTargetStats = (() => {
        if (!selectedMarketplace || shouldShowDummyUi) return null;

        const region = selectedMarketplace === "uk" ? "UK" : "US";
        const currency = currencyForCountry(selectedMarketplace);
        const currentSummary = targetSummaries[selectedMarketplace];
        const previousSummary = prevTargetSummaries[selectedMarketplace];
        const globalUkToUsdRate = selectedMarketplace === "uk"
            ? toNumber(data?.conversion?.rate ?? data?.skuwise_tables?.uk?.conversion_rate)
            : 0;
        const convertMarketplaceTarget = (value: unknown) => {
            const amount = toNumber(value);
            if (platform === "global" && selectedMarketplace === "uk" && globalUkToUsdRate > 0) {
                return amount * globalUkToUsdRate;
            }
            return convertToDisplayCurrency(amount, currency);
        };
        const lastMonthTotalHome = convertMarketplaceTarget(previousSummary?.net_sales_total);
        const targetHome = convertMarketplaceTarget(currentSummary?.target_sales) || lastMonthTotalHome;
        const previousTargetHome = convertMarketplaceTarget(previousSummary?.target_sales) || lastMonthTotalHome;
        const netSales = marketplaceCards.find(({ label }) => label === "Net Sales");
        const mtdHome = toNumber(netSales?.current);
        const lastMonthToDateHome = toNumber(netSales?.previous);
        const { todayDay } = getRegionDayInfo(region);
        const completionPct = (todayDay / getDaysInMonthByRegion(region)) * 100;
        const currentTotal = findSkuwiseTotalRow(marketplaceFinancials?.current);
        const previousTotal = findSkuwiseTotalRow(marketplaceFinancials?.previous);
        const previousDashboardTotals = previousSkuwiseGlobalData?.[`dashboard_totals_${selectedMarketplace}`];
        const reimbursement = {
            current: toNumber(currentTotal?.current_net_reimbursement),
            previous: comparisonPeriod === "last30"
                ? toNumber(previousTotal?.current_net_reimbursement)
                : convertToDisplayCurrency(toNumber(previousDashboardTotals?.previous_net_reimbursement ??
                    previousDashboardTotals?.current_net_reimbursement ?? previousDashboardTotals?.net_reimbursement), "USD"),
        };
        const trend = (sales: number) => targetHome > 0 ? (sales / targetHome) * 100 - completionPct : 0;
        const regionalValues: RegionMetrics = {
            mtdUSD: mtdHome,
            lastMonthToDateUSD: lastMonthToDateHome,
            lastMonthTotalUSD: lastMonthTotalHome,
            targetUSD: targetHome,
            decTargetUSD: targetHome,
        };

        return {
            region,
            regionalValues,
            mtdHome,
            todayHome: todaySalesRaw,
            lastMonthToDateHome,
            lastMonthTotalHome,
            targetHome,
            previousTargetHome,
            salesTrendPct: safeDeltaPct(mtdHome, lastMonthToDateHome) ?? 0,
            targetTrendPct: trend(mtdHome),
            previousTargetTrendPct: trend(lastMonthToDateHome),
            targetTrendDelta: targetHome > 0 ? ((mtdHome - lastMonthToDateHome) / targetHome) * 100 : 0,
            completionPct,
            reimbursement,
        };
    })();

    const productwiseStickyKpiItems = pnlMarketplace || comparisonPeriod === "last30"
        ? stickyKpiItems.map((item) => {
            const card = marketplaceCards.find(({ label }) => label === item.label);
            if (card) return { ...item, ...card, className: item.className };
            if (!marketplaceTargetStats) return item;
            if (item.label === "Target") {
                const { targetHome, previousTargetHome } = marketplaceTargetStats;
                return { ...item, current: targetHome, previous: previousTargetHome, deltaPct: safeDeltaPct(targetHome, previousTargetHome) };
            }
            return {
                ...item,
                current: marketplaceTargetStats.targetTrendPct,
                previous: marketplaceTargetStats.previousTargetTrendPct,
                deltaPct: marketplaceTargetStats.targetTrendDelta,
            };
        })
        : stickyKpiItems;

    const renderGlobalMtdCards = () => {
        const c = globalMtdCardData;

        return (
            <div className="">
                <div className="grid grid-cols-1 md:grid-cols-2 xl:grid-cols-4 gap-3">
                    <AmazonStatCard
                        label="Units"
                        current={c.units}
                        previous={c.prevUnits}
                        deltaPct={null}
                        formatter={fmtInt}
                        bottomLabel={prevLabel}
                        className="border-[#FDD36F] border-t-4"
                        loading={!shouldShowDummyUi && loading}
                    />

                    <AmazonStatCard
                        label="ASP"
                        current={c.asp}
                        previous={c.prevAsp}
                        deltaPct={null}
                        formatter={formatDisplayAmount}
                        previousFormatter={formatDisplayAmount}
                        bottomLabel={prevLabel}
                        className="border-[#B75A5A] border-t-4"
                        loading={!shouldShowDummyUi && loading}
                    />

                    <AmazonStatCard
                        label="Gross Sales"
                        current={c.grossSales}
                        previous={c.prevGrossSales}
                        deltaPct={null}
                        formatter={(val) => formatDisplayAmount(val, "Gross Sales")}
                        previousFormatter={(val) => formatDisplayAmount(val, "Gross Sales")}
                        currentPerUnit={c.grossSalesPerUnit}
                        previousPerUnit={c.prevGrossSalesPerUnit}
                        perUnitFormatter={formatDisplayAmountNoDecimals}
                        bottomLabel={prevLabel}
                        className="border-[#ED9F50] border-t-4"
                        loading={!shouldShowDummyUi && loading}
                    />

                    <AmazonStatCard
                        label="Net Sales"
                        current={c.netSales}
                        previous={c.prevNetSales}
                        deltaPct={null}
                        formatter={(val) => formatDisplayAmount(val, "Net Sales")}
                        previousFormatter={(val) => formatDisplayAmount(val, "Net Sales")}
                        currentPerUnit={c.netSalesPerUnit}
                        previousPerUnit={c.prevNetSalesPerUnit}
                        perUnitFormatter={formatDisplayAmountNoDecimals}
                        bottomLabel={prevLabel}
                        className="border-[#6BBDE3] border-t-4"
                        loading={!shouldShowDummyUi && loading}
                    />



                    <AmazonStatCard
                        label="Cost of Ads"
                        current={c.ads}
                        previous={c.prevAds}
                        deltaPct={null}
                        inverseDelta
                        currentPerUnit={c.adsPerUnit}
                        previousPerUnit={c.prevAdsPerUnit}
                        perUnitFormatter={formatDisplayAmountNoDecimals}
                        formatter={(val) => formatDisplayAmount(val, "Cost of Ads")}
                        previousFormatter={(val) => formatDisplayAmount(val, "Cost of Ads")}
                        bottomLabel={prevLabel}
                        className="border-[#C49466] border-t-4"
                        loading={!shouldShowDummyUi && loading}
                    />

                    <AmazonStatCard
                        label="TACoS"
                        current={c.tacos}
                        previous={c.prevTacos}
                        deltaPct={null}
                        inverseDelta
                        formatter={fmtPct2}
                        previousFormatter={fmtPct2}
                        bottomLabel={prevLabel}
                        className="border-[#3A8EA4] border-t-4"
                        loading={!shouldShowDummyUi && loading}
                    />

                    <AmazonStatCard
                        label="CM2 Profit"
                        current={c.cm2Profit}
                        previous={c.prevCm2Profit}
                        deltaPct={null}
                        formatter={(val) => formatCurrentAmountWithPct(val, c.cm2Pct, "CM2 Profit")}
                        previousFormatter={(val) => formatAmountWithPct(val, c.prevCm2Pct, "CM2 Profit")}
                        bottomLabel={prevLabel}
                        className="border-[#B8C78C] border-t-4"
                        loading={!shouldShowDummyUi && loading}
                    />

                    <AmazonStatCard
                        label="Promotions"
                        current={c.promotions}
                        previous={c.prevPromotions}
                        deltaPct={null}
                        inverseDelta
                        formatter={(val) => formatCurrentAmountWithPct(val, c.promotionsPct, "Promotions", true)}
                        previousFormatter={(val) => formatAmountWithPct(val, c.prevPromotionsPct, "Promotions", true)}
                        bottomLabel={prevLabel}
                        className="border-[#7B9A6D] border-t-4"
                        loading={!shouldShowDummyUi && loading}
                    />
                </div>
            </div>
        );
    };

    const renderLiveNetSalesDelta = (row: MonthlySkuwiseTableRow) => {
        if (
            row.net_sales_delta_percentage === undefined ||
            row.net_sales_delta_percentage === null
        ) {
            return null;
        }

        const rawPct = toNumber(row.net_sales_delta_percentage);
        const isPositive = rawPct >= 0;

        // Check if the row was flagged as discontinued via props or map
        const isDiscontinued = isDiscontinuedSkuRow(row);

        const colorClass = isDiscontinued
            ? "text-[#FF5C5C]"
            : isPositive
                ? "text-[#5EA68E]"
                : "text-[#FF5C5C]";

        return (
            <span
                className={`shrink-0 whitespace-nowrap text-xs font-semibold ${colorClass}`}
                title={`Previous Net Sales: ${Math.round(
                    Math.abs(toNumber(row.previous_net_sales))
                ).toLocaleString()}`}
            >
                {isPositive ? "▲" : "▼"} {Math.abs(rawPct).toFixed(2)}%
            </span>
        );
    };

    const mtdProductRowCount = finalMonthlySkuwiseRowsForTable.filter((row) => {
        const name = String(row?.product_name || "").trim().toLowerCase();
        const sku = String(row?.sku || "").trim().toUpperCase();

        return (
            !row.isTotal &&
            !row.isOthers &&
            sku !== "GRAND_TOTAL" &&
            sku !== "TOTAL" &&
            name !== "grand total" &&
            name !== "total" &&
            name !== "others"
        );
    }).length;

    // const shouldScrollMtdProductwiseTable =
    //     showAllMtdProductwiseRows && mtdProductRowCount > MTD_VISIBLE_PRODUCT_ROWS;

    // const mtdProductwiseTableScrollHeight =
    //     MTD_HEADER_ROW_HEIGHT +
    //     MTD_SIGN_ROW_HEIGHT +
    //     MTD_PRODUCT_ROW_HEIGHT * MTD_VISIBLE_PRODUCT_ROWS;


    const MTD_PRODUCTWISE_VISIBLE_PRODUCT_ROWS = 4.85;
    // 9 product rows + Others row

    const MTD_PRODUCTWISE_SIGN_ROW_HEIGHT = 46;
    const MTD_PRODUCTWISE_ROW_HEIGHT = 46;
    const MTD_PRODUCTWISE_TOTAL_ROW_HEIGHT = 52;
    const MTD_PRODUCTWISE_SUMMARY_ROW_HEIGHT = 48;

    const MTD_PRODUCTWISE_SUMMARY_ROW_COUNT = isUkPnlSkuLayout ? 11 : 12;

    // Business Analysis uses the SAME resolved current/previous values as the dashboard KPI cards.
    // This keeps the Business Analysis numbers and MoM comparison in sync with what the user sees above.
    const businessAnalysisMonthlyData = useMemo<MonthlyMetricRow[]>(() => {
        if (shouldShowDummyUi) {
            const previousDummyRow: MonthlyMetricRow = {
                sku: "TOTAL",
                product_name: "TOTAL",
                month: previousDisplayMonth.monthName.toLowerCase(),
                year: previousDisplayMonth.year,
                country: countryName,

                total_quantity: 0,
                quantity: 0,
                return_quantity: 0,

                gross_sales: 0,
                refund_sales: 0,
                net_sales: 0,
                asp: 0,

                profit: 0,

                total_cm2_profit: 0,
                total_cm2_margins: 0,

                total_ads: 0,
                tacos_total_advertising_cost_of_sale: 0,

                promotional_rebates: 0,
                promotional_rebates_percentage: 0,

                aged_inventory_181_270: 0,
                aged_inventory_271_365: 0,
                aged_inventory_365_plus: 0,
                aged_inventory_180_plus: 0,

                shipping_charges: 0,
                storage_fee: 0,
                misc_transaction: 0,
                lost_total: 0,

                platform_fee_inventory_storage: 0,
                platformfeenew: 0,
                platform_fee: 0,
                other_transactions: 0,
            };

            const currentDummyRow: MonthlyMetricRow = {
                ...previousDummyRow,
                month: currentDisplayMonth.monthName.toLowerCase(),
                year: currentDisplayMonth.year,
            };

            return [previousDummyRow, currentDummyRow];
        }

        const kpiPair = (label: string) => {
            const item = stickyKpiItems.find((entry) => entry.label === label);
            return {
                current: toNumber(item?.current ?? 0),
                previous: toNumber(item?.previous ?? 0),
            };
        };

        // Exact KPI-card values for the overlapping Business Analysis cards.
        const unitsKpi = kpiPair("Units");
        const netSalesKpi = kpiPair("Net Sales");
        const aspKpi = kpiPair("ASP");
        const adsKpi = kpiPair("Cost of Ads");
        const tacosKpi = kpiPair("TACoS");
        const cm2Kpi = kpiPair("CM2 Profit");

        const currentGrand = (grandTotalRowRaw ?? grandTotalRowDisplay ?? {}) as Record<string, any>;

        const previousGlobalRows = Array.isArray(previousSkuwiseGlobalData?.skuwise_items_global)
            ? previousSkuwiseGlobalData.skuwise_items_global
            : [];
        const previousGlobalGrand = getGrandTotalRow(previousGlobalRows) as Record<string, any>;
        const previousGlobalDerived = (previousSkuwiseGlobalData?.derived_totals_global ?? {}) as Record<string, any>;
        const previousTotals = ((data as any)?.previous_period?.totals ?? {}) as Record<string, any>;

        // "Other" uses the SAME Other Transactions amount shown in the P&L table.
        // The current table receives `platformFee`, which is resolved from platform_fee/platformfeenew.
        const currentOtherTransactions = Math.abs(toNumber(platformFee));

        // Previous month counterpart of the same Other Transactions / platform-fee bucket.
        const previousOtherTransactionsRaw = Math.abs(
            toNumber(
                platform === "global"
                    ? (
                        previousSkuwiseGlobalData?.aligned_totals_global?.total_previous_platform_fees ??
                        previousGlobalDerived.platform_fee ??
                        previousGlobalDerived.platformfeenew ??
                        previousGlobalGrand.platform_fee ??
                        previousGlobalGrand.platformfeenew ??
                        previousGlobalGrand.other_transactions ??
                        previousGlobalGrand.other ??
                        0
                    )
                    : (
                        previousTotals.platform_fee ??
                        previousTotals.platformfeenew ??
                        previousTotals.other_transactions ??
                        previousTotals.other ??
                        0
                    )
            )
        );

        const previousOtherTransactions = platform === "global"
            ? convertToDisplayCurrency(previousOtherTransactionsRaw, amazonDataCurrency)
            : previousOtherTransactionsRaw;

        // TACoS and ASP both come from the exact same resolved KPI-card pairs (current + previous).

        // Promotions use the same resolved current/previous values already used by the dashboard's MTD KPI card.
        const currentPromotions = Math.abs(toNumber(mtdPromotionsCurrentDisplay));
        const previousPromotions = Math.abs(toNumber(mtdPromotionsPreviousDisplay));

        // The 180+ total includes every ageing bucket from day 181 onward.
        // Global combines the country summaries into one platform total.
        const ageingByPeriod = new Map<string, {
            age181To270: number;
            age271To365: number;
            age365Plus: number;
        }>();
        const ageingResponses = inventoryAgeSummaryResponses.flatMap((response) => {
            if (
                platform === "global" &&
                response?.country_results &&
                typeof response.country_results === "object"
            ) {
                return Object.values(response.country_results);
            }
            return [response];
        });

        ageingResponses.forEach((response) => {
            const summaries = Array.isArray(response?.month_summary)
                ? response.month_summary
                : [];

            summaries.forEach((summary) => {
                const monthNumber = Number(summary?.month_number);
                const year = Number(summary?.year);
                if (!Number.isFinite(monthNumber) || !Number.isFinite(year)) return;

                const key = `${year}-${monthNumber}`;
                const current = ageingByPeriod.get(key) ?? {
                    age181To270: 0,
                    age271To365: 0,
                    age365Plus: 0,
                };
                ageingByPeriod.set(key, {
                    age181To270: current.age181To270 + toNumber(summary?.totals?.["inv-age-181-to-270-days"] ?? 0),
                    age271To365: current.age271To365 + toNumber(summary?.totals?.["inv-age-271-to-365-days"] ?? 0),
                    age365Plus: current.age365Plus + toNumber(summary?.totals?.["inv-age-365-plus-days"] ?? 0),
                });
            });
        });

        const buildAgeingFields = (ageing: {
            age181To270: number;
            age271To365: number;
            age365Plus: number;
        }) => {
            return {
                aged_inventory_181_270: ageing.age181To270,
                aged_inventory_271_365: ageing.age271To365,
                aged_inventory_365_plus: ageing.age365Plus,
                aged_inventory_180_plus:
                    ageing.age181To270 + ageing.age271To365 + ageing.age365Plus,
            };
        };

        const getCachedTrendBucketValue = (
            bucketValue: string,
            period: { monthName: string; year: number }
        ) => {
            const monthShort = period.monthName.slice(0, 3).toLowerCase();
            const bucketSeries = inventoryInsightsData?.trendAllSeriesData?.find(
                (series) => series.bucketValue === bucketValue
            );
            const point = bucketSeries?.data?.find((item) => {
                const labelMonth = String(item?.label ?? "")
                    .trim()
                    .slice(0, 3)
                    .toLowerCase();
                return labelMonth === monthShort;
            });

            return point ? toNumber(point.value) : null;
        };

        const getCachedAgeingForPeriod = (
            period: { monthName: string; year: number }
        ) => {
            const trendValues = {
                age181To270: getCachedTrendBucketValue("181-270 days", period),
                age271To365: getCachedTrendBucketValue("271-365 days", period),
                age365Plus: getCachedTrendBucketValue("365+ days", period),
            };

            const hasTrendValue = Object.values(trendValues).some(
                (value) => value !== null
            );

            if (hasTrendValue) {
                return {
                    age181To270: trendValues.age181To270 ?? 0,
                    age271To365: trendValues.age271To365 ?? 0,
                    age365Plus: trendValues.age365Plus ?? 0,
                };
            }

            const isCurrentPeriod =
                period.monthName.toLowerCase() === currentDisplayMonth.monthName.toLowerCase() &&
                period.year === currentDisplayMonth.year;
            const summaryColumns = inventoryInsightsData?.inventoryAgeSummary?.columns;

            if (isCurrentPeriod && summaryColumns) {
                return {
                    age181To270: toNumber(
                        summaryColumns["inv-age-181-to-270-days"]?.total
                    ),
                    age271To365: toNumber(
                        summaryColumns["inv-age-271-to-365-days"]?.total
                    ),
                    age365Plus: toNumber(
                        summaryColumns["inv-age-365-plus-days"]?.total
                    ),
                };
            }

            return {
                age181To270: 0,
                age271To365: 0,
                age365Plus: 0,
            };
        };

        const ageingForPeriod = (period: { monthName: string; year: number }) => {
            const monthNumber = inventoryMonthIndexMap[period.monthName.toLowerCase()] + 1;
            const ageing =
                ageingByPeriod.get(`${period.year}-${monthNumber}`) ??
                getCachedAgeingForPeriod(period);

            return buildAgeingFields(ageing);
        };

        const currentAgeing = ageingForPeriod(currentDisplayMonth);
        const previousAgeing = ageingForPeriod(previousDisplayMonth);

        const currentRow: MonthlyMetricRow = {
            sku: "TOTAL",
            product_name: "TOTAL",
            month: currentDisplayMonth.monthName.toLowerCase(),
            year: currentDisplayMonth.year,
            country: countryName,
            ...currentAgeing,

            quantity: toNumber(currentGrand?.quantity ?? 0),

            gross_sales: toNumber(currentGrand?.gross_sales ?? 0),
            refund_sales: Math.abs(toNumber(
                currentGrand?.refund_sales ??
                currentGrand?.refunded_sales ??
                0
            )),

            return_quantity: toNumber(
                currentGrand?.return_quantity ??
                currentGrand?.returns_quantity ??
                currentGrand?.return_qty ??
                0
            ),

            total_quantity: toNumber(
                currentGrand?.total_quantity ??
                unitsKpi.current
            ),

            net_sales: netSalesKpi.current,
            asp: aspKpi.current,
            profit: toNumber(currentGrand?.profit ?? currentGrand?.cm1_profit ?? 0),
            shipping_charges: Math.abs(toNumber(
                currentGrand?.shipping_charges ??
                currentGrand?.shipment_charges ??
                currentGrand?.shipment_fees ??
                0
            )),
            storage_fee: Math.abs(toNumber(
                currentGrand?.storage_fee ??
                currentGrand?.platform_fee_inventory_storage ??
                currentGrand?.inventory_storage_fees ??
                0
            )),
            misc_transaction: Math.abs(toNumber(
                currentGrand?.misc_transaction ?? currentGrand?.misc_transactions ?? 0
            )),
            lost_total: Math.abs(toNumber(currentGrand?.lost_total ?? 0)),
            platform_fee_inventory_storage: Math.abs(toNumber(
                currentGrand?.platform_fee_inventory_storage ?? 0
            )),
            platformfeenew: Math.abs(toNumber(
                currentGrand?.platformfeenew ?? currentGrand?.platform_fee_new ?? 0
            )),
            platform_fee: currentOtherTransactions,
            other_transactions: currentOtherTransactions,
            total_cm2_profit: cm2Kpi.current,
            total_cm2_margins: isStickyGlobal ? stickyTableTotals.cm2MarginPct : totalRowCm2Margins,
            total_ads: adsKpi.current,
            tacos_total_advertising_cost_of_sale: tacosKpi.current,
            promotional_rebates: currentPromotions,
            promotional_rebates_percentage: mtdPromotionsPctCurrent,
        };

        const previousRow: MonthlyMetricRow = {
            sku: "TOTAL",
            product_name: "TOTAL",
            month: previousDisplayMonth.monthName.toLowerCase(),
            year: previousDisplayMonth.year,
            country: countryName,
            ...previousAgeing,

            total_quantity: unitsKpi.previous,
            quantity: unitsKpi.previous,
            gross_sales: toNumber(
                platform === "global"
                    ? previousGlobalGrand.gross_sales ?? previousGlobalDerived.gross_sales ?? 0
                    : previousTotals.gross_sales ?? 0
            ),
            refund_sales: Math.abs(toNumber(
                platform === "global"
                    ? previousGlobalGrand.refund_sales ?? previousGlobalDerived.refund_sales ?? 0
                    : previousTotals.refund_sales ?? previousTotals.refunded_sales ?? 0
            )),
            net_sales: netSalesKpi.previous,
            asp: aspKpi.previous,
            profit: toNumber(
                platform === "global"
                    ? previousGlobalGrand.profit ?? previousGlobalDerived.profit ?? 0
                    : previousTotals.profit ?? previousTotals.cm1_profit ?? 0
            ),
            shipping_charges: Math.abs(toNumber(
                platform === "global"
                    ? previousGlobalGrand.shipping_charges ??
                    previousGlobalDerived.shipping_charges ??
                    previousGlobalDerived.shipment_charges ??
                    previousGlobalDerived.shipment_fees ??
                    0
                    : previousTotals.shipping_charges ??
                    previousTotals.shipment_charges ??
                    previousTotals.shipment_fees ??
                    0
            )),
            storage_fee: Math.abs(toNumber(
                platform === "global"
                    ? previousGlobalGrand.storage_fee ??
                    previousGlobalDerived.storage_fee ??
                    previousGlobalGrand.platform_fee_inventory_storage ??
                    previousGlobalDerived.platform_fee_inventory_storage ??
                    0
                    : previousTotals.storage_fee ??
                    previousTotals.platform_fee_inventory_storage ??
                    previousTotals.inventory_storage_fees ??
                    0
            )),
            misc_transaction: Math.abs(toNumber(
                platform === "global"
                    ? previousGlobalGrand.misc_transaction ??
                    previousGlobalDerived.misc_transaction ??
                    0
                    : previousTotals.misc_transaction ?? previousTotals.misc_transactions ?? 0
            )),
            lost_total: Math.abs(toNumber(
                platform === "global"
                    ? previousGlobalGrand.lost_total ?? previousGlobalDerived.lost_total ?? 0
                    : previousTotals.lost_total ?? 0
            )),
            platform_fee_inventory_storage: Math.abs(toNumber(
                platform === "global"
                    ? previousGlobalGrand.platform_fee_inventory_storage ??
                    previousGlobalDerived.platform_fee_inventory_storage ??
                    0
                    : previousTotals.platform_fee_inventory_storage ?? 0
            )),
            platformfeenew: Math.abs(toNumber(
                platform === "global"
                    ? previousGlobalGrand.platformfeenew ??
                    previousGlobalDerived.platformfeenew ??
                    0
                    : previousTotals.platformfeenew ?? previousTotals.platform_fee_new ?? 0
            )),
            platform_fee: previousOtherTransactions,
            other_transactions: previousOtherTransactions,
            total_cm2_profit: cm2Kpi.previous,
            total_cm2_margins: isStickyGlobal ? stickyPreviousTotals.cm2MarginPct : Number(prev?.profitPct ?? 0),
            total_ads: adsKpi.previous,
            tacos_total_advertising_cost_of_sale: tacosKpi.previous,
            promotional_rebates: previousPromotions,
            promotional_rebates_percentage: mtdPromotionsPctPrevious,
        };

        return [previousRow, currentRow];
    }, [
        shouldShowDummyUi,
        stickyKpiItems,
        platformFee,
        grandTotalRowRaw,
        grandTotalRowDisplay,
        previousSkuwiseGlobalData,
        inventoryAgeSummaryResponses,
        inventoryInsightsData,
        data,
        platform,
        amazonDataCurrency,
        convertToDisplayCurrency,
        mtdPromotionsCurrentDisplay,
        mtdPromotionsPreviousDisplay,
        mtdPromotionsPctCurrent,
        mtdPromotionsPctPrevious,
        currentDisplayMonth,
        previousDisplayMonth,
        countryName,
        isStickyGlobal,
        stickyTableTotals.cm2MarginPct,
        stickyPreviousTotals.cm2MarginPct,
        totalRowCm2Margins,
        prev?.profitPct,
    ]);

    const businessAnalysisUnitContributorData = useMemo<MonthlyMetricRow[]>(() => {
        if (shouldShowDummyUi) return [];

        const mapSkuRows = (
            rows: any[],
            period: { monthName: string; year: number }
        ): MonthlyMetricRow[] => rows
            .filter((row: any) => {
                const sku = String(row?.sku ?? "").trim().toUpperCase();
                const productName = String(row?.product_name ?? "").trim().toLowerCase();
                return (
                    !row?.isTotal &&
                    sku !== "TOTAL" &&
                    sku !== "GRAND_TOTAL" &&
                    productName !== "total" &&
                    productName !== "grand total"
                );
            })
            .map((row: any) => ({
                sku: String(row?.sku ?? "").trim(),
                product_name: String(row?.product_name ?? "").trim(),
                month: period.monthName.toLowerCase(),
                year: period.year,
                country: countryName,
                total_quantity: toNumber(
                    row?.total_quantity ??
                    row?.net_quantity ??
                    row?.quantity ??
                    0
                ),
                quantity: toNumber(
                    row?.return_rate_base_quantity ??
                    row?.quantity ??
                    row?.total_quantity ??
                    0
                ),
                return_quantity: Math.abs(toNumber(
                    row?.return_quantity ??
                    row?.returns_quantity ??
                    row?.return_qty ??
                    0
                )),
                gross_sales: toNumber(
                    row?.gross_sales ??
                    row?.product_sales ??
                    0
                ),
                refund_sales: Math.abs(toNumber(
                    row?.refund_sales ??
                    row?.refunded_sales ??
                    0
                )),
                net_sales: toNumber(row?.net_sales ?? 0),
                asp: toNumber(row?.asp ?? 0),
                ads_spend: Math.abs(toNumber(
                    row?.ads_spend ??
                    (
                        toNumber(row?.product_spend ?? 0) +
                        toNumber(row?.display_spend ?? 0) +
                        toNumber(row?.brand_spend ?? 0)
                    )
                )),
                acos: toNumber(
                    row?.acos ??
                    row?.ads_acos ??
                    row?.acos_percentage ??
                    0
                ),
                promotional_rebates: Math.abs(toNumber(
                    row?.promotional_rebates ?? row?.promotion_rebates ?? 0
                )),
                promotional_rebates_percentage: Math.abs(toNumber(
                    row?.promotional_rebates_percentage ??
                    row?.promotion_rebates_percentage ??
                    0
                )),
            }));

        return [
            ...mapSkuRows(previousSkuwiseRowsForDelta, previousDisplayMonth),
            ...mapSkuRows(monthlySkuwiseRows, currentDisplayMonth),
        ];
    }, [
        shouldShowDummyUi,
        previousSkuwiseRowsForDelta,
        monthlySkuwiseRows,
        previousDisplayMonth,
        currentDisplayMonth,
        countryName,
    ]);

    const overviewData: PnlSummaryOverviewData = (() => {
        type OverviewKpi = {
            current?: number;
            previous?: number;
            deltaPct?: number | null;
            currentPerUnit?: number;
            previousPerUnit?: number;
            loading?: boolean;
        };

        const getKpi = (label: string) =>
            (stickyKpiItems.find((item) => item.label === label) || {}) as OverviewKpi;

        const unitsKpi = getKpi("Units");
        const netSalesKpi = getKpi("Net Sales");
        const tacosKpi = getKpi("TACoS");
        const cm2ProfitKpi = getKpi("CM2 Profit");
        const targetKpi = getKpi("Target");

        const amazonFeesMetric = backendDashboardMetric("Amazon_fees_total");
        const hasAmazonFeesMetric =
            amazonFeesMetric.current !== undefined &&
            amazonFeesMetric.current !== null &&
            Number.isFinite(Number(amazonFeesMetric.current));
        const marketplaceFeesIndex = finalBarLabels.indexOf("Marketplace Fees");
        const marketplaceFeesCurrent = Math.abs(
            hasAmazonFeesMetric
                ? toNumber(amazonFeesMetric.current)
                : marketplaceFeesIndex >= 0
                    ? toNumber(finalBarValues[marketplaceFeesIndex])
                    : marketplaceFeesFromTable
        );
        const marketplaceFeesPrevious = Math.abs(
            hasAmazonFeesMetric
                ? toNumber(amazonFeesMetric.previous)
                : marketplaceFeesIndex >= 0
                    ? toNumber(finalPrevBarValues[marketplaceFeesIndex])
                    : 0
        );
        const marketplaceFeesDelta = hasAmazonFeesMetric
            ? toNumber(amazonFeesMetric.change_percentage)
            : safeDeltaPct(marketplaceFeesCurrent, marketplaceFeesPrevious);

        // Rank the complete product set. The table-facing rows may already be
        // limited to nine products and an aggregated "Others" row, depending
        // on the user's current table sort, which would make the overview omit
        // valid low-performing SKUs.
        const overviewSkuRows = monthlySkuwiseRowsDisplay;

        const readBackendCm2ProfitDelta = (row: any): number | undefined => {
            const flatValue = row?.cm2_profit_growth_pct;
            const growthMetricValue = row?.["CM2 Profit Growth (%)"]?.value;
            const impactMetricValue = row?.["CM2 Profit Impact (%)"]?.value;

            for (const value of [flatValue, growthMetricValue, impactMetricValue]) {
                if (value === undefined || value === null || value === "") continue;

                const numericValue = Number(value);
                if (Number.isFinite(numericValue)) return numericValue;
            }

            return undefined;
        };

        const normalizeOverviewSkuKey = (value: unknown) =>
            String(value || "").trim().toLowerCase();

        const backendCm2DeltaBySku = new Map<string, number>();
        const backendCm2Rows =
            Array.isArray(finalLiveBiPayload?.all_action_rows) &&
                finalLiveBiPayload.all_action_rows.length > 0
                ? finalLiveBiPayload.all_action_rows
                : Array.isArray(finalLiveBiPayload?.focus_sku_rows)
                    ? finalLiveBiPayload.focus_sku_rows
                    : [];

        backendCm2Rows.forEach((row: any) => {
            const delta = readBackendCm2ProfitDelta(row);
            if (delta === undefined) return;

            const skuKey = normalizeOverviewSkuKey(row?.sku);
            const productKey = normalizeOverviewSkuKey(row?.product_name);

            if (skuKey) backendCm2DeltaBySku.set(skuKey, delta);
            if (productKey) backendCm2DeltaBySku.set(productKey, delta);
        });

        const rankedSkus = overviewSkuRows
            .filter((row) => {
                const sku = String(row.sku || "").trim().toLowerCase();
                const productName = String(row.product_name || "").trim().toLowerCase();

                return Boolean(
                    (sku || productName) &&
                    !row.isTotal &&
                    !["total", "grand_total", "grand total", "others"].includes(sku) &&
                    !["total", "grand total", "others"].includes(productName)
                );
            })
            .map((row) => {
                const netSales = toNumber(row.net_sales);
                const profit = toNumber(row.cm2_profit);
                const profitPercentage =
                    row.cm2_profit_per !== undefined && row.cm2_profit_per !== null
                        ? toNumber(row.cm2_profit_per)
                        : netSales !== 0
                            ? (profit / Math.abs(netSales)) * 100
                            : 0;
                const cm2ProfitDeltaPercentage =
                    readBackendCm2ProfitDelta(row) ??
                    backendCm2DeltaBySku.get(normalizeOverviewSkuKey(row.sku)) ??
                    backendCm2DeltaBySku.get(
                        normalizeOverviewSkuKey(row.product_name)
                    );

                return {
                    productName: String(row.product_name || row.sku || "Unnamed product"),
                    sku: String(row.sku || ""),
                    units: toNumber(row.total_quantity ?? row.quantity),
                    netSales,
                    profit,
                    profitPercentage,
                    cm2ProfitDeltaPercentage,
                    previousNetSales: toNumber(row.previous_net_sales),
                    netSalesIncrease: toNumber(row.net_sales_delta),
                    netSalesGrowth:
                        row.net_sales_delta_percentage === undefined ||
                            row.net_sales_delta_percentage === null
                            ? undefined
                            : toNumber(row.net_sales_delta_percentage),
                };
            });

        const toOverviewSku = (row: (typeof rankedSkus)[number]) => ({
            productName: row.productName,
            sku: row.sku,
            units: row.units,
            netSales: row.netSales,
            secondaryValue: row.profit,
            secondaryPercentage: row.profitPercentage,
            previousNetSales: row.previousNetSales,
            netSalesDeltaPercentage: row.netSalesGrowth,
            netSalesIncrease: row.netSalesIncrease,
            cm2ProfitDeltaPercentage: row.cm2ProfitDeltaPercentage,
        });

        const heroSkus = [...rankedSkus]
            .sort((a, b) => b.profit - a.profit)
            .slice(0, 5)
            .map(toOverviewSku);

        const leastPerformingSkus = [...rankedSkus]
            .sort((a, b) => a.profit - b.profit)
            .slice(0, 5)
            .map(toOverviewSku);

        const topNetSalesGrowthSkus = [...rankedSkus]
            // Rank by the dollar increase. Percentage growth can be missing
            // for new SKUs (previous sales are zero) or when the API omits it;
            // requiring both fields incorrectly hides those positive gains.
            .filter((row) => Number.isFinite(row.netSalesIncrease) && row.netSalesIncrease > 0)
            .sort((a, b) => b.netSalesIncrease - a.netSalesIncrease)
            .slice(0, 5)
            .map((row) => ({
                productName: row.productName,
                sku: row.sku,
                units: row.units,
                netSales: row.netSales,
                secondaryValue: row.profit,
                secondaryPercentage: row.profitPercentage,
                previousNetSales: row.previousNetSales,
                netSalesDeltaPercentage: row.netSalesGrowth,
                netSalesIncrease: row.netSalesIncrease,
                cm2ProfitDeltaPercentage: row.cm2ProfitDeltaPercentage,
            }));

        const overviewInventory = displayedInventoryInsightsData;
        const findInventoryAction = (...keys: string[]) =>
            overviewInventory?.actions.find((action) => keys.includes(action.key));
        const healthyAction = findInventoryAction("healthy", "age_0_90");
        const highAlertAction = findInventoryAction("high_alert");
        const estimatedStorageAction = findInventoryAction("estimated_storage_cost");

        const parseOverviewMetricNumber = (value: unknown): number | undefined => {
            if (value === undefined || value === null || value === "") return undefined;

            const numericValue = Number(
                String(value).replace(/,/g, "").replace(/%/g, "").trim()
            );
            return Number.isFinite(numericValue) ? numericValue : undefined;
        };

        const getActionMetricValue = (itemId: string, metricLabel: string) => {
            const item = dashboardActionItems.find((action) => action.id === itemId);
            const metric = item?.metrics.find(
                (entry) =>
                    entry.label.trim().toLowerCase() === metricLabel.toLowerCase()
            );

            return parseOverviewMetricNumber(metric?.value);
        };

        const airDispatchUnits = getActionMetricValue(
            "dispatch-required",
            "Air dispatch"
        );
        const seaDispatchUnits = getActionMetricValue(
            "dispatch-required",
            "Sea dispatch"
        );

        const dispatchAction = dashboardActionItems.find(
            (action) => action.id === "dispatch-required"
        );
        const airDispatchSkus = parseOverviewMetricNumber(
            dispatchAction?.air_dispatch_sku_count
        );
        const seaDispatchSkus = parseOverviewMetricNumber(
            dispatchAction?.sea_dispatch_sku_count
        );

        const currentBusinessAnalysisRow =
            businessAnalysisMonthlyData.find(
                (row) =>
                    String(row.month || "").toLowerCase() ===
                    currentDisplayMonth.monthName.toLowerCase() &&
                    Number(row.year) === currentDisplayMonth.year
            ) ??
            businessAnalysisMonthlyData[businessAnalysisMonthlyData.length - 1];
        const ageingInventoryUnits = parseOverviewMetricNumber(
            currentBusinessAnalysisRow?.aged_inventory_180_plus
        );
        const actionReturnRate = getActionMetricValue(
            "high-return-rate",
            "Return rate"
        );
        const returnRateAction = dashboardActionItems.find(
            (action) => action.id === "high-return-rate"
        );
        const affectedReturnSkuCount = returnRateAction?.affected_skus?.length ?? 0;
        const affectedReturnProductCount =
            returnRateAction?.affected_products?.length ?? 0;
        const returnRateSkus =
            (affectedReturnSkuCount > 0 ? affectedReturnSkuCount : undefined) ??
            (affectedReturnProductCount > 0 ? affectedReturnProductCount : undefined) ??
            getActionMetricValue("high-return-rate", "Products") ??
            getActionMetricValue("high-return-rate", "Affected SKUs");
        const returnRateBase = parseOverviewMetricNumber(
            currentBusinessAnalysisRow?.quantity
        );
        const returnedUnits = parseOverviewMetricNumber(
            currentBusinessAnalysisRow?.return_quantity
        );
        const returnRate =
            actionReturnRate ??
            (returnRateBase && returnedUnits !== undefined
                ? (Math.abs(returnedUnits) / Math.abs(returnRateBase)) * 100
                : undefined);

        const inventoryHeatmapRows = overviewInventory?.heatmapData ?? [];
        const inventoryTotalRow = inventoryHeatmapRows.find((row) => {
            const productName = String(row.productName || "").trim().toLowerCase();
            const sku = String(row.sku || "").trim().toLowerCase();
            return (
                row.isTotalRow === true ||
                productName === "total" ||
                productName === "grand total" ||
                sku === "total" ||
                sku === "grand total"
            );
        });
        const inventoryProductRows = inventoryHeatmapRows.filter((row) => {
            const productName = String(row.productName || "").trim().toLowerCase();
            const sku = String(row.sku || "").trim().toLowerCase();
            return (
                !row.isPercentageRow &&
                !row.isTotalRow &&
                productName !== "total" &&
                productName !== "grand total" &&
                sku !== "total" &&
                sku !== "grand total"
            );
        });
        const countInventorySkus = (
            readUnits: (row: (typeof inventoryHeatmapRows)[number]) => number | undefined
        ) => {
            const skuKeys = new Set<string>();

            inventoryProductRows.forEach((row) => {
                const units = readUnits(row);
                if (units === undefined || units <= 0) return;

                const sku = String(row.sku || "").trim().toLowerCase();
                const productName = String(row.productName || "").trim().toLowerCase();
                const key = sku && sku !== "-" && sku !== "n/a"
                    ? `sku:${sku}`
                    : productName && productName !== "others"
                        ? `product:${productName}`
                        : "";
                if (key) skuKeys.add(key);
            });

            return skuKeys.size;
        };
        const readTotalSellableInStock = (
            row: (typeof inventoryHeatmapRows)[number]
        ): number | undefined => {
            const explicitTotal = parseOverviewMetricNumber(row.totalInStock);
            if (explicitTotal !== undefined) return explicitTotal;

            const currentFba = parseOverviewMetricNumber(row.currentFba);
            const currentAwd = parseOverviewMetricNumber(row.currentAwd);
            if (currentFba === undefined && currentAwd === undefined) return undefined;

            return (currentFba ?? 0) + (currentAwd ?? 0);
        };
        const sellableInStockRowValues = inventoryProductRows
            .map(readTotalSellableInStock)
            .filter((units): units is number => units !== undefined);
        const totalInventoryUnits =
            (inventoryTotalRow
                ? readTotalSellableInStock(inventoryTotalRow)
                : undefined) ??
            (sellableInStockRowValues.length > 0
                ? sellableInStockRowValues.reduce((total, units) => total + units, 0)
                : toNumber(overviewInventory?.donutTotalUnits));
        const totalInventorySkus = countInventorySkus(readTotalSellableInStock);
        const resolveCurrentInventoryUnits = (
            readUnits: (row: (typeof inventoryHeatmapRows)[number]) => number | undefined
        ) => {
            const totalRowUnits = inventoryTotalRow
                ? readUnits(inventoryTotalRow)
                : undefined;
            if (totalRowUnits !== undefined) return totalRowUnits;

            const rowUnits = inventoryProductRows
                .map(readUnits)
                .filter((units): units is number => units !== undefined);

            return rowUnits.length > 0
                ? rowUnits.reduce((total, units) => total + units, 0)
                : undefined;
        };
        const currentFbaUnits = resolveCurrentInventoryUnits((row) =>
            parseOverviewMetricNumber(
                row.currentFba ?? row["Sellable Units"] ?? row.available
            )
        );
        const currentAwdUnits = resolveCurrentInventoryUnits((row) =>
            parseOverviewMetricNumber(row.currentAwd)
        );
        const currentInventoryBreakdownTotal =
            (currentFbaUnits ?? 0) + (currentAwdUnits ?? 0);
        const currentFbaPercentage = currentInventoryBreakdownTotal > 0
            ? ((currentFbaUnits ?? 0) / currentInventoryBreakdownTotal) * 100
            : undefined;
        const currentAwdPercentage = currentInventoryBreakdownTotal > 0
            ? ((currentAwdUnits ?? 0) / currentInventoryBreakdownTotal) * 100
            : undefined;
        const readInTransitUnits = (row: (typeof inventoryHeatmapRows)[number]) => {
            const explicitTotal = parseOverviewMetricNumber(row.totalInTransit);
            if (explicitTotal !== undefined) return explicitTotal;

            return (
                (parseOverviewMetricNumber(row.transitFba ?? row.fcTransfer) ?? 0) +
                (parseOverviewMetricNumber(row.transitAwd ?? row.inboundUnits) ?? 0)
            );
        };
        const inTransitUnits = inventoryTotalRow
            ? readInTransitUnits(inventoryTotalRow)
            : inventoryProductRows
                .reduce((total, row) => total + readInTransitUnits(row), 0);
        const inTransitSkus = countInventorySkus(readInTransitUnits);
        const latestGlobalInventoryResponse = [...inventoryInsightResponses]
            .reverse()
            .find((response: any) => response?.success);
        const globalCoverageCountries = (() => {
            if (platform !== "global" || !latestGlobalInventoryResponse) return [] as ("uk" | "us")[];

            const countryResults = latestGlobalInventoryResponse?.country_results;
            const availableCountries = countryResults && typeof countryResults === "object"
                ? Object.entries(countryResults)
                    .filter(([, response]: [string, any]) => response?.success !== false)
                    .map(([country]) => country.toLowerCase())
                : (latestGlobalInventoryResponse?.combined_countries ?? []).map(
                    (country: unknown) => String(country).toLowerCase()
                );

            return (["uk", "us"] as const).filter((country) =>
                availableCountries.includes(country)
            );
        })();
        const globalCountryCoverageRatios = globalCoverageCountries
            .map((country) => {
                const countryInventory = buildInventoryInsightsFromResponses(
                    inventoryInsightResponses,
                    inventoryAgeSummaryResponses,
                    "global",
                    profileHomeCurrency,
                    selectedAgeingTrendBucket,
                    country
                );
                const countryTotal = countryInventory.heatmapData.find(
                    (row) => row.isTotalRow || String(row.productName).trim().toLowerCase() === "total"
                );
                return parseOverviewMetricNumber(countryTotal?.coverageRatio);
            })
            .filter((value): value is number => value !== undefined);
        const averageGlobalCountryCoverageRatio = globalCountryCoverageRatios.length
            ? globalCountryCoverageRatios.reduce((sum, value) => sum + value, 0) /
            globalCountryCoverageRatios.length
            : undefined;
        const inventoryCoverageRatio =
            averageGlobalCountryCoverageRatio ??
            parseOverviewMetricNumber(inventoryTotalRow?.coverageRatio);

        const normalizeOverviewText = (value: unknown): string => {
            if (Array.isArray(value)) {
                return value.map((item) => String(item || "").trim()).find(Boolean) || "";
            }

            if (value && typeof value === "object") {
                const source = value as Record<string, unknown>;
                return String(source.summary_text || source.text || "").trim();
            }

            return typeof value === "string" || typeof value === "number"
                ? String(value).trim()
                : "";
        };

        const currentTargetSummary =
            targetSummaries[targetSummaryCountry as keyof typeof targetSummaries] || {};
        const previousTargetSummary =
            prevTargetSummaries[
            targetSummaryCountry as keyof typeof prevTargetSummaries
            ] || {};
        const cashGenerated = toNumber(currentTargetSummary.cashflow_total);
        const previousCashGenerated = toNumber(
            currentTargetSummary.previous_cashflow_total ??
            previousTargetSummary.cashflow_total
        );

        const cm2Margin = isStickyGlobal
            ? stickyTableTotals.cm2MarginPct
            : rangeActive
                ? toNumber(biAlignedTotals?.total_current_profit_percentage)
                : toNumber(backendDashboardMetric("cm2_profit").current_percentage) ||
                totalRowCm2Margins;
        const previousCm2Margin = isStickyGlobal
            ? stickyPreviousTotals.cm2MarginPct
            : rangeActive
                ? toNumber(biAlignedTotals?.total_previous_profit_percentage)
                : toNumber(backendDashboardMetric("cm2_profit").previous_percentage);

        const aiSummary = normalizeOverviewText(finalLiveBiPayload?.overall_summary);
        const aiRecommendation =
            normalizeOverviewText(finalLiveBiPayload?.portfolio_recommendation) ||
            normalizeOverviewText(finalLiveBiPayload?.overall_actions);
        const useBackendGlobalInventorySummary = platform === "global";
        const globalInventorySummary = useBackendGlobalInventorySummary
            ? backendInventorySummaryOverview
            : null;

        return {
            periodLabel: `${currentDisplayMonth.monthName} ${currentDisplayMonth.year}`,
            comparisonLabel: `${previousDisplayMonth.monthName} ${previousDisplayMonth.year}`,
            currencySymbol,
            financial: {
                netSales: {
                    value: toNumber(netSalesKpi.current),
                    previousValue: toNumber(netSalesKpi.previous),
                    delta: netSalesKpi.deltaPct ?? undefined,
                    perUnit: toNumber(netSalesKpi.currentPerUnit),
                    previousPerUnit: toNumber(netSalesKpi.previousPerUnit),
                },
                cm2Profit: {
                    value: toNumber(cm2ProfitKpi.current),
                    previousValue: toNumber(cm2ProfitKpi.previous),
                    delta: cm2ProfitKpi.deltaPct ?? undefined,
                    percentage: cm2Margin,
                    previousPercentage: previousCm2Margin,
                },
                tacos: {
                    value: toNumber(tacosKpi.current),
                    previousValue: toNumber(tacosKpi.previous),
                    delta: tacosKpi.deltaPct ?? undefined,
                },
                units: {
                    value: toNumber(unitsKpi.current),
                    previousValue: toNumber(unitsKpi.previous),
                    delta: unitsKpi.deltaPct ?? undefined,
                },
                marketplaceFees: {
                    label: hasAmazonFeesMetric ? "Amazon fees" : "Marketplace fees",
                    value: marketplaceFeesCurrent,
                    previousValue: marketplaceFeesPrevious,
                    delta: marketplaceFeesDelta ?? undefined,
                    perUnit: hasAmazonFeesMetric
                        ? toNumber(amazonFeesMetric.current_per_unit)
                        : toNumber(unitsKpi.current) > 0
                            ? marketplaceFeesCurrent / toNumber(unitsKpi.current)
                            : undefined,
                    previousPerUnit: hasAmazonFeesMetric
                        ? toNumber(amazonFeesMetric.previous_per_unit)
                        : toNumber(unitsKpi.previous) > 0
                            ? marketplaceFeesPrevious / toNumber(unitsKpi.previous)
                            : undefined,
                },
                cm2Margin,
                target: {
                    value: toNumber(targetKpi.current),
                    previousValue: toNumber(targetKpi.previous),
                    delta: targetKpi.deltaPct ?? undefined,
                    loading: targetKpi.loading,
                },
            },
            ai: {
                summary: aiSummary,
                recommendation: aiRecommendation,
                loading: !finalLiveBiPayload && (biLoading || pageLoading),
            },
            pnl: {
                profitMetric: "CM2",
                heroSkus,
                leastPerformingSkus,
                topNetSalesGrowthSkus,
            },
            cashFlow: {
                cashGenerated,
                previousCashGenerated,
                delta:
                    currentTargetSummary.cashflow_delta ??
                    safeDeltaPct(cashGenerated, previousCashGenerated) ??
                    undefined,
            },
            inventory: {
                totalUnits: useBackendGlobalInventorySummary
                    ? globalInventorySummary?.total_units ?? 0
                    : totalInventoryUnits,
                totalSkus: useBackendGlobalInventorySummary
                    ? globalInventorySummary?.total_skus ?? 0
                    : totalInventorySkus,
                currentFbaPercentage: useBackendGlobalInventorySummary
                    ? globalInventorySummary?.current_fba_percentage
                    : currentFbaPercentage,
                currentAwdPercentage: useBackendGlobalInventorySummary
                    ? globalInventorySummary?.current_awd_percentage
                    : currentAwdPercentage,
                inventoryCoverageRatio: useBackendGlobalInventorySummary
                    ? inventoryCoverageRatio ?? globalInventorySummary?.inventory_coverage_ratio
                    : inventoryCoverageRatio,
                ageingInventoryUnits: useBackendGlobalInventorySummary
                    ? globalInventorySummary?.ageing_inventory_units
                    : ageingInventoryUnits,
                healthySkus: useBackendGlobalInventorySummary
                    ? globalInventorySummary?.healthy_skus ?? 0
                    : toNumber(healthyAction?.skuCount ?? healthyAction?.count),
                healthyUnits: useBackendGlobalInventorySummary
                    ? globalInventorySummary?.healthy_units ?? 0
                    : toNumber(healthyAction?.unitCount),
                highAlertSkus: useBackendGlobalInventorySummary
                    ? globalInventorySummary?.high_alert_skus ?? 0
                    : toNumber(highAlertAction?.skuCount ?? highAlertAction?.count),
                highAlertUnits: useBackendGlobalInventorySummary
                    ? globalInventorySummary?.high_alert_units ?? 0
                    : toNumber(highAlertAction?.unitCount),
                returnRate: useBackendGlobalInventorySummary
                    ? globalInventorySummary?.return_rate
                    : returnRate,
                returnRateSkus: useBackendGlobalInventorySummary
                    ? globalInventorySummary?.return_rate_skus
                    : returnRateSkus,
                countryBreakdown:
                    platform === "global" && Object.keys(globalInventoryCountryMetrics).length > 0
                        ? globalInventoryCountryMetrics
                        : undefined,
                inTransitUnits: useBackendGlobalInventorySummary
                    ? globalInventorySummary?.in_transit_units
                    : inTransitUnits,
                inTransitSkus: useBackendGlobalInventorySummary
                    ? globalInventorySummary?.in_transit_skus
                    : inTransitSkus,
                seaDispatchUnits: useBackendGlobalInventorySummary
                    ? globalInventorySummary?.sea_dispatch_units
                    : seaDispatchUnits,
                airDispatchUnits: useBackendGlobalInventorySummary
                    ? globalInventorySummary?.air_dispatch_units
                    : airDispatchUnits,
                seaDispatchSkus: useBackendGlobalInventorySummary
                    ? globalInventorySummary?.sea_dispatch_skus
                    : seaDispatchSkus,
                airDispatchSkus: useBackendGlobalInventorySummary
                    ? globalInventorySummary?.air_dispatch_skus
                    : airDispatchSkus,
                storageCostLabel: useBackendGlobalInventorySummary
                    ? "Estimated Storage Cost"
                    : undefined,
                estimatedStorageCost: useBackendGlobalInventorySummary
                    ? globalInventorySummary?.estimated_storage_cost_display ?? "$0"
                    : String(
                        estimatedStorageAction?.displayValue ??
                        `${inventoryStorageCostCurrencySymbol}0`
                    ),
                estimatedStorageCostDeltaValue:
                    useBackendGlobalInventorySummary
                        ? globalInventorySummary?.estimated_storage_cost_delta_display ?? undefined
                        : estimatedStorageAction?.deltaValue === undefined
                            ? undefined
                            : String(estimatedStorageAction.deltaValue),
                estimatedStorageCostDeltaPercentage:
                    useBackendGlobalInventorySummary
                        ? globalInventorySummary?.estimated_storage_cost_delta_percentage
                        : estimatedStorageAction?.deltaPercentage,
                loading:
                    inventoryInsightsLoading ||
                    (useBackendGlobalInventorySummary && dashboardActionItemsLoading),
                unavailable: useBackendGlobalInventorySummary
                    ? !dashboardActionItemsLoading && !globalInventorySummary
                    : Boolean(
                        inventoryInsightsError ||
                        (!inventoryInsightsLoading && !overviewInventory)
                    ),
            },
        };
    })();

    const [recapOpen, setRecapOpen] = useState(false);
    const [recapHistoryResponse, setRecapHistoryResponse] = useState<{
        key: string;
        history: MonthlyRecapHistory | null;
        useDefaultLayout: boolean;
    } | null>(null);
    const recapHistoryQuery = new URLSearchParams({
        country: countryName,
        month: previousDisplayMonth.monthName.toLowerCase(),
        year: String(previousDisplayMonth.year),
        ...(countryName === "global" ? { homeCurrency: profileHomeCurrency } : {}),
        recapOnly: "true",
    }).toString();
    const recapHistoryKey = JSON.stringify([
        recapHistoryQuery, lastRefreshAt, dashboardPromotionsPlacement.stage, dashboardAmazonFeesPlacement.stage,
    ]);
    const activeRecapHistory = recapHistoryResponse?.key === recapHistoryKey
        ? recapHistoryResponse
        : null;

    // Fall back to the dashboard's previous values if the closed month's total is missing.
    const recapMetrics = useMemo<MonthlyRecapData["metrics"]>(
        () => {
            const metrics: MonthlyRecapData["metrics"] = [];
            const getMetric = (label: string) => stickyKpiItems.find((item) => item.label === label);

            // 1. Units
            const units = getMetric("Units");
            if (units) {
                metrics.push({
                    label: "Units",
                    value: units.previous,
                    formatter: units.previousFormatter ?? units.formatter,
                    loading: units.loading
                });
            }

            // 2. ASP
            const asp = getMetric("ASP");
            if (asp) {
                metrics.push({
                    label: "ASP",
                    value: asp.previous,
                    formatter: asp.previousFormatter ?? asp.formatter,
                    loading: asp.loading
                });
            }

            // 3. Net Sales
            const netSales = getMetric("Net Sales");
            if (netSales) {
                metrics.push({
                    label: "Net Sales",
                    value: netSales.previous,
                    formatter: netSales.previousFormatter ?? netSales.formatter,
                    loading: netSales.loading
                });
            }

            // 4. Marketplace Fees (Replaced Cost of Ads)
            metrics.push({
                label: "Marketplace Fees",
                value: overviewData.financial.marketplaceFees.previousValue,
                formatter: (val: number) => formatDisplayAmount(val, "Marketplace Fees"),
                loading: pageLoading
            });

            // 5. TACoS
            const tacos = getMetric("TACoS");
            if (tacos) {
                metrics.push({
                    label: "TACoS",
                    value: tacos.previous,
                    formatter: tacos.previousFormatter ?? tacos.formatter,
                    loading: tacos.loading
                });
            }

            // 6. CM2 Profit
            const cm2Profit = getMetric("CM2 Profit");
            if (cm2Profit) {
                metrics.push({
                    label: "CM2 Profit",
                    value: cm2Profit.previous,
                    formatter: cm2Profit.previousFormatter ?? cm2Profit.formatter,
                    loading: cm2Profit.loading
                });
            }

            return metrics;
        },
        [stickyKpiItems, overviewData.financial.marketplaceFees, formatDisplayAmount, pageLoading]
    );

    const monthlyRecapData = useMemo<MonthlyRecapData | null>(() => {
        if (shouldShowDummyUi) return null;

        const recapHistory = activeRecapHistory?.history;
        const useLegacyHistory = !showLiveBI || activeRecapHistory?.useDefaultLayout === true;
        const historyStatus = showLiveBI && !recapHistory && !useLegacyHistory
            ? activeRecapHistory ? "unavailable" : "loading"
            : undefined;
        const recapCurrency = recapHistory
            ? countryName === "global" ? profileHomeCurrency : currencyForCountry(countryName)
            : amazonDataCurrency;

        const monthlySkuHistory: any[] = Array.isArray(data?.previous_months_skuwise)
            ? data.previous_months_skuwise
            : [];
        const recapMonthIndex = inventoryMonthIndexMap[previousDisplayMonth.monthName.toLowerCase()];
        const priorMonth = new Date(previousDisplayMonth.year, recapMonthIndex - 1, 1);
        const rowsForMonth = (year: number, month: number): any[] => {
            const entry = monthlySkuHistory.find((entry) =>
                Number(entry?.year) === year && Number(entry?.month) === month
            );
            return Array.isArray(entry?.items) ? entry.items : [];
        };
        const historicalRows = rowsForMonth(previousDisplayMonth.year, recapMonthIndex + 1);
        const priorHistoricalRows = rowsForMonth(priorMonth.getFullYear(), priorMonth.getMonth() + 1);
        const findHistoricalTotal = (rows: any[]) => rows.find((row) => {
            const sku = String(row?.sku ?? "").trim().toUpperCase();
            const name = String(row?.product_name ?? row?.product_title ?? row?.name ?? "").trim().toLowerCase();
            return ["TOTAL", "GRAND_TOTAL"].includes(sku) || ["total", "grand total"].includes(name);
        });
        const historicalTotal = findHistoricalTotal(historicalRows);
        const priorHistoricalTotal = findHistoricalTotal(priorHistoricalRows);

        const summary = prevTargetSummaries[targetSummaryCountry as keyof typeof prevTargetSummaries];
        const summaryNet = toNumberSafe(summary?.net_sales_total);
        const actual = summaryNet > 0
            ? convertToDisplayCurrency(summaryNet, currencyForCountry(targetSummaryCountry))
            : prevFullMonthNetSalesDisp;
        const target = prevMonthTargetHome;

        if (!actual && !target && !historicalTotal && !recapHistory && !(showLiveBI && recapOpen)) return null;

        const sourceSkuRows: Array<{
            sku?: unknown;
            product_name?: unknown;
            product_title?: unknown;
            name?: unknown;
            net_sales?: unknown;
            net_quantity?: unknown;
            quantity?: unknown;
            total_quantity?: unknown;
            sales_mix?: number;
            cm2_profit?: unknown;
            cm2_profit_total?: unknown;
            total_cm2_profit?: unknown;
            profit?: unknown;
            amazon_fees?: unknown;
            amazon_fee?: unknown;
            asp?: unknown;
            tacos_total_advertising_cost_of_sale?: unknown;
            acos?: unknown;
            ads_acos?: unknown;
            net_sales_delta?: unknown;
            net_sales_delta_percentage?: unknown;
        }> = recapHistory?.current_data ?? (
            useLegacyHistory
                ? historicalTotal ? historicalRows : previousSkuwiseRowsForDelta
                : []
        );

        const skuRows = sourceSkuRows.filter((r) => {
            const sku = String(r?.sku || "").trim().toUpperCase();
            const name = String(r?.product_name || r?.product_title || r?.name || "").trim().toLowerCase();
            return (
                (sku || name) && sku !== "TOTAL" && sku !== "GRAND_TOTAL" &&
                name !== "total" && name !== "grand total" && name !== "others"
            );
        });

        const skuIdentity = (row: any) => {
            const sku = String(row?.sku || "").trim().toLowerCase();
            return sku || String(row?.product_name || row?.product_title || row?.name || "").trim().toLowerCase();
        };
        const priorSkuByIdentity = new Map<string, any>(
            (recapHistory?.previous_data ?? priorHistoricalRows)
                .filter((row) => skuIdentity(row))
                .map((row) => [skuIdentity(row), row] as [string, any])
        );

        const readTotal = (total: Record<string, unknown> | undefined, fields: string[]) => {
            for (const field of fields) {
                const raw = total?.[field];
                if (typeof raw === "number" && Number.isFinite(raw)) return raw;
                if (typeof raw === "string") {
                    const cleaned = raw.replace(/,/g, "").trim();
                    if (!cleaned) continue;
                    const value = Number(cleaned);
                    if (Number.isFinite(value)) return value;
                }
            }
            return null;
        };

        const rankedSkuHighlights = skuRows.map((row) => {
            const priorRow = priorSkuByIdentity.get(skuIdentity(row));
            const priorNetSales = priorRow ? toNumber(priorRow.net_sales) : null;
            const currentNetSales = toNumber(row.net_sales);
            const apiIncrease = recapHistory ? null : row.net_sales_delta;
            const netSalesIncrease = apiIncrease !== undefined && apiIncrease !== null
                ? toNumber(apiIncrease)
                : priorNetSales != null
                    ? currentNetSales - priorNetSales
                    : null;
            const apiDelta = recapHistory ? null : row.net_sales_delta_percentage;
            const deltaPct = apiDelta !== undefined && apiDelta !== null
                ? toNumber(apiDelta)
                : priorNetSales != null && priorNetSales !== 0
                    ? ((currentNetSales - priorNetSales) / Math.abs(priorNetSales)) * 100
                    : null;
            const rawUnits = row.total_quantity ?? row.net_quantity ?? row.quantity;
            const rawAsp = toNumber(row.asp);
            // Older snapshots can also carry CM2 in the profit field.
            const cm2Candidates = [row.cm2_profit, row.total_cm2_profit, row.profit]
                .filter((value) => value != null)
                .map((value) => toNumber(value));
            // The historic Productwise table uses the computed per-SKU CM2.
            const rawCm2Profit = recapHistory
                ? readTotal(row, ["cm2_profit", "cm2_profit_total", "total_cm2_profit"])
                : cm2Candidates.find((value) => value !== 0) ?? cm2Candidates[0] ?? null;
            return {
                name: getSkuwiseDisplayProductName(row),
                sku: platform === "global" ? undefined : String(row.sku || ""),
                netSales: currentNetSales,
                units: rawUnits == null ? 0 : toNumber(rawUnits),
                cm2Profit: rawCm2Profit == null
                    ? null
                    : convertToDisplayCurrency(rawCm2Profit, recapCurrency),
                netSalesIncrease,
                netSalesDeltaPct: deltaPct,
                asp: convertToDisplayCurrency(rawAsp, recapCurrency),
                acos: row.acos == null && row.ads_acos == null
                    ? null
                    : toNumber(row.acos ?? row.ads_acos),
            };
        });
        const best = [...rankedSkuHighlights].sort((a, b) => b.netSales - a.netSales)[0];
        const bestGrowth = rankedSkuHighlights
            .filter((row) => row.netSalesIncrease != null && row.netSalesIncrease > 0)
            .sort((a, b) => (b.netSalesIncrease ?? 0) - (a.netSalesIncrease ?? 0))[0];
        const largestDecline = rankedSkuHighlights
            .filter((row) => row.netSalesIncrease != null && row.netSalesIncrease < 0)
            .sort((a, b) => (a.netSalesIncrease ?? 0) - (b.netSalesIncrease ?? 0))[0];
        const toSkuHighlight = (title: string, row: NonNullable<typeof best>) => ({
            title,
            name: row.name,
            sku: row.sku,
            netSales: convertToDisplayCurrency(row.netSales, recapCurrency),
            netSalesChange: row.netSalesIncrease == null
                ? null
                : convertToDisplayCurrency(row.netSalesIncrease, recapCurrency),
            netSalesDeltaPct: row.netSalesDeltaPct,
            units: row.units,
            asp: row.asp,
            acos: row.acos,
            cm2Profit: row.cm2Profit,
        });
        const skuHighlights: MonthlyRecapData["skuHighlights"] = [];
        if (best) skuHighlights.push(toSkuHighlight("Top Selling SKU", best));
        if (bestGrowth) skuHighlights.push(toSkuHighlight("Highest Net Sales Growth", bestGrowth));
        if (largestDecline) skuHighlights.push(toSkuHighlight("Largest Net Sales Decline", largestDecline));

        const metricDefinitions = [
            {
                label: "Units",
                key: "units",
                fields: ["total_quantity", "net_quantity", "quantity"],
                formatter: (v: number) => Math.round(v).toLocaleString(),
            },
            { label: "ASP", key: "asp", fields: ["asp"], currency: true, formatter: (v: number) => formatDisplayAmount(v, "ASP") },
            { label: "Net Sales", key: "net_sales", fields: ["net_sales"], currency: true, formatter: formatDisplayAmountNoDecimals },
            {
                label: "Marketplace Fees",
                key: "marketplace_fees",
                fields: ["amazon_fees", "amazon_fee", "marketplace_fees"],
                currency: true,
                formatter: formatDisplayAmountNoDecimals,
                inverseDelta: true,
            },
            {
                label: "TACoS",
                key: "tacos_pct",
                fields: ["tacos_total_advertising_cost_of_sale", "tacos_pct"],
                formatter: (v: number) => `${v.toFixed(2)}%`,
                inverseDelta: true,
            },
            {
                label: "CM2 Profit",
                key: "cm2_profit",
                fields: ["total_cm2_profit", "cm2_profit"],
                currency: true,
                formatter: formatDisplayAmountNoDecimals,
            },
        ];
        const cards = recapHistory?.card_metrics;
        const hasPriorMonth = Boolean(recapHistory?.previous_data.length);
        const metrics = useLegacyHistory && !recapHistory && !historicalTotal
            ? recapMetrics
            : metricDefinitions.map(({ label, key, fields, currency, formatter, inverseDelta }) => {
                const value = cards ? readTotal(cards.current, [key])
                    : useLegacyHistory ? readTotal(historicalTotal, fields) : null;
                const previous = cards ? hasPriorMonth ? readTotal(cards.previous, [key]) : null
                    : useLegacyHistory ? readTotal(priorHistoricalTotal, fields) : null;
                let deltaPct = null;
                if (value != null && previous != null && previous !== 0) {
                    deltaPct = cards
                        ? readTotal(cards.deltas, [key])
                        : key === "tacos_pct" ? null : ((value - previous) / Math.abs(previous)) * 100;
                }
                const displayValue = (amount: number | null) =>
                    amount != null && currency ? convertToDisplayCurrency(amount, recapCurrency) : amount;

                return {
                    label,
                    value: displayValue(value),
                    previous: displayValue(previous),
                    deltaPct,
                    formatter,
                    inverseDelta,
                };
            });

        const objectiveContext = liveBiPayload?.objective_context;
        const titleCase = (value: unknown) =>
            String(value ?? "")
                .replace(/[_-]+/g, " ")
                .replace(/\b\w/g, (letter) => letter.toUpperCase())
                .trim();
        const objectives = [
            objectiveContext?.growth_intent && `Growth focus: ${titleCase(objectiveContext.growth_intent)}`,
            objectiveContext?.profit_priority && `Profit focus: ${titleCase(objectiveContext.profit_priority)}`,
            // ✅ Fix: Display the objective even if it is false, so the 3rd chip always appears
            objectiveContext?.inventory_clearance_priority !== undefined &&
            (objectiveContext.inventory_clearance_priority
                ? "Prioritise clearing ageing inventory"
                : "Inventory dilution: No"),
            ...(Array.isArray(objectiveContext?.journey_summary) ? objectiveContext.journey_summary : []),
            objectiveContext?.recommendation,
        ]
            .filter((objective): objective is string => typeof objective === "string" && Boolean(objective.trim()))
            .slice(0, 4);

        const recapNetSales = metrics.find((metric) => metric.label === "Net Sales")?.value;
        return {
            monthLabel: `${previousDisplayMonth.monthName} ${previousDisplayMonth.year}`,
            target,
            actual: recapHistory || historyStatus ? recapNetSales ?? null
                : historicalTotal ? recapNetSales ?? actual : actual,
            skuHighlights,
            objectives,
            formatMoney: formatDisplayAmountNoDecimals,
            formatAsp: (value) => formatDisplayAmount(value, "ASP"),
            historyStatus,
            metrics,
        };
    }, [
        shouldShowDummyUi, prevTargetSummaries, targetSummaryCountry, convertToDisplayCurrency, data,
        prevFullMonthNetSalesDisp, prevMonthTargetHome, previousSkuwiseRowsForDelta, platform,
        amazonDataCurrency, liveBiPayload, previousDisplayMonth, formatDisplayAmountNoDecimals,
        recapMetrics, formatDisplayAmount, activeRecapHistory, showLiveBI, countryName,
        profileHomeCurrency, recapOpen,
    ]);

    const shouldFetchRecapHistory = recapOpen && !shouldShowDummyUi && showLiveBI && !unauthorized;
    useEffect(() => {
        if (!shouldFetchRecapHistory) return;
        const token = localStorage.getItem("jwtToken");
        const controller = new AbortController();
        const fetchRecapHistory = async () => {
            let useDefaultLayout = false;
            let history: MonthlyRecapHistory | null = null;
            try {
                if (!token) throw new Error("Missing sign-in token");
                const layout = await fetchSharedPnlLayout(countryName, token, controller.signal);
                const promotions = layout.promotions?.stage ?? "in_net_sales";
                const amazonFees = layout.amazonFees?.stage ?? "before_cm1";
                useDefaultLayout = promotions === "in_net_sales" && amazonFees === "before_cm1";

                const params = new URLSearchParams(recapHistoryQuery);
                params.set("promotionsPlacement", promotions);
                params.set("amazonFeesPlacement", amazonFees);
                if (promotions === "after_cm1") params.set("allowAfterCm1", "true");
                const response = await fetch(`${baseURL}/skutableprofit?${params}`, {
                    headers: { Authorization: `Bearer ${token}` },
                    cache: "no-store",
                    signal: controller.signal,
                });
                if (!response.ok) throw new Error(`Could not load historic P&L (${response.status})`);
                const payload: MonthlyRecapHistory = await response.json();
                if (
                    payload?.available !== false &&
                    Array.isArray(payload?.current_data) && payload.current_data.length > 0 &&
                    Array.isArray(payload.previous_data) && payload.card_metrics?.current
                ) {
                    history = payload;
                }
            } catch (error) {
                if (!controller.signal.aborted) console.error("Failed to load monthly recap P&L:", error);
            }
            if (!controller.signal.aborted) {
                setRecapHistoryResponse({ key: recapHistoryKey, history, useDefaultLayout });
            }
        };

        void fetchRecapHistory();
        return () => controller.abort();
    }, [shouldFetchRecapHistory, recapHistoryQuery, recapHistoryKey, countryName]);

    const handleEmailMonthlyRecap = useCallback(async () => {
        if (!monthlyRecapData || monthlyRecapData.actual == null) return;
        const token = localStorage.getItem("jwtToken");
        if (!token) {
            toast.error("Please sign in again to email this recap.");
            return;
        }

        const monthly_recap = {
            monthLabel: monthlyRecapData.monthLabel,
            actual: monthlyRecapData.actual,
            target: monthlyRecapData.target,
            objectives: monthlyRecapData.objectives,
            metrics: monthlyRecapData.metrics.map(({ label, value, previous, deltaPct, inverseDelta }) => ({
                label, value, previous, deltaPct, inverseDelta,
            })),
            skuHighlights: monthlyRecapData.skuHighlights,
            currencySymbol: targetSummaryCountry === "us" ? "$" : "£",
        };

        try {
            const response = await fetch(`${baseURL}/send-report-email`, {
                method: "POST",
                headers: {
                    "Content-Type": "application/json",
                    Authorization: `Bearer ${token}`,
                },
                body: JSON.stringify({ country: targetSummaryCountry, brandName, monthly_recap }),
            });
            const result = await response.json().catch(() => ({}));
            if (!response.ok || !result.success) {
                throw new Error(result.error || "Unable to send the monthly recap.");
            }
            toast.success("Monthly recap emailed successfully.");
        } catch (error) {
            toast.error(error instanceof Error ? error.message : "Unable to send the monthly recap.");
        }
    }, [monthlyRecapData, targetSummaryCountry, brandName]);

    const midMonthTargetReminderData = useMemo<MidMonthTargetReminderData | null>(() => {
        if (shouldShowDummyUi) return null;

        const mtd = toNumber(targets_mtdHome);
        const last = toNumber(targets_lastMonthTotalHome);

        const summary = targetSummaries[targetSummaryCountry as keyof typeof targetSummaries];
        const rawNativeTarget = toNumber(summary?.target_sales);

        if (!mtd && !last && !rawNativeTarget) return null;

        const nativeCurrency = currencyForCountry(targetSummaryCountry);

        return {
            country: targetSummaryCountry,
            monthName: currentDisplayMonth.monthName,
            year: currentDisplayMonth.year,
            monthLabel: `${currentDisplayMonth.monthName} ${currentDisplayMonth.year}`,
            homeCurrency: displayCurrency,
            nativeCurrency,
            mtdNetSalesHome: mtd,
            lastMonthNetSalesHome: last,
            lastMonthToDateHome: toNumber(targets_lastMonthToDateHome),
            currentTargetHome: toNumber(stickyTargetHome),
            monthCompletedPct: toNumber(rangeCompletedPct),
            completedAt: lastRefreshAt,
            completedTimeZone: dashboardCompletedTimeZone,
            currentTargetNative: rawNativeTarget,
            initialGrowthIntent: midMonthObjective?.growth_intent ?? "balanced",
            initialProfitPriority: midMonthObjective?.profit_priority ?? "protect_growth",
            initialInventoryClearance:
                midMonthObjective?.inventory_clearance_priority ?? false,
        };
    }, [
        shouldShowDummyUi,
        targets_mtdHome,
        targets_lastMonthTotalHome,
        targetSummaries,
        targetSummaryCountry,
        currentDisplayMonth,
        displayCurrency,
        midMonthObjective,
        targets_lastMonthToDateHome,
        stickyTargetHome,
        rangeCompletedPct,
        lastRefreshAt,
        dashboardCompletedTimeZone,
    ]);

    useEffect(() => {
        if (typeof window === "undefined") return;
        if (!midMonthTargetReminderData || pageLoading || shouldShowDummyUi || unauthorized) return;

        const token = localStorage.getItem("jwtToken");
        if (!token) return;

        const localPeriodKey = `${activeDateRegion}_${currentDisplayMonth.year}_${currentDisplayMonth.monthName}`;
        if (midMonthReminderShownRef.current.has(localPeriodKey)) return;

        const checkReminder = async () => {
            if (midMonthReminderRequestRef.current || midMonthReminderShownRef.current.has(localPeriodKey)) return;
            midMonthReminderRequestRef.current = true;
            try {
                const response = await fetch(
                    `${baseURL}/mid-month-target-reminder?region=${encodeURIComponent(activeDateRegion.toLowerCase())}`,
                    { headers: { Authorization: `Bearer ${token}` } },
                );
                const result = await response.json().catch(() => null);
                if (!response.ok) throw new Error(result?.error || "Unable to check mid-month reminder");
                if (!result?.eligible || !result.month) return;

                midMonthReminderShownRef.current.add(localPeriodKey);
                setMidMonthReminderOpen(true);
                void fetch(`${baseURL}/mid-month-target-reminder/viewed`, {
                    method: "POST",
                    headers: {
                        "Content-Type": "application/json",
                        Authorization: `Bearer ${token}`,
                    },
                    body: JSON.stringify({ month: result.month }),
                }).catch((error) => console.error("Failed to mark mid-month reminder viewed:", error));
            } catch (error) {
                console.error("Failed to check mid-month reminder:", error);
            } finally {
                midMonthReminderRequestRef.current = false;
            }
        };

        void checkReminder();
        const intervalId = window.setInterval(() => void checkReminder(), 15 * 60 * 1000);
        return () => window.clearInterval(intervalId);
    }, [
        midMonthTargetReminderData,
        pageLoading,
        shouldShowDummyUi,
        unauthorized,
        currentDisplayMonth,
        activeDateRegion,
        baseURL,
    ]);

    // Keep the previous month's recap eligible until this user has seen it.
    useEffect(() => {
        if (typeof window === "undefined") return;
        if (!monthlyRecapData || pageLoading || shouldShowDummyUi || unauthorized) return;

        const token = localStorage.getItem("jwtToken");
        if (!token) return;

        const userId = decodeJwtUserId(token) || "unknown";
        const recapPeriodKey = monthlyRecapData.monthLabel
            .trim()
            .toLowerCase()
            .replace(/\s+/g, "_");
        const key = `monthly_recap_seen_${userId}_${recapPeriodKey}`;
        const legacyPeriod = lastRefreshAt
            ? getRegionYearMonthFromTimestamp(dashboardTimeRegion, lastRefreshAt)
            : null;
        const legacyKey = legacyPeriod
            ? `monthly_recap_seen_${userId}_${legacyPeriod.year}_${legacyPeriod.monthName}`
            : null;
        if (
            localStorage.getItem(key) === "1" ||
            (legacyKey && localStorage.getItem(legacyKey) === "1")
        ) return;

        localStorage.setItem(key, "1");
        setRecapOpen(true);
    }, [monthlyRecapData, pageLoading, shouldShowDummyUi, unauthorized, lastRefreshAt, dashboardTimeRegion]);


    const shouldScrollMtdProductwiseTable =
        mtdProductRowCount > MTD_PRODUCTWISE_VISIBLE_PRODUCT_ROWS;

    const mtdProductwiseTableScrollHeight =
        MTD_PRODUCTWISE_SIGN_ROW_HEIGHT +
        MTD_PRODUCTWISE_ROW_HEIGHT * MTD_PRODUCTWISE_VISIBLE_PRODUCT_ROWS +
        MTD_PRODUCTWISE_TOTAL_ROW_HEIGHT +
        MTD_PRODUCTWISE_SUMMARY_ROW_HEIGHT * MTD_PRODUCTWISE_SUMMARY_ROW_COUNT;

    return (
        <div ref={pageTopRef} className="relative w-full">
            <div ref={tabTopRef} />
            <Toaster
                position="top-right"
                richColors
                closeButton={false}
                toastOptions={{
                    duration: Infinity,
                }}
            />
            <HashScroll offset={80} />

            <DashboardGettingReadyPopup
                show={shouldShowSalesDelayNotice && refreshStatus.status !== "running"}
                onExploreOtherTabs={handleExploreOtherTabsFromSalesDelay}
            />

            <MonthlyRecapModal
                open={recapOpen}
                data={monthlyRecapData}
                onEmailRecap={handleEmailMonthlyRecap}
                onClose={() => {
                    setRecapOpen(false);
                    setRecapHistoryResponse(null);
                }}
                // onViewBreakdown={() => {
                //     setRecapOpen(false);
                //     navigateFromOverview("skuBreakdown");
                // }}
                country={countryName}
            />

            {/* TEMP: recap modal test controls, remove after testing */}
            {process.env.NODE_ENV !== "production" && (
                <div className="fixed bottom-4 left-1/2 z-[90] flex -translate-x-1/2 gap-2">
                    <button
                        type="button"
                        onClick={() => setRecapOpen(true)}
                        className="rounded-md bg-[#ED9F50] px-3 py-1.5 text-xs font-semibold text-white shadow-md"
                    >
                        Test recap
                    </button>
                    <button
                        type="button"
                        onClick={() => {
                            Object.keys(localStorage)
                                .filter((k) => k.startsWith("monthly_recap_seen_"))
                                .forEach((k) => localStorage.removeItem(k));
                            window.location.reload();
                        }}
                        className="rounded-md bg-[#37455F] px-3 py-1.5 text-xs font-semibold text-white shadow-md"
                    >
                        Reset seen &amp; reload
                    </button>
                </div>
            )}

            <MidMonthTargetReminderModal
                open={midMonthReminderOpen}
                data={midMonthTargetReminderData}
                onClose={() => setMidMonthReminderOpen(false)}
                onViewPerformance={() => {
                    setMidMonthReminderOpen(false);
                    navigateFromOverview("graphs");
                }}
                onSaved={() => {
                    // Refresh target summaries so KPI cards + "Target" card update
                    void fetchTargetSummary();
                    void fetchPrevTargetSummary();

                    // Re-save the cache snapshot so a page reload shows the new target
                    triggerCachePost();

                    // Sync the local objective state so the next modal-open shows updated values
                    void (async () => {
                        const token = localStorage.getItem("jwtToken");
                        if (!token) return;
                        const now = new Date();
                        const objectiveMonth = `${now.getFullYear()}-${String(
                            now.getMonth() + 1
                        ).padStart(2, "0")}`;
                        const r = await fetch(
                            `${baseURL}/objective?country=${encodeURIComponent(
                                targetSummaryCountry
                            )}&month=${encodeURIComponent(objectiveMonth)}`,
                            {
                                headers: {
                                    Accept: "application/json",
                                    Authorization: `Bearer ${token}`,
                                },
                            }
                        );
                        if (!r.ok) return;
                        const json = await r.json().catch(() => null);
                        const obj = json?.objective;
                        setMidMonthObjective(
                            obj
                                ? {
                                    growth_intent: obj.growth_intent ?? "balanced",
                                    profit_priority: obj.profit_priority ?? "protect_growth",
                                    inventory_clearance_priority:
                                        obj.inventory_clearance_priority ?? false,
                                }
                                : null
                        );
                    })();
                }}
            />

            <button
                type="button"
                onClick={() => setMidMonthReminderOpen(true)}
                className="rounded-md bg-[#ED9F50] px-3 py-1.5 text-xs font-semibold text-white shadow-md"
            >
                Test mid-month reminder
            </button>

            <DashboardPageHeader
                brandName={brandName}
                countryName={countryName}
                formattedMonthYear={formattedMonthYear}
                handleHardRefresh={shouldShowDummyUi ? undefined : handleHardRefresh}
                pageLoading={isRefreshing}
                refreshDisabled={refreshStatusChecking || refreshStatusError || verifiedRefreshScope !== refreshStorageKey ||
                    isMonthYearNA || last30Loading || (!hasSelectedDayRange && cacheState?.scope !== dashboardCacheScope)}
                lastRefreshAt={hasSelectedDayRange || cacheState?.scope === dashboardCacheScope ? lastRefreshAt : null}
                lastUpdatedTimeText={lastUpdatedTimeText}
                activeDateRegion={activeDateRegion}
                formatUSTime12hr={formatUSTime12hr}
                formatLastUpdatedDateTime={formatLastUpdatedDateTime}
                formatUKTime12hr={formatUKTime12hr}
                activeTab={activeTab}
                TOP_TABS={TOP_TABS}
                shouldScrollTabTopRef={shouldScrollTabTopRef}
                setActiveTab={setActiveTab}
                syncTabToHash={syncTabToHash}
                showTabs={showDashboardDetails}
                onBackToOverview={returnToOverview}
                comparisonPeriod={comparisonPeriod}
                onComparisonPeriodChange={switchComparisonPeriod}
                comparisonPeriodLoading={last30Loading || biLoading}
            />

            {inventorySyncWarnings.length > 0 && (
                <div role="status" className="mt-4 rounded-lg border border-amber-200 bg-amber-50 px-4 py-3 text-sm text-amber-900">
                    {inventorySyncWarnings.map((warning) => <p key={warning}>{warning}</p>)}
                </div>
            )}

            <PreviewLockedSection
                enabled={isUsingDummyData}
                title="Preview Mode"
                description="To view your real business data and analytics, please complete your profile and connect your Amazon account. This will unlock your performance dashboard and insights."
                buttonText="Complete Setup"
                onAction={handleConnectAmazonPreview}
            >
                {!shouldShowDummyUi && !hasSelectedDayRange &&
                    (cacheState?.scope !== dashboardCacheScope || cacheState.status !== "ready") ? (
                    <div className="mt-4 space-y-4">
                        {!isActionTabOpen && <div role="status" className="rounded-lg border border-slate-200 bg-white px-4 py-5 text-sm text-slate-600">
                            {cacheState?.scope !== dashboardCacheScope
                                ? "Loading saved dashboard…"
                                : cacheState.status === "pending" && (refreshStatusChecking || isRefreshing)
                                    ? "Waiting for the final saved dashboard…"
                                    : cacheState.status === "error"
                                        ? "Could not load the saved dashboard. Use Refresh to update it."
                                        : "No saved dashboard data for this period. Use Refresh to load it."}
                        </div>}
                        {canLoadDashboardActions && (
                            <section aria-label="Action Items" className="space-y-3">
                                <PageBreadcrumb pageTitle="Action Items" variant="page" align="left" textSize="2xl" />
                                <DashboardActionItemsTab
                                    assignmentScope={assignmentScope}
                                    settingsLink={actionThresholdsLink}
                                    actionItems={activeActionItems}
                                    resolvedItems={resolvedItems}
                                    onActionTaken={setActionTaken}
                                    loading={actionItemsColdLoading}
                                    error={dashboardActionItemsError}
                                    onRetry={() => setDashboardActionItemsRefreshKey((value) => value + 1)}
                                />
                            </section>
                        )}
                    </div>
                ) : !showDashboardDetails ? (
                    <div className="mt-3 w-full min-w-0 sm:mt-4 2xl:mt-3">
                        <PnlSummaryOverview
                            data={overviewData}
                            onNavigate={navigateFromOverview}
                            hideSkuColumns={platform === "global"}
                            actionItems={canLoadDashboardActions ? {
                                items: activeActionItems,
                                loading: actionItemsColdLoading,
                                error: dashboardActionItemsError,
                                viewAllHref: actionItemsHref,
                                settingsLink: actionThresholdsLink,
                            } : undefined}
                        />
                    </div>
                ) : (
                    <>
                        {/* <div className="mb-4 mt-3 rounded-xl border border-slate-200 bg-white px-4 py-3 shadow-sm">
                            <PageBreadcrumb
                                pageTitle="Detailed Live Dashboard"
                                textSize="lg"
                                variant="page"
                                align="left"
                            />
                        </div> */}

                        {activeTab === "productwise" && platform === "global" && globalMtdViewOptions.length > 1 && (
                            <div className="mt-2 flex justify-end md:mt-4">
                                <SegmentedToggle
                                    value={globalMtdView}
                                    options={globalMtdViewOptions}
                                    onChange={setGlobalMtdView}
                                    textSizeClass="text-[10px] sm:text-xs 2xl:text-sm"
                                />
                            </div>
                        )}

                        {(activeTab === "summary" || activeTab === "productwise") && (
                            <DashboardStickyKpis items={productwiseStickyKpiItems} />
                        )}

                        {activeTab === "action" && (
                            <div className="space-y-7">
                                {(!businessAnalysisLoading || businessAnalysisMonthlyData.length > 0) && (
                                    <BusinessAnalysisView
                                        monthlyData={businessAnalysisMonthlyData}
                                        unitContributorData={businessAnalysisUnitContributorData}
                                        currency={displayCurrency}
                                        comparisonPeriod={comparisonPeriod}
                                        tacosDeltaPct={shouldShowDummyUi ? null : stickyTacosDelta}
                                        loading={false}
                                    />
                                )}

                                <div className="border-t border-[#E6ECEF] pt-5">
                                    <div className="mb-2">
                                        <PageBreadcrumb
                                            pageTitle="Action Items"
                                            variant="page"
                                            align="left"
                                            textSize="2xl"
                                        />
                                        <p className="mt-1 min-[1700px]:text-sm text-xs text-[#50627A]">
                                            Priority actions based on your current business performance.
                                        </p>
                                    </div>
                                    <DashboardActionItemsTab
                                        assignmentScope={canLoadDashboardActions ? assignmentScope : undefined}
                                        settingsLink={actionThresholdsLink}
                                        actionItems={activeActionItems}
                                        resolvedItems={resolvedItems}
                                        onActionTaken={setActionTaken}
                                        loading={actionItemsColdLoading}
                                        error={dashboardActionItemsError}
                                        onRetry={() => setDashboardActionItemsRefreshKey((value) => value + 1)}
                                    />
                                </div>
                            </div>
                        )}

                        {activeTab === "live" && (
                            <DashboardLiveSalesTab
                                hasAmazonCard={hasAmazonCard}
                                platform={platform}
                                globalMtdViewOptions={globalMtdViewOptions}
                                globalMtdView={globalMtdView}
                                setGlobalMtdView={setGlobalMtdView}
                                showLiveBI={showLiveBI}
                                isCountryMode={isCountryMode}
                                selectedStartDay={selectedStartDay}
                                selectedEndDay={selectedEndDay}
                                formatAppliedRangeLabel={formatAppliedRangeLabel}
                                isRangeChangeRef={isRangeChangeRef}
                                setSelectedStartDay={setSelectedStartDay}
                                setSelectedEndDay={setSelectedEndDay}
                                setBiError={setBiError}
                                cacheFullMtdBiPayload={cacheFullMtdBiPayload}
                                restoreFullMtdBiPayload={restoreFullMtdBiPayload}
                                loadRangeFromCache={loadRangeFromCache}
                                fetchLiveBiPayload={fetchLiveBiPayload}
                                shouldShowDummyUi={shouldShowDummyUi}
                                comparisonPeriod={comparisonPeriod}
                                dummyStatData={dummyStatData}
                                globalMtdCardData={globalMtdCardData}
                                backendCardDeltas={marketplaceTargetStats ? {
                                    ...backendCardDeltas,
                                    target_reimbursement: safeDeltaPct(
                                        marketplaceTargetStats.reimbursement.current,
                                        marketplaceTargetStats.reimbursement.previous
                                    ),
                                } : backendCardDeltas}
                                loading={loading}
                                shopifyLoading={shopifyLoading}
                                biLoading={biLoading}
                                previousSkuwiseGlobalLoading={previousSkuwiseGlobalLoading}
                                fmtInt={fmtInt}
                                formatDisplayAmount={formatDisplayAmount}
                                formatDisplayAmountNoDecimals={formatDisplayAmountNoDecimals}
                                prevLabel={prevLabel}
                                fmtPct2={fmtPct2}
                                renderCountryMtdCards={renderCountryMtdCards}
                                useBiForAmazonCards={useBiForAmazonCards}
                                biCardKpis={biCardKpis}
                                productwiseCardTotals={productwiseCardTotals}
                                mtdUnitsCurrent={mtdUnitsCurrent}
                                mtdUnitsPrevious={mtdUnitsPrevious}
                                mtdUnitsDelta={mtdUnitsDelta}
                                rangeActive={rangeActive}
                                convertToDisplayCurrency={convertToDisplayCurrency}
                                uk={uk}
                                amazonDataCurrency={amazonDataCurrency}
                                prev={prev}
                                deltas={deltas}
                                mtdGrossSalesCurrentPerUnitDisplay={mtdGrossSalesCurrentPerUnitDisplay}
                                mtdGrossSalesPreviousPerUnitDisplay={mtdGrossSalesPreviousPerUnitDisplay}
                                mtdNetSalesCurrentPerUnitDisplay={mtdNetSalesCurrentPerUnitDisplay}
                                mtdNetSalesPreviousPerUnitDisplay={mtdNetSalesPreviousPerUnitDisplay}
                                mtdCostOfAdsCurrentDisplay={mtdCostOfAdsCurrentDisplay}
                                mtdCostOfAdsPreviousDisplay={mtdCostOfAdsPreviousDisplay}
                                mtdCostOfAdsCurrentPerUnitDisplay={mtdCostOfAdsCurrentPerUnitDisplay}
                                mtdCostOfAdsPreviousPerUnitDisplay={mtdCostOfAdsPreviousPerUnitDisplay}
                                mtdCostOfAdsDelta={mtdCostOfAdsDelta}
                                mtdTacosCurrent={mtdTacosCurrent}
                                mtdTacosPrevious={mtdTacosPrevious}
                                mtdTacosDelta={mtdTacosDelta}
                                mtdCm2ProfitCurrentDisplay={mtdCm2ProfitCurrentDisplay}
                                mtdCm2ProfitPreviousDisplay={mtdCm2ProfitPreviousDisplay}
                                mtdCm2ProfitDelta={mtdCm2ProfitDelta}
                                mtdCm2ProfitPctCurrent={mtdCm2ProfitPctCurrent}
                                mtdCm2ProfitPctPrevious={mtdCm2ProfitPctPrevious}
                                mtdPromotionsCurrentDisplay={mtdPromotionsCurrentDisplay}
                                mtdPromotionsPreviousDisplay={mtdPromotionsPreviousDisplay}
                                mtdPromotionsDelta={mtdPromotionsDelta}
                                mtdPromotionsPctCurrent={mtdPromotionsPctCurrent}
                                mtdPromotionsPctPrevious={mtdPromotionsPctPrevious}
                                hasShopifyCard={hasShopifyCard}
                                shopify={shopify}
                                shopifyDeriv={shopifyDeriv}
                                shopifyPrevDeriv={shopifyPrevDeriv}
                                finalBiDailySeriesHome={finalBiDailySeriesHome}
                                finalBiPeriods={finalBiPeriods}
                                dashboardAllowedEndISO={salesChartEndISO}
                                biUiLoading={biUiLoading}
                                biError={biError}
                                currencySymbol={currencySymbol}
                                regions={regions}
                                targetRegion={targetRegion}
                                setTargetRegion={setTargetRegion}
                                displayCurrency={displayCurrency}
                                formatDisplayK={formatDisplayK}
                                finalTargetsTodayHome={finalTargetsTodayHome}
                                finalTargetsMtdHome={finalTargetsMtdHome}
                                finalStatsTargetHome={finalStatsTargetHome}
                                finalTargetsLastMonthTotalHome={finalTargetsLastMonthTotalHome}
                                finalTargetsLastMonthToDateHome={finalTargetsLastMonthToDateHome}
                                targets_lastMonthToDateHome={targets_lastMonthToDateHome}
                                finalStatsSalesTrendPct={finalStatsSalesTrendPct}
                                finalStatsTargetTrendPct={finalStatsTargetTrendPct}
                                finalTargetsReimbursement={finalTargetsReimbursement}
                                biAlignedTotalsHome={biAlignedTotalsHome}
                                biCardsReady={biCardsReady}
                                formattedMonthYear={formattedMonthYear}
                                currentDisplayMonth={currentDisplayMonth}
                                todaySalesRaw={todaySalesRaw}
                                stickyTargetHome={stickyTargetHome}
                                targets_mtdHome={targets_mtdHome}
                                targets_lastMonthTotalHome={targets_lastMonthTotalHome}
                                targets_reimbursement={targets_reimbursement}
                                globalTargetCardTotals={globalTargetCardTotals}
                                salesTargetBiAlignedTotals={salesTargetBiAlignedTotals}
                                finalRangeCompletedPct={finalRangeCompletedPct}
                                lastRefreshAt={lastRefreshAt}
                                dashboardCompletedTimeZone={dashboardCompletedTimeZone}
                                {...(marketplaceTargetStats && {
                                    regions: { ...regions, [marketplaceTargetStats.region]: marketplaceTargetStats.regionalValues },
                                    targetRegion: marketplaceTargetStats.region,
                                    finalTargetsTodayHome: marketplaceTargetStats.todayHome,
                                    finalTargetsMtdHome: marketplaceTargetStats.mtdHome,
                                    finalStatsTargetHome: marketplaceTargetStats.targetHome,
                                    finalTargetsLastMonthTotalHome: marketplaceTargetStats.lastMonthTotalHome,
                                    finalTargetsLastMonthToDateHome: marketplaceTargetStats.lastMonthToDateHome,
                                    finalStatsSalesTrendPct: marketplaceTargetStats.salesTrendPct,
                                    finalStatsTargetTrendPct: marketplaceTargetStats.targetTrendPct,
                                    finalTargetsReimbursement: marketplaceTargetStats.reimbursement,
                                    stickyTargetHome: marketplaceTargetStats.targetHome,
                                    targets_mtdHome: marketplaceTargetStats.mtdHome,
                                    targets_lastMonthTotalHome: marketplaceTargetStats.lastMonthTotalHome,
                                    targets_lastMonthToDateHome: marketplaceTargetStats.lastMonthToDateHome,
                                    targets_reimbursement: marketplaceTargetStats.reimbursement,
                                    finalRangeCompletedPct: marketplaceTargetStats.completionPct,
                                    salesTargetBiAlignedTotals: null,
                                })}
                            />
                        )}

                        {activeTab === "summary" && (

                            <div className="w-full min-w-0 overflow-x-clip">
                                {(!shouldShowDummyUi && summaryLoading && !liveBiPayload) ? (
                                    <div className="flex min-h-[300px] items-center justify-center py-12 text-center">
                                        <Loader />
                                    </div>
                                ) : (
                                    showLiveBI && (
                                        <LiveBusinessClient
                                            countryName={countryName}
                                            sourceCountryName={countryName}
                                            ranged="MTD"
                                            month={(currMonthName || "").toLowerCase()}
                                            year={String(currYear)}
                                            initialData={finalLiveBiPayload}
                                            isPreviewMode={shouldShowDummyUi}
                                            disableAutoFetch
                                            formattedMonthYear={formattedMonthYear}
                                            onGenerateInsights={async () => {
                                                if (shouldShowDummyUi) return;

                                                await fetchLiveBiPayload({
                                                    generateInsights: true,
                                                    skipLoader: true,
                                                });
                                            }}

                                            // ✅ ADD THIS
                                            onManualAiRefresh={async () => {
                                                if (shouldShowDummyUi) return null;

                                                const freshPayload = await fetchLiveBiPayload({
                                                    startDay: selectedStartDay,
                                                    endDay: selectedEndDay,
                                                    generateInsights: false,
                                                    skipLoader: true,

                                                    // ✅ IMPORTANT
                                                    manualAiRefresh: true,

                                                    // ✅ IMPORTANT
                                                    dataOnlyRefresh: false,
                                                });

                                                if (freshPayload) {
                                                    triggerCachePost();
                                                }

                                                return freshPayload;
                                            }}
                                        />
                                    )
                                )}
                            </div>
                        )}

                        {activeTab === "productwise" && (
                            <>
                                <DashboardProductwisePnlSection
                                    actionItems={dashboardActionItems}
                                    actionItemsLoading={actionItemsColdLoading}
                                    assignmentScope={canLoadDashboardActions ? assignmentScope : undefined}
                                    currencySymbol={currencySymbol}
                                    adsLoading={adsLoading}
                                    showAllMtdProductwiseRows={showAllMtdProductwiseRows}
                                    setShowAllMtdProductwiseRows={setShowAllMtdProductwiseRows}
                                    productwiseAllColumnsExpanded={productwiseAllColumnsExpanded}
                                    handleToggleProductwiseAllColumns={handleToggleProductwiseAllColumns}
                                    handleDownloadPlProductwiseMtd={handleDownloadPlProductwiseMtd}
                                    shouldShowDummyUi={shouldShowDummyUi}
                                    loading={loading}
                                    monthlySkuwiseRows={monthlySkuwiseRows}
                                    finalMonthlySkuwiseRowsForTable={finalMonthlySkuwiseRowsForTable}
                                    shouldScrollMtdProductwiseTable={shouldScrollMtdProductwiseTable}
                                    productwiseHasExpandedGroups={productwiseHasExpandedGroups}
                                    setProductwiseAnyGroupExpanded={setProductwiseAnyGroupExpanded}
                                    SKUWISE_LEFT_COLS={SKUWISE_LEFT_COLS}
                                    SKUWISE_GROUPS={SKUWISE_GROUPS}
                                    SKUWISE_SINGLE_COLS={SKUWISE_SINGLE_COLS}
                                    productwiseInitialCollapsed={productwiseInitialCollapsed}
                                    productwiseCollapsed={productwiseCollapsed}
                                    setProductwiseCollapsed={setProductwiseCollapsed}
                                    setProductwiseAllColumnsExpanded={setProductwiseAllColumnsExpanded}
                                    PRODUCTWISE_GROUP_IDS={PRODUCTWISE_GROUP_IDS}
                                    plSortConfig={plSortConfig}
                                    setPlSortConfig={setPlSortConfig}
                                    getAdsSignForCol={getAdsSignForCol}
                                    mtdProductwiseTableScrollHeight={mtdProductwiseTableScrollHeight}
                                    toNumber={toNumber}
                                    getSkuwiseDisplayProductName={getSkuwiseDisplayProductName}
                                    openPnlSkuDrawer={openPnlSkuDrawer}
                                    renderLiveNetSalesDelta={renderLiveNetSalesDelta}
                                    formatAdsNumber={formatAdsNumber}
                                    formatAdType={formatAdType}
                                    costOfAds={costOfAds}
                                    formatSummaryRounded={formatSummaryRounded}
                                    sponsoredBrandSpend={sponsoredBrandSpend}
                                    dealVouchers={dealVouchers}
                                    platformFee={platformFee}
                                    plSummaryTotals={plSummaryTotals}
                                    formatSummaryValue={formatSummaryValue}
                                    lost_inventory_total={lost_inventory_total}
                                    otherPlatformFee={otherPlatformFee}
                                    countryName={pnlCountryName}
                                    isUsPnlSkuLayout={isUsPnlSkuLayout}
                                    isUkPnlSkuLayout={isUkPnlSkuLayout}
                                    promotionsPlacement={dashboardPromotionsPlacement}
                                    amazonFeesPlacement={dashboardAmazonFeesPlacement}
                                    onApplyColumnPlacements={applyDashboardPnlColumnPlacements}
                                    columnPlacementLoading={loading || last30Loading || isRefreshing}
                                    getProductwiseOtherTransactionsTotal={getProductwiseOtherTransactionsTotal}
                                    totalRowCm2Profit={totalRowCm2Profit}
                                    totalRowCm2Margins={totalRowCm2Margins}
                                    tacosFromDisplayedCardsForSummary={tacosFromDisplayedCardsForSummary}
                                    reimbursementForSummary={reimbursementForSummary}
                                    reimbursementVsCm2PctForSummary={reimbursementVsCm2PctForSummary}
                                    reimbursementVsSalesPctForSummary={reimbursementVsSalesPctForSummary}
                                    skuStatusMap={skuStatusMap}
                                />

                                <DashboardMtdPlSection
                                    comparisonPeriod={comparisonPeriod}
                                    isMtdPlExpanded={isMtdPlExpanded}
                                    setIsMtdPlExpanded={setIsMtdPlExpanded}
                                    chartRef={chartRef}
                                    countryNameForGraph={pnlMarketplace ?? countryNameForGraph}
                                    formattedMonthYear={formattedMonthYear}
                                    currencySymbol={currencySymbol}
                                    finalBarLabels={finalBarLabels}
                                    finalBarValues={finalBarValues}
                                    finalPrevBarValues={finalPrevBarValues}
                                    colors={colors}
                                    shouldShowDummyUi={shouldShowDummyUi}
                                    loading={loading}
                                    finalAllValuesZero={finalAllValuesZero}
                                    isUsingDummyData={isUsingDummyData}
                                    netSalesPieData={shouldShowDummyUi ? finalNetSalesPieData : marketplacePnlPies?.netSales ?? finalNetSalesPieData}
                                    finalCm1ProfitPieData={shouldShowDummyUi ? finalCm1ProfitPieData : marketplacePnlPies?.cm1 ?? finalCm1ProfitPieData}
                                    cm2ProfitPieData={shouldShowDummyUi ? cm2ProfitPieData : marketplacePnlPies?.cm2 ?? cm2ProfitPieData}
                                    displayCurrency={displayCurrency}
                                />
                            </>
                        )}
                        {activeTab === "inventory" && (
                            <DashboardInventoryInsightsTab
                                inventoryInsightsLoading={inventoryInsightsLoading}
                                inventoryInsightsError={inventoryInsightsError}
                                inventoryUnavailableNotice={inventoryUnavailableNotice}
                                inventoryInsightsData={displayedInventoryInsightsData}
                                platform={platform}
                                selectedGlobalInventoryCountry={selectedGlobalInventoryCountry}
                                setSelectedGlobalInventoryCountry={setSelectedGlobalInventoryCountry}
                                globalInventoryCountryOptions={globalInventoryCountryOptions}
                                selectedAgeingTrendBucket={selectedAgeingTrendBucket}
                                handleAgeingTrendBucketChange={handleAgeingTrendBucketChange}
                                handleInventoryInsightsExcelDownload={handleInventoryInsightsExcelDownload}
                                canDownloadInventoryInsightsExcel={canDownloadInventoryInsightsExcel}
                                handleHeatmapProductClick={handleHeatmapProductClick}
                                isHeatmapRowDiscontinued={(row: AgeingRiskHeatmapRow) =>
                                    isDiscontinuedSkuRow({
                                        product_name: row.productName,
                                        sku: row.sku,
                                        country: platform === "global"
                                            ? selectedGlobalInventoryCountry
                                            : countryName,
                                    })
                                }
                                countryName={countryName}
                                salesLast30DaysLabel={inventoryInsightsSalesLabel}
                                unitSalesDataKey={inventoryHeatmapUnitSalesDataKey}
                                useCurrentInventoryTableLayout={showCurrentInventoryTableLayout}
                                storageCostCurrencySymbol={inventoryStorageCostCurrencySymbol}
                            />
                        )}

                        {activeTab === "reviews" && (
                            <CustomerReviewsClient />
                        )}
                    </>
                )}
            </PreviewLockedSection>

            <SkuRecommendationDrawer
                open={drawerSelection !== null}
                onClose={() => setDrawerSelection(null)}
                selectedRec={selectedRec}
                objectiveContext={(finalLiveBiPayload as any)?.objective_context || null}
                countryName={countryName}
                sourceCountryName={countryName}
                displayCurrency={displayCurrency}
                formattedMonthYear={formattedMonthYear}
                journeyMonth={currMonthName}
                journeyYear={currYear}
                comparisonPeriod={drawerMetricsPeriod}
                unitEconomicsComparisons={{
                    mtd: data?.unit_economics_comparisons
                        ?? (comparisonPeriod === "mtd" ? liveBiPayload?.unit_economics_comparisons : mtdPayloadCacheRef.current?.payload?.unit_economics_comparisons),
                    last30: (comparisonPeriod === "last30" ? liveBiPayload : last30PayloadCacheRef.current?.payload)
                        ?.unit_economics_comparisons,
                }}
                onComparisonPeriodChange={switchDrawerComparisonPeriod}
                comparisonPeriodLoading={last30Loading || biLoading}
            />
        </div >

    );
}



