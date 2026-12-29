"use client";



import React from "react";

import { usePathname, useRouter, useSearchParams } from "next/navigation";

import PageBreadcrumb from "@/components/common/PageBreadCrumb";

import DownloadIconButton from "@/components/ui/button/DownloadIconButton";

import GroupedCollapsibleTable from "@/components/ui/table/GroupedCollapsibleTable";
import ActionDiagnosisPanel from "@/components/dashboard/ActionDiagnosisPanel";
import type { DashboardActionItem } from "@/components/dashboard/DashboardActionItemsTab";
import { useTeamAssignments } from "@/components/context/TeamAssignmentsContext";
import { getPnlActionDiagnosis } from "@/lib/dashboard/pnlActionDiagnosis";
import { isAssignmentInScope, type AssignmentScope } from "@/lib/dashboard/teamAssignments";

import { fmtInt, fmtPct, calculateAmazonFeesPercentage } from "@/lib/dashboard/format";
import { CM2_MARGIN_ACTION_ID, getCm2MarginThreshold } from "@/lib/dashboard/actionThresholds";

import {

    RiCollapseDiagonalFill,

    RiExpandDiagonalFill,

} from "react-icons/ri";
import { Check, ArrowLeftRight, LoaderCircle, X } from "lucide-react";
import Loader from "@/components/loader/Loader";



type DashboardProductwisePnlSectionProps = Record<string, any> & {
    actionItems: DashboardActionItem[];
    actionItemsLoading: boolean;
    assignmentScope?: AssignmentScope;
};

type DashboardColumnPlacement = {
    anchor: string;
    side: "before" | "after";
    stage: "in_net_sales" | "before_cm1" | "after_cm1" | "in_ads_spend";
};

type DashboardTableLayoutItem =
    | { type: "group"; id: string }
    | { type: "single"; key: string };



const PNL_ACTION_FILTER_IDS = new Set([

    "high-return-rate",

    "negative-profit-skus",

    "promotional-rebates",

    "ads-efficiency",

]);



const ACTION_FILTER_LABELS: Record<string, string> = {

    "high-return-rate": "Product Returns",

    [CM2_MARGIN_ACTION_ID]: "CM2 Margin",

    "promotional-rebates": "Promotional Rebates",

    "ads-efficiency": "Advertising Efficiency",

};



const splitSkuValues = (value: unknown) =>

    String(value ?? "")

        .split(/[,;|/]+/g)

        .map((sku) => sku.trim().toUpperCase())

        .filter(Boolean);

const normalizeProductFilterValue = (value: unknown) =>
    String(value ?? "")
        .trim()
        .toLowerCase()
        .replace(/\s+/g, " ");

const splitProductValues = (value: unknown) =>
    String(value ?? "")
        .split("|")
        .map(normalizeProductFilterValue)
        .filter(Boolean);



const getOptionalSummaryNumber = (source: unknown, keys: string[]) => {

    const record =

        source && typeof source === "object" ? (source as Record<string, unknown>) : null;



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



        const n = typeof normalized === "number" ? normalized : Number(normalized);

        if (Number.isFinite(n)) return n;

    }



    return null;

};



const nonZeroOrNull = (value: unknown) => {

    const n = Number(String(value ?? "").replace(/,/g, "").trim());

    return Number.isFinite(n) && n !== 0 ? n : null;

};

const firstActionNumber = (row: any, keys: string[]) => {
    for (const key of keys) {
        if (!row || !Object.prototype.hasOwnProperty.call(row, key)) continue;
        const value = row[key];
        if (value === null || value === undefined || value === "") continue;

        const raw = typeof value === "number"
            ? value
            : String(value).replace(/,/g, "").replace(/%/g, "").trim();

        if (typeof raw === "string" && ["-", "–", "—"].includes(raw)) continue;

        const n = typeof raw === "number" ? raw : Number(raw);
        if (Number.isFinite(n)) return n;
    }
    return 0;
};



export default function DashboardProductwisePnlSection({
    actionItems,
    actionItemsLoading,
    assignmentScope,
    currencySymbol,
    adsLoading,
    showAllMtdProductwiseRows,
    setShowAllMtdProductwiseRows,
    productwiseAllColumnsExpanded,
    handleToggleProductwiseAllColumns,
    handleDownloadPlProductwiseMtd,
    shouldShowDummyUi,
    loading,
    monthlySkuwiseRows,
    finalMonthlySkuwiseRowsForTable,
    shouldScrollMtdProductwiseTable,
    productwiseHasExpandedGroups,
    setProductwiseAnyGroupExpanded,
    SKUWISE_LEFT_COLS,
    SKUWISE_GROUPS,
    SKUWISE_SINGLE_COLS,
    productwiseInitialCollapsed,
    productwiseCollapsed,
    setProductwiseCollapsed,
    setProductwiseAllColumnsExpanded,
    PRODUCTWISE_GROUP_IDS,
    plSortConfig,
    setPlSortConfig,
    getAdsSignForCol,
    mtdProductwiseTableScrollHeight,
    toNumber,
    getSkuwiseDisplayProductName,
    openPnlSkuDrawer,
    renderLiveNetSalesDelta,
    formatAdsNumber,
    formatAdType,
    costOfAds,
    formatSummaryRounded,
    sponsoredBrandSpend,

    dealVouchers,

    platformFee,

    plSummaryTotals,

    formatSummaryValue,

    lost_inventory_total,

    otherPlatformFee,

    countryName,

    isUsPnlSkuLayout,

    isUkPnlSkuLayout,

    getProductwiseOtherTransactionsTotal,

    totalRowCm2Profit,

    totalRowCm2Margins,

    tacosFromDisplayedCardsForSummary,

    reimbursementForSummary,

    reimbursementVsCm2PctForSummary,
    reimbursementVsSalesPctForSummary,
    skuStatusMap = {},
    promotionsPlacement,
    amazonFeesPlacement,
    onApplyColumnPlacements,
    columnPlacementLoading,

}: DashboardProductwisePnlSectionProps) {

    const searchParams = useSearchParams();

    const pathname = usePathname();

    const router = useRouter();
    const [isRearrangingColumns, setIsRearrangingColumns] = React.useState(false);
    const [activeDragSourceKey, setActiveDragSourceKey] = React.useState<string | null>(null);
    const [isApplyingColumnPlacements, setIsApplyingColumnPlacements] = React.useState(false);
    const [columnPlacementError, setColumnPlacementError] = React.useState("");
    const isColumnPlacementBusy = isApplyingColumnPlacements || columnPlacementLoading;
    const salesCollapsedBeforeRearranging = React.useRef<boolean | null>(null);
    const [draftPromotionsPlacement, setDraftPromotionsPlacement] =
        React.useState<DashboardColumnPlacement>(promotionsPlacement);
    const [draftAmazonFeesPlacement, setDraftAmazonFeesPlacement] =
        React.useState<DashboardColumnPlacement>(amazonFeesPlacement);
    const activePromotionsPlacement = isRearrangingColumns
        ? draftPromotionsPlacement
        : promotionsPlacement;
    const activeAmazonFeesPlacement = isRearrangingColumns
        ? draftAmazonFeesPlacement
        : amazonFeesPlacement;
    const rearrangementBadgeText = [
        "promotions",
        "promotions_breakdown",
        "promotional_rebates",
        "promotional_rebates_percentage",
    ].includes(activeDragSourceKey || "")
        ? activePromotionsPlacement.stage === "in_ads_spend"
            ? "Drag Promotions/Promotions % out of Ads Spend to return"
            : "Drag Promotions/Promotions % to Ads Spend"
        : ["marketplace_fees", "amazon_breakdown", "amazon_fees_in_sales", "selling_fees", "fba_fees"].includes(activeDragSourceKey || "")
            ? activeAmazonFeesPlacement.stage === "in_net_sales"
                ? "Drag Amazon Fees out of Sales to separate"
                : "Drag Amazon Fees to Sales"
            : "Drag Promotions to Ads Spend · Drag Amazon Fees to Sales";

    React.useEffect(() => {
        if (isRearrangingColumns) return;
        setDraftPromotionsPlacement(promotionsPlacement);
        setDraftAmazonFeesPlacement(amazonFeesPlacement);
    }, [isRearrangingColumns, promotionsPlacement, amazonFeesPlacement]);

    const activeProductwiseGroups = React.useMemo(() => {
        return SKUWISE_GROUPS.flatMap((group: any) => {
            if (group.id === "marketplace_fees" && activeAmazonFeesPlacement.stage === "in_net_sales") return [];
            if (activePromotionsPlacement.stage === "in_ads_spend" && group.id === "promotions") return [];
            if (group.id === "sales") {
                let expandedCols = [...group.expandedCols];
                if (activePromotionsPlacement.stage === "in_ads_spend") {
                    expandedCols = expandedCols.filter((column: any) => column.key !== "promotional_rebates");
                }
                if (activeAmazonFeesPlacement.stage === "in_net_sales") {
                    const netSalesIndex = expandedCols.findIndex((column: any) => column.key === "net_sales");
                    expandedCols.splice(
                        netSalesIndex < 0 ? expandedCols.length : netSalesIndex,
                        0,
                        { key: "selling_fees", label: "Selling Fees", align: "center", width: "8%" },
                        { key: "fba_fees", label: "FBA Fees", align: "center", width: "8%" },
                        { key: "amazon_fee_percentage", label: "%", align: "center", width: "8%" },
                    );
                }
                return [{ ...group, expandedCols }];
            }
            if (activePromotionsPlacement.stage === "in_ads_spend" && group.id === "ads_spend") {
                return [{ ...group, expandedCols: [
                    ...group.expandedCols.filter((column: any) => column.key !== "ads_spend"),
                    { key: "promotional_rebates", label: "Promotions", align: "center", width: "8%" },
                    { key: "promotional_rebates_percentage", label: "Promotions %", align: "center", width: "8%" },
                    group.expandedCols.find((column: any) => column.key === "ads_spend"),
                ].filter(Boolean) }];
            }
            return [group];
        });
    }, [SKUWISE_GROUPS, activeAmazonFeesPlacement.stage, activePromotionsPlacement.stage, isUsPnlSkuLayout]);

    const productwiseLayout = React.useMemo<DashboardTableLayoutItem[]>(() => {
        const layout: DashboardTableLayoutItem[] = [
            { type: "group", id: "quantity" },
            { type: "single", key: "asp" },
            { type: "group", id: "sales" },
            ...(isUsPnlSkuLayout
                ? activePromotionsPlacement.stage === "in_net_sales"
                    ? [{ type: "single" as const, key: "promotional_rebates_percentage" }]
                    : []
                : activePromotionsPlacement.stage === "in_ads_spend"
                    ? []
                    : [{ type: "group" as const, id: "promotions" }]),
            { type: "single", key: "cogs" },
            ...(activeAmazonFeesPlacement.stage === "in_net_sales"
                ? []
                : [{ type: "group" as const, id: "marketplace_fees" }]),
            { type: "group", id: "other_transactions" },
            { type: "group", id: "profit" },
            { type: "group", id: "ads_spend" },
            { type: "single", key: "acos" },
            { type: "group", id: "cm2_profit" },
        ];

        const findIndex = (key: string) =>
            layout.findIndex(
                (item) =>
                    (item.type === "group" && item.id === key) ||
                    (item.type === "single" && item.key === key)
            );
        const promotionsIsSeparate =
            (!isUsPnlSkuLayout || activePromotionsPlacement.stage !== "in_net_sales") &&
            activePromotionsPlacement.stage !== "in_ads_spend";

        if (promotionsIsSeparate) {
            const existingIndex = findIndex("promotions");
            if (existingIndex >= 0) layout.splice(existingIndex, 1);
            const salesIndex = findIndex("sales");
            const profitIndex = findIndex("profit");
            const cm2Index = findIndex("cm2_profit");
            const anchorIndex = findIndex(activePromotionsPlacement.anchor);
            let insertionIndex =
                anchorIndex < 0
                    ? salesIndex + 1
                    : anchorIndex + (activePromotionsPlacement.side === "after" ? 1 : 0);

            insertionIndex = Math.max(insertionIndex, salesIndex + 1);
            if (activePromotionsPlacement.stage === "after_cm1") {
                insertionIndex = Math.max(insertionIndex, profitIndex + 1);
                insertionIndex = Math.min(insertionIndex, cm2Index);
            } else {
                insertionIndex = Math.min(insertionIndex, profitIndex);
            }
            layout.splice(insertionIndex, 0, { type: "group", id: "promotions" });
        }

        return layout;
    }, [
        activeAmazonFeesPlacement,
        activePromotionsPlacement,
        isUsPnlSkuLayout,
    ]);

    const handleColumnDrop = React.useCallback(
        (sourceKey: string, targetKey: string, side: "before" | "after"): boolean => {
            const adsTargets = ["ads_spend", "product_spend", "display_spend"];
            if (sourceKey === "marketplace_fees") {
                if (targetKey !== "sales" && targetKey !== "net_sales") return false;
                setDraftAmazonFeesPlacement({ anchor: "sales", side: "after", stage: "in_net_sales" });
                return true;
            }
            if (
                activeAmazonFeesPlacement.stage === "in_net_sales" &&
                sourceKey === "amazon_fees_in_sales"
            ) {
                setDraftAmazonFeesPlacement({ anchor: "other_transactions", side: "before", stage: "before_cm1" });
                return true;
            }
            const isPromotionsSource = ["promotions", "promotional_rebates", "promotional_rebates_percentage"].includes(sourceKey);
            if (isPromotionsSource) {
                if (adsTargets.includes(targetKey)) {
                    setDraftPromotionsPlacement({ anchor: "ads_spend", side: "before", stage: "in_ads_spend" });
                    return true;
                }
                if (activePromotionsPlacement.stage === "in_ads_spend") {
                    setDraftPromotionsPlacement({ anchor: "sales", side: "before", stage: "in_net_sales" });
                    return true;
                }
                if (targetKey === "sales" || targetKey === "net_sales") {
                    setDraftPromotionsPlacement({ anchor: "sales", side: "before", stage: "in_net_sales" });
                    return true;
                }
                return false;
            }
            return false;
        },
        [
            activeAmazonFeesPlacement.stage,
            activePromotionsPlacement.stage,
        ]
    );

    const handleConfirmColumnPlacements = async () => {
        if (typeof onApplyColumnPlacements !== "function") return;
        setIsApplyingColumnPlacements(true);
        setColumnPlacementError("");
        try {
            await onApplyColumnPlacements(
                draftPromotionsPlacement,
                draftAmazonFeesPlacement
            );
            setIsRearrangingColumns(false);
            restoreSalesGroupCollapse();
        } catch (error) {
            setColumnPlacementError(
                error instanceof Error ? error.message : "Failed to update the P&L column layout."
            );
        } finally {
            setIsApplyingColumnPlacements(false);
        }
    };

    const handleStartColumnRearrangement = () => {
        setDraftPromotionsPlacement(promotionsPlacement);
        setDraftAmazonFeesPlacement(amazonFeesPlacement);
        setColumnPlacementError("");
        if (
            isUsPnlSkuLayout &&
            promotionsPlacement.stage === "in_net_sales"
        ) {
            salesCollapsedBeforeRearranging.current =
                productwiseCollapsed?.sales ?? true;
            setProductwiseCollapsed((current: Record<string, boolean>) => ({
                ...current,
                sales: false,
            }));
        }
        setIsRearrangingColumns(true);
    };

    const restoreSalesGroupCollapse = () => {
        const previousCollapseState = salesCollapsedBeforeRearranging.current;
        if (previousCollapseState === null) return;
        setProductwiseCollapsed((current: Record<string, boolean>) => ({
            ...current,
            sales: previousCollapseState,
        }));
        salesCollapsedBeforeRearranging.current = null;
    };

    const handleCancelColumnPlacements = () => {
        setDraftPromotionsPlacement(promotionsPlacement);
        setDraftAmazonFeesPlacement(amazonFeesPlacement);
        setColumnPlacementError("");
        setIsRearrangingColumns(false);
        restoreSalesGroupCollapse();
    };

    const normalizeKeyForStatus = (s: string) =>
        String(s || "").toLowerCase().trim().replace(/\s+/g, " ").replace(/[^\w\s-]/g, "");

    const isDiscontinuedSkuRow = (row: any) => {
        const name = String(row?.product_name || "").trim().toLowerCase();
        const sku = String(row?.sku || "").trim().toLowerCase();

        // Total and Others are aggregate rows, never discontinued
        if (name === "total" || name === "others" || sku === "total" || sku === "others") {
            return false;
        }

        const normalizedName = normalizeKeyForStatus(row?.product_name);
        const rowCountry = String(row?.country || countryName || "").trim().toLowerCase();
        const normalizedSku = String(row?.sku || "").trim().toLowerCase();
        const status = String(
            skuStatusMap[`${rowCountry}|${normalizedName}`] ||
            skuStatusMap[`${rowCountry}|sku:${normalizedSku}`] ||
            row?.product_status ||
            skuStatusMap[normalizedName] ||
            ""
        ).trim().toLowerCase();

        return status === "discontinued" || status === "discontinuous";
    };

    const actionItemId = String(searchParams.get("actionItem") || "").trim();
    const { assignments } = useTeamAssignments();
    const selectedAction = actionItems.find((item) => item.id === actionItemId) ?? (assignmentScope
        ? assignments.find((assignment) => assignment.item.id === actionItemId && isAssignmentInScope(assignment, assignmentScope))?.item
        : undefined);
    const pnlAlertDiagnosis = shouldShowDummyUi ? null : getPnlActionDiagnosis(actionItemId, selectedAction, actionItemsLoading);
    const isFocusedAction = Boolean(pnlAlertDiagnosis);
    const cm2MarginThreshold = getCm2MarginThreshold(searchParams.get("cm2MarginThreshold"));

    const actionFilterSkus = React.useMemo(

        () => Array.from(new Set(splitSkuValues(searchParams.get("skus")))),

        [searchParams]

    );

    const actionFilterSkuSet = React.useMemo(

        () => new Set(actionFilterSkus),

        [actionFilterSkus]

    );

    const actionFilterProducts = React.useMemo(
        () => Array.from(new Set(splitProductValues(searchParams.get("products")))),
        [searchParams]
    );

    const actionFilterProductSet = React.useMemo(
        () => new Set(actionFilterProducts),
        [actionFilterProducts]
    );

    const isActionSkuFilterActive =
        PNL_ACTION_FILTER_IDS.has(actionItemId) &&
        (actionFilterSkus.length > 0 || actionFilterProducts.length > 0);

    const areAllTableRowsExpanded =

        isActionSkuFilterActive || showAllMtdProductwiseRows;

    const isTableFullyExpanded =

        areAllTableRowsExpanded && productwiseAllColumnsExpanded;

    const handleToggleTableExpansion = () => {

        const nextExpanded = !isTableFullyExpanded;

        if (!isActionSkuFilterActive) {

            setShowAllMtdProductwiseRows(nextExpanded);

        }

        if (productwiseAllColumnsExpanded !== nextExpanded) {

            handleToggleProductwiseAllColumns();

        }

    };





    React.useEffect(() => {
        if (!isFocusedAction || typeof window === "undefined") return;

        let raf1 = 0;
        let raf2 = 0;
        const timers: number[] = [];

        const findScrollableParent = (element: HTMLElement) => {
            let parent = element.parentElement;

            while (parent && parent !== document.body) {
                const style = window.getComputedStyle(parent);
                const overflowY = style.overflowY;
                const canScroll =
                    ["auto", "scroll", "overlay"].includes(overflowY) &&
                    parent.scrollHeight > parent.clientHeight + 1;

                if (canScroll) return parent;
                parent = parent.parentElement;
            }

            return null;
        };

        const getDesiredTop = () => {
            // Keep the dashboard heading/tabs visible and place the focused
            // P&L card immediately under the tabs.
            const tabButton = Array.from(
                document.querySelectorAll<HTMLButtonElement>("button")
            ).find((button) => {
                const label = String(button.textContent || "")
                    .replace(/\s+/g, " ")
                    .trim();

                return label === "P&L Breakdown" && button.offsetParent !== null;
            });

            if (tabButton) {
                return tabButton.getBoundingClientRect().bottom + 16;
            }

            return window.innerWidth >= 1024 ? 175 : 120;
        };

        const scrollFocusedPnlIntoView = () => {
            const target = document.getElementById("pnl-mtd");
            if (!target) return;

            const desiredTop = getDesiredTop();
            const currentTop = target.getBoundingClientRect().top;
            const delta = currentTop - desiredTop;

            if (Math.abs(delta) <= 2) return;

            const scrollParent = findScrollableParent(target);

            if (scrollParent) {
                scrollParent.scrollTo({
                    top: Math.max(0, scrollParent.scrollTop + delta),
                    behavior: "auto",
                });
                return;
            }

            window.scrollTo({
                top: Math.max(0, window.scrollY + delta),
                left: 0,
                behavior: "auto",
            });
        };

        // The tab and filtered table render asynchronously. Retry briefly so
        // KPI/layout settling cannot leave the page above the product table.
        raf1 = window.requestAnimationFrame(() => {
            raf2 = window.requestAnimationFrame(scrollFocusedPnlIntoView);
        });

        timers.push(
            window.setTimeout(scrollFocusedPnlIntoView, 80),
            window.setTimeout(scrollFocusedPnlIntoView, 180),
            window.setTimeout(scrollFocusedPnlIntoView, 350),
            window.setTimeout(scrollFocusedPnlIntoView, 550)
        );

        return () => {
            window.cancelAnimationFrame(raf1);
            window.cancelAnimationFrame(raf2);
            timers.forEach((timer) => window.clearTimeout(timer));
        };
    }, [isFocusedAction, actionItemId, actionFilterSkus, actionFilterProducts]);

    const actionFilteredProductwiseRows = React.useMemo(() => {
        // Normal P&L view:
        // keep existing Top 9 + Others behaviour.
        if (!isActionSkuFilterActive) {
            return Array.isArray(finalMonthlySkuwiseRowsForTable)
                ? finalMonthlySkuwiseRowsForTable
                : [];
        }

        // Action Item focused view:
        // IMPORTANT:
        // use complete SKU-level source instead of Top 9 + Others table.
        const allRows = Array.isArray(monthlySkuwiseRows)
            ? monthlySkuwiseRows
            : [];

        let sno = 0;

        // 👇 1. REMOVED `return` HERE AND ASSIGNED TO `filtered`
        const filtered = allRows
            .filter((row: any) => {
                const productName = String(row?.product_name || "")
                    .trim()
                    .toLowerCase();
                const sku = String(row?.sku || "")
                    .trim()
                    .toUpperCase();

                // Exclude Total / Others / summary rows
                if (
                    row?.isTotal ||
                    row?.isOthers ||
                    sku === "TOTAL" ||
                    sku === "GRAND_TOTAL" ||
                    sku === "OTHERS" ||
                    productName === "total" ||
                    productName === "grand total" ||
                    productName === "others"
                ) {
                    return false;
                }

                const rowSkus = splitSkuValues(row?.sku);
                const skuMatches = rowSkus.some((rowSku) =>
                    actionFilterSkuSet.has(rowSku)
                );

                // Global rows are aggregated by product_name and can have an empty SKU.
                // Match the backend-provided affected product names too.
                const productMatches = actionFilterProductSet.has(
                    normalizeProductFilterValue(row?.product_name)
                );

                return skuMatches || productMatches;
            })
            .map((row: any) => ({
                ...row,
                // Keep focused result as actual product rows.
                sno: ++sno,
                isOthers: false,
                isTotal: false,
                // Normalise display name just like normal table.
                product_name: getSkuwiseDisplayProductName(row),
            }));

        // 👇 2. NOW RETURN THE SORTED ARRAY
        return filtered.sort((a: any, b: any) => {
            const aDisc = isDiscontinuedSkuRow(a);
            const bDisc = isDiscontinuedSkuRow(b);
            if (aDisc && !bDisc) return 1;
            if (!aDisc && bDisc) return -1;
            return 0;
        });
    }, [
        finalMonthlySkuwiseRowsForTable,
        monthlySkuwiseRows,
        isActionSkuFilterActive,
        actionFilterSkuSet,
        actionFilterProductSet,
        getSkuwiseDisplayProductName,
    ]);

    const actionFocusedTotalRow = React.useMemo(() => {
        if (!isActionSkuFilterActive || !actionFilteredProductwiseRows.length) {
            return null;
        }

        const rows = actionFilteredProductwiseRows as any[];
        const sum = (keys: string[]) =>
            rows.reduce((total, row) => total + firstActionNumber(row, keys), 0);

        const quantity = sum(["quantity"]);
        const returnQuantity = sum(["return_quantity", "returned_quantity"]);
        const totalQuantity = rows.reduce((total, row) => {
            const explicit = firstActionNumber(row, ["total_quantity", "net_quantity"]);
            if (explicit !== 0) return total + explicit;
            return total + Math.max(
                0,
                firstActionNumber(row, ["quantity"]) -
                firstActionNumber(row, ["return_quantity", "returned_quantity"])
            );
        }, 0);

        const netSales = sum(["net_sales", "sales"]);
        const grossSales = sum(["gross_sales"]);
        const refundSales = sum(["refund_sales", "refunded_sales"]);
        const promoAmount = sum(["promotional_rebates", "promotion_rebates"]);

        const productSpend = sum(["product_spend"]);
        const displaySpend = sum(["display_spend"]);
        const brandSpend = sum(["brand_spend"]);
        const directAdsSpend = sum(["total_ads", "ads_spend", "advertising"]);
        const componentAdsSpend = productSpend + displaySpend + brandSpend;
        const adsSpend = directAdsSpend !== 0 ? directAdsSpend : componentAdsSpend;

        const cogs = sum(["cogs"]);
        const fbaFees = sum(["fba_fees"]);
        const sellingFees = sum(["selling_fees"]);
        const amazonFees = rows.reduce((total, row) => {
            const direct = Math.abs(
                firstActionNumber(row, ["amazon_fees", "marketplace_fees"])
            );
            if (direct > 0) return total + direct;
            return (
                total +
                Math.abs(firstActionNumber(row, ["fba_fees"])) +
                Math.abs(firstActionNumber(row, ["selling_fees"]))
            );
        }, 0);

        const otherTransactions = rows.reduce(
            (total, row) =>
                total + Number(getProductwiseOtherTransactionsTotal(row) || 0),
            0
        );
        const tax = sum(["tax", "net_taxes"]);
        const credits = sum(["credits", "net_credits"]);
        const taxAndCredits = sum(["tax_and_credits", "net_sales_tax_and_credits"]);
        const miscTransaction = sum(["misc_transaction", "misc_transactions"]);

        const cm1Profit = sum(["profit", "cm1_profit"]);
        const cm2Profit = sum(["cm2_profit", "total_cm2_profit"]);

        return {
            sno: undefined,
            sku: "FOCUSED_TOTAL",
            product_name: "Total",
            isTotal: true,
            isOthers: false,

            quantity,
            return_quantity: returnQuantity,
            total_quantity: totalQuantity,
            asp: quantity !== 0 ? netSales / quantity : 0,
            gross_sales: grossSales,
            refund_sales: refundSales,
            net_sales: netSales,
            promotional_rebates: promoAmount,
            promotional_rebates_percentage:
                netSales !== 0
                    ? (Math.abs(promoAmount) / Math.abs(netSales)) * 100
                    : 0,

            cogs,
            fba_fees: fbaFees,
            selling_fees: sellingFees,
            amazon_fees: amazonFees,
            marketplace_fees: amazonFees,
            amazon_fee_percentage: calculateAmazonFeesPercentage({ selling_fees: sellingFees, fba_fees: fbaFees, net_sales: netSales }),

            tax,
            credits,
            tax_and_credits: taxAndCredits,
            net_sales_tax_and_credits: taxAndCredits,
            other_transactions: otherTransactions,
            misc_transaction: miscTransaction,

            profit: cm1Profit,
            cm1_profit_per: netSales !== 0 ? (cm1Profit / netSales) * 100 : 0,
            cm1_profit_per_unit:
                totalQuantity !== 0 ? cm1Profit / totalQuantity : 0,

            product_spend: productSpend,
            display_spend: displaySpend,
            brand_spend: brandSpend,
            ads_spend: adsSpend,
            total_ads: adsSpend,
            advertising_fees: adsSpend,
            acos:
                netSales !== 0
                    ? (Math.abs(adsSpend) / Math.abs(netSales)) * 100
                    : 0,

            cm2_profit: cm2Profit,
            cm2_profit_per: netSales !== 0 ? (cm2Profit / netSales) * 100 : 0,
            cm2_profit_per_unit:
                totalQuantity !== 0 ? cm2Profit / totalQuantity : 0,

            platform_fee: sum(["platform_fee"]),
            platform_fee_inventory_storage: sum([
                "platform_fee_inventory_storage",
            ]),
            lost_total: sum(["lost_total"]),
            other: sum(["other"]),
            dealsvouchar_ads: sum(["dealsvouchar_ads"]),
            platformfeenew: sum(["platformfeenew"]),
        };
    }, [
        actionFilteredProductwiseRows,
        getProductwiseOtherTransactionsTotal,
        isActionSkuFilterActive,
    ]);

    const actionTableRows = React.useMemo(
        () =>
            actionFocusedTotalRow
                ? [...actionFilteredProductwiseRows, actionFocusedTotalRow]
                : actionFilteredProductwiseRows,
        [actionFilteredProductwiseRows, actionFocusedTotalRow]
    );

    const actionDiagnosis = React.useMemo(() => {
        if (!isActionSkuFilterActive || !actionFilteredProductwiseRows.length) {
            return null;
        }

        const rows = actionFilteredProductwiseRows as any[];
        const money = (value: number) =>
            `${currencySymbol}${Math.abs(value).toLocaleString(undefined, {
                minimumFractionDigits: 0,
                maximumFractionDigits: 0,
            })}`;
        const productName = (row: any) =>
            String(row?.product_name || row?.productName || row?.sku || "Product").trim();
        const adsSpendFor = (row: any) => {
            const direct = Math.abs(
                firstActionNumber(row, ["total_ads", "ads_spend", "advertising"])
            );
            if (direct > 0) return direct;
            return (
                Math.abs(firstActionNumber(row, ["product_spend"])) +
                Math.abs(firstActionNumber(row, ["display_spend"])) +
                Math.abs(firstActionNumber(row, ["brand_spend"]))
            );
        };

        if (actionItemId === "high-return-rate") {
            const enriched = rows.map((row) => {
                const sold = Math.abs(
                    firstActionNumber(row, [
                        "return_rate_base_quantity",
                        "quantity",
                        "total_quantity",
                    ])
                );
                const returned = Math.abs(
                    firstActionNumber(row, ["return_quantity", "returned_quantity"])
                );
                const directRate = Math.abs(
                    firstActionNumber(row, ["return_rate", "return_rate_percentage"])
                );
                const rate = sold > 0 ? (returned / sold) * 100 : directRate;
                const refundSales = Math.abs(
                    firstActionNumber(row, ["refund_sales", "refunded_sales"])
                );
                return { row, sold, returned, rate, refundSales };
            });
            const totalReturned = enriched.reduce((sum, item) => sum + item.returned, 0);
            const totalSold = enriched.reduce((sum, item) => sum + item.sold, 0);
            const aggregateRate = totalSold > 0 ? (totalReturned / totalSold) * 100 : 0;
            const refundSales = enriched.reduce((sum, item) => sum + item.refundSales, 0);
            const ranked = [...enriched].sort((a, b) => b.rate - a.rate);
            const highest = ranked[0];
            return {
                title: "Product returns need investigation",
                description: "Products above the 2.00% return-rate threshold.",
                metrics: [
                    { label: "Affected products", value: rows.length.toLocaleString() },
                    { label: "Return rate", value: `${aggregateRate.toFixed(2)}%`, helper: "Affected products combined" },
                    { label: "Return qty", value: Math.round(totalReturned).toLocaleString() },
                    { label: "Units sold", value: Math.round(totalSold).toLocaleString() },
                    ...(refundSales > 0 ? [{ label: "Refund sales", value: money(refundSales) }] : []),
                    ...(highest ? [{ label: "Highest return rate", value: `${highest.rate.toFixed(2)}%`, helper: productName(highest.row) }] : []),
                ],
                whyItMatters:
                    "High returns reduce realized sales and can add refund or fulfilment cost. This view isolates the products contributing to the alert.",
                recommendedAction: highest
                    ? `Start with ${productName(highest.row)} at ${highest.rate.toFixed(2)}%. Review return reasons, listing expectations, product quality and fulfilment issues before changing pricing or advertising.`
                    : "Review return reasons for the affected products and check listing, product-quality and fulfilment issues.",
                triggerRule: "Product return quantity ÷ sold quantity × 100 > 2.00%.",
                riskTitle: "Highest return-rate products",
                riskItems: ranked.slice(0, 3).map((item) => ({
                    name: productName(item.row),
                    detail: `${item.rate.toFixed(2)}%`,
                    secondary: `${Math.round(item.returned).toLocaleString()} returns / ${Math.round(item.sold).toLocaleString()} sold`,
                })),
            };
        }
        if (actionItemId === CM2_MARGIN_ACTION_ID) {
            const affected = rows.map((row) => {
                const cm2 = getOptionalSummaryNumber(row, ["cm2_profit", "total_cm2_profit"]);
                const netSales = firstActionNumber(row, ["net_sales", "sales"]);
                const margin = getOptionalSummaryNumber(row, ["cm2_profit_per"]) ?? (cm2 !== null && netSales ? (cm2 / netSales) * 100 : null);
                return { row, cm2, margin, netSales: Math.abs(netSales), adsSpend: adsSpendFor(row) };
            });
            const ranked = affected.flatMap((item) => item.margin === null ? [] : [{ ...item, margin: item.margin }])
                .sort((a, b) => a.margin - b.margin);
            const totalLoss = -affected.reduce((sum, item) => sum + Math.min(item.cm2 ?? 0, 0), 0);
            const affectedSales = affected.reduce((sum, item) => sum + item.netSales, 0);
            const affectedAds = affected.reduce((sum, item) => sum + item.adsSpend, 0);
            const worst = ranked[0];
            const cutoff = `${cm2MarginThreshold}%`;
            return {
                title: "Review CM2 margins",
                description: `Products flagged below the ${cutoff} minimum CM2 margin.`,
                metrics: [
                    { label: "Affected SKUs", value: affected.length.toLocaleString() },
                    ...(worst ? [{ label: "Lowest CM2 margin", value: `${worst.margin.toFixed(2)}%`, helper: productName(worst.row) }] : []),
                    ...(totalLoss > 0 ? [{ label: "Total CM2 loss", value: money(totalLoss) }] : []),
                    { label: "Affected net sales", value: money(affectedSales) },
                    { label: "Ad spend", value: money(affectedAds) },
                ],
                whyItMatters:
                    "These products contribute a smaller share of net sales to CM2 than your margin target calls for.",
                recommendedAction: worst
                    ? `Start with ${productName(worst.row)}. Review selling price, COGS, Amazon fees, promotions and advertising before deciding whether to reprice, reduce spend or pause.`
                    : "Review price, COGS, Amazon fees, promotions and advertising for the affected SKUs.",
                triggerRule: `Product CM2 Profit % < ${cutoff}.`,
                riskTitle: "Lowest CM2 margins",
                riskItems: ranked.slice(0, 3).map((item) => ({
                    name: productName(item.row),
                    detail: `${item.margin.toFixed(2)}%`,
                    secondary: `Net sales ${money(item.netSales)} • Ads ${money(item.adsSpend)}`,
                })),
            };
        }
        if (actionItemId === "promotional-rebates") {
            const enriched = rows.map((row) => {
                const promoAmount = Math.abs(
                    firstActionNumber(row, ["promotional_rebates", "promotion_rebates"])
                );
                const netSales = Math.abs(firstActionNumber(row, ["net_sales", "sales"]));
                const directRate = Math.abs(
                    firstActionNumber(row, [
                        "promotional_rebates_percentage",
                        "promotion_rebates_percentage",
                    ])
                );
                const rate = directRate > 0 ? directRate : netSales > 0 ? (promoAmount / netSales) * 100 : 0;
                return { row, promoAmount, netSales, rate };
            });
            const ranked = [...enriched].sort((a, b) => b.rate - a.rate);
            const promoAmount = enriched.reduce((sum, item) => sum + item.promoAmount, 0);
            const netSales = enriched.reduce((sum, item) => sum + item.netSales, 0);
            const highest = ranked[0];
            return {
                title: "Promotional rebate leakage",
                description: "Products with high promotional rebate impact.",
                metrics: [
                    { label: "Affected products", value: rows.length.toLocaleString() },
                    ...(highest ? [{ label: "Highest promo %", value: `${highest.rate.toFixed(2)}%`, helper: productName(highest.row) }] : []),
                    { label: "Promo rebates", value: money(promoAmount) },
                    { label: "Net sales", value: money(netSales) },
                    ...(netSales > 0 ? [{ label: "Focused promo share", value: `${((promoAmount / netSales) * 100).toFixed(2)}%` }] : []),
                ],
                whyItMatters:
                    "Promotional rebates consume a share of product revenue. A high rebate percentage can compress contribution margin even when sales remain healthy.",
                recommendedAction: highest
                    ? `Review active promotions for ${productName(highest.row)} first. Confirm the discount is intentional and generating enough incremental sales or strategic value to justify the rebate level.`
                    : "Review the active promotions and confirm the rebate level is intentional and commercially justified.",
                triggerRule: "Top product promotional rebate percentage > 10%.",
                riskTitle: "Highest promotional rebate %",
                riskItems: ranked.slice(0, 3).map((item) => ({
                    name: productName(item.row),
                    detail: `${item.rate.toFixed(2)}%`,
                    secondary: `Rebates ${money(item.promoAmount)} • Sales ${money(item.netSales)}`,
                })),
            };
        }
        if (actionItemId === "ads-efficiency") {
            const enriched = rows.map((row) => {
                const adsSpend = adsSpendFor(row);
                const netSales = Math.abs(firstActionNumber(row, ["net_sales", "sales"]));
                // Keep product TACoS identical to the backend filter and table:
                // product ad spend / product net sales * 100.
                const tacos = netSales > 0 ? (adsSpend / netSales) * 100 : 0;
                const cm2 = firstActionNumber(row, ["cm2_profit", "total_cm2_profit"]);
                return { row, adsSpend, netSales, tacos, cm2 };
            });
            const totalAds = enriched.reduce((sum, item) => sum + item.adsSpend, 0);
            const totalSales = enriched.reduce((sum, item) => sum + item.netSales, 0);
            const focusedTacos = totalSales > 0 ? (totalAds / totalSales) * 100 : 0;
            const ranked = [...enriched].sort((a, b) => b.tacos - a.tacos);
            const highest = ranked[0];
            const negativeCm2Count = enriched.filter((item) => item.cm2 < 0).length;
            return {
                title: "Advertising efficiency needs attention",
                description: "Products with TACoS at or above 20%.",
                metrics: [
                    { label: "Affected products", value: rows.length.toLocaleString() },
                    { label: "Focused TACoS", value: `${focusedTacos.toFixed(2)}%`, helper: "Ads ÷ net sales" },
                    { label: "Ad spend", value: money(totalAds) },
                    { label: "Net sales", value: money(totalSales) },
                    ...(highest ? [{ label: "Highest TACoS", value: `${highest.tacos.toFixed(2)}%`, helper: productName(highest.row) }] : []),
                    ...(negativeCm2Count > 0 ? [{ label: "Negative CM2", value: `${negativeCm2Count} product${negativeCm2Count === 1 ? "" : "s"}` }] : []),
                ],
                whyItMatters:
                    "High TACoS means advertising is consuming a large share of net sales. The product-level view helps separate efficient spend from products where ad cost is putting more pressure on margin.",
                recommendedAction: highest
                    ? `Start with ${productName(highest.row)} at ${highest.tacos.toFixed(2)}% TACoS. Review bids, budgets and search-term efficiency together with CM2 before reducing or reallocating spend.`
                    : "Review bids, budgets and search-term efficiency for the affected products together with their CM2 performance.",
                triggerRule: "Portfolio TACoS ≥ 20%; focused products are SKUs with product TACoS ≥ 20%.",
                riskTitle: "Highest product TACoS",
                riskItems: ranked.slice(0, 3).map((item) => ({
                    name: productName(item.row),
                    detail: `${item.tacos.toFixed(2)}%`,
                    secondary: `Ads ${money(item.adsSpend)} • Sales ${money(item.netSales)}`,
                })),
            };
        }

        return null;
    }, [
        actionFilteredProductwiseRows,
        actionItemId,
        cm2MarginThreshold,
        currencySymbol,
        isActionSkuFilterActive,
    ]);

    const clearActionSkuFilter = React.useCallback(() => {

        const nextParams = new URLSearchParams(searchParams.toString());

        nextParams.delete("actionItem");

        nextParams.delete("skus");
        nextParams.delete("products");
        nextParams.delete("cm2MarginThreshold");



        const query = nextParams.toString();

        router.replace(`${pathname}${query ? `?${query}` : ""}#pnl-mtd`, { scroll: false });

    }, [pathname, router, searchParams]);



    const summaryTotalRow = React.useMemo(() => {

        const rows = Array.isArray(finalMonthlySkuwiseRowsForTable) ? finalMonthlySkuwiseRowsForTable : [];



        return (

            rows.find((row: any) => {

                const sku = String(row?.sku || "").trim().toUpperCase();

                const name = String(row?.product_name || "").trim().toLowerCase();



                return (

                    !!row?.isTotal ||

                    sku === "GRAND_TOTAL" ||

                    sku === "TOTAL" ||

                    name === "grand total" ||

                    name === "total"

                );

            }) ||

            rows[rows.length - 1] ||

            {}

        );

    }, [finalMonthlySkuwiseRowsForTable]);



    const getSummaryNumber = React.useCallback(

        (keys: string[]) =>

            getOptionalSummaryNumber(summaryTotalRow, keys) ??

            getOptionalSummaryNumber(plSummaryTotals, keys),

        [plSummaryTotals, summaryTotalRow]

    );



    const placementFees = getSummaryNumber(["placement_fee"]);

    const shippingCharges = getSummaryNumber(["shipment_fees"]);

    const customsFees = getSummaryNumber(["customs_fee"]);

    const shippingChargesTotal = getSummaryNumber(["shipping_charges"]);



    const shortTermStorage =

        getSummaryNumber(["short_term_storage_fee", "short_term_storage"]) ??

        nonZeroOrNull(plSummaryTotals?.short_term_storage_fee);

    const longTermStorage =

        getSummaryNumber(["long_term_storage_fee", "long_term_storage"]) ??

        nonZeroOrNull(plSummaryTotals?.long_term_storage_fee);
    const awdStorage =

        getSummaryNumber(["awd_storage_fee"]) ??

        nonZeroOrNull(plSummaryTotals?.awd_storage_fee);

    const storageFees = getSummaryNumber(["storage_fee"]) ??
        ((shortTermStorage ?? 0) + (longTermStorage ?? 0) + (awdStorage ?? 0));



    const inventoryCharges =

        getSummaryNumber([

            "inventory_charges",

            "inventory_charge",

            "inventory_fees",

            "inventory_fee",

            "fba_disposal",

        ]) ?? nonZeroOrNull(plSummaryTotals?.fba_disposal);

    const reimbursementForLostInventory =

        getSummaryNumber([

            "reimbursement_lost_inventory_amount",

            "lost_inventory_reimbursement",

            "lost_total",

        ]) ?? nonZeroOrNull(lost_inventory_total);

    const inventoryChargesAndReimbursement =

        inventoryCharges !== null && reimbursementForLostInventory !== null

            ? inventoryCharges - reimbursementForLostInventory

            : getSummaryNumber([

                "inventory_charges_and_reimbursement",

                "inventory_charges_reimbursement",

                "inventory_charges_reimbursement_total",

            ]);



    const platformManagementFees = getSummaryNumber(["platform_management_fees"]);

    const others = getSummaryNumber(["other_adjustment"]);

    const otherFees =

        others === null && platformManagementFees === null

            ? null

            : Number(others ?? 0) -

            Math.abs(Number(platformManagementFees ?? 0));



    const formatSummaryValueOrDash = (value: number | null, key: string) => {

        return value === null ? "-" : formatSummaryValue(value, key);

    };

    const formatRoundedSummaryValueOrDash = (value: number | null) => {

        return value === null ? "-" : Math.round(Math.abs(Number(value))).toLocaleString();

    };



    const productwiseSummaryRows = isUsPnlSkuLayout

        ? [

            {

                type: "section" as const,

                id: "ads",

                label: <>Cost of Advertisement <strong className="text-[#ff5c5c]">(-)</strong></>,

                endValue: formatSummaryRounded(costOfAds),

                defaultCollapsed: true,

                children: [

                    {

                        id: "ads_1",

                        label: <>Visibility - Ads <strong className="text-[#ff5c5c]">(-)</strong></>,

                        midValue: formatSummaryRounded(sponsoredBrandSpend),

                    },

                    {

                        id: "ads_3",

                        label: <>Visibility - Deals, Vouchers and Reviews <strong className="text-[#ff5c5c]">(-)</strong></>,

                        midValue: formatSummaryRounded(dealVouchers),

                    },

                ],

            },

            // Shipping Charges summary is intentionally hidden for Amazon UK.

            ...(!isUkPnlSkuLayout

                ? [

                    {

                        type: "section" as const,

                        id: "shipping_charges",

                        label: <>Shipping Charges <strong className="text-[#ff5c5c]">(-)</strong></>,

                        endValue: formatSummaryValueOrDash(shippingChargesTotal, "shipping_charges"),

                        defaultCollapsed: true,

                        children: [

                            {

                                id: "placement_fees",

                                label: <>Placement Fees <strong className="text-[#ff5c5c]">(-)</strong></>,

                                midValue: formatSummaryValueOrDash(placementFees, "placement_fee"),

                            },

                            {

                                id: "shipping_charges_child",

                                label: <>Shipping Charges <strong className="text-[#ff5c5c]">(-)</strong></>,

                                midValue: formatSummaryValueOrDash(shippingCharges, "shipment_fees"),

                            },

                            {

                                id: "customs_fees",

                                label: <>Customs Fees <strong className="text-[#ff5c5c]">(-)</strong></>,

                                midValue: formatSummaryValueOrDash(customsFees, "customs_fee"),

                            },

                        ],

                    },

                ]

                : []),

            {

                type: "section" as const,

                id: "storage_fee",

                label: <>Storage Fees <strong className="text-[#ff5c5c]">(-)</strong></>,

                endValue: formatSummaryValueOrDash(storageFees, "storage_fee"),

                defaultCollapsed: true,

                children: [

                    {

                        id: "short_term_storage_fee",

                        label: <>Short Term Storage <strong className="text-[#ff5c5c]">(-)</strong></>,

                        midValue: formatSummaryValueOrDash(shortTermStorage, "short_term_storage_fee"),

                    },

                    {

                        id: "long_term_storage_fee",

                        label: <>Long Term Storage <strong className="text-[#ff5c5c]">(-)</strong></>,

                        midValue: formatSummaryValueOrDash(longTermStorage, "long_term_storage_fee"),

                    },
                    {

                        id: "awd_storage_fee",

                        label: <>AWD Storage <strong className="text-[#ff5c5c]">(-)</strong></>,

                        midValue: formatSummaryValueOrDash(awdStorage, "awd_storage_fee"),

                    },

                ],

            },

            {

                type: "section" as const,

                id: "inventory_charges_reimbursement",

                label: (

                    <>

                        Inventory Charges and Reimbursement{" "}

                        {Math.abs(Number(reimbursementForLostInventory ?? 0)) >

                            Math.abs(Number(inventoryCharges ?? 0)) ? (

                            <strong className="text-green-500">(+)</strong>

                        ) : Math.abs(Number(inventoryCharges ?? 0)) >

                            Math.abs(Number(reimbursementForLostInventory ?? 0)) ? (

                            <strong className="text-[#ff5c5c]">(-)</strong>

                        ) : null}

                    </>

                ),

                endValue: formatSummaryValueOrDash(

                    inventoryChargesAndReimbursement === null

                        ? null

                        : Math.abs(Number(inventoryChargesAndReimbursement)),

                    "inventory_charges_and_reimbursement"

                ),

                defaultCollapsed: true,

                children: [

                    {

                        id: "inventory_charges",

                        label: <>Inventory Charges <strong className="text-[#ff5c5c]">(-)</strong></>,

                        midValue: formatSummaryValueOrDash(inventoryCharges, "inventory_charges"),

                    },

                    {

                        id: "lost_inventory_reimbursement",

                        label: (

                            <>

                                Reimbursement for lost Inventory

                                {plSummaryTotals?.reimbursement_lost_inventory_units

                                    ? ` - ${plSummaryTotals.reimbursement_lost_inventory_units} Units `

                                    : " "}

                                <strong className="text-green-500">(+)</strong>

                            </>

                        ),

                        midValue: formatSummaryValueOrDash(

                            reimbursementForLostInventory,

                            "reimbursement_lost_inventory_amount"

                        ),

                    },

                ],

            },

            {

                type: "section" as const,

                id: "other_fees",

                label: (

                    <>

                        Other Fees{" "}

                        {Number(otherFees ?? 0) > 0 ? (

                            <strong className="text-green-500">(+)</strong>

                        ) : Number(otherFees ?? 0) < 0 ? (

                            <strong className="text-[#ff5c5c]">(-)</strong>

                        ) : null}

                    </>

                ),

                endValue: formatRoundedSummaryValueOrDash(

                    otherFees === null ? null : Math.abs(Number(otherFees))

                ),

                defaultCollapsed: true,

                children: [

                    {

                        id: "platform_management_fees",

                        label: (

                            <>

                                Platform Management Fees{" "}

                                {Number(platformManagementFees ?? 0) !== 0 ? (

                                    <strong className="text-[#ff5c5c]">(-)</strong>

                                ) : null}

                            </>

                        ),

                        midValue: formatSummaryValueOrDash(

                            platformManagementFees,

                            "platform_management_fees"

                        ),

                    },

                    {

                        id: "others",

                        label: (

                            <>

                                Others{" "}

                                {Number(others ?? 0) > 0 ? (

                                    <strong className="text-green-500">(+)</strong>

                                ) : Number(others ?? 0) < 0 ? (

                                    <strong className="text-[#ff5c5c]">(-)</strong>

                                ) : null}

                            </>

                        ),

                        midValue: formatSummaryValueOrDash(

                            others === null ? null : Math.abs(Number(others)),

                            "other_adjustment"

                        ),

                    },

                ],

            },

            {

                type: "fixed" as const,

                id: "cm2_profit",

                label: "CM2 Profit",

                endValue: Math.round(totalRowCm2Profit).toLocaleString(),

                bold: true,

            },

            {

                type: "fixed" as const,

                id: "cm2_profit_percentage",

                label: "CM2 Profit %",

                endValue: `${formatSummaryValue(totalRowCm2Margins, "cm2_margins")}%`,

            },

            {

                type: "fixed" as const,

                id: "tacos",

                label: "TACoS (Total Advertising Cost of Sale)",

                endValue: `${formatSummaryValue(

                    tacosFromDisplayedCardsForSummary,

                    "acos"

                )}%`,

                bold: true,

            },

            {

                type: "section" as const,

                id: "net_reimbursement",

                label: "Net Reimbursement",

                endValue: formatSummaryValue(

                    reimbursementForSummary,

                    "net_reimbursement"

                ),

                bold: true,

                defaultCollapsed: true,

                children: [

                    {

                        id: "net_reimbursement_debt_payment",

                        label: (

                            <>

                                Charged <strong className="text-[#ff5c5c]">(-)</strong>

                            </>

                        ),

                        midValue: formatSummaryValue(

                            plSummaryTotals.debt_payment,

                            "debt_payment"

                        ),

                    },

                    {

                        id: "net_reimbursement_disbursement",

                        label: (

                            <>

                                Disbursement <strong className="text-green-500">(+)</strong>

                            </>

                        ),

                        midValue: formatSummaryValue(

                            plSummaryTotals.disbursement,

                            "disbursement"

                        ),

                    },

                ],

            },

            {

                type: "fixed" as const,

                id: "rv_sales",

                label: "Reimbursement vs Sales",

                endValue: `${formatSummaryValue(

                    reimbursementVsSalesPctForSummary,

                    "reimbursement_vs_sales"

                )}%`,

            },

            {

                type: "fixed" as const,

                id: "rv_cm2",

                label: "Reimbursement vs CM2 Margins",

                endValue: `${formatSummaryValue(

                    reimbursementVsCm2PctForSummary,

                    "rembursment_vs_cm2_margins"

                )}%`,

            },

        ]

        : [

            {

                type: "section" as const,

                id: "ads",

                label: <>Cost of Advertisement <strong className="text-[#ff5c5c]">(-)</strong></>,

                endValue: formatSummaryRounded(costOfAds),

                defaultCollapsed: true,

                children: [

                    {

                        id: "ads_1",

                        label: <>Visibility - Ads <strong className="text-[#ff5c5c]">(-)</strong></>,

                        midValue: formatSummaryRounded(sponsoredBrandSpend),

                    },

                    {

                        id: "ads_3",

                        label: <>Visibility - Deals, Vouchers and Reviews <strong className="text-[#ff5c5c]">(-)</strong></>,

                        midValue: formatSummaryRounded(dealVouchers),

                    },

                ],

            },

            {

                type: "section" as const,

                id: "other",

                label: "Other Transactions",

                endValue: formatSummaryRounded(platformFee),

                defaultCollapsed: true,

                children: [

                    {

                        id: "short_term_storage_fee",

                        label: <>Short Term Storage Fee <strong className="text-[#ff5c5c]">(-)</strong></>,

                        midValue: formatSummaryValue(

                            plSummaryTotals.short_term_storage_fee,

                            "short_term_storage_fee"

                        ),

                    },

                    {

                        id: "long_term_storage_fee",

                        label: <>Long Term Storage Fee <strong className="text-[#ff5c5c]">(-)</strong></>,

                        midValue: formatSummaryValue(

                            plSummaryTotals.long_term_storage_fee,

                            "long_term_storage_fee"

                        ),

                    },
                    {

                        id: "awd_storage_fee",

                        label: <>AWD Storage <strong className="text-[#ff5c5c]">(-)</strong></>,

                        midValue: formatSummaryValue(

                            plSummaryTotals.awd_storage_fee,

                            "awd_storage_fee"

                        ),

                    },

                    {

                        id: "fba_disposal",

                        label: <>FBA Disposal <strong className="text-[#ff5c5c]">(-)</strong></>,

                        midValue: formatSummaryValue(

                            plSummaryTotals.fba_disposal,

                            "fba_disposal"

                        ),

                    },

                    {

                        id: "other_3",

                        label: (

                            <>

                                Reimbursement for lost Inventory{" "}

                                <strong className="text-green-500">(+)</strong>

                            </>

                        ),

                        midValue: formatSummaryValue(lost_inventory_total, "lost_total"),

                    },

                    {

                        id: "other_misc",

                        label: <>Misc. Transactions <strong className="text-green-500">(+)</strong></>,

                        midValue: formatSummaryValue(

                            plSummaryTotals.misc_transaction,

                            "misc_transaction"

                        ),

                    },

                    {

                        id: "other_1",

                        label: <>Other Platform Fees <strong className="text-[#ff5c5c]">(-)</strong></>,

                        midValue: formatSummaryValue(otherPlatformFee, "platformfeenew"),

                    },

                ],

            },

            ...(countryName === "us" || countryName === "global"

                ? [

                    {

                        type: "fixed" as const,

                        id: "ship",

                        label: (

                            <>

                                Shipment Charges <strong className="text-[#ff5c5c]">(-)</strong>

                            </>

                        ),

                        endValue: formatSummaryValue(

                            plSummaryTotals.shipment_charges,

                            "shipment_charges"

                        ),

                    },

                ]

                : []),

            {

                type: "fixed" as const,

                id: "cm2_profit",

                label: "CM2 Profit/Loss",

                endValue: Math.round(totalRowCm2Profit).toLocaleString(),

                bold: true,

            },

            {

                type: "fixed" as const,

                id: "cm2_margins",

                label: "CM2 Margins",

                endValue: `${formatSummaryValue(totalRowCm2Margins, "cm2_margins")}%`,

            },

            {

                type: "fixed" as const,

                id: "tacos",

                label: "TACoS (Total Advertising Cost of Sale)",

                endValue: `${formatSummaryValue(

                    tacosFromDisplayedCardsForSummary,

                    "acos"

                )}%`,

                bold: true,

            },

            {

                type: "section" as const,

                id: "net_reimbursement",

                label: "Net Reimbursement",

                endValue: formatSummaryValue(

                    reimbursementForSummary,

                    "net_reimbursement"

                ),

                bold: true,

                defaultCollapsed: true,

                children: [

                    {

                        id: "net_reimbursement_debt_payment",

                        label: (

                            <>

                                Charged <strong className="text-[#ff5c5c]">(-)</strong>

                            </>

                        ),

                        midValue: formatSummaryValue(

                            plSummaryTotals.debt_payment,

                            "debt_payment"

                        ),

                    },

                    {

                        id: "net_reimbursement_disbursement",

                        label: (

                            <>

                                Disbursement <strong className="text-green-500">(+)</strong>

                            </>

                        ),

                        midValue: formatSummaryValue(

                            plSummaryTotals.disbursement,

                            "disbursement"

                        ),

                    },

                ],

            },

            {

                type: "fixed" as const,

                id: "rv_cm2",

                label: "Reimbursement vs CM2 Margins",

                endValue: `${formatSummaryValue(

                    reimbursementVsCm2PctForSummary,

                    "rembursment_vs_cm2_margins"

                )}%`,

            },

            {

                type: "fixed" as const,

                id: "rv_sales",

                label: "Reimbursement vs Sales",

                endValue: `${formatSummaryValue(

                    reimbursementVsSalesPctForSummary,

                    "reimbursement_vs_sales"

                )}%`,

            },

        ];



    return (

        <div id="pnl-mtd" className="scroll-mt-[175px] mt-2 md:mt-4 w-full rounded-xl bg-white p-4 sm:p-5 shadow-sm">

            <div className="mb-3 relative flex items-center justify-between gap-3">

                {/* LEFT: Title */}

                <div className="flex items-center gap-2">

                    <PageBreadcrumb

                        pageTitle="P&L Productwise Breakdown"

                        variant="page"

                        align="left"

                        textSize="2xl"

                    />

                    <span className="text-base sm:text-xl lg:text-lg 2xl:text-2xl text-green-500 font-semibold">

                        ({currencySymbol})

                    </span>

                </div>

                {/* CENTER: Ads loading message */}

                {adsLoading && (

                    <div className="absolute left-1/2 -translate-x-1/2 flex items-center gap-2 text-sm 2xl:text-base text-charcoal-700 font-medium">

                        <span className="inline-block h-2.5 w-2.5 rounded-full bg-charcoal-500 animate-pulse" />

                        Ads data is being fetched, please wait…

                    </div>

                )}

                {isRearrangingColumns && (
                    <div className="pointer-events-none absolute left-1/2 top-3 z-10 -translate-x-1/2 rounded-full border border-slate-200 bg-white/95 px-3 py-1 text-[11px] font-semibold text-slate-600 shadow-sm">
                        {rearrangementBadgeText}
                    </div>
                )}



                <div className="flex items-center gap-2">

                    {isRearrangingColumns ? (
                        <>
                            <button
                                type="button"
                                onClick={handleConfirmColumnPlacements}
                                disabled={isColumnPlacementBusy}
                                title={isColumnPlacementBusy ? "Updating P&L calculations" : "Apply column arrangement"}
                                aria-label={isColumnPlacementBusy ? "Updating P&L calculations" : "Apply column arrangement"}
                                className="inline-flex h-9 w-9 items-center justify-center rounded-md border border-green-500 bg-green-500 text-yellow-200 transition-all duration-200 ease-out hover:-translate-y-[2px] hover:shadow-lg active:translate-y-0 active:shadow-md disabled:cursor-wait disabled:opacity-80"
                            >
                                {isColumnPlacementBusy ? (
                                    <LoaderCircle size={18} className="animate-spin" aria-hidden="true" />
                                ) : (
                                    <Check size={18} />
                                )}
                            </button>
                            <button
                                type="button"
                                onClick={handleCancelColumnPlacements}
                                disabled={isColumnPlacementBusy}
                                title="Cancel column arrangement"
                                aria-label="Cancel column arrangement"
                                className="inline-flex h-9 w-9 items-center justify-center rounded-md border border-[#B75A5A] bg-[#B75A5A] text-yellow-200 transition-all duration-200 ease-out hover:-translate-y-[2px] hover:shadow-lg active:translate-y-0 active:shadow-md"
                            >
                                <X size={18} />
                            </button>
                        </>
                    ) : (
                        <button
                            type="button"
                            onClick={handleStartColumnRearrangement}
                            disabled={columnPlacementLoading || shouldShowDummyUi}
                            title="Rearrange columns"
                            aria-label="Rearrange columns"
                            className="inline-flex h-9 w-9 items-center justify-center rounded-md border border-gray-300 bg-white text-blue-700 transition-all duration-200 ease-out hover:-translate-y-[2px] hover:shadow-lg active:translate-y-0 active:shadow-md"
                        >
                            <ArrowLeftRight size={18} />
                        </button>
                    )}

                    {!isRearrangingColumns && (
                        <>
                            <button
                                type="button"
                                onClick={handleToggleTableExpansion}
                                title={
                                    isTableFullyExpanded
                                        ? "Collapse rows and columns"
                                        : "Expand rows and columns"
                                }
                                aria-label={
                                    isTableFullyExpanded
                                        ? "Collapse rows and columns"
                                        : "Expand rows and columns"
                                }
                                className="inline-flex h-9 w-9 items-center justify-center rounded-md border border-gray-300 bg-white text-blue-700 transition-all duration-200 ease-out hover:-translate-y-[2px] hover:shadow-lg active:translate-y-0 active:shadow-md"
                            >
                                {isTableFullyExpanded ? (
                                    <RiCollapseDiagonalFill size={18} className="font-extrabold" />
                                ) : (
                                    <RiExpandDiagonalFill size={18} className="font-extrabold" />
                                )}
                            </button>

                            <DownloadIconButton
                                onClick={handleDownloadPlProductwiseMtd}
                                aria-label="Download P&L Productwise Breakdown MTD"
                                className="transition-all duration-200 ease-out hover:-translate-y-[2px] hover:shadow-lg active:translate-y-0 active:shadow-md"
                            />
                        </>
                    )}

                </div>

            </div>

            {columnPlacementError && (
                <div role="alert" className="mb-2 text-sm text-red-600">
                    {columnPlacementError}
                </div>
            )}

            {isFocusedAction && (

                <div className="mb-3 flex flex-wrap items-center justify-between gap-3 rounded-xl border border-[#D9E7E2] bg-white px-3 py-2 shadow-xl">

                    <div className="flex min-w-0 flex-wrap items-center gap-2">

                        {/* Filters button */}

                        <button

                            type="button"

                            className="inline-flex h-8 items-center gap-1.5 rounded-md border border-[#D7E3DE] bg-white px-3 text-[11px] font-medium text-[#425E57] transition hover:bg-[#F7FBF9]"

                        >

                            <svg

                                viewBox="0 0 24 24"

                                fill="none"

                                stroke="currentColor"

                                strokeWidth="1.8"

                                strokeLinecap="round"

                                strokeLinejoin="round"

                                className="h-3.5 w-3.5"

                                aria-hidden="true"

                            >

                                <path d="M4 5h16l-6 7v5l-4 2v-7L4 5Z" />

                            </svg>

                        </button>



                        {/* Focused view pill */}

                        <div className="inline-flex h-8 items-center gap-1.5 rounded-md border border-[#E1ECE8] bg-[#F8FBFA] px-3 text-[11px] font-medium text-[#617972]">

                            <span>Focused View</span>

                            <svg

                                viewBox="0 0 20 20"

                                fill="none"

                                stroke="currentColor"

                                strokeWidth="1.7"

                                className="h-3.5 w-3.5 text-[#91AAA2]"

                                aria-hidden="true"

                            >

                                <circle cx="10" cy="10" r="6.5" />

                                <path d="M10 7v3l2 2" />

                            </svg>

                        </div>



                        {/* Selected action chip */}

                        <button

                            type="button"

                            onClick={clearActionSkuFilter}

                            className="inline-flex h-8 items-center gap-1.5 rounded-md border border-[#CFE5DD] bg-[#EAF6F1] px-3 text-[11px] font-semibold text-[#2D6256] transition hover:bg-[#E2F2EC]"

                        >

                            <span className="truncate max-w-[180px]">

                                {ACTION_FILTER_LABELS[actionItemId] ?? pnlAlertDiagnosis?.label ?? "Action Item"}

                            </span>

                            <svg

                                viewBox="0 0 20 20"

                                fill="none"

                                stroke="currentColor"

                                strokeWidth="1.8"

                                strokeLinecap="round"

                                className="h-3.5 w-3.5"

                                aria-hidden="true"

                            >

                                <path d="M6 6l8 8M14 6l-8 8" />

                            </svg>

                        </button>



                        {/* Product count text */}

                        {isActionSkuFilterActive && (
                            <span className="text-[11px] font-medium text-[#7B918B]">
                                {actionFilteredProductwiseRows.length} matching product{actionFilteredProductwiseRows.length === 1 ? "" : "s"}
                            </span>
                        )}

                    </div>



                    {/* Reset filters */}

                    <button

                        type="button"

                        onClick={clearActionSkuFilter}

                        className="inline-flex h-8 shrink-0 items-center gap-1.5 text-[11px] font-semibold text-[#4E9A84] transition hover:text-[#2F7C67]"

                    >

                        <svg

                            viewBox="0 0 24 24"

                            fill="none"

                            stroke="currentColor"

                            strokeWidth="1.9"

                            strokeLinecap="round"

                            strokeLinejoin="round"

                            className="h-3.5 w-3.5"

                            aria-hidden="true"

                        >

                            <path d="M3 12a9 9 0 1 0 3-6.7" />

                            <path d="M3 4v5h5" />

                        </svg>

                        Reset filters

                    </button>

                </div>

            )}


            {actionDiagnosis && (
                <ActionDiagnosisPanel
                    title={actionDiagnosis.title}
                    description={actionDiagnosis.description}
                    metrics={actionDiagnosis.metrics}
                    whyItMatters={actionDiagnosis.whyItMatters}
                    recommendedAction={actionDiagnosis.recommendedAction}
                    triggerRule={actionDiagnosis.triggerRule}
                    riskTitle={actionDiagnosis.riskTitle}
                    riskItems={actionDiagnosis.riskItems}
                    evidenceNote="Calculated from the affected product rows shown below; no portfolio totals are recalculated for this focused view."
                />
            )}

            {!actionDiagnosis && pnlAlertDiagnosis && <ActionDiagnosisPanel {...pnlAlertDiagnosis.overview} />}

            {!shouldShowDummyUi && loading && monthlySkuwiseRows.length === 0 ? (

                <div className="text-sm text-gray-500">Loading…</div>

            ) : actionFilteredProductwiseRows.length === 0 ? (

                <div className="text-sm text-red-600">

                    {isActionSkuFilterActive ? "No affected P&L products matched this action item." : "No P&L productwise rows available for this period."}

                </div>

            ) : (

                <div

                    className={[

                        "relative w-full max-w-full rounded-xl border border-gray-300",

                        !isActionSkuFilterActive && shouldScrollMtdProductwiseTable

                            ? "overflow-hidden"

                            : "overflow-visible",

                    ].join(" ")}

                >

                    <div className="w-full max-w-full">

                        <GroupedCollapsibleTable<any>
                            marketplace={countryName}
                            rows={actionTableRows}
                            onAnyGroupExpandedChange={setProductwiseAnyGroupExpanded}
                            tableClassName={[
                                "dashboard-pnl-table border-collapse bg-white text-[#414042] text-[12px] lg:text-[12px] min-[1700px]:text-[14px]",
                                productwiseHasExpandedGroups ? "table-fixed" : "w-full table-fixed",
                            ].join(" ")}

                            getRowKey={(row, idx) =>

                                row.isTotal

                                    ? "TOTAL"

                                    : row.isOthers

                                        ? "OTHERS"

                                        : row.sku || String(idx)

                            }

                            leftCols={SKUWISE_LEFT_COLS}

                            groups={activeProductwiseGroups}

                            singleCols={SKUWISE_SINGLE_COLS}

                            initialCollapsed={productwiseInitialCollapsed}

                            collapsedState={productwiseCollapsed}

                            onCollapsedChange={(next) => {

                                setProductwiseCollapsed(next);



                                setProductwiseAllColumnsExpanded(

                                    PRODUCTWISE_GROUP_IDS.length > 0 &&

                                    PRODUCTWISE_GROUP_IDS.every((groupId: string) => next[groupId] === false)

                                );

                            }}

                            defaultSort={plSortConfig}

                            onSortChange={setPlSortConfig}

                            showSignRowInBody

                            getSignForCol={getAdsSignForCol}

                            bodyMaxHeight={

                                !isActionSkuFilterActive && shouldScrollMtdProductwiseTable

                                    ? mtdProductwiseTableScrollHeight

                                    : undefined

                            }

                            preserveColumnTogglePosition
                            preserveColumnWidths="responsive"

                            stickyLeftBorderMode="shadow-only"

                            stickyLeftDividerMode="leading"

                            stickyLeftHorizontalBorderMode="border"

                            isTotalRow={(row) => {

                                const name = String(row?.product_name || "").trim().toLowerCase();

                                const sku = String(row?.sku || "").trim().toUpperCase();



                                return (

                                    !!row.isTotal ||

                                    sku === "GRAND_TOTAL" ||

                                    sku === "TOTAL" ||

                                    name === "grand total" ||

                                    name === "total"

                                );

                            }}



                            layout={productwiseLayout}
                            draggableGroupIds={
                                isRearrangingColumns
                                    ? [
                                        ...(activeAmazonFeesPlacement.stage === "in_net_sales" ? [] : ["marketplace_fees"]),
                                        ...(!isUsPnlSkuLayout ||
                                            (activePromotionsPlacement.stage !== "in_net_sales" && activePromotionsPlacement.stage !== "in_ads_spend")
                                            ? ["promotions"]
                                            : []),
                                    ]
                                    : []
                            }
                            draggableColKeys={
                                isRearrangingColumns &&
                                    (activePromotionsPlacement.stage === "in_ads_spend" ||
                                        (isUsPnlSkuLayout && activePromotionsPlacement.stage === "in_net_sales") ||
                                        activeAmazonFeesPlacement.stage === "in_net_sales")
                                    ? [
                                        ...(activePromotionsPlacement.stage === "in_ads_spend" ||
                                            (isUsPnlSkuLayout && activePromotionsPlacement.stage === "in_net_sales")
                                            ? ["promotional_rebates", "promotional_rebates_percentage"]
                                            : []),
                                        ...(activeAmazonFeesPlacement.stage === "in_net_sales"
                                            ? ["selling_fees", "fba_fees"]
                                            : []),
                                    ]
                                    : []
                            }
                            draggableColumnGroups={
                                isRearrangingColumns
                                    ? [
                                        ...(isUsPnlSkuLayout && activePromotionsPlacement.stage === "in_net_sales"
                                            ? [{ id: "promotions", colKeys: ["promotional_rebates", "promotional_rebates_percentage"] }]
                                            : []),
                                        ...(activeAmazonFeesPlacement.stage === "in_net_sales"
                                            ? [{ id: "amazon_fees_in_sales", colKeys: ["selling_fees", "fba_fees"] }]
                                            : []),
                                    ]
                                    : []
                            }
                            dropTargetGroupIds={
                                isRearrangingColumns
                                    ? [
                                        "quantity",
                                        "sales",
                                        ...(!isUsPnlSkuLayout ||
                                            activePromotionsPlacement.stage !== "in_net_sales"
                                            ? ["promotions"]
                                            : []),
                                        "marketplace_fees",
                                        ...(activeAmazonFeesPlacement.stage === "in_net_sales" ? ["other_transactions"] : []),
                                        "profit",
                                        "ads_spend",
                                        "cm2_profit",
                                    ]
                                    : []
                            }
                            dropTargetColKeys={
                                isRearrangingColumns
                                    ? [
                                        "asp",
                                        "gross_sales",
                                        "refund_sales",
                                        "net_sales",
                                        "promotional_rebates",
                                        "promotional_rebates_percentage",
                                        "tax",
                                        "credits",
                                        "misc_transaction",
                                        "other_transactions",
                                        "profit",
                                        "cm1_profit_per_unit",
                                        "cm1_profit_per",
                                        "product_spend",
                                        "display_spend",
                                        "ads_spend",
                                        "acos",
                                        "cm2_profit",
                                        "cm2_profit_per_unit",
                                        "cm2_profit_per",
                                    ]
                                    : []
                            }
                            onColumnDrop={handleColumnDrop}
                            onDraggingColumnChange={setActiveDragSourceKey}

                            getSortValue={(row: any, colKey: string) => {
                                const direction = plSortConfig.direction;

                                // 1. Pin Total to the absolute bottom
                                if (row.isTotal) {
                                    return direction === "desc" ? -Number.MAX_SAFE_INTEGER : Number.MAX_SAFE_INTEGER;
                                }

                                // 2. Pin Others just above Total
                                if (row.isOthers) {
                                    return direction === "desc" ? -Number.MAX_SAFE_INTEGER + 1 : Number.MAX_SAFE_INTEGER - 1;
                                }

                                // 3. Pin Discontinued above Others
                                if (isDiscontinuedSkuRow(row)) {
                                    return direction === "desc" ? -Number.MAX_SAFE_INTEGER + 2 : Number.MAX_SAFE_INTEGER - 2;
                                }

                                // 4. Normal sorting for all Active SKUs
                                const val = (row as any)[colKey];
                                return typeof val === "number" ? val : String(val || "").toLowerCase();
                            }}
                            getRowClassName={(row, index) => {
                                if (row.isTotal) return "bg-[#EFEFEF] font-semibold";

                                // Force the pink background and reddish-brown text on all td elements
                                // including sticky columns using arbitrary variants
                                if (isDiscontinuedSkuRow(row)) {
                                    return "bg-[#FFF1F2] text-[#FF5C5C] [&>td]:!bg-[#FFF1F2] [&>td]:!text-[#FF5C5C]";
                                }

                                if (row.isOthers) {
                                    return showAllMtdProductwiseRows
                                        ? "bg-white"
                                        : "bg-white cursor-pointer";
                                }
                                return index % 2 === 0 ? "bg-white" : "bg-gray-50";
                            }}
                            onRowClick={(row) => {

                                if (!showAllMtdProductwiseRows && row.isOthers) {

                                    setShowAllMtdProductwiseRows(true);

                                }

                            }}


                            getValue={(row, colKey) => {

                                if (colKey === "sno") return row.isTotal ? "" : row.sno ?? "";

                                if (colKey === "sku") {

                                    if (row.isOthers || row.isTotal) return "-";

                                    return row.sku || "-";

                                }

                                if (colKey === "quantity") {

                                    return fmtInt(toNumber((row as any).quantity));

                                }



                                if (colKey === "return_quantity") {

                                    return fmtInt(toNumber((row as any).return_quantity));

                                }



                                if (colKey === "total_quantity") {

                                    return fmtInt(

                                        toNumber(

                                            (row as any).total_quantity ??

                                            (toNumber((row as any).quantity) - toNumber((row as any).return_quantity))

                                        )

                                    );

                                }

                                if (colKey === "product_name") {
                                    if (row.isTotal) {
                                        return (
                                            <span className="inline-block w-full truncate font-semibold">
                                                Total
                                            </span>
                                        );
                                    }

                                    if (row.isOthers) {
                                        return (
                                            <span className="inline-block w-full truncate text-green-500" title="Aggregated remaining products">
                                                Others
                                            </span>
                                        );
                                    }

                                    const displayName = getSkuwiseDisplayProductName(row);
                                    const isDisc = isDiscontinuedSkuRow(row);

                                    return (
                                        <button
                                            type="button"
                                            onClick={() =>
                                                openPnlSkuDrawer({
                                                    ...row,
                                                    product_name: displayName,
                                                })
                                            }
                                            className={`flex w-full items-end justify-between gap-2 text-left ${isDisc ? "text-[#FF5C5C]" : "text-green-500"
                                                }`}
                                            title={String(displayName || "")}
                                        >
                                            <span className="min-w-0 flex-1 whitespace-normal break-words">
                                                {displayName}
                                            </span>
                                            {renderLiveNetSalesDelta({
                                                ...row,
                                                product_name: displayName,
                                                // Inject status here so the arrow color matches the row
                                                product_status: isDisc ? "Discontinued" : row.product_status
                                            })}
                                        </button>
                                    );
                                }

                                if (colKey === "quantity")

                                    return Math.round(Number(row.quantity || 0)).toLocaleString();



                                if (colKey === "asp") return formatAdsNumber(row.asp);

                                if (colKey === "net_sales") return Math.round(Number(row.net_sales || 0)).toLocaleString();



                                if (colKey === "other_transactions") {

                                    const v = Number(

                                        typeof getProductwiseOtherTransactionsTotal === "function"

                                            ? getProductwiseOtherTransactionsTotal(row)

                                            : row.other_transactions ?? row.tax_and_credits ?? 0

                                    );



                                    return Math.round(Number.isFinite(v) ? v : 0).toLocaleString();

                                }



                                if (colKey === "misc_transaction") {

                                    const v = Number((row as any)[colKey] ?? 0);

                                    const absValue = Math.abs(Number.isFinite(v) ? v : 0);

                                    return absValue > 0 && absValue < 1

                                        ? formatAdsNumber(absValue)

                                        : Math.round(absValue).toLocaleString();

                                }



                                if (colKey === "tax" || colKey === "net_taxes" || colKey === "credits" || colKey === "tax_and_credits") {

                                    const v = Number((row as any)[colKey] ?? 0);

                                    return Math.round(Math.abs(Number.isFinite(v) ? v : 0)).toLocaleString();

                                }

                                if (colKey === "cm1_profit_per") {

                                    const v = Number(row.cm1_profit_per ?? 0);

                                    return `${formatAdsNumber(Math.abs(v))}%`;

                                }



                                if (colKey === "cm1_profit_per_unit") {

                                    const v = Number(row.cm1_profit_per_unit ?? 0);

                                    return Math.round(Math.abs(v)).toLocaleString();

                                }



                                if (colKey === "cm2_profit_per") {

                                    const v = Number(row.cm2_profit_per ?? 0);

                                    return `${formatAdsNumber(v)}%`;

                                }



                                // CM2 per unit (no %)

                                if (colKey === "cm2_profit_per_unit") {

                                    const v = Number(row.cm2_profit_per_unit ?? 0);

                                    return v.toLocaleString(undefined, { minimumFractionDigits: 2, maximumFractionDigits: 2 });

                                }

                                if (colKey === "ad_type") {

                                    if (row.isOthers || row.isTotal) return "-";

                                    return formatAdType((row as any).ad_type);

                                }

                                if (

                                    colKey === "product_spend" ||

                                    colKey === "display_spend" ||

                                    colKey === "brand_spend"

                                ) {

                                    const v = Number((row as any)[colKey] ?? 0);



                                    return Math.round(Math.abs(Number.isFinite(v) ? v : 0)).toLocaleString("en-GB", {

                                        minimumFractionDigits: 0,

                                        maximumFractionDigits: 0,

                                    });

                                }



                                if (colKey === "ads_spend") {

                                    const v = Number(row.ads_spend ?? 0);



                                    return Math.round(Math.abs(Number.isFinite(v) ? v : 0)).toLocaleString("en-GB", {

                                        minimumFractionDigits: 0,

                                        maximumFractionDigits: 0,

                                    });

                                }



                                if (colKey === "ads_spend")

                                    return Math.round(Math.abs(Number(row.ads_spend || 0))).toLocaleString();

                                if (colKey === "acos") {

                                    const v = Number(row.acos ?? 0);

                                    return `${formatAdsNumber(v)}%`;

                                }

                                if (colKey === "cogs")

                                    return Math.round(Math.abs(Number(row.cogs || 0))).toLocaleString();



                                if (colKey === "fba_fees")

                                    return Math.round(Math.abs(Number(row.fba_fees || 0))).toLocaleString();



                                if (colKey === "selling_fees")

                                    return Math.round(Math.abs(Number(row.selling_fees || 0))).toLocaleString();



                                if (colKey === "amazon_fee_percentage")
                                    return fmtPct(row.amazon_fee_percentage ?? calculateAmazonFeesPercentage(row));

                                if (colKey === "marketplace_total")

                                    return Math.round(

                                        Math.abs(Number(row.fba_fees || 0)) + Math.abs(Number(row.selling_fees || 0))

                                    ).toLocaleString();

                                if (colKey === "cm2_profit")

                                    return Math.round(Number(row.cm2_profit || 0)).toLocaleString();

                                if (colKey === "profit")

                                    return Math.round(Number(row.profit || 0)).toLocaleString();

                                if (colKey === "promotional_rebates") {

                                    const v = Number((row as any)[colKey] ?? 0);



                                    return Math.round(Math.abs(Number.isFinite(v) ? v : 0)).toLocaleString("en-GB", {

                                        minimumFractionDigits: 0,

                                        maximumFractionDigits: 0,

                                    });

                                }



                                if (colKey === "promotional_rebates_percentage") {

                                    const v = Number((row as any)[colKey] ?? 0);



                                    const value = Math.abs(Number.isFinite(v) ? v : 0).toLocaleString("en-GB", {

                                        minimumFractionDigits: 2,

                                        maximumFractionDigits: 2,

                                    });



                                    return `${value}%`;

                                }

                                if (

                                    colKey === "gross_sales" ||

                                    colKey === "refund_sales" ||

                                    colKey === "net_sales_tax_and_credits" ||

                                    colKey === "net_sales"

                                ) {

                                    const v = Number((row as any)[colKey] ?? 0);



                                    return Math.round(Number.isFinite(v) ? v : 0).toLocaleString("en-GB", {

                                        minimumFractionDigits: 0,

                                        maximumFractionDigits: 0,

                                    });

                                }



                                return (row as any)[colKey] ?? "";

                            }}

                            summary={{

                                enabled: finalMonthlySkuwiseRowsForTable.length > 0,

                                rows: productwiseSummaryRows,



                                valueCols: 2,

                                boldSectionsByDefault: false,

                            }}

                        />

                    </div>

                    {isApplyingColumnPlacements && (
                        <div
                            className="absolute inset-0 z-20 flex items-center justify-center rounded-xl bg-white/70"
                            role="status"
                            aria-live="polite"
                            aria-label="Updating P&L table and recalculating values"
                        >
                            <Loader transparent />
                        </div>
                    )}

                </div>

            )}



        </div>

    );

}
