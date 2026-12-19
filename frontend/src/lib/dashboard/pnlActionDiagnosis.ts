import type { DashboardActionItem } from "@/components/dashboard/DashboardActionItemsTab";

const pnlActions = new Map([
    ["shipping-charges-increase", {
        label: "Shipping charges",
        whyItMatters: "Higher shipping costs reduce contribution margin and can change which shipments are economical.",
        recommendedAction: "Compare current shipping charges with the months used for the average. Check shipment volume, carrier rates and any surcharges.",
    }],
    ["storage-fees-increase", {
        label: "Storage fees",
        whyItMatters: "Higher storage fees increase the cost of holding stock and reduce the margin on slow-selling products.",
        recommendedAction: "Compare short-term and long-term storage charges. Check aged inventory to identify products contributing to the increase.",
    }],
    ["inventory-charges-increase", {
        label: "Inventory charges",
        whyItMatters: "Inventory charges and reimbursement adjustments can affect profitability and the value recovered from stock.",
        recommendedAction: "Review inventory adjustment, disposal and reimbursement entries. Match unexpected charges to the corresponding inventory events.",
    }],
    ["disbursement-increase", {
        label: "Disbursement",
        whyItMatters: "A change in Amazon payouts affects cash-flow forecasts and may reflect settlement timing or reserve adjustments.",
        recommendedAction: "Compare current payouts with the months used for the average. Review payout dates, reserve movements and adjustments.",
    }],
    ["ads-efficiency", {
        label: "Advertising efficiency",
        whyItMatters: "High TACoS means advertising is taking a larger share of net sales.",
        recommendedAction: "Review campaign spend, bids and search terms alongside net sales and CM2.",
        triggerRule: "Portfolio TACoS reaches the configured advertising threshold.",
    }],
    ["promotional-rebates", {
        label: "Promotional rebates",
        whyItMatters: "Rebates reduce the net revenue that contributes to product margin.",
        recommendedAction: "Review which active promotions account for the rebates and check their effect on CM2.",
        triggerRule: "The portfolio or an individual product reaches the configured promotional rebate threshold.",
    }],
    ["high-return-rate", {
        label: "Product returns",
        whyItMatters: "Returns reduce realized sales and can add refund and fulfillment costs.",
        recommendedAction: "Review return reasons and check the affected product listings, quality and fulfillment.",
        triggerRule: "The product return rate exceeds the configured returns threshold.",
    }],
    ["negative-profit-skus", {
        label: "CM2 margin",
        whyItMatters: "Products with low CM2 contribute less net sales toward operating costs.",
        recommendedAction: "Review price, COGS, Amazon fees, promotions and ad spend for the affected SKUs.",
        triggerRule: "A product falls below the configured minimum CM2 margin.",
    }],
]);

export function getPnlActionDiagnosis(id: string, item?: DashboardActionItem, loading = false) {
    const details = pnlActions.get(id);
    if (!details) return null;

    return {
        label: details.label,
        overview: {
            title: item?.title ?? (details.triggerRule ? details.label : `${details.label} increased`),
            description: item?.reason ?? (loading
                ? "Loading the alert details for this period."
                : "Review the alert for the selected period in the P&L."),
            metrics: item?.metrics ?? [],
            whyItMatters: details.whyItMatters,
            recommendedAction: details.recommendedAction,
            triggerRule: details.triggerRule ?? "The current month’s amount is more than 50% above the selected monthly average.",
        },
    };
}
