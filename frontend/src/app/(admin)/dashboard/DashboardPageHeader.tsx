"use client";

import React from "react";
import PageBreadcrumb from "@/components/common/PageBreadCrumb";
import SegmentedToggle from "@/components/ui/SegmentedToggle";
import { AiButton } from "@/components/ui/button/AiButton";
import { ArrowLeft } from "lucide-react";

type DashboardPageHeaderProps<TTab extends string = string> = {
    brandName: React.ReactNode;
    countryName: string;
    formattedMonthYear: string;
    handleHardRefresh?: () => void;
    pageLoading: boolean;
    refreshDisabled?: boolean;
    lastRefreshAt: string | number | Date | null | undefined;
    lastUpdatedTimeText: string;
    activeDateRegion: string;
    formatUSTime12hr: (timestamp: string | number | Date | null | undefined) => string;
    formatLastUpdatedDateTime: (
        timestamp: string | number | Date | null | undefined,
        timeZone: string
    ) => string;
    formatUKTime12hr: (timestamp: string | number | Date | null | undefined) => string;
    activeTab: TTab;
    TOP_TABS: { id: TTab; label: string }[];
    shouldScrollTabTopRef: React.MutableRefObject<boolean>;
    setActiveTab: (tab: TTab) => void;
    syncTabToHash: (tab: TTab) => void;
    showTabs?: boolean;
    onBackToOverview?: () => void;
    comparisonPeriod?: "mtd" | "last30";
    onComparisonPeriodChange?: (period: "mtd" | "last30") => void;
    comparisonPeriodLoading?: boolean;
};

type Period = "mtd" | "last30";

const PERIOD_OPTIONS: { value: Period; label: string }[] = [
    { value: "mtd", label: "MTD" },
    { value: "last30", label: "Last 30 days" },
];

export default function DashboardPageHeader<TTab extends string = string>({
    brandName,
    countryName,
    formattedMonthYear,
    handleHardRefresh,
    pageLoading,
    refreshDisabled = false,
    lastRefreshAt,
    lastUpdatedTimeText,
    activeDateRegion,
    formatUSTime12hr,
    formatLastUpdatedDateTime,
    formatUKTime12hr,
    activeTab,
    TOP_TABS,
    shouldScrollTabTopRef,
    setActiveTab,
    syncTabToHash,
    showTabs = true,
    onBackToOverview,
    comparisonPeriod = "mtd",
    onComparisonPeriodChange,
    comparisonPeriodLoading = false,
}: DashboardPageHeaderProps<TTab>) {
    const stickyHeaderRef = React.useRef<HTMLDivElement | null>(null);

    React.useEffect(() => {
        const header = stickyHeaderRef.current;
        if (!header) return;

        const updateTableStickyTop = () => {
            document.documentElement.style.setProperty(
                "--table-sticky-top",
                `${header.getBoundingClientRect().height}px`
            );
        };

        updateTableStickyTop();
        const resizeObserver = new ResizeObserver(updateTableStickyTop);
        resizeObserver.observe(header);

        return () => {
            resizeObserver.disconnect();
            document.documentElement.style.removeProperty("--table-sticky-top");
        };
    }, []);

    return (
        <div ref={stickyHeaderRef} className="sticky top-0 z-40 bg-[#F7F7F7]">
            <div className="bg-[#F7F7F7]">
                <div className="flex flex-col items-start gap-2 lg:flex-row lg:items-center lg:justify-between">

                    {/* LEFT SIDE */}
                    <div className="flex w-full min-w-0 flex-col leading-tight lg:w-auto">
                        <p className="mb-1 truncate text-xs text-charcoal-500 sm:text-sm 2xl:text-lg">
                            Let&apos;s get started,{" "}
                            <span className="text-green-500">{brandName}!</span>
                        </p>

                        <div className="flex w-full flex-wrap items-center gap-1 lg:w-auto">
                            <PageBreadcrumb
                                pageTitle="Sales Dashboard - Amazon"
                                variant="page"
                                textSize="2xl"
                            />

                            <span className="text-base font-bold text-green-500 sm:text-xl lg:text-lg 2xl:text-2xl">
                                {countryName === "global"
                                    ? "Global"
                                    : countryName.toUpperCase()}
                            </span>

                            <span className="text-base font-bold text-green-500 sm:text-xl lg:text-lg 2xl:text-2xl">
                                - {formattedMonthYear}
                            </span>
                        </div>
                    </div>

                    {/* RIGHT SIDE */}
                    {(handleHardRefresh || lastRefreshAt != null) && (
                        <div className="flex w-full flex-wrap items-center justify-between gap-2 lg:w-auto lg:flex-col lg:items-end lg:justify-start lg:gap-1">
                            {handleHardRefresh && (
                                <AiButton
                                    onClick={handleHardRefresh}
                                    disabled={pageLoading || refreshDisabled}
                                    className={`shrink-0 rounded-md shadow-sm
                        px-2 py-1 text-[10px]
                        sm:px-3 sm:py-1.5 sm:text-xs
                        2xl:text-sm
                        ${pageLoading || refreshDisabled
                                            ? "cursor-not-allowed border-gray-200 bg-gray-100 text-gray-400"
                                            : "border-gray-300 bg-white hover:bg-gray-50"
                                        }`}
                                >
                                    {pageLoading ? "Refreshing…" : "Refresh"}
                                </AiButton>
                            )}

                            {lastRefreshAt != null && (
                                <span className="whitespace-nowrap text-xs text-gray-500 2xl:text-sm">
                                    Last Updated at{" "}
                                    {lastUpdatedTimeText ||
                                        (activeDateRegion === "US"
                                            ? formatUSTime12hr(lastRefreshAt)
                                            : activeDateRegion === "CA"
                                                ? formatLastUpdatedDateTime(
                                                    lastRefreshAt,
                                                    "America/Toronto"
                                                )
                                                : formatUKTime12hr(lastRefreshAt))}
                                </span>
                            )}
                        </div>
                    )}
                </div>
            </div>

            {showTabs && (
                <div className="border-b border-gray-200 bg-[#F7F7F7] py-2">
                    <div className="flex flex-wrap items-center gap-x-3 gap-y-2 lg:flex-nowrap">

                        {/* TABS: flexible, scrolls horizontally if space runs out */}
                        <div className="order-1 min-w-0 basis-full overflow-x-auto lg:basis-0 lg:flex-1">
                            <SegmentedToggle<TTab>
                                value={activeTab}
                                options={TOP_TABS.map((t) => ({ value: t.id, label: t.label }))}
                                onChange={(tab) => {
                                    shouldScrollTabTopRef.current = true;
                                    setActiveTab(tab);
                                    syncTabToHash(tab);
                                }}
                                className="w-full"
                                compact
                                textSizeClass="text-[10px] sm:text-xs 2xl:text-sm"
                            />
                        </div>

                        {/* PERIOD TOGGLE: fixed width, divider on desktop */}
                        {onComparisonPeriodChange && activeTab !== "inventory" && activeTab !== "reviews" && (
                            <div className="order-2 flex shrink-0 items-center gap-3 lg:self-stretch">
                                <span
                                    aria-hidden="true"
                                    className="hidden w-px self-stretch bg-gray-300 lg:block"
                                />
                                <SegmentedToggle<Period>
                                    value={comparisonPeriod}
                                    options={PERIOD_OPTIONS}
                                    onChange={onComparisonPeriodChange}
                                    disabled={comparisonPeriodLoading}
                                    compact
                                    textSizeClass="text-[10px] sm:text-xs 2xl:text-sm"
                                />
                            </div>
                        )}

                        {/* BACK: far right */}
                        {onBackToOverview && (
                            <button
                                type="button"
                                onClick={onBackToOverview}
                                title="Back to overview"
                                aria-label="Back to overview"
                                className="order-3 ml-auto inline-flex shrink-0 items-center gap-2 rounded-lg bg-[#37455F]
                        px-3 py-2 text-[10px] font-semibold text-[#F8EDCE] shadow-sm transition
                        hover:bg-[#2F3B52] focus:outline-none focus:ring-2 focus:ring-[#5EA68E]
                        focus:ring-offset-2 sm:text-sm lg:ml-0"
                            >
                                <ArrowLeft size={15} />
                                <span className="hidden xl:inline">Back to overview</span>
                                <span className="xl:hidden">Overview</span>
                            </button>
                        )}
                    </div>
                </div>
            )}
        </div>
    );
}
