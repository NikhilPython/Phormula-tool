"use client";

import React, { useMemo } from "react";
import { FiEdit } from "react-icons/fi";
import { useRouter } from "next/navigation";
import { getISTYearMonth, getPrevMonthShortLabel } from "@/lib/dashboard/date";
import PageBreadcrumb from "../common/PageBreadCrumb";
import type { RegionKey, RegionMetrics } from "@/lib/dashboard/types";
import SegmentedToggle from "../ui/SegmentedToggle";

type CurrencyCode = "USD" | "GBP" | "INR" | "CAD";

type BiAlignedTotalsCard = {
  total_current_advertising: number;
  total_current_net_sales: number;
  total_current_platform_fees: number;
  total_current_profit: number;

  total_previous_advertising: number;
  total_previous_net_sales: number;
  total_previous_net_sales_full_month: number;
  total_previous_platform_fees: number;
  total_previous_profit: number;
};

type Props = {
  comparisonPeriod?: "mtd" | "last30";
  regions: Record<RegionKey, RegionMetrics>;
  value: RegionKey;
  onChange: (r: RegionKey) => void;
  hideTabs?: boolean;

  homeCurrency: CurrencyCode;
  formatHomeK: (value: number) => string;
  formatTarget: (value: number) => string;

  todayHome: number;
  mtdHome: number;
  targetHome: number;
  lastMonthTotalHome: number;
  salesTrendPct: number;
  targetTrendPct: number;

  currentReimbursement?: number;
  previousReimbursement?: number;

  biEnabled?: boolean;
  biAlignedTotals?: BiAlignedTotalsCard | null;
  lastMonthToDateHome?: number;

  currentMonthLabel?: string;
  previousMonthLabel?: string;
  currentMonthName?: string;
  currentYear?: number;
};

export default function SalesTargetStatsCard({
  comparisonPeriod = "mtd",
  regions,
  value,
  onChange,
  hideTabs,
  homeCurrency,
  formatHomeK,
  formatTarget,
  todayHome,
  mtdHome,
  targetHome,
  lastMonthTotalHome,
  salesTrendPct,
  targetTrendPct,
  currentReimbursement,
  previousReimbursement,
  biEnabled,
  biAlignedTotals,
  lastMonthToDateHome,
  currentMonthLabel,
  previousMonthLabel,
  currentMonthName,
  currentYear,
}: Props) {

  const router = useRouter();

  const fallbackYm = getISTYearMonth();

  const monthName = currentMonthName ?? fallbackYm.monthName;
  const year = currentYear ?? fallbackYm.year;

  const prevLabel = previousMonthLabel ?? getPrevMonthShortLabel();

  const monthYearLabel =
    currentMonthLabel ??
    `${new Date(`${monthName} 1, ${year}`).toLocaleString("en-US", {
      month: "short",
    })}'${String(year).slice(-2)}`;

  // 🔥 ADD THIS
  const activeRegion: RegionKey =
    regions[value]?.mtdUSD ||
      regions[value]?.targetUSD ||
      regions[value]?.lastMonthToDateUSD
      ? value
      : "Global";

  const active = regions[activeRegion];

  // ✅ define availableRegions properly (fixes availableRegions + implicit any)
  const availableRegions = useMemo<RegionKey[]>(() => {
    const list: RegionKey[] = ["Global"];
    (["UK", "US", "CA"] as RegionKey[]).forEach((key) => {
      const r = regions[key];
      if (!r) return;

      if (r.mtdUSD || r.lastMonthToDateUSD || r.lastMonthTotalUSD || r.targetUSD) {
        list.push(key);
      }
    });

    return list;
  }, [regions]);

  // const currMtd = biEnabled && biAlignedTotals
  //   ? biAlignedTotals.total_current_net_sales
  //   : mtdHome;

  // // last month MTD-to-date (same day range)
  // const prevMtd = biEnabled && biAlignedTotals
  //   ? biAlignedTotals.total_previous_net_sales
  //   : (regions[value]?.lastMonthToDateUSD ?? 0);

  // // full last month total
  // const prevFullMonth = biEnabled && biAlignedTotals
  //   ? biAlignedTotals.total_previous_net_sales_full_month
  //   : lastMonthTotalHome;

  const useRollingPeriod = comparisonPeriod === "last30";
  const currMtd = useRollingPeriod
    ? mtdHome
    : biEnabled && biAlignedTotals
      ? biAlignedTotals.total_current_net_sales
      : mtdHome || active?.mtdUSD || 0;

  const prevMtd = useRollingPeriod
    ? lastMonthToDateHome ?? 0
    : biEnabled && biAlignedTotals
      ? biAlignedTotals.total_previous_net_sales
      : lastMonthToDateHome || active?.lastMonthToDateUSD || 0;

  const prevFullMonth =
    biEnabled && biAlignedTotals
      ? biAlignedTotals.total_previous_net_sales_full_month
      : lastMonthTotalHome || active?.lastMonthTotalUSD || 0;

  const targetToUse = useRollingPeriod
    ? targetHome
    : Number(targetHome) > 0
      ? Number(targetHome)
      : Number(active?.targetUSD) > 0
        ? Number(active?.targetUSD)
        : Number(lastMonthTotalHome) > 0
          ? Number(lastMonthTotalHome)
          : Number(prevFullMonth) > 0
            ? Number(prevFullMonth)
            : 0;

  // Trend values are calculated by the backend and supplied by DashboardClient.
  const salesTrendPctToUse = Number(salesTrendPct) || 0;
  const targetTrendPctToUse = Number(targetTrendPct) || 0;


  return (
    <div className="rounded-xl border p-3 2xl:p-5 shadow-sm h-auto lg:h-full flex flex-col bg-white">

      <div className="relative flex flex-col items-center gap-2 font-bold text-charcoal-500">
        {value !== "Global" && (
          <button
            type="button"
            onClick={() => {
              const country = value.toLowerCase();
              const month = monthName.toLowerCase();
              const fullYear = String(year);

              router.push(
                `/objectives-targets/${country}/${month}/${fullYear}?tab=targets_and_objectives`
              );
            }}
            className="absolute right-0 top-0 inline-flex h-9 w-9 items-center justify-center rounded-md text-gray-700 hover:bg-gray-100"
            aria-label="Edit targets and objectives"
            title="Edit targets and objectives"
          >
            <FiEdit className="text-lg" />
          </button>
        )}

        <div className="flex items-center gap-1">
          <PageBreadcrumb
            pageTitle="Sales Metrics"
            textSize="2xl"
            variant="page"
            align="center"
          />
        </div>

        {/* {!hideTabs && (
          <SegmentedToggle<RegionKey>
            value={value}
            options={availableRegions.map((r: RegionKey) => ({ value: r }))}
            onChange={onChange}
            className="mt-1"
          />
        )} */}
      </div>

      <div className="pt-4 lg:flex-1">
        <div className="grid grid-cols-2 sm:grid-cols-3 xl:grid-cols-3 gap-3 text-sm h-auto lg:h-full">
          {[
            { title: "Today", value: formatHomeK(todayHome), helper: "\u00A0" },
            {
              title: comparisonPeriod === "last30" ? "Last 30 Days Sales" : "MTD Sales",
              value: formatHomeK(currMtd),
              helper: "\u00A0",
            },
            { title: "Target", value: formatTarget(targetToUse), helper: "\u00A0" },
            {
              title: comparisonPeriod === "last30" ? "Previous 30 days" : `${prevLabel} MTD`,
              value: formatHomeK(prevMtd),
              helper: "\u00A0",
            },
            {
              title: "Sales Trend",
              value: `${salesTrendPctToUse >= 0 ? "+" : ""}${salesTrendPctToUse.toFixed(2)}%`,
              helper: comparisonPeriod === "last30" ? "vs Previous 30 days" : `vs ${prevLabel} MTD`,
            },
            {
              title: "Target Trend",
              value: `${targetTrendPctToUse >= 0 ? "+" : ""}${targetTrendPctToUse.toFixed(2)}%`,
              helper: comparisonPeriod === "last30" ? "Last 30 days vs Target" : "MTD vs Target",
            },
          ].map((t) => (
            <div
              key={t.title}
              className="rounded-xl 2xl:p-1.5 text-center h-full flex flex-col items-center justify-start"
            >
              <div className="text-charcoal-500 whitespace-nowrap leading-none  text-[10px] 2xl:text-xs">{t.title}</div>
              <div className="mt-2 text-sm 2xl:text-lg font-semibold whitespace-nowrap leading-none">{t.value}</div>
              <div
                className={`mt-1 text-[10px] text-charcoal-500 2xl:text-xs leading-none ${t.helper === "\u00A0" ? "text-transparent select-none" : "text-charcoal-500"
                  }`}
              >
                {t.helper}
              </div>
            </div>
          ))}
        </div>
      </div>
    </div>
  );
}
