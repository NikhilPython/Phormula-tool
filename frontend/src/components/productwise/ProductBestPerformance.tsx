"use client";

import { useId, useState } from "react";
import PageBreadcrumb from "@/components/common/PageBreadCrumb";

const periods = [
  { value: "overall", label: "Overall" },
  { value: "last_12_months", label: "Last 12 months" },
  { value: "last_6_months", label: "Last 6 months" },
] as const;

type Period = (typeof periods)[number]["value"];

const metrics = [
  { key: "units", label: "Units", border: "border-[#FDD36F]" },
  { key: "net_sales", label: "Net Sales", border: "border-[#75BBDA]" },
  { key: "asp", label: "ASP", border: "border-[#B75A5A]" },
  { key: "cm1_profit", label: "CM1 Profit", border: "border-[#7B9A6D]" },
  { key: "unit_wise_profitability", label: "CM1 Profit Per Unit", border: "border-[#C49466]" },
] as const;

type Metric = (typeof metrics)[number]["key"];
type BestMonth = { month: string; year: number } & Partial<Record<Metric, number>>;
type BestPerformance = Partial<Record<Metric, BestMonth>>;

export type ProductBestPerformanceResponse = {
  best_performance?: BestPerformance | null;
  best_performance_by_period?: Record<Period, BestPerformance | null>;
};

type Props = {
  data?: ProductBestPerformanceResponse | null;
  loading: boolean;
  error?: string | null;
  formatAmount: (value: number, decimals: 0 | 2) => string;
};

export default function ProductBestPerformance({ data, loading, error, formatAmount }: Props) {
  const [period, setPeriod] = useState<Period>("overall");
  const filterId = useId();
  const best = period === "overall"
    ? data?.best_performance_by_period?.overall ?? data?.best_performance
    : data?.best_performance_by_period?.[period];

  return (
    <section>
      <div className="flex flex-wrap items-center justify-between gap-2">
        <PageBreadcrumb pageTitle="Best Performance" variant="page" align="left" textSize="xl" />
        <label htmlFor={filterId} className="sr-only">Best performance period</label>
        <select
          id={filterId}
          value={period}
          onChange={(event) => setPeriod(event.target.value as Period)}
          className="max-w-full rounded-lg border border-slate-200 bg-white px-3 py-1.5 pr-8 text-sm font-medium text-charcoal-500 focus:border-green-500 focus:outline-none focus:ring-1 focus:ring-green-500"
        >
          {periods.map(({ value, label }) => <option key={value} value={value}>{label}</option>)}
        </select>
      </div>

      <p className="mb-2 mt-1 text-xs text-charcoal-500 2xl:text-sm">
        {period === "overall"
          ? "Best month for each metric across all available history."
          : "Best month for each metric within the selected completed calendar months."}
      </p>

      <div aria-live="polite" aria-busy={loading}>
        {loading || error || !best ? (
          <div className={`rounded-lg border px-3 py-3 text-xs 2xl:text-sm ${error && !loading
            ? "border-red-100 bg-red-50 text-red-600"
            : "border-slate-200 bg-slate-50 text-charcoal-500"}`}>
            {loading
              ? "Loading best performance..."
              : error || "No monthly performance data for this period."}
          </div>
        ) : (
          <div className="grid grid-cols-2 gap-3 sm:grid-cols-3 xl:grid-cols-5">
            {metrics.map(({ key, label, border }) => {
              const result = best[key];
              const value = result?.[key];
              const decimals = key === "asp" || key === "unit_wise_profitability" ? 2 : 0;
              return (
                <div key={key} className={`flex min-h-[78px] flex-col justify-between rounded-xl border border-t-4 bg-white p-2 shadow-sm ${border}`}>
                  <span className="text-[10px] font-medium text-charcoal-500 2xl:text-xs">{label}</span>
                  <div className="mt-1 leading-tight tabular-nums">
                    <div className="text-[10px] font-medium text-charcoal-500 2xl:text-xs">
                      {result?.month ? `${result.month.slice(0, 3)}'${String(result.year).slice(-2)}` : "—"}
                    </div>
                    <div className="mt-1 break-words text-sm font-semibold text-charcoal-500 2xl:text-lg">
                      {value == null ? "—" : key === "units" ? Math.round(value).toLocaleString() : formatAmount(value, decimals)}
                    </div>
                  </div>
                </div>
              );
            })}
          </div>
        )}
      </div>
    </section>
  );
}
