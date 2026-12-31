"use client";

import { useEffect, useState } from "react";
import { ArrowLeftRight } from "lucide-react";
import GroupedCollapsibleTable, { type ColGroup, type LeafCol } from "@/components/ui/table/GroupedCollapsibleTable";
import type { Row } from "@/components/ui/table/DataTable";
import PeriodFiltersTable, { type PeriodRangeOption, type Range as FilterRange } from "@/components/filters/PeriodFiltersTable";
import PageBreadcrumb from "@/components/common/PageBreadCrumb";
import Loader from "@/components/loader/Loader";

type Period = { type: string; anchor: string; label: string; hint: string; coverage: string };
type Filters = { type_a?: string; anchor_a?: string; type_b?: string; anchor_b?: string; sku?: string };
type Comparison = {
  period_a: Period; period_b: Period; max_month: string; currency: string; global_market: boolean;
  period_types: { value: string; label: string }[];
  products: { id: string; label: string }[];
  selected_sku: string;
  rows: {
    key: string; label: string; a: string; b: string; normalized_a?: string; normalized_b?: string;
    delta?: { value: string; direction: "up" | "down" | "flat" } | null;
    breakdown?: { key: string; label: string; a: string; b: string; normalized_a?: string; normalized_b?: string; delta?: { value: string; direction: "up" | "down" | "flat" } | null }[];
  }[];
};
const inputClass = "w-full rounded-lg border border-gray-300 bg-white px-3 py-2.5 text-sm text-gray-700 focus:outline-none focus:ring-2 focus:ring-[#5EA68E]";

function getCurrencySymbol(currency?: string) {
  const currencyCode = String(currency || "USD").toUpperCase();
  try {
    return new Intl.NumberFormat("en", { style: "currency", currency: currencyCode })
      .formatToParts(0)
      .find((part) => part.type === "currency")?.value || currencyCode;
  } catch {
    return currencyCode;
  }
}
type ComparisonTableRow = Row & {
  id: string;
  metric: string;
  a: string;
  b: string;
  normalizedA?: string;
  normalizedB?: string;
  isBreakdown?: boolean;
  canExpand?: boolean;
  expanded?: boolean;
  signText?: string;
  signClassName?: string;
  deltaValue?: string;
  deltaDirection?: string;
  metricKey?: string;
};

const lowerIsBetterMetricKeys = new Set(["fees", "selling_fees", "fba_fees", "fees_pct", "net_taxes", "ads", "product_spend", "display_spend", "acos", "promotions", "promotions_pct", "refund_sales", "returns"]);

const isZeroComparisonValue = (value: string) => {
  const numeric = Number(String(value || "").replace(/,/g, "").replace(/%/g, "").trim());
  return Number.isFinite(numeric) && numeric === 0;
};

function getMetricSign(key: string) {
  const positiveKeys = new Set(["units", "units_sold", "net_units_sold", "sales", "gross_sales", "net_sales", "net_credits", "misc_transaction", "other"]);
  const negativeKeys = new Set(["returns", "refund_sales", "tax_and_credits", "promotions", "promotional_rebates", "cogs", "fees", "fees_pct", "selling_fees", "fba_fees", "net_taxes", "ads", "product_spend", "display_spend"]);
  if (positiveKeys.has(key)) {
    return { text: "(+)" as const, className: "text-green-700" };
  }
  if (negativeKeys.has(key)) {
    return { text: "(-)" as const, className: "text-[#ff5c5c]" };
  }
  return null;
}

const PERIOD_FILTER_OPTIONS: PeriodRangeOption[] = [
  { value: "month", label: "Monthly", range: "monthly" },
  { value: "quarter", label: "Quarterly", range: "quarterly" },
  { value: "year", label: "Yearly", range: "yearly" },
  { value: "last6", label: "Last 6 Months", range: "last12months" },
  { value: "last12", label: "Last 12 Months", range: "last12months" },
  { value: "avg6", label: "Last 6 Months Avg.", range: "last12months" },
  { value: "avg12", label: "Last 12 Months Avg.", range: "last12months" },
];

function getPeriodHeader(period: Period | undefined, fallback: string) {
  if (!period) return fallback;
  if (period.type === "quarter") {
    const [year, month] = period.anchor.split("-").map(Number);
    const quarter = Math.floor(((month || 1) - 1) / 3) + 1;
    return `Q${quarter}'${String(year).slice(-2)}`;
  }
  if (["last6", "last12", "avg6", "avg12"].includes(period.type)) {
    return PERIOD_FILTER_OPTIONS.find((option) => option.value === period.type)?.label || period.label || fallback;
  }
  return period.label || fallback;
}
const MONTH_NAMES = [
  "january", "february", "march", "april", "may", "june",
  "july", "august", "september", "october", "november", "december",
];

const periodTypeToFilterRange = (type: string): FilterRange => {
  if (type === "quarter") return "quarterly";
  if (type === "year") return "yearly";
  if (["last6", "last12", "avg6", "avg12"].includes(type)) return "last12months";
  return "monthly";
};

function PeriodPicker({ label, period, types, max, disabled, onChange }: {
  label: string; period: Period; types: Comparison["period_types"]; max: string;
  disabled: boolean; onChange: (type: string, anchor: string) => void;
}) {
  const [anchorYear, anchorMonth] = period.anchor.split("-");
  const numericMonth = Number(anchorMonth) || 1;
  const selectedQuarter = `Q${Math.floor((numericMonth - 1) / 3) + 1}`;
  const rangeOptions = PERIOD_FILTER_OPTIONS.filter((option) =>
    types.some((type) => type.value === option.value)
  );

  return (
    <div className="min-w-0 flex-1 py-1">
      <label className="mb-2 block text-xs font-semibold uppercase tracking-wide text-gray-500">{label}</label>
      <PeriodFiltersTable
        range={periodTypeToFilterRange(period.type)}
        selectedMonth={MONTH_NAMES[numericMonth - 1] || MONTH_NAMES[0]}
        selectedQuarter={selectedQuarter}
        selectedYear={anchorYear}
        yearOptions={[anchorYear]}
        allowedRanges={["monthly", "quarterly", "yearly", "last12months"]}
        rangeOptions={rangeOptions}
        selectedRangeOption={period.type}
        compact
        disabled={disabled}
        stretch
        onRangeChange={() => undefined}
        onRangeOptionChange={(nextType) => {
          const nextAnchor = ["last6", "last12", "avg6", "avg12"].includes(nextType) ? max : period.anchor;
          onChange(nextType, nextAnchor);
        }}
        onMonthChange={(monthName) => {
          const month = MONTH_NAMES.indexOf(monthName.toLowerCase()) + 1;
          if (month > 0) onChange("month", `${anchorYear}-${String(month).padStart(2, "0")}`);
        }}
        onQuarterChange={(quarter) => {
          const month = (Number(quarter.replace("Q", "")) - 1) * 3 + 1;
          onChange("quarter", `${anchorYear}-${String(month).padStart(2, "0")}`);
        }}
        onYearChange={(year) => {
          const month = period.type === "year" ? 1 : period.type === "quarter" ? Math.floor((numericMonth - 1) / 3) * 3 + 1 : numericMonth;
          onChange(period.type, `${year}-${String(month).padStart(2, "0")}`);
        }}
      />

    </div>
  );
}

export default function SKUCompare({
  countryName,
  month,
  year,
  embedded = false,
  selectedSkuIdentity = "",
  tableOnly = false,
  compactLiveDrawer = false,
  liveComparisonPeriod,
  cachedComparison = null,
  fixedComparison,
}: {
  countryName: string; month: string; year: string; embedded?: boolean; selectedSkuIdentity?: string;
  tableOnly?: boolean;
  compactLiveDrawer?: boolean;
  liveComparisonPeriod?: "mtd" | "last30";
  cachedComparison?: Comparison | null;
  fixedComparison?: { type: string; anchorA: string; anchorB: string };
}) {
  const preview = month.toUpperCase() === "NA" || year.toUpperCase() === "NA";
  const fixedType = fixedComparison?.type;
  const fixedAnchorA = fixedComparison?.anchorA;
  const fixedAnchorB = fixedComparison?.anchorB;
  const [filters, setFilters] = useState<Filters>({});
  const [data, setData] = useState<Comparison | null>(cachedComparison);
  const [loading, setLoading] = useState(!(tableOnly && liveComparisonPeriod));
  const [error, setError] = useState("");
  const [retry, setRetry] = useState(0);
  const [expandedRows, setExpandedRows] = useState<Set<string>>(() => new Set());

  useEffect(() => {
    if (preview) return;
    const isLiveDrawer = tableOnly && Boolean(liveComparisonPeriod);
    if (isLiveDrawer) {
      setData(cachedComparison || null);
      setError("");
      setLoading(false);
      return;
    }
    const controller = new AbortController();
    setLoading(true);
    setError("");
    setData(null);
    async function load() {
      const token = localStorage.getItem("jwtToken");
      if (!token) throw new Error("Please sign in again.");
      const url = new URL(process.env.NEXT_PUBLIC_API_BASE_URL + "/sku-period-comparison");
      url.searchParams.set("country", countryName.toLowerCase());
      url.searchParams.set("month", month);
      url.searchParams.set("year", year);
      Object.entries(filters).forEach(([key, value]) => { if (value) url.searchParams.set(key, value); });
      if ((tableOnly || embedded) && fixedType && fixedAnchorA && fixedAnchorB) {
        url.searchParams.set("type_a", fixedType);
        url.searchParams.set("anchor_a", fixedAnchorA);
        url.searchParams.set("type_b", fixedType);
        url.searchParams.set("anchor_b", fixedAnchorB);
        if (selectedSkuIdentity) url.searchParams.set("sku", selectedSkuIdentity);
      }
      if (!tableOnly && embedded) {
        if (!selectedSkuIdentity) {
          setLoading(false);
          return;
        }
        url.searchParams.set("sku", selectedSkuIdentity);
      }
      const response = await fetch(url, {
        headers: { Authorization: "Bearer " + token },
        cache: "no-store", signal: controller.signal,
      });
      const result = await response.json();
      if (!response.ok) throw new Error(result.error || "Could not load SKU comparison.");
      if (!controller.signal.aborted) setData(result as Comparison);
    }
    load().catch((err: unknown) => {
      if (!controller.signal.aborted) setError(err instanceof Error ? err.message : "Could not load SKU comparison.");
    }).finally(() => {
      if (!controller.signal.aborted) setLoading(false);
    });
    return () => controller.abort();
  }, [countryName, month, year, filters, retry, preview, embedded, selectedSkuIdentity, tableOnly, liveComparisonPeriod, cachedComparison, fixedType, fixedAnchorA, fixedAnchorB]);

  function change(next: Filters) {
    if (!data) return;
    setLoading(true);
    setFilters({
      type_a: data.period_a.type, anchor_a: data.period_a.anchor,
      type_b: data.period_b.type, anchor_b: data.period_b.anchor,
      sku: data.selected_sku, ...next,
    });
  }

  const expandableMetrics = new Set(["units", "sales", "fees", "other", "cm1", "ads", "cm2"]);
  const tableData = tableOnly && liveComparisonPeriod ? cachedComparison : data;
  const tableRows: ComparisonTableRow[] = tableData
    ? tableData.rows.filter((row) => !compactLiveDrawer || !["promotions_pct", "other"].includes(row.key)).flatMap((row) => {
      const canExpand = !compactLiveDrawer && expandableMetrics.has(row.key) && Boolean(row.breakdown?.length);
      const expanded = canExpand && expandedRows.has(row.key);
      const parentSign = getMetricSign(row.key);
      const parent: ComparisonTableRow = {
        id: row.key, metric: row.label, metricKey: row.key, a: row.a, b: row.b,
        normalizedA: row.normalized_a, normalizedB: row.normalized_b, canExpand, expanded,
        signText: parentSign?.text, signClassName: parentSign?.className,
        deltaValue: row.delta?.value || (row.key === "display_spend" && isZeroComparisonValue(row.a) && isZeroComparisonValue(row.b) ? "0.00%" : undefined), deltaDirection: row.delta?.direction || (row.key === "display_spend" && isZeroComparisonValue(row.a) && isZeroComparisonValue(row.b) ? "flat" : undefined),
      };
      if (!canExpand || !expanded) return [parent];
      return [parent, ...(row.breakdown || []).map((detail) => ({
        id: `${row.key}:${detail.key}`, metric: detail.label, metricKey: detail.key, a: detail.a, b: detail.b,
        normalizedA: detail.normalized_a, normalizedB: detail.normalized_b,
        isBreakdown: true,
        signText: getMetricSign(detail.key)?.text,
        signClassName: getMetricSign(detail.key)?.className,
        deltaValue: detail.delta?.value || (detail.key === "display_spend" && isZeroComparisonValue(detail.a) && isZeroComparisonValue(detail.b) ? "0.00%" : undefined), deltaDirection: detail.delta?.direction || (detail.key === "display_spend" && isZeroComparisonValue(detail.a) && isZeroComparisonValue(detail.b) ? "flat" : undefined),
      }))];
    })
    : [];

  const leftCols: LeafCol<ComparisonTableRow>[] = [
    { key: "metric", label: "Metric", align: "left", width: "24%", thClassName: "!text-left", tdClassName: "!text-left" },
  ];
  const groups: ColGroup<ComparisonTableRow>[] = [
    {
      id: "period-a",
      label: getPeriodHeader(data?.period_a, "Period A"),
      expandable: false,
      collapsedCols: [{ key: "a-value", label: "Value", align: "center", width: "19%" }],
      expandedCols: [
        { key: "a-value", label: "Value", align: "center", width: "19%" },
        { key: "a-breakdown", label: `Per ${getCurrencySymbol(data?.currency)}100 Sales`, align: "center", width: "19%" },
      ],
    },
    {
      id: "period-b",
      label: getPeriodHeader(data?.period_b, "Period B"),
      expandable: false,
      collapsedCols: [{ key: "b-value", label: "Value", align: "center", width: "19%" }],
      expandedCols: [
        { key: "b-value", label: "Value", align: "center", width: "19%" },
        { key: "b-breakdown", label: `Per ${getCurrencySymbol(data?.currency)}100 Sales`, align: "center", width: "19%" },
      ],
    },
  ];

  return (
    <section className="space-y-4 text-[#414042]">
      {!embedded && !tableOnly && <div>
        <h1 className="text-xl font-semibold sm:text-2xl">SKU Compare</h1>
        <p className="mt-1 text-sm text-gray-500">Compare the same SKU across two financial periods.</p>
      </div>}
      {preview ? <div className="rounded-xl bg-white p-6 text-sm text-gray-600">Connect your marketplace and upload financial data to compare SKUs.</div> : (
        <>
          <div className={tableOnly ? "overflow-hidden bg-white" : "overflow-hidden bg-white"}>
            {!tableOnly && <div className="flex flex-wrap items-center justify-between gap-2 px-4 pt-3 pb-1">
              <PageBreadcrumb pageTitle="Unit Economics" variant="page" align="left" textSize="xl" className="mb-2" />
            </div>}
            {data && !tableOnly && <div className="space-y-2 px-4 pt-2 pb-3 sm:px-5">
              {!embedded && <div className="max-w-lg">
                <label htmlFor="sku-compare-product" className="mb-2 block text-sm font-medium">{data.global_market ? "Product" : "SKU / Product"}</label>
                <select id="sku-compare-product" className={inputClass} disabled={loading || !data.products.length} value={data.selected_sku} onChange={(e) => change({ sku: e.target.value })}>
                  {!data.products.length && <option value="">No products available</option>}
                  {data.products.map((product) => <option key={product.id} value={product.id}>{product.label}</option>)}
                </select>
              </div>}
              <div className="flex flex-col items-stretch gap-3 lg:flex-row lg:items-center">
                <PeriodPicker label="Period A" period={data.period_a} types={data.period_types} max={data.max_month} disabled={loading} onChange={(type, anchor) => change({ type_a: type, anchor_a: anchor })} />
                <button type="button" title="Swap periods" aria-label="Swap periods" disabled={loading} className="self-center lg:self-end rounded-full border border-gray-200 p-2.5 text-[#5EA68E] hover:bg-gray-50 disabled:opacity-50" onClick={() => change({ type_a: data.period_b.type, anchor_a: data.period_b.anchor, type_b: data.period_a.type, anchor_b: data.period_a.anchor })}><ArrowLeftRight size={18} /></button>
                <PeriodPicker label="Period B" period={data.period_b} types={data.period_types} max={data.max_month} disabled={loading} onChange={(type, anchor) => change({ type_b: type, anchor_b: anchor })} />
              </div>
            </div>}
            <div className={tableOnly ? "" : "px-4 pt-2 pb-4 sm:px-5"}>
              {loading ? (
                <div className="flex h-[220px] items-center justify-center"><Loader transparent label="Loading Unit Economics…" size={100} /></div>
              ) : error ? (
                <div role="alert" className="p-5 text-sm text-red-600">{error} <button className="ml-2 underline" onClick={() => setRetry((n) => n + 1)}>Retry</button></div>
              ) : tableRows.length ? (
                <div className="unit-economics-table-container w-full max-w-full overflow-hidden rounded-xl border border-gray-200 bg-white">
                <GroupedCollapsibleTable<ComparisonTableRow>
                  rows={tableRows}
                  getRowKey={(row) => row.id}
                  leftCols={leftCols}
                  groups={groups}
                  singleCols={[]}
                  layout={[{ type: "group", id: "period-a" }, { type: "group", id: "period-b" }]}
                  initialCollapsed={{ "period-a": false, "period-b": false }}
                  stickyLeftCols={false}
                  fitToContainer
                  getValue={(row, colKey) => {
                    if (colKey === "metric") {
                      const lowerIsBetter = lowerIsBetterMetricKeys.has(row.metricKey || "");
                      const deltaIsFavorable = lowerIsBetter
                        ? row.deltaDirection === "down"
                        : row.deltaDirection === "up";
                      const delta = row.deltaValue ? (
                        <span className={`ml-auto shrink-0 pl-2 text-xs font-semibold tabular-nums ${row.deltaDirection === "flat" ? "text-gray-500" : deltaIsFavorable ? "text-[#5EA68E]" : "text-[#ff5c5c]"}`}>
                          {row.deltaDirection === "up" ? "▲" : row.deltaDirection === "down" ? "▼" : "•"} {row.deltaValue}
                        </span>
                      ) : null;
                      const metricLabel = <span className={`min-w-0 ${["cm1", "cm2"].includes(row.metricKey || "") ? "font-semibold" : "font-medium"}`}>{row.metric}{row.signText && <strong className={`ml-1 ${row.signClassName || ""}`}>{row.signText}</strong>}</span>;
                      if (row.canExpand) return (
                        <button
                          type="button"
                          aria-expanded={Boolean(row.expanded)}
                          aria-label={`${row.expanded ? "Collapse" : "Expand"} ${row.metric} breakdown`}
                          className="inline-flex w-full items-center gap-2 text-left font-medium focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-[#5EA68E]"
                          onClick={() => setExpandedRows((current) => {
                            const next = new Set(current);
                            if (next.has(row.id)) next.delete(row.id);
                            else next.add(row.id);
                            return next;
                          })}
                        >
                          <span className="inline-flex h-4 min-w-4 shrink-0 items-center justify-center rounded border border-gray-400 bg-white px-1 text-xs leading-none text-[#414042]">{row.expanded ? "−" : "+"}</span>
                          {metricLabel}{delta}
                        </button>
                      );
                      return <span className={`flex w-full items-center ${row.isBreakdown ? "pl-8" : ""}`}>{metricLabel}{delta}</span>;
                    }
                    if (colKey === "a-value") return row.a;
                    if (colKey === "b-value") return row.b;
                    if (colKey === "a-breakdown") return row.normalizedA ?? <span className="text-gray-400">—</span>;
                    if (colKey === "b-breakdown") return row.normalizedB ?? <span className="text-gray-400">—</span>;
                    return null;
                  }}
                  getRowClassName={(row) => `${row.isBreakdown ? "bg-white" : row.canExpand ? "bg-gray-50" : ""} ${["cm1", "cm2"].includes(row.metricKey || "") ? "font-semibold" : ""}`}
                  tableClassName="unit-economics-grouped-table w-full max-w-full table-fixed border-collapse bg-white text-[#414042] text-[12px] lg:text-[12px] min-[1700px]:text-[14px]"
                  headerRow1ClassName="bg-[#5EA68E] text-white"
                  headerRow2ClassName="bg-[#5EA68E] text-white"
                />
                </div>
              ) : (
                <div className="p-5 text-sm text-gray-500">{tableOnly ? "No Unit Economics data available for this period." : embedded && !selectedSkuIdentity ? "Select a product from Product Search to compare its periods." : "No SKU data available for these periods."}</div>
              )}
            </div>
          </div>
        </>
      )}
    </section>
  );
}
