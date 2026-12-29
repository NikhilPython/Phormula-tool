"use client";

import { useEffect, useState } from "react";
import { ArrowLeftRight } from "lucide-react";
import DataTable, { type ColumnDef, type Row } from "@/components/ui/table/DataTable";

type Period = { type: string; anchor: string; label: string; hint: string; coverage: string };
type Filters = { type_a?: string; anchor_a?: string; type_b?: string; anchor_b?: string; sku?: string };
type Comparison = {
  period_a: Period; period_b: Period; max_month: string; currency: string; global_market: boolean;
  period_types: { value: string; label: string }[];
  products: { id: string; label: string }[];
  selected_sku: string;
  rows: {
    key: string; label: string; a: string; b: string;
    breakdown?: { key: string; label: string; a: string; b: string }[];
  }[];
};
const inputClass = "w-full rounded-lg border border-gray-300 bg-white px-3 py-2.5 text-sm text-gray-700 focus:outline-none focus:ring-2 focus:ring-[#5EA68E]";
type ComparisonTableRow = Row & {
  id: string;
  metric: string;
  a: string;
  b: string;
  isBreakdown?: boolean;
  canExpand?: boolean;
  expanded?: boolean;
  sign?: { text: "(+)" | "(-)"; className: string } | null;
};

function getMetricSign(key: string, a: string, b: string, countryName: string) {
  if (key.startsWith("cm1_")) key = "cm1";
  if (key.startsWith("cm2_")) key = "cm2";
  const positiveKeys = new Set(["units", "units_sold", "net_units_sold", "sales", "gross_sales", "net_sales", "net_credits", "misc_transaction"]);
  const negativeKeys = new Set(["returns", "refund_sales", "tax_and_credits", "promotions", "promotional_rebates", "promotions_pct", "cogs", "fees", "fees_pct", "selling_fees", "fba_fees", "net_taxes", "ads", "product_spend", "display_spend"]);
  if (positiveKeys.has(key) || (key === "other" && ["us", "global"].includes(countryName.toLowerCase()))) {
    return { text: "(+)" as const, className: "text-green-700" };
  }
  if (negativeKeys.has(key) || key === "other") {
    return { text: "(-)" as const, className: "text-[#ff5c5c]" };
  }
  if (["cm1", "cm2"].includes(key)) {
    const values = [a, b]
      .filter((value) => value !== "—")
      .map((value) => Number(value.replace(/[^0-9.-]/g, "")))
      .filter(Number.isFinite);
    if (values.some((value) => value < 0)) return { text: "(-)" as const, className: "text-[#ff5c5c]" };
    if (values.length) return { text: "(+)" as const, className: "text-green-700" };
  }
  return null;
}

function PeriodPicker({ label, period, types, max, disabled, onChange }: {
  label: string; period: Period; types: Comparison["period_types"]; max: string;
  disabled: boolean; onChange: (type: string, anchor: string) => void;
}) {
  return (
    <div className="min-w-0 flex-1 rounded-xl border border-gray-200 p-4">
      <label htmlFor={label + "-type"} className="mb-2 block text-xs font-semibold uppercase tracking-wide text-gray-500">{label}</label>
      <div className="grid gap-2 sm:grid-cols-2">
        <select id={label + "-type"} className={inputClass} value={period.type} disabled={disabled} onChange={(e) => onChange(e.target.value, period.anchor)}>
          {types.map((type) => <option key={type.value} value={type.value}>{type.label}</option>)}
        </select>
        <input aria-label={label + " month or period anchor"} type="month" min="1901-01" max={max} className={inputClass} disabled={disabled} value={period.anchor} onChange={(e) => { if (e.target.value) onChange(period.type, e.target.value); }} />
      </div>
      <p className="mt-2 text-xs text-gray-500">{period.hint} · {period.label}</p>
    </div>
  );
}

export default function SKUCompare({ countryName, month, year, embedded = false, selectedSkuIdentity = "" }: {
  countryName: string; month: string; year: string; embedded?: boolean; selectedSkuIdentity?: string;
}) {
  const preview = month.toUpperCase() === "NA" || year.toUpperCase() === "NA";
  const [filters, setFilters] = useState<Filters>({});
  const [data, setData] = useState<Comparison | null>(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState("");
  const [retry, setRetry] = useState(0);
  const [expandedRows, setExpandedRows] = useState<Set<string>>(() => new Set());

  useEffect(() => {
    if (preview) return;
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
      if (embedded) {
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
  }, [countryName, month, year, filters, retry, preview, embedded, selectedSkuIdentity]);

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
  const tableRows: ComparisonTableRow[] = data
    ? data.rows.flatMap((row) => {
        const canExpand = expandableMetrics.has(row.key) && Boolean(row.breakdown?.length);
        const expanded = expandedRows.has(row.key);
        const parent: ComparisonTableRow = {
          id: row.key, metric: row.label, a: row.a, b: row.b, canExpand, expanded,
          sign: getMetricSign(row.key, row.a, row.b, countryName),
        };
        if (!canExpand || !expanded) return [parent];
        return [parent, ...(row.breakdown || []).map((detail) => ({
          id: `${row.key}:${detail.key}`, metric: detail.label, a: detail.a, b: detail.b,
          isBreakdown: true, sign: getMetricSign(detail.key, row.a, row.b, countryName),
        }))];
      })
    : [];

  const columns: ColumnDef<ComparisonTableRow>[] = [
    {
      key: "metric",
      header: "Metric",
      width: "36%",
      headerClassName: "!text-left",
      cellClassName: "!text-left",
      render: (row) => row.isBreakdown ? (
        <span className="pl-8 text-gray-600">
          {row.metric} {row.sign && <strong className={`ml-1 ${row.sign.className}`}>{row.sign.text}</strong>}
        </span>
      ) : row.canExpand ? (
        <button
          type="button"
          aria-expanded={Boolean(row.expanded)}
          aria-label={`${row.expanded ? "Collapse" : "Expand"} ${row.metric} breakdown`}
          className="inline-flex w-full items-center gap-2 text-left font-medium hover:text-[#4d947d] focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-[#5EA68E]"
          onClick={() => setExpandedRows((current) => {
            const next = new Set(current);
            if (next.has(row.id)) next.delete(row.id);
            else next.add(row.id);
            return next;
          })}
        >
          <span className="inline-flex h-4 min-w-4 shrink-0 items-center justify-center rounded border border-gray-400 bg-white px-1 text-xs leading-none text-[#414042]">
            {row.expanded ? "−" : "+"}
          </span>
          <span>
            {row.metric} {row.sign && <strong className={`ml-1 ${row.sign.className}`}>{row.sign.text}</strong>}
          </span>
        </button>
      ) : row.metric,
    },
    {
      key: "a",
      header: data?.period_a.label || "Period A",
      width: "32%",
      headerClassName: "!text-center",
      cellClassName: "!text-center",
    },
    {
      key: "b",
      header: data?.period_b.label || "Period B",
      width: "32%",
      headerClassName: "!text-center",
      cellClassName: "!text-center",
    },
  ];

  return (
    <section className="space-y-4 text-[#414042]">
      {!embedded && <div>
        <h1 className="text-xl font-semibold sm:text-2xl">SKU Compare</h1>
        <p className="mt-1 text-sm text-gray-500">Compare the same SKU across two financial periods.</p>
      </div>}
      {preview ? <div className="rounded-xl bg-white p-6 text-sm text-gray-600">Connect your marketplace and upload financial data to compare SKUs.</div> : (
        <>
          <div className="overflow-hidden rounded-xl border border-gray-200 bg-white">
            <div className="flex flex-wrap items-center justify-between gap-2 border-b border-gray-200 p-4">
              <h2 className="font-semibold">Period Comparison</h2>
              {data && <span className="text-sm text-gray-500">{data.currency}</span>}
            </div>
            {data && <div className="space-y-4 border-b border-gray-200 p-4 sm:p-5">
              {!embedded && <div className="max-w-lg">
                <label htmlFor="sku-compare-product" className="mb-2 block text-sm font-medium">{data.global_market ? "Product" : "SKU / Product"}</label>
                <select id="sku-compare-product" className={inputClass} disabled={loading || !data.products.length} value={data.selected_sku} onChange={(e) => change({ sku: e.target.value })}>
                  {!data.products.length && <option value="">No products available</option>}
                  {data.products.map((product) => <option key={product.id} value={product.id}>{product.label}</option>)}
                </select>
              </div>}
              <div className="flex flex-col items-stretch gap-3 lg:flex-row lg:items-center">
                <PeriodPicker label="Period A" period={data.period_a} types={data.period_types} max={data.max_month} disabled={loading} onChange={(type, anchor) => change({ type_a: type, anchor_a: anchor })} />
                <button type="button" title="Swap periods" aria-label="Swap periods" disabled={loading} className="self-center rounded-full border border-gray-200 p-2.5 text-[#5EA68E] hover:bg-gray-50 disabled:opacity-50" onClick={() => change({ type_a: data.period_b.type, anchor_a: data.period_b.anchor, type_b: data.period_a.type, anchor_b: data.period_a.anchor })}><ArrowLeftRight size={18} /></button>
                <PeriodPicker label="Period B" period={data.period_b} types={data.period_types} max={data.max_month} disabled={loading} onChange={(type, anchor) => change({ type_b: type, anchor_b: anchor })} />
              </div>
            </div>}
            <div className="p-4 sm:p-5">
              {error ? (
                <div role="alert" className="p-5 text-sm text-red-600">{error} <button className="ml-2 underline" onClick={() => setRetry((n) => n + 1)}>Retry</button></div>
              ) : (
                <DataTable<ComparisonTableRow>
                  columns={columns}
                  data={tableRows}
                  loading={loading}
                  loaderHeight={220}
                  paginate={false}
                  scrollY={false}
                  stickyHeader={false}
                  zebra
                  rowClassName={(row) => row.isBreakdown ? "bg-white text-sm" : row.canExpand ? "bg-gray-50" : ""}
                  emptyMessage={embedded && !selectedSkuIdentity ? "Select a product from Product Search to compare its periods." : "No SKU data available for these periods."}
                  className="!mx-auto !w-full !max-w-5xl !overflow-hidden !rounded-xl !border-gray-200 !shadow-none"
                  tableClassName="!w-full !min-w-[440px] tabular-nums [&_th]:!border-gray-300 [&_th]:!text-white [&_th]:!py-3 [&_td]:!border-gray-200 [&_td]:!py-3"
                />
              )}
            </div>
          </div>
        </>
      )}
    </section>
  );
}
