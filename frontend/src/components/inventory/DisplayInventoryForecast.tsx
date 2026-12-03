'use client';

import React, { useEffect, useMemo, useRef, useState } from 'react';
import useStickyTableHeaderVisibility from '@/components/ui/table/useStickyTableHeaderVisibility';
import { useHideSkuColumn } from '@/components/ui/table/skuColumnVisibility';
import { Line } from 'react-chartjs-2';
import {
  Chart as ChartJS,
  CategoryScale,
  LinearScale,
  PointElement,
  LineElement,
  Title,
  Tooltip,
  Legend,
  type ChartOptions,
} from 'chart.js';
import DownloadIconButton from "@/components/ui/button/DownloadIconButton";
import PageBreadcrumb from "../common/PageBreadCrumb";
import { exportInventoryForecastViewExcel } from "@/lib/excel/exportCurrentInventoryExcel";
import { useGetUserDataQuery } from '@/lib/api/profileApi';
import "@/lib/chartSetup";
import useSkuProductStatus from '@/lib/hooks/useSkuProductStatus';
import { RiExpandDiagonalFill, RiCollapseDiagonalFill } from "react-icons/ri";

ChartJS.register(CategoryScale, LinearScale, PointElement, LineElement, Title, Tooltip, Legend);

type YM = { y: number; m: number };

export interface DisplayInventoryForecastProps {
  countryName: string;
  month: string;
  year: string;
  data: Array<Record<string, any>>;
  isDemoMode?: boolean;
  platformLabel?: string;
  externalErrorMessage?: string | null;
}

const MONTH_ABBR = [
  'Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec',
] as const;

const FULL_MONTHS = [
  'January', 'February', 'March', 'April', 'May', 'June',
  'July', 'August', 'September', 'October', 'November', 'December',
] as const;

function parseMonthHeaderToDate(col?: string | null): YM | null {
  if (!col) return null;

  let m = col.match(/^([A-Z][a-z]{2})'\s?(\d{2})$/);
  if (m) {
    const mi = MONTH_ABBR.indexOf(m[1] as (typeof MONTH_ABBR)[number]);
    const y = 2000 + parseInt(m[2], 10);
    if (mi >= 0) return { y, m: mi };
  }

  m = col.match(/^([A-Z][a-z]+)\s+(\d{4})$/);
  if (m) {
    const mi = FULL_MONTHS.indexOf(m[1] as (typeof FULL_MONTHS)[number]);
    const y = parseInt(m[2], 10);
    if (mi >= 0) return { y, m: mi };
  }

  m = col.match(/^([A-Z][a-z]{2})\s+(\d{4})$/);
  if (m) {
    const mi = MONTH_ABBR.indexOf(m[1] as (typeof MONTH_ABBR)[number]);
    const y = parseInt(m[2], 10);
    if (mi >= 0) return { y, m: mi };
  }

  return null;
}

const compareYM = (a: YM, b: YM) => (a.y !== b.y ? a.y - b.y : a.m - b.m);

const EMPTY_FORECAST_MESSAGE =
  "At least 6 months data to be fetched in order to view inventory forecast";

const DisplayInventoryForecast: React.FC<DisplayInventoryForecastProps> = ({
  countryName,
  month,
  year,
  data,
  isDemoMode = false,
  platformLabel = "Phormula",
  externalErrorMessage = null,
}) => {
  const { data: userData } = useGetUserDataQuery();
  const hideSku = useHideSkuColumn(countryName);
  const isDiscontinuedSku = useSkuProductStatus(countryName, !isDemoMode);

  const companyName =
    (userData as any)?.companyName ||
    (userData as any)?.company_name ||
    (userData as any)?.company ||
    "";

  const brandName =
    (userData as any)?.brandName ||
    (userData as any)?.brand_name ||
    (userData as any)?.brand ||
    "";

  const [monthRange, setMonthRange] = useState<string | null>(null);
  const [showAllForecastRows, setShowAllForecastRows] = useState(false);

  const [selectedSeries, setSelectedSeries] = useState<Record<string, boolean>>({
    top1: true,
    top2: true,
    top3: true,
    top4: true,
    top5: true,
  });
  const [showToggleModal, setShowToggleModal] = useState(false);
  const chartRef = useRef<any>(null);
  const forecastHeaderScrollRef = useRef<HTMLDivElement | null>(null);
  const forecastTableBoundaryRef = useRef<HTMLDivElement | null>(null);
  const [forecastScrollbarWidth, setForecastScrollbarWidth] = useState(0);
  const demoMode = Boolean(isDemoMode);
  const forecastData = useMemo(() => (Array.isArray(data) ? data : []), [data]);

  const allKeys = useMemo<string[]>(() => {
    const s = new Set<string>();
    forecastData.forEach((r) => Object.keys(r || {}).forEach((k) => s.add(k)));
    return Array.from(s);
  }, [forecastData]);

  const monthWithYearLabel = (col: string) => {
    const p = parseMonthHeaderToDate(col);
    if (!p) return col;
    return `${MONTH_ABBR[p.m]}'${String(p.y).slice(-2)}`;
  };

  const selectedForecastStart = useMemo<YM | null>(() => {
    const fullMonthIndex = FULL_MONTHS.findIndex(
      (m) => m.toLowerCase() === String(month).toLowerCase()
    );

    if (fullMonthIndex === -1) return null;

    const yr = parseInt(String(year), 10);
    if (!Number.isFinite(yr)) return null;

    return { y: yr, m: fullMonthIndex };
  }, [month, year]);

  const monthColsSorted = useMemo(() => {
    const arr: Array<{ key: string; ym: YM }> = [];

    for (const k of allKeys) {
      const normalizedKey = String(k).replace(/\s+Sold$/i, '').trim();
      const parsed = parseMonthHeaderToDate(normalizedKey);
      if (parsed) {
        arr.push({ key: k, ym: parsed });
      }
    }

    arr.sort((a, b) => compareYM(a.ym, b.ym));
    return arr;
  }, [allKeys]);

  const totalMonthColumns = monthColsSorted.length;
  const hasMinimumMonths = totalMonthColumns >= 6;
  const hasForecastData = forecastData.length > 0;
  const hasRenderableData = hasForecastData && hasMinimumMonths;

  const inventoryForecastError = useMemo(() => {
    if (externalErrorMessage) return externalErrorMessage;
    if (!hasForecastData || !hasMinimumMonths) return EMPTY_FORECAST_MESSAGE;
    return null;
  }, [externalErrorMessage, hasForecastData, hasMinimumMonths]);

  const last3SoldOldestFirst = useMemo<string[]>(() => {
    if (!monthColsSorted.length || !hasRenderableData) return [];

    if (!selectedForecastStart) {
      return monthColsSorted.slice(0, 3).map((x) => x.key);
    }

    const actuals = monthColsSorted.filter(
      (x) => compareYM(x.ym, selectedForecastStart) < 0
    );

    return actuals.slice(-3).map((x) => x.key);
  }, [monthColsSorted, selectedForecastStart, hasRenderableData]);

  const forecast3 = useMemo<string[]>(() => {
    if (!monthColsSorted.length || !hasRenderableData) return [];

    if (!selectedForecastStart) {
      return monthColsSorted.slice(3, 6).map((x) => x.key);
    }

    const forecasts = monthColsSorted.filter(
      (x) => compareYM(x.ym, selectedForecastStart) >= 0
    );

    return forecasts.slice(0, 3).map((x) => x.key);
  }, [monthColsSorted, selectedForecastStart, hasRenderableData]);

  const soldLabels = useMemo(
    () =>
      last3SoldOldestFirst.map((k) =>
        monthWithYearLabel(String(k).replace(/\s+Sold$/i, '').trim())
      ),
    [last3SoldOldestFirst]
  );

  const addMonths = (month: string, year: string, offset: number) => {
    const monthIndex = FULL_MONTHS.findIndex(
      (m) => m.toLowerCase() === month.toLowerCase()
    );

    if (monthIndex === -1) return `Month ${offset + 1}`;

    const baseDate = new Date(Number(year), monthIndex + offset, 1);
    return `${MONTH_ABBR[baseDate.getMonth()]}'${String(baseDate.getFullYear()).slice(-2)}`;
  };

  const forecastLabels = useMemo(() => {
    const parsed = forecast3.map((k) =>
      monthWithYearLabel(String(k).replace(/\s+Sold$/i, '').trim())
    );

    return [
      parsed[0] || addMonths(month, year, 0),
      parsed[1] || addMonths(month, year, 1),
      parsed[2] || addMonths(month, year, 2),
    ];
  }, [forecast3, month, year]);

  const tableRows = useMemo(() => {
    if (!hasRenderableData) return [];

    const baseRows = forecastData
      .filter((r) => r && r.sku && r.sku !== 'Total')
      .map((r) => {
        const sold1 = Number(r[last3SoldOldestFirst[0]]) || 0;
        const sold2 = Number(r[last3SoldOldestFirst[1]]) || 0;
        const sold3 = Number(r[last3SoldOldestFirst[2]]) || 0;
        const f1 = Number(r[forecast3[0]]) || 0;
        const f2 = Number(r[forecast3[1]]) || 0;
        const f3 = Number(r[forecast3[2]]) || 0;

        const totalUnits = sold1 + sold2 + sold3 + f1 + f2 + f3;

        return {
          product: r['Product Name'] ?? '',
          sku: r['sku'] ?? '',
          sold1,
          sold2,
          sold3,
          f1,
          f2,
          f3,
          totalUnits,
        };
      })
      .sort((a, b) => {
        const aDiscontinued = isDiscontinuedSku({ sku: a.sku, product: a.product });
        const bDiscontinued = isDiscontinuedSku({ sku: b.sku, product: b.product });
        if (aDiscontinued !== bDiscontinued) return aDiscontinued ? 1 : -1;
        return b.f1 - a.f1;
      });

    const activeRows = baseRows.filter((row) => !isDiscontinuedSku({ sku: row.sku, product: row.product }));
    const discontinuedRows = baseRows.filter((row) => isDiscontinuedSku({ sku: row.sku, product: row.product }));
    const remainingRows = [...activeRows.slice(9), ...discontinuedRows];
    let rows = showAllForecastRows
      ? [...activeRows, ...discontinuedRows]
      : [...activeRows.slice(0, 9)];

    if (!showAllForecastRows && remainingRows.length > 0) {
      const othersRow = remainingRows.reduce(
        (acc, r) => ({
          product: "Others",
          sku: "-",
          sold1: acc.sold1 + r.sold1,
          sold2: acc.sold2 + r.sold2,
          sold3: acc.sold3 + r.sold3,
          f1: acc.f1 + r.f1,
          f2: acc.f2 + r.f2,
          f3: acc.f3 + r.f3,
          totalUnits:
            acc.totalUnits +
            r.sold1 +
            r.sold2 +
            r.sold3 +
            r.f1 +
            r.f2 +
            r.f3,
        }),
        {
            product: "Others",
            sku: "-",
            sold1: 0,
            sold2: 0,
            sold3: 0,
            f1: 0,
            f2: 0,
            f3: 0,
            totalUnits: 0,
        }
      );

      rows = [...activeRows.slice(0, 9), othersRow];
    } else if (!showAllForecastRows) {
      rows = [...activeRows];
    }

    return rows.map((r, idx) => ({
      sNo: idx + 1,
      isDiscontinued: !demoMode && isDiscontinuedSku({ sku: r.sku, product: r.product }),
      ...(demoMode
        ? {
          product: r.product,
          sku: r.sku,
          sold1: 0,
          sold2: 0,
          sold3: 0,
          f1: 0,
          f2: 0,
          f3: 0,
        }
        : r),
    }));
  }, [
    forecastData,
    last3SoldOldestFirst,
    forecast3,
    demoMode,
    hasRenderableData,
    showAllForecastRows,
    isDiscontinuedSku,
  ]);

  const excelTableRows = useMemo(() => {
    if (!hasRenderableData) return [];

    const rows = forecastData
      .filter((r) => r && r.sku && r.sku !== 'Total')
      .map((r) => {
        const sold1 = Number(r[last3SoldOldestFirst[0]]) || 0;
        const sold2 = Number(r[last3SoldOldestFirst[1]]) || 0;
        const sold3 = Number(r[last3SoldOldestFirst[2]]) || 0;
        const f1 = Number(r[forecast3[0]]) || 0;
        const f2 = Number(r[forecast3[1]]) || 0;
        const f3 = Number(r[forecast3[2]]) || 0;

        const totalUnits = sold1 + sold2 + sold3 + f1 + f2 + f3;

        return {
          product: r['Product Name'] ?? '',
          sku: r['sku'] ?? '',
          sold1,
          sold2,
          sold3,
          f1,
          f2,
          f3,
          totalUnits,
        };
      })
      .sort((a, b) => b.totalUnits - a.totalUnits);

    return rows.map((r, idx) => ({
      sNo: idx + 1,
      ...(demoMode
        ? {
          product: r.product,
          sku: r.sku,
          sold1: 0,
          sold2: 0,
          sold3: 0,
          f1: 0,
          f2: 0,
          f3: 0,
        }
        : {
          product: r.product,
          sku: r.sku,
          sold1: r.sold1,
          sold2: r.sold2,
          sold3: r.sold3,
          f1: r.f1,
          f2: r.f2,
          f3: r.f3,
        }),
    }));
  }, [forecastData, last3SoldOldestFirst, forecast3, demoMode, hasRenderableData]);

  const totalsRow = useMemo(() => {
    const emptyTotal = {
      label: 'Total',
      sold1: 0,
      sold2: 0,
      sold3: 0,
      f1: 0,
      f2: 0,
      f3: 0,
    };

    if (!hasRenderableData || demoMode) return emptyTotal;

    const sumCol = (key: string) => {
      if (!key) return 0;
      let total = 0;
      for (const r of forecastData) {
        if (!r || r.sku === 'Total') continue;
        const n = Number(r[key]);
        if (Number.isFinite(n)) total += n;
      }
      return Math.round(total);
    };

    return {
      label: 'Total',
      sold1: sumCol(last3SoldOldestFirst[0] || ''),
      sold2: sumCol(last3SoldOldestFirst[1] || ''),
      sold3: sumCol(last3SoldOldestFirst[2] || ''),
      f1: sumCol(forecast3[0] || ''),
      f2: sumCol(forecast3[1] || ''),
      f3: sumCol(forecast3[2] || ''),
    };
  }, [forecastData, last3SoldOldestFirst, forecast3, demoMode, hasRenderableData]);

  const chartLabels = useMemo(() => [...soldLabels, ...forecastLabels], [soldLabels, forecastLabels]);

  const valuesForRow = (r: Record<string, any>) => [
    Number(r[last3SoldOldestFirst[0]]) || 0,
    Number(r[last3SoldOldestFirst[1]]) || 0,
    Number(r[last3SoldOldestFirst[2]]) || 0,
    Number(r[forecast3[0]]) || 0,
    Number(r[forecast3[1]]) || 0,
    Number(r[forecast3[2]]) || 0,
  ];

  const top5Rows = useMemo(() => {
    if (!hasRenderableData) return [];

    return forecastData
      .filter((r) => r && r.sku && r.sku !== 'Total')
      .map((r) => {
        const vals = valuesForRow(r);
        return { row: r, vals, total: vals.reduce((a, b) => a + b, 0) };
      })
      .sort((a, b) => b.total - a.total)
      .slice(0, 5);
  }, [forecastData, last3SoldOldestFirst, forecast3, hasRenderableData]);

  const palette = ["#FDD36F", "#5EA49B", "#ED9F50", "#00627D", "#87AD12", "#C49466"];
  const forecastStartIndex = soldLabels.length;

  const datasets = useMemo(() => {
    if (!hasRenderableData) return [];

    return top5Rows
      .map((t, i) => ({
        key: `top${i + 1}`,
        label:
          (t.row["Product Name"] as string) ||
          (t.row["sku"] as string) ||
          `Product ${i + 1}`,
        data: demoMode ? chartLabels.map(() => 0) : t.vals,
        borderColor: palette[i % palette.length],
        backgroundColor: palette[i % palette.length],
        borderWidth: 2,
        tension: 0.3,
        fill: false,

        // ✅ Add these for better hover detection
        pointRadius: 3,
        pointHoverRadius: 5,
        pointHitRadius: 12,

        segment: {
          borderDash: (ctx: any) => {
            const idx = ctx?.p0DataIndex ?? 0;
            return idx >= forecastStartIndex ? [6, 6] : undefined;
          },
        },
      }))
      .filter((ds) => selectedSeries[ds.key] !== false);
  }, [top5Rows, selectedSeries, forecastStartIndex, chartLabels, demoMode, hasRenderableData]);

  const emptyChartData = useMemo(() => ({
    labels: ["Jan", "Feb", "Mar", "Apr", "May", "Jun"],
    datasets: [],
  }), []);

  const chartData = useMemo(() => {
    if (!hasRenderableData) {
      return emptyChartData;
    }

    return {
      labels: chartLabels,
      datasets,
    };
  }, [hasRenderableData, chartLabels, datasets]);

  // const chartOptions = useMemo(
  //   () => ({
  //     responsive: true,
  //     maintainAspectRatio: false,
  //     layout: { padding: { top: 0, bottom: 24 } },
  //     plugins: {
  //       legend: { display: false },
  //       tooltip: {
  //         callbacks: {
  //           label: (ctx: any) => {
  //             const val = ctx.parsed?.y ?? 0;
  //             return `${ctx.dataset.label}: ${Number(val).toLocaleString()}`;
  //           },
  //         },
  //       },
  //     },
  //     scales: {
  //       x: {
  //         title: { display: false, text: 'Months', font: { size: 12 } },
  //         ticks: { font: { size: 12 } },
  //       },
  //       y: {
  //         title: { display: true, text: 'Units', font: { size: 12 } },
  //         ticks: { font: { size: 12 } },
  //         beginAtZero: true,
  //       },
  //     },
  //   }),
  //   []
  // );

  const chartOptions = useMemo<ChartOptions<"line">>(() => ({
    responsive: true,
    maintainAspectRatio: false,
    layout: { padding: { top: 0, bottom: 24 } },

    interaction: {
      intersect: false,
      mode: "index",
    },

    plugins: {
      legend: { display: false },

      tooltip: {
        enabled: true,
        mode: "index",
        intersect: false,
        callbacks: {
          title: (tooltipItems) => {
            return tooltipItems?.[0]?.label || "";
          },
          label: (ctx) => {
            const label = ctx.dataset.label || "";
            const val = ctx.parsed?.y ?? 0;

            return `${label}: ${Math.round(Number(val)).toLocaleString()}`;
          },
        },
      },
    },

    scales: {
      x: {
        grid: {
          display: true,
          color: "#E5E7EB",
        },
        ticks: {
          color: "#6B7280",
        },
      },
      y: {
        beginAtZero: true,
        suggestedMax: 100,
        grid: {
          display: true,
          color: "#E5E7EB",
        },
        ticks: {
          color: "#6B7280",
          callback: (value) => {
            const num = Number(value);
            return Number.isFinite(num)
              ? Math.round(num).toLocaleString()
              : value;
          },
        },
        title: {
          display: true,
          text: "Units",
        },
      },
    },
  }), []);

  const forecastPlugin = {
    id: 'forecastBackground',
    beforeDraw(chart: any) {
      const { ctx, chartArea, data, scales } = chart;
      const scaleX = scales?.x;
      if (!scaleX || !data?.labels?.length) return;

      const idx = forecastStartIndex;
      if (idx >= data.labels.length) return;

      const startX = scaleX.getPixelForTick(idx);

      ctx.save();
      ctx.fillStyle = 'rgba(217,217,217,0.35)';
      ctx.fillRect(startX, chartArea.top, chartArea.right - startX, chartArea.bottom - chartArea.top);
      ctx.restore();
    },
  };

  const toggleSeries = (name: string) => {
    const selectedCount = Object.values(selectedSeries).filter(Boolean).length;
    const isChecked = !!selectedSeries[name];

    if (isChecked && selectedCount === 1) {
      setShowToggleModal(true);
      return;
    }

    setSelectedSeries((prev) => ({
      ...prev,
      [name]: !isChecked,
    }));
  };

  useEffect(() => {
    if (showToggleModal) {
      alert("At least one series must remain selected.");
      setShowToggleModal(false);
    }
  }, [showToggleModal]);

  useEffect(() => {
    if (!Array.isArray(data) || data.length === 0) return;

    const fetchMonthRange = async () => {
      try {
        const token = localStorage.getItem('jwtToken');
        if (!token) return;

        const resp = await fetch(
          `${process.env.NEXT_PUBLIC_API_BASE_URL}/api/forecast_monthrange?country=${encodeURIComponent(countryName.toLowerCase())}`,
          { method: 'GET', headers: { Authorization: `Bearer ${token}` } }
        );

        if (!resp.ok) return;
        const j = (await resp.json()) as { month_range?: string };
        setMonthRange(j.month_range ?? null);
      } catch {
        // ignore
      }
    };

    fetchMonthRange();
  }, [countryName, data]);

  const getChartPngWithWhiteBg = (): string | null => {
    const chartInstance = chartRef.current as any;
    if (!chartInstance) return null;

    const sourceCanvas: HTMLCanvasElement | undefined =
      chartInstance.canvas || chartInstance.ctx?.canvas;
    if (!sourceCanvas) return null;

    const exportCanvas = document.createElement('canvas');
    exportCanvas.width = sourceCanvas.width;
    exportCanvas.height = sourceCanvas.height;
    const ctx = exportCanvas.getContext('2d');
    if (!ctx) return null;

    ctx.fillStyle = '#ffffff';
    ctx.fillRect(0, 0, exportCanvas.width, exportCanvas.height);
    ctx.drawImage(sourceCanvas, 0, 0);

    return exportCanvas.toDataURL('image/png');
  };

  const exportPeriodLabel = useMemo(() => {
    const fullMonthIndex = FULL_MONTHS.findIndex(
      (m) => m.toLowerCase() === String(month).toLowerCase()
    );

    if (fullMonthIndex >= 0) {
      return `${MONTH_ABBR[fullMonthIndex]}'${String(year).slice(-2)}`;
    }

    return monthRange || `${month} ${year}`;
  }, [month, year, monthRange]);

  const handleDownload = async () => {
    if (!hasRenderableData) return;

    const dataUrl = getChartPngWithWhiteBg();

    await exportInventoryForecastViewExcel({
      filename: `Inventory_Forecast_View_${countryName}_${month}_${year}.xlsx`,
      countryName,
      month,
      year,
      soldLabels,
      forecastLabels,
      tableRows: excelTableRows,
      totalsRow,
      chartImageBase64: dataUrl,
      titleLine: `Amazon ${countryName.toUpperCase()} - Inventory Forecast - ${exportPeriodLabel}`,
      titleCountry: countryName.toUpperCase(),
      platformLabel,
      periodLabel: exportPeriodLabel,
      companyName,
      brandName,
    });
  };

  const EmptyTableState = () => (
    <div className="rounded-2xl border border-dashed border-slate-300 bg-slate-50 overflow-hidden min-w-225">
      <table className="w-full 2xl:text-sm text-xs text-charcoal-500">
        <thead>
          <tr className="font-normal">
            <th className="p-3 border border-slate-200 bg-green-500 text-yellow-200 font-semibold text-center">S.No</th>
            <th className="p-3 border border-slate-200 bg-green-500 text-yellow-200 font-semibold text-left">Product Name</th>
            {!hideSku && <th className="p-3 border border-slate-200 bg-green-500 text-yellow-200 font-semibold text-center">SKU</th>}
            <th className="p-3 border border-slate-200 bg-green-500 text-yellow-200 font-semibold text-center">Last 3 Months</th>
            <th className="p-3 border border-slate-200 bg-green-500 text-yellow-200 font-semibold text-center">Forecasted Months</th>
          </tr>
        </thead>
        <tbody>
          <tr className="bg-white">
            <td colSpan={hideSku ? 4 : 5} className="py-14 text-center">
              <div className="flex flex-col items-center justify-center">
                {/* <p className="text-sm font-medium text-slate-700">No table data available</p> */}
                <p className="mt-1 text-sm text-slate-500">
                  Fetch at least 6 months of data to populate this section.
                </p>
              </div>
            </td>
          </tr>
        </tbody>
      </table>
    </div>
  );

  const tableHeaderCell =
    "h-[41px] bg-[#5EA68E] text-[#F8EDCE] font-bold border-b border-r border-gray-300 px-3 py-2 text-center align-middle whitespace-nowrap";

  const tableHeaderCellNoTop =
    "h-[41px] bg-[#5EA68E] text-[#F8EDCE] font-bold border-t-0 border-b border-r border-gray-300 px-3 py-2 text-center align-middle whitespace-nowrap";

  const tableBodyCell =
    "h-[40px] border-b border-r border-[#e1e5ea] px-3 py-2 align-middle text-center min-w-0 whitespace-nowrap";

  const tableSkuCell =
    "h-[40px] border-b border-r border-[#e1e5ea] px-3 py-2 align-middle text-left min-w-0 whitespace-normal break-words";

  const tableBodyTextCell =
    "h-[40px] border-b border-r border-[#e1e5ea] px-3 py-2 align-middle text-left min-w-0 whitespace-normal break-words";

  const tableTotalCell =
    "border-b border-r border-[#e1e5ea] bg-[#D9D9D933] px-3 py-2 align-middle text-center min-w-0 whitespace-nowrap font-bold";

  const tableTotalTextCell =
    "border-b border-r border-[#e1e5ea] bg-[#D9D9D933] px-3 py-2 align-middle text-left min-w-0 whitespace-normal break-words font-bold";

  const FORECAST_VISIBLE_ROWS = 15;
  const FORECAST_ROW_HEIGHT = 40;
  const shouldScrollForecastTable =
    showAllForecastRows && tableRows.length > FORECAST_VISIBLE_ROWS;
  const forecastTableBodyMaxHeight = FORECAST_ROW_HEIGHT * FORECAST_VISIBLE_ROWS;

  const isForecastStickyHeaderVisible = useStickyTableHeaderVisibility(
    forecastHeaderScrollRef,
    forecastTableBoundaryRef,
    !shouldScrollForecastTable
  );

  useEffect(() => {
    const body = forecastTableBoundaryRef.current;

    if (!shouldScrollForecastTable || !body) {
      setForecastScrollbarWidth(0);
      return;
    }

    const measureScrollbar = () => {
      const width = body.offsetWidth - body.clientWidth;
      setForecastScrollbarWidth(width > 0 ? width : 0);
    };

    measureScrollbar();

    const resizeObserver =
      typeof ResizeObserver !== "undefined"
        ? new ResizeObserver(measureScrollbar)
        : null;

    resizeObserver?.observe(body);
    window.addEventListener("resize", measureScrollbar);

    return () => {
      resizeObserver?.disconnect();
      window.removeEventListener("resize", measureScrollbar);
    };
  }, [shouldScrollForecastTable, tableRows.length]);

  const forecastTableClassName =
    "min-w-225 w-full table-fixed border-separate border-spacing-0 text-xs text-slate-700 2xl:text-sm";

  const renderForecastColGroup = () => (
    <colgroup>
      <col style={{ width: "70px" }} />
      <col style={{ width: "200px" }} />
      {!hideSku && <col style={{ width: "220px" }} />}
      {Array.from({ length: 6 }).map((_, index) => (
        <col key={index} style={{ width: "120px" }} />
      ))}
    </colgroup>
  );

  const renderForecastHeader = () => (
    <thead>
      <tr>
        <th rowSpan={2} className={`w-17.5 ${tableHeaderCell}`}>
          S.No
        </th>
        <th rowSpan={2} className={`w-50 ${tableHeaderCell} text-left`}>
          Product Name
        </th>
        {!hideSku && (
          <th rowSpan={2} className={`w-55 ${tableHeaderCell} text-left`}>
            SKU
          </th>
        )}
        <th colSpan={3} className={tableHeaderCell}>
          Last 3 Months
        </th>
        <th colSpan={3} className={`${tableHeaderCell} border-r-0`}>
          Forecasted Months
        </th>
      </tr>
      <tr>
        {soldLabels.map((label, index) => (
          <th key={`sold-${index}`} className={`w-30 ${tableHeaderCellNoTop}`}>
            {label || ""}
          </th>
        ))}
        {forecastLabels.map((label, index) => (
          <th
            key={`forecast-${index}`}
            className={`w-30 ${tableHeaderCellNoTop} ${index === forecastLabels.length - 1 ? "border-r-0" : ""}`}
          >
            {label || ""}
          </th>
        ))}
      </tr>
    </thead>
  );

  return (
    <div>
      <div className="flex flex-col gap-6 ">
        <div className="rounded-xl border border-slate-200 bg-white shadow-sm p-3">
          <div className="flex flex-col gap-4">
            <div className="flex items-baseline gap-2">
              <PageBreadcrumb
                pageTitle={
                  <>
                    Forecasted Data
                    {/* {monthRange && (
                      <span className="text-green-500">
                       {countryName.toUpperCase()} 
                        ({monthRange})
                      </span>
                    )} */}
                  </>
                }
                variant="page"
                align="left"
                textSize="2xl"
              />
            </div>

            <div className="flex items-center justify-between w-full gap-3">
              <div className="flex flex-col leading-tight">
                <div className="flex items-baseline gap-2">
                  <PageBreadcrumb
                    pageTitle="Top 5 SKUs Inventory Trend"
                    variant="page"
                    align="left"
                    textSize="2xl"
                  />
                </div>
                <p className="text-xs 2xl:text-sm text-charcoal-500 mt-1">
                  Historical data vs forecasted trends
                </p>
              </div>

              <div className="flex items-center gap-3">
                <DownloadIconButton
                  onClick={handleDownload}
                  disabled={demoMode || !hasRenderableData}
                />
              </div>
            </div>
          </div>

          {hasRenderableData && (
            <div className="shrink-0 mt-4 md:mt-2 flex flex-wrap items-center justify-center gap-4 w-full transition-opacity duration-300">
              {top5Rows.map((t, i) => ({
                name: `top${i + 1}`,
                label:
                  (t.row["Product Name"] as string) ||
                  (t.row["sku"] as string) ||
                  `Product ${i + 1}`,
                color: palette[i % palette.length],
              })).map(({ name, label, color }) => {
                const isChecked = !!selectedSeries[name];

                return (
                  <label
                    key={name}
                    className="shrink-0 flex items-center gap-1 sm:gap-1.5 font-semibold select-none whitespace-nowrap text-[10px] 2xl:text-xs my-1 2xl:my-3 text-charcoal-500 cursor-pointer"
                  >
                    <span
                      className="flex items-center justify-center h-3 w-3 sm:h-3.5 sm:w-3.5 rounded-sm border transition"
                      style={{
                        borderColor: color,
                        backgroundColor: isChecked ? color : "white",
                      }}
                      onClick={(e) => {
                        e.stopPropagation();
                        toggleSeries(name);
                      }}
                    >
                      {isChecked && (
                        <svg viewBox="0 0 24 24" width="14" height="14" className="text-white">
                          <path
                            fill="currentColor"
                            d="M20.285 6.709a1 1 0 0 0-1.414-1.414L9 15.168l-3.879-3.88a1 1 0 0 0-1.414 1.415l4.586 4.586a1 1 0 0 0 1.414 0l10-10Z"
                          />
                        </svg>
                      )}
                    </span>

                    <span className="capitalize">{label}</span>
                  </label>
                );
              })}
            </div>
          )}

          <div className="w-full h-137.5">
            <Line
              ref={chartRef}
              data={chartData}
              options={chartOptions}
              plugins={hasRenderableData ? [forecastPlugin] : []}
            />
          </div>

          {hasRenderableData && (
            <div className="flex justify-center mt-4">
              <div className="flex flex-wrap justify-center items-center gap-6 text-xs">
                <div className="flex items-center gap-2 text-charcoal-500">
                  <span className="inline-block w-8 border-b-2 border-charcoal-500" />
                  <span className="whitespace-nowrap">Last 3 months (Actual)</span>
                </div>
                <div className="flex items-center gap-2">
                  <span className="inline-block w-8 border-b-2 border-charcoal-500 border-dashed" />
                  <span className="whitespace-nowrap">Next 3 months (Forecast)</span>
                </div>
              </div>
            </div>
          )}
        </div>

        <div className="rounded-xl border border-slate-200 bg-white shadow-sm p-3">
          <div className="flex items-center justify-between gap-3">
            <PageBreadcrumb
              pageTitle="Detailed Forecast Data (All SKUs)"
              variant="page"
              align="left"
              textSize="2xl"
            />
            {forecastData.filter((row) => row && row.sku && row.sku !== 'Total').length > 9 && (
              <button
                type="button"
                onClick={() => setShowAllForecastRows((expanded) => !expanded)}
                title={showAllForecastRows ? "Collapse rows" : "Expand all rows"}
                aria-label={showAllForecastRows ? "Collapse rows" : "Expand all rows"}
                className="inline-flex h-9 w-9 shrink-0 items-center justify-center rounded-md border border-gray-300 bg-white text-blue-700"
              >
                {showAllForecastRows ? <RiCollapseDiagonalFill size={18} /> : <RiExpandDiagonalFill size={18} />}
              </button>
            )}
          </div>

          <div className="mt-4 w-full rounded-xl">
            {hasRenderableData ? (
              <div
                className="rounded-xl border border-slate-200 bg-white shadow-sm"
              >
                <div
                  ref={forecastHeaderScrollRef}
                  className={[
                    "w-full overflow-hidden rounded-t-xl bg-white",
                    shouldScrollForecastTable ? "relative z-20" : "sticky z-50",
                  ].join(" ")}
                  style={{
                    top: shouldScrollForecastTable
                      ? undefined
                      : "var(--table-sticky-top, 0px)",
                    paddingRight:
                      shouldScrollForecastTable && forecastScrollbarWidth > 0
                        ? `${forecastScrollbarWidth}px`
                        : undefined,
                    boxSizing: "border-box",
                    visibility: isForecastStickyHeaderVisible ? "visible" : "hidden",
                  }}
                >
                  <table className={forecastTableClassName}>
                    {renderForecastColGroup()}
                    {renderForecastHeader()}
                  </table>
                </div>

                <div
                  ref={forecastTableBoundaryRef}
                  className={[
                    "w-full",
                    shouldScrollForecastTable
                      ? "overflow-auto [scrollbar-gutter:stable]"
                      : "overflow-x-auto",
                  ].join(" ")}
                  style={
                    shouldScrollForecastTable
                      ? { maxHeight: `${forecastTableBodyMaxHeight + 40}px` }
                      : undefined
                  }
                  onScroll={(event) => {
                    if (forecastHeaderScrollRef.current) {
                      forecastHeaderScrollRef.current.scrollLeft = event.currentTarget.scrollLeft;
                    }
                  }}
                >
                <table className={forecastTableClassName}>
                  {renderForecastColGroup()}
                  <tbody>
                    {tableRows.map((row, i) => {
                      const isOthersRow =
                        String(row.product || "").trim().toLowerCase() === "others";

                      return (
                        <tr
                          key={i}
                          onClick={() => {
                            if (isOthersRow && !showAllForecastRows) setShowAllForecastRows(true);
                          }}
                          className={[
                            "h-10 text-center transition-colors",
                            row.isDiscontinued
                              ? "bg-[#FFF1F2] text-[#FF5C5C] [&>td]:!bg-[#FFF1F2] [&>td]:!text-[#FF5C5C]"
                              : "bg-white",
                            isOthersRow && !showAllForecastRows ? "cursor-pointer" : "",
                          ].join(" ")}
                        >
                          <td className={tableBodyCell}>{row.sNo}</td>

                          <td className={tableBodyTextCell}>
                            <div className={`leading-snug max-w-65 text-left cursor-pointer ${row.isDiscontinued ? "text-[#FF5C5C]" : "text-green-500"}`}>
                              {row.product}
                            </div>
                          </td>

                          {!hideSku && (
                            <td className={tableSkuCell}>
                              <div className="max-w-full whitespace-normal wrap-break-word leading-snug text-left">
                                {String(row.sku)
                                  .split(",")
                                  .map((sku, index, arr) => (
                                    <React.Fragment key={`${sku}-${index}`}>
                                      {sku.trim()}
                                      {index < arr.length - 1 && ","}
                                      {index < arr.length - 1 && <br />}
                                    </React.Fragment>
                                  ))}
                              </div>
                            </td>
                          )}
                          <td className={tableBodyCell}>{row.sold1}</td>
                          <td className={tableBodyCell}>{row.sold2}</td>
                          <td className={tableBodyCell}>{row.sold3}</td>
                          <td className={tableBodyCell}>{row.f1}</td>
                          <td className={tableBodyCell}>{row.f2}</td>
                          <td className={`${tableBodyCell} border-r-0`}>{row.f3}</td>
                        </tr>
                      );
                    })}
                  </tbody>

                  <tfoot>
                    <tr
                      data-sticky-header-boundary="true"
                      className="sticky bottom-0 z-30 h-10 bg-[#D9D9D933] text-center font-bold"
                    >
                      <td className={tableTotalCell}></td>

                      <td className={tableTotalTextCell}>
                        Total
                      </td>

                      {!hideSku && <td className={tableTotalCell}></td>}

                      <td className={tableTotalCell}>
                        {totalsRow.sold1}
                      </td>

                      <td className={tableTotalCell}>
                        {totalsRow.sold2}
                      </td>

                      <td className={tableTotalCell}>
                        {totalsRow.sold3}
                      </td>

                      <td className={tableTotalCell}>
                        {totalsRow.f1}
                      </td>

                      <td className={tableTotalCell}>
                        {totalsRow.f2}
                      </td>

                      <td className={`${tableTotalCell} border-r-0`}>
                        {totalsRow.f3}
                      </td>
                    </tr>
                  </tfoot>
                </table>
                </div>
              </div>
            ) : (
              <EmptyTableState />
            )}
          </div>
        </div>
      </div>
    </div>
  );
};

export default DisplayInventoryForecast;
