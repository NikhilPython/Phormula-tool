"use client";

import React, { useEffect, useLayoutEffect, useMemo, useRef, useState } from "react";
import { useHideSkuColumn, filterSkuColumns } from "./skuColumnVisibility";
import { FaArrowDownLong } from "react-icons/fa6";
import { LuArrowUpDown } from "react-icons/lu";
import useStickyTableHeaderVisibility from "./useStickyTableHeaderVisibility";

/* ---------------- Types ---------------- */

export type Align = "left" | "center" | "right";

export type LeafCol<RowT> = {
  key: string;
  label: React.ReactNode;
  excelLabel?: string;
  align?: Align;
  width?: number | string;
  wideMinWidth?: number;
  tooltip?: React.ReactNode;
  info?: React.ReactNode;
  thClassName?: string;
  tdClassName?: string;
  noWrap?: boolean;

  sortable?: boolean;
};

export type ColGroup<RowT> = {
  id: string;
  label: React.ReactNode;
  info?: React.ReactNode;
  headerClassName?: string;

  expandable?: boolean;

  collapsedCols: LeafCol<RowT>[];
  expandedCols: LeafCol<RowT>[];
};

type LayoutItem<RowT> =
  | { type: "group"; id: string }
  | { type: "single"; key: string };

type Props<RowT> = {
  rows: RowT[];
  getRowKey?: (row: RowT, index: number) => string | number;
  onAnyGroupExpandedChange?: (expanded: boolean) => void;
  marketplace?: string;
  leftCols: LeafCol<RowT>[];
  groups: ColGroup<RowT>[];
  singleCols: LeafCol<RowT>[];
  layout?: LayoutItem<RowT>[];
  initialCollapsed?: Record<string, boolean>;
  onVisibleColCountChange?: (n: number) => void;
  getValue: (row: RowT, colKey: string, rowIndex: number) => React.ReactNode;
  getRowClassName?: (row: RowT, index: number) => string;
  onRowClick?: (
    row: RowT,
    rowIndex: number,
    event: React.MouseEvent<HTMLTableRowElement>
  ) => void;
  showSignRowInBody?: boolean;
  getSignForCol?: (colKey: string) => { text: string; className?: string } | null;
  toggleGroupByColKey?: Record<string, string>;
  tableClassName?: string;
  headerRow1ClassName?: string;
  headerRow2ClassName?: string;
  summary?: SummaryBlock<RowT>;

  getSortValue?: (row: RowT, colKey: string) => string | number | null | undefined;
  isTotalRow?: (row: RowT) => boolean;
  defaultSort?: {
    key: string;
    direction: "asc" | "desc";
  };
  bodyMaxHeight?: number;
  scrollViewportHeight?: number;
  collapsedState?: Record<string, boolean>;
  onCollapsedChange?: (next: Record<string, boolean>) => void;
  preserveColumnTogglePosition?: boolean;
  preserveColumnWidths?: boolean | "responsive";
  fitToContainer?: boolean;
  stickyLeftCols?: boolean;
  hideStickyLeftColsWhileScrolling?: boolean;
  stickyLeftBorderMode?: "transparent" | "shadow-only";
  stickyLeftDividerMode?: "trailing" | "leading";
  stickyLeftHorizontalBorderMode?: "shadow" | "border";
  stickyLeftWidthMode?: "fallback" | "declared";
  showStickyLeftOuterBorder?: boolean;
  getGroupToggleCollapsedState?: (
    groupId: string,
    defaultIsCollapsed: boolean
  ) => boolean;

  onSortChange?: (sort: { key: string; direction: "asc" | "desc" }) => void;
  draggableGroupIds?: string[];
  draggableColKeys?: string[];
  draggableColumnGroups?: { id: string; colKeys: string[] }[];
  dropTargetGroupIds?: string[];
  dropTargetColKeys?: string[];
  onDraggingColumnChange?: (sourceKey: string | null) => void;
  onColumnDrop?: (
    sourceKey: string,
    targetKey: string,
    side: "before" | "after"
  ) => boolean | void;
};

export type SummaryRow<RowT> = {
  id: string;
  label: React.ReactNode;
  midValue?: React.ReactNode;
  endValue?: React.ReactNode;
  labelAlign?: Align;
  bold?: boolean;
};

export type SummarySection<RowT> = {
  id: string;
  label: React.ReactNode;
  endValue: React.ReactNode;
  children: SummaryRow<RowT>[];
  defaultCollapsed?: boolean;
  bold?: boolean;
};

export type SummaryFixedItem<RowT> = SummaryRow<RowT> & {
  type: "fixed";
};

export type SummarySectionItem<RowT> = SummarySection<RowT> & {
  type: "section";
};

export type SummaryOrderedItem<RowT> =
  | SummaryFixedItem<RowT>
  | SummarySectionItem<RowT>;

export type SummaryBlock<RowT> = {
  enabled?: boolean;

  // old support
  sections?: SummarySection<RowT>[];
  fixedRows?: SummaryRow<RowT>[];

  // new ordered support
  rows?: SummaryOrderedItem<RowT>[];

  valueCols?: 2;
  boldSectionsByDefault?: boolean;
};

/* ---------------- Utils ---------------- */

const alignClass = (align?: Align) =>
  align === "left" ? "text-left" : align === "right" ? "text-right" : "text-center";

/* ---------------- Component ---------------- */

export default function GroupedCollapsibleTable<RowT>({
  rows,
  getRowKey,
  onAnyGroupExpandedChange,
  marketplace,
  leftCols: allLeftCols,
  groups: allGroups,
  singleCols: allSingleCols,
  layout,
  initialCollapsed,
  collapsedState,
  onCollapsedChange,
  preserveColumnTogglePosition = false,
  getValue,
  getRowClassName,
  onRowClick,
  showSignRowInBody = false,
  getSignForCol,
  toggleGroupByColKey,
  onVisibleColCountChange,
  tableClassName = "w-full table-fixed border-separate border-spacing-0 bg-white text-[#414042] text-[12px] lg:text-[12px] min-[1700px]:text-[14px]",
  headerRow1ClassName = "bg-[#5EA68E] text-[#f8edcf]",
  headerRow2ClassName = "bg-[#5EA68E] text-[#f8edcf]",
  summary,
  getSortValue,
  isTotalRow,
  defaultSort,
  onSortChange,
  bodyMaxHeight,
  scrollViewportHeight,
  preserveColumnWidths = false,
  fitToContainer = false,
  stickyLeftCols = true,
  hideStickyLeftColsWhileScrolling = true,
  stickyLeftBorderMode = "shadow-only",
  stickyLeftDividerMode: _stickyLeftDividerMode = "trailing",
  stickyLeftHorizontalBorderMode: _stickyLeftHorizontalBorderMode = "border",
  stickyLeftWidthMode = "fallback",
  showStickyLeftOuterBorder = false,
  getGroupToggleCollapsedState,
  draggableGroupIds = [],
  draggableColKeys = [],
  draggableColumnGroups = [],
  dropTargetGroupIds = [],
  dropTargetColKeys = [],
  onDraggingColumnChange,
  onColumnDrop,

}: Props<RowT>) {
  const hideSku = useHideSkuColumn(marketplace);
  const leftCols = useMemo(() => filterSkuColumns(allLeftCols, hideSku), [allLeftCols, hideSku]);
  const singleCols = useMemo(() => filterSkuColumns(allSingleCols, hideSku), [allSingleCols, hideSku]);
  const groups = useMemo(() => hideSku ? allGroups.map((group) => ({
    ...group,
    collapsedCols: filterSkuColumns(group.collapsedCols, true),
    expandedCols: filterSkuColumns(group.expandedCols, true),
  })) : allGroups, [allGroups, hideSku]);

  /* ---------------- State ---------------- */

  const buildDefaultCollapsed = () => {
    const base: Record<string, boolean> = {};

    groups.forEach((g) => {
      base[g.id] = true;
    });

    return {
      ...base,
      ...(initialCollapsed || {}),
    };
  };

  const [internalCollapsed, setInternalCollapsed] = useState<Record<string, boolean>>(
    buildDefaultCollapsed
  );
  const [draggingColumnKey, setDraggingColumnKey] = useState<string | null>(null);
  const [draggingSourceColumnKey, setDraggingSourceColumnKey] = useState<string | null>(null);

  const collapsed = collapsedState ?? internalCollapsed;

  const updateCollapsed = (
    updater:
      | Record<string, boolean>
      | ((prev: Record<string, boolean>) => Record<string, boolean>)
  ) => {
    const next =
      typeof updater === "function"
        ? updater(collapsed)
        : updater;

    if (!collapsedState) {
      setInternalCollapsed(next);
    }

    onCollapsedChange?.(next);
  };

  const getDragSourceKey = (key: string) =>
    draggableColumnGroups.find((group) => group.colKeys.includes(key))?.id ?? key;
  const nonInteractiveDragKeys = new Set(["cogs", "cost_of_unit_sold"]);
  const canDragColumn = (key: string) =>
    !nonInteractiveDragKeys.has(key) && (
      draggableGroupIds.includes(key) ||
      draggableColKeys.includes(key) ||
      draggableColumnGroups.some(
        (group) => group.id === key || group.colKeys.includes(key)
      )
    );
  const promotionDragKeys = new Set([
    "promotions",
    "promotions_breakdown",
    "promotional_rebates",
    "promotional_rebates_percentage",
  ]);
  const amazonFeesDragKeys = new Set([
    "marketplace_fees",
    "amazon_breakdown",
    "amazon_fees_in_sales",
    "selling_fees",
    "fba_fees",
    "marketplace_total",
    "amazon_fee",
  ]);
  const salesTargetKeys = new Set([
    "sales",
    "net_sales",
    "gross_sales",
    "product_sales",
    "refund_sales",
    "tex_and_credits",
    "net_sales_tax_and_credits",
    "promotional_rebates",
    "promotional_rebates_percentage",
  ]);
  const adsTargetKeys = new Set([
    "ads_spend_breakdown",
    "ads_spend",
    "product_spend",
    "display_spend",
    "brand_spend",
  ]);
  const dragContextExemptKeys = new Set(["sno", "product_name", "sku"]);
  const isPromotionDraggedFromAds = () => {
    if (
      !draggingSourceColumnKey ||
      !promotionDragKeys.has(draggingSourceColumnKey)
    ) {
      return false;
    }
    return Boolean(
      groups
        .find((group) => ["ads_spend", "ads_spend_breakdown"].includes(group.id))
        ?.expandedCols.some((column) => column.key === draggingSourceColumnKey)
    );
  };
  const canDropOnColumn = (key: string) => {
    // When Amazon Fees are embedded in Sales, any drop outside Sales is a
    // separation gesture. The parent snaps the group back to its fixed slot.
    if (draggingColumnKey === "amazon_fees_in_sales") {
      return (
        !dragContextExemptKeys.has(key) &&
        !salesTargetKeys.has(key) &&
        !amazonFeesDragKeys.has(key)
      );
    }
    // Promotions embedded in Ads Spend return to their standard Sales
    // placement when dropped anywhere outside Ads Spend.
    if (isPromotionDraggedFromAds()) {
      return (
        !dragContextExemptKeys.has(key) &&
        !adsTargetKeys.has(key) &&
        !promotionDragKeys.has(key)
      );
    }
    if (
      nonInteractiveDragKeys.has(key) ||
      (!dropTargetGroupIds.includes(key) && !dropTargetColKeys.includes(key))
    ) {
      return false;
    }
    if (!draggingColumnKey || !amazonFeesDragKeys.has(draggingColumnKey)) {
      return true;
    }
    return key === "sales" || key === "net_sales";
  };
  const shouldShowDropTargetCue = (key: string) =>
    draggingColumnKey !== "amazon_fees_in_sales" &&
    !isPromotionDraggedFromAds() &&
    canDropOnColumn(key);
  const isSourceColumn = (key: string) => {
    if (!draggingColumnKey) return false;
    if (key === draggingColumnKey || getDragSourceKey(key) === draggingColumnKey) return true;
    const sourceGroup = groups.find((group) => group.id === draggingColumnKey);
    if (sourceGroup && [...sourceGroup.collapsedCols, ...sourceGroup.expandedCols].some((column) => column.key === key)) {
      return true;
    }
    return Boolean(
      draggableColumnGroups
        .find((group) => group.id === draggingColumnKey)
        ?.colKeys.includes(key)
    );
  };
  const getDragContextClassName = (key: string) => {
    if (!draggingColumnKey || dragContextExemptKeys.has(key)) return "";
    if (isPromotionDraggedFromAds()) {
      const adsGroup = groups.find((group) =>
        ["ads_spend", "ads_spend_breakdown"].includes(group.id)
      );
      const embeddedPromotionKeys = new Set(
        adsGroup?.expandedCols
          .map((column) => column.key)
          .filter((columnKey) => promotionDragKeys.has(columnKey)) ?? []
      );
      return embeddedPromotionKeys.has(key) ? "" : "sku-drag-context-muted";
    }
    if (
      promotionDragKeys.has(draggingColumnKey) &&
      draggingSourceColumnKey === "promotional_rebates"
    ) {
      if (key === draggingSourceColumnKey) return "";
      return adsTargetKeys.has(key) ? "" : "sku-drag-context-muted";
    }
    if (
      promotionDragKeys.has(draggingColumnKey) &&
      draggingSourceColumnKey === "promotional_rebates_percentage" &&
      key === "sales"
    ) {
      return "sku-drag-context-muted";
    }
    if (isSourceColumn(key)) return "";
    if (promotionDragKeys.has(draggingColumnKey)) {
      return salesTargetKeys.has(key) || adsTargetKeys.has(key)
        ? ""
        : "sku-drag-context-muted";
    }
    if (amazonFeesDragKeys.has(draggingColumnKey)) {
      if (draggingColumnKey === "amazon_fees_in_sales") {
        return isSourceColumn(key) ? "" : "sku-drag-context-muted";
      }
      return salesTargetKeys.has(key)
        ? ""
        : "sku-drag-context-muted";
    }
    return "";
  };
  const hasDraggableColumns =
    draggableGroupIds.length > 0 ||
    draggableColKeys.length > 0 ||
    draggableColumnGroups.length > 0;
  const dropColumnProps = (targetKey: string) => ({
    onDragOver: (event: React.DragEvent<HTMLTableCellElement>) => {
      if (!canDropOnColumn(targetKey)) return;
      event.preventDefault();
      event.dataTransfer.dropEffect = "move";
    },
    onDrop: (event: React.DragEvent<HTMLTableCellElement>) => {
      const draggedKey = event.dataTransfer.getData("text/plain");
      if (!canDropOnColumn(targetKey) || !canDragColumn(draggedKey)) return;
      event.preventDefault();
      if (draggedKey !== getDragSourceKey(targetKey)) {
        const bounds = event.currentTarget.getBoundingClientRect();
        const side =
          event.clientX < bounds.left + bounds.width / 2 ? "before" : "after";
        onColumnDrop?.(draggedKey, targetKey, side);
      }
      setDraggingColumnKey(null);
      setDraggingSourceColumnKey(null);
      onDraggingColumnChange?.(null);
    },
  });
  const getDragBoundaryEdges = (
    colKey: string,
    isTableBottom = false,
    isHeader = false
  ) => {
    const group = groups.find((candidate) =>
      [...candidate.collapsedCols, ...candidate.expandedCols].some(
        (column) => column.key === colKey
      )
    );
    const isDraggableGroup = Boolean(group && canDragColumn(group.id));
    const draggableColumnGroup = draggableColumnGroups.find((candidate) =>
      candidate.colKeys.includes(colKey)
    );
    const isDraggableLeaf = canDragColumn(colKey);
    if (!isDraggableGroup && !isDraggableLeaf) return undefined;
    const groupKeys = isDraggableGroup && group
      ? new Set([...group.collapsedCols, ...group.expandedCols].map((column) => column.key))
      : draggableColumnGroup
        ? new Set(draggableColumnGroup.colKeys)
        : new Set([colKey]);
    const groupIndexes = visibleLeafCols
      .map((column, index) => (groupKeys.has(column.key) ? index : -1))
      .filter((index) => index >= 0);
    const columnIndex = visibleLeafCols.findIndex((column) => column.key === colKey);
    if (!groupIndexes.length || columnIndex < 0) return undefined;
    const contiguousRanges: number[][] = [];
    groupIndexes.forEach((index) => {
      const currentRange = contiguousRanges[contiguousRanges.length - 1];
      if (!currentRange || index !== currentRange[currentRange.length - 1] + 1) {
        contiguousRanges.push([index]);
      } else {
        currentRange.push(index);
      }
    });
    const containingRange = contiguousRanges.find((range) => range.includes(columnIndex));
    const outlineEachColumn = groupKeys.size > 1;
    const edges = [
      outlineEachColumn || containingRange?.[0] === columnIndex ? "left" : "",
      outlineEachColumn || containingRange?.[containingRange.length - 1] === columnIndex ? "right" : "",
      isHeader ? "top" : "",
      isTableBottom ? "bottom" : "",
    ].filter(Boolean);
    return edges.join(" ") || undefined;
  };
  const dragBoundaryCellProps = (
    colKey: string,
    isTableBottom = false,
    isHeader = false
  ) => {
    const edges = getDragBoundaryEdges(colKey, isTableBottom, isHeader);
    return edges
      ? { "data-drag-boundary": edges }
      : {};
  };
  const dragColumnProps = (sourceKey: string, targetKey: string) => ({
    draggable: canDragColumn(sourceKey),
    onDragStart: (event: React.DragEvent<HTMLTableCellElement>) => {
      if (!canDragColumn(sourceKey)) return;
      const dragSourceKey = getDragSourceKey(sourceKey);
      setDraggingColumnKey(dragSourceKey);
      setDraggingSourceColumnKey(sourceKey);
      onDraggingColumnChange?.(dragSourceKey);
      event.dataTransfer.setData("text/plain", dragSourceKey);
      event.dataTransfer.effectAllowed = "move";
      // The browser's default drag preview can cover sticky identity columns.
      // Keep the source in place and use the table's boundary cue as feedback.
      const transparentDragImage = document.createElement("canvas");
      transparentDragImage.width = 1;
      transparentDragImage.height = 1;
      event.dataTransfer.setDragImage(transparentDragImage, 0, 0);
    },
    ...dropColumnProps(targetKey),
    onDragEnd: () => {
      setDraggingColumnKey(null);
      setDraggingSourceColumnKey(null);
      onDraggingColumnChange?.(null);
    },
    title: canDragColumn(sourceKey)
      ? "Drag to reposition"
      : shouldShowDropTargetCue(targetKey)
        ? "Drop here to reposition"
        : undefined,
  });

  const [summaryCollapsed, setSummaryCollapsed] = useState<Record<string, boolean>>(() => {
    const base: Record<string, boolean> = {};

    const sectionRows =
      summary?.rows?.filter((row): row is SummarySectionItem<RowT> => row.type === "section") ??
      summary?.sections ??
      [];

    sectionRows.forEach((s) => {
      base[s.id] = s.defaultCollapsed ?? true;
    });

    return base;
  });

  const toggleSummary = (id: string) =>
    setSummaryCollapsed((p) => ({ ...p, [id]: !p[id] }));





  type SortDirection = "asc" | "desc";

  const [sortConfig, setSortConfig] = useState<{
    key: string;
    direction: SortDirection;
  } | null>(
    defaultSort ?? {
      key: "net_sales",
      direction: "desc",
    }
  );

  const handleSort = (colKey: string) => {
    setSortConfig((prev) => {
      const next =
        prev?.key === colKey
          ? {
            key: colKey,
            direction: (prev.direction === "desc" ? "asc" : "desc") as SortDirection,
          }
          : {
            key: colKey,
            direction: "asc" as const,
          };

      onSortChange?.(next);

      return next;
    });
  };

  const renderSortArrow = (colKey: string) => {
    const isSorted = sortConfig?.key === colKey;

    if (!isSorted) {
      return (
        <span
          className="inline-flex shrink-0 items-center text-sm opacity-80"
          title="Click to sort"
        >
          <LuArrowUpDown size={15} strokeWidth={2.25} />
        </span>
      );
    }

    return (
      <span
        className={[
          "inline-flex shrink-0 items-center text-[10px]",
          "transition-transform duration-300 ease-in-out",
          sortConfig.direction === "asc" ? "rotate-180" : "rotate-0",
        ].join(" ")}
        title={
          sortConfig.direction === "desc"
            ? "Currently high to low"
            : "Currently low to high"
        }
      >
        <FaArrowDownLong size={16} />
      </span>
    );
  };

  const normalizeSortValue = (value: unknown) => {
    if (value === null || value === undefined) return "";

    if (typeof value === "number") return value;

    const raw = String(value).trim();

    // handles values like "9.52%", "£2,095", "-4", "15.89%"
    const numeric = Number(raw.replace(/[^0-9.-]/g, ""));

    if (Number.isFinite(numeric) && raw.match(/[0-9]/)) {
      return numeric;
    }

    return raw.toLowerCase();
  };

  const sortedRows = useMemo(() => {
    if (!sortConfig) return rows;

    // When parent owns sorting through onSortChange, do not sort again here.
    // Dashboard P&L table needs parent sorting so "Others" can be recalculated.
    if (onSortChange) {
      return rows;
    }

    const normalRows: RowT[] = [];
    const pinnedRows: RowT[] = [];

    rows.forEach((row) => {
      if (isTotalRow?.(row)) pinnedRows.push(row);
      else normalRows.push(row);
    });

    const sorted = [...normalRows].sort((a, b) => {
      const aValue = normalizeSortValue(getSortValue?.(a, sortConfig.key));
      const bValue = normalizeSortValue(getSortValue?.(b, sortConfig.key));

      if (typeof aValue === "number" && typeof bValue === "number") {
        return sortConfig.direction === "asc"
          ? aValue - bValue
          : bValue - aValue;
      }

      return sortConfig.direction === "asc"
        ? String(aValue).localeCompare(String(bValue))
        : String(bValue).localeCompare(String(aValue));
    });

    return [...sorted, ...pinnedRows];
  }, [rows, sortConfig, getSortValue, isTotalRow, onSortChange]);

  const useCombinedTable = Boolean(scrollViewportHeight ?? bodyMaxHeight);
  const scrollRows = useCombinedTable
    ? sortedRows.filter((row) => !isTotalRow?.(row))
    : sortedRows;

  const pinnedRows = useCombinedTable
    ? sortedRows.filter((row) => isTotalRow?.(row))
    : [];

  /* ---------------- Maps ---------------- */

  const groupMap = useMemo(() => {
    const m = new Map<string, ColGroup<RowT>>();
    groups.forEach((g) => m.set(g.id, g));
    return m;
  }, [groups]);

  const singleMap = useMemo(() => {
    const m = new Map<string, LeafCol<RowT>>();
    singleCols.forEach((c) => m.set(c.key, c));
    return m;
  }, [singleCols]);

  const resolvedLayout: LayoutItem<RowT>[] = useMemo(
    () =>
      layout?.length
        ? layout.filter((item) => item.type === "group" ? groupMap.has(item.id) : singleMap.has(item.key))
        : [
          ...groups.map((g) => ({ type: "group" as const, id: g.id })),
          ...singleCols.map((c) => ({ type: "single" as const, key: c.key })),
        ],
    [layout, groups, singleCols, groupMap, singleMap]
  );

  const iconButtonClass =
    "inline-flex h-4 min-w-4 shrink-0 items-center justify-center rounded border border-white/60 bg-white/10 px-1 text-xs leading-none";

  const renderHeaderContent = (
    col: LeafCol<RowT>,
    options?: {
      isExpandable?: boolean;
      isCollapsed?: boolean;
      onToggle?: (e: React.MouseEvent) => void;
    }
  ) => {
    const onSortClick = col.sortable
      ? (e: React.MouseEvent) => {
        e.preventDefault();
        e.stopPropagation();
        handleSort(col.key);
      }
      : undefined;

    return (
      <div className="flex w-full min-w-0 flex-col items-center justify-center gap-1 text-center leading-tight">
        {/* Title row */}
        <button
          type="button"
          data-sort-control={col.sortable ? "true" : undefined}
          onClick={onSortClick}
          className={[
            "block w-full min-w-0 text-center",
            col.noWrap ? "whitespace-nowrap" : "whitespace-normal break-words",
            col.sortable ? "cursor-pointer select-none" : "cursor-default",
          ].join(" ")}
          title={col.sortable ? "Click to sort" : undefined}
        >
          {col.label}
        </button>

        {/* Icons row */}
        {(col.info || col.sortable || options?.isExpandable) && (
          <div className="flex items-center justify-center gap-1">
            {col.info && (
              <span
                className="inline-flex shrink-0 items-center"
                onClick={(e) => e.stopPropagation()}
              >
                {col.info}
              </span>
            )}

            {col.sortable && (
              <button
                type="button"
                data-sort-control="true"
                onClick={onSortClick}
                className="inline-flex shrink-0 items-center"
                title="Click to sort"
              >
                {renderSortArrow(col.key)}
              </button>
            )}

            {options?.isExpandable && (
              <button
                type="button"
                onClick={options.onToggle}
                className={iconButtonClass}
                title="Click to expand/collapse"
              >
                {options.isCollapsed ? "+" : "−"}
              </button>
            )}
          </div>
        )}
      </div>
    );
  };

  /* ---------------- Visible Columns ---------------- */

  const anyGroupExpanded = useMemo(
    () => groups.some((g) => (collapsed[g.id] ?? true) === false),
    [groups, collapsed]
  );

  const visibleLeafCols = useMemo(() => {
    const out: LeafCol<RowT>[] = [];
    out.push(...leftCols);

    for (const item of resolvedLayout) {
      if (item.type === "group") {
        const g = groupMap.get(item.id);
        if (!g) continue;
        const isCollapsed = collapsed[g.id] ?? true;
        out.push(...(isCollapsed ? g.collapsedCols : g.expandedCols));
      } else {
        const c = singleMap.get(item.key);
        if (c) out.push(c);
      }
    }

    return out;
  }, [leftCols, resolvedLayout, collapsed, groupMap, singleMap]);

  const [isWideViewport, setIsWideViewport] = useState(false);

  useEffect(() => {
    const mediaQuery = window.matchMedia("(min-width: 1700px)");
    const updateViewportMatch = () => setIsWideViewport(mediaQuery.matches);

    updateViewportMatch();
    mediaQuery.addEventListener("change", updateViewportMatch);

    return () => mediaQuery.removeEventListener("change", updateViewportMatch);
  }, []);


  const getMinWidthForCol = (col: LeafCol<RowT>) => {

    if (isWideViewport && typeof col.wideMinWidth === "number") {
      return col.wideMinWidth;
    }

    if (col.key === "available") return 110;

    if (col.key === "fcTransfer") return 110;

    if (col.key === "totalUnits") return 110;

    if (col.key === "productName") return 180;

    if (col.key === "sku") return 120;

    if (col.key === "salesRank") return 130;
    if (col.key === "sno") return 58;
    if (col.key === "product_name") return 220;
    if (col.key === "sku") return 135;
    if (col.key === "cogs" || col.key === "cost_of_unit_sold") return 135;

    if (
      col.key === "quantity" ||
      col.key === "return_quantity" ||
      col.key === "total_quantity" ||
      col.key === "net_units_sold"
    ) {
      return 125;
    }

    if (
      col.key === "asp" ||
      col.key === "net_sales" ||
      col.key === "cogs"
    ) {
      return 135;
    }

    if (
      col.key === "selling_fees" ||
      col.key === "fba_fees" ||
      col.key === "marketplace_total" ||
      col.key === "amazon_fee"
    ) {
      return 120;
    }

    if (
      col.key === "tax" ||
      col.key === "credits" ||
      col.key === "tax_and_credits" ||
      col.key === "net_taxes" ||
      col.key === "net_credits" ||
      col.key === "other_transactions"
    ) {
      return 120;
    }

    if (
      col.key === "product_spend" ||
      col.key === "display_spend" ||
      col.key === "brand_spend" ||
      col.key === "ads_spend"
    ) {
      return 170;
    }

    if (
      col.key === "acos" ||
      col.key.includes("percentage") ||
      col.key.includes("margins") ||
      col.key.includes("_per")
    ) {
      return 120;
    }

    if (col.key.includes("profit")) {
      return 135;
    }

    if (col.noWrap) return 130;

    return 110;
  };

  const getDeclaredWidthPx = (width: LeafCol<RowT>["width"]) => {
    if (typeof width === "number") return width;
    if (typeof width !== "string") return undefined;

    const trimmedWidth = width.trim();
    if (!trimmedWidth.endsWith("px")) return undefined;

    const numericWidth = Number.parseFloat(trimmedWidth);
    return Number.isFinite(numericWidth) ? numericWidth : undefined;
  };

  const getStickyLeftWidthForCol = (col: LeafCol<RowT>) =>
    stickyLeftWidthMode === "declared"
      ? getDeclaredWidthPx(col.width) ?? getMinWidthForCol(col)
      : getMinWidthForCol(col);

  const [isNarrowViewport, setIsNarrowViewport] = useState(false);

  useEffect(() => {
    const mediaQuery = window.matchMedia("(max-width: 1199px)");
    const updateViewportMatch = () => setIsNarrowViewport(mediaQuery.matches);

    updateViewportMatch();
    mediaQuery.addEventListener("change", updateViewportMatch);

    return () => mediaQuery.removeEventListener("change", updateViewportMatch);
  }, []);

  // ---------------------------------------------------------------------------
  // Zoom-safe sticky grid measurements
  // ---------------------------------------------------------------------------
  // Chrome can render a 1 CSS px line as less than one physical pixel when the
  // browser is zoomed below 100% (for example DPR 0.5 at 50% zoom on a DPR-1
  // display). That is why sticky borders can randomly look white/missing.
  //
  // We keep normal 1 CSS px borders at 100%+, but below 1 DPR we enlarge only
  // the sticky overlay in CSS pixels so it is still at least one physical pixel.
  const [devicePixelRatio, setDevicePixelRatio] = useState(1);
  const [measuredStickyWidths, setMeasuredStickyWidths] = useState<number[]>([]);

  const getSafeDevicePixelRatio = () =>
    typeof window !== "undefined" && Number.isFinite(window.devicePixelRatio)
      ? Math.max(window.devicePixelRatio, 0.01)
      : 1;

  const snapToDevicePixel = (value: number, dpr = devicePixelRatio) => {
    const safeDpr = Math.max(dpr, 0.01);
    return Math.round(value * safeDpr) / safeDpr;
  };

  // Never thinner than the normal 1 CSS px line.
  // At 50% zoom on a DPR-1 display this becomes 2 CSS px, which is still
  // exactly 1 physical pixel on screen.
  const stickySeparatorCssPx = Math.max(
    1,
    1 / Math.max(devicePixelRatio, 0.01)
  );

  const shouldPreserveColumnWidths = !fitToContainer && (
    anyGroupExpanded ||
    preserveColumnWidths === true ||
    (preserveColumnWidths === "responsive" && isNarrowViewport)
  );

  const requiredTableWidth = useMemo(() => {
    const width = visibleLeafCols.reduce(
      (sum, col) => sum + getMinWidthForCol(col),
      0
    );

    return Math.max(width, 1200);
  }, [visibleLeafCols, isWideViewport]);

  const tableStyle: React.CSSProperties = {
    tableLayout: "fixed",
    width: "100%",
    minWidth: shouldPreserveColumnWidths ? `${requiredTableWidth}px` : "100%",
  };

  useEffect(() => {
    onVisibleColCountChange?.(visibleLeafCols.length);
  }, [visibleLeafCols.length, onVisibleColCountChange]);


  // Must be declared before any effect/callback that reads it.
  // Otherwise JavaScript hits the temporal dead zone and throws:
  // "Cannot access 'stickyLeftCount' before initialization".
  const stickyLeftCount = stickyLeftCols ? leftCols.length : 0;

  const scrollContainerRef = useRef<HTMLDivElement | null>(null);
  const headerScrollContainerRef = useRef<HTMLDivElement | null>(null);
  const tableRef = useRef<HTMLTableElement | null>(null);
  const bodyTableRef = useRef<HTMLTableElement | null>(null);
  const columnToggleAnchorRef = useRef<{
    groupId: string;
    header: HTMLTableCellElement;
    offset: number;
  } | null>(null);
  const scrollStopTimeoutRef = useRef<ReturnType<typeof setTimeout> | null>(null);
  const lastScrollLeftRef = useRef(0);
  const [summaryEndColumnWidth, setSummaryEndColumnWidth] = useState<number | null>(null);
  const [isStickyLeftDrawerHidden, setIsStickyLeftDrawerHidden] = useState(false);
  const isPageStickyHeaderVisible = useStickyTableHeaderVisibility(
    headerScrollContainerRef,
    bodyTableRef,
    !useCombinedTable
  );

  const toggleGroup = (groupId: string, control: Element) => {
    if (preserveColumnTogglePosition) {
      const header = control.closest("th");
      const headerViewport = headerScrollContainerRef.current ?? scrollContainerRef.current;
      if (header && headerViewport) {
        columnToggleAnchorRef.current = {
          groupId,
          header,
          offset: header.getBoundingClientRect().left - headerViewport.getBoundingClientRect().left,
        };
      }
    }

    updateCollapsed((prev) => ({
      ...prev,
      [groupId]: !(prev[groupId] ?? true),
    }));
  };

  useLayoutEffect(() => {
    const anchor = columnToggleAnchorRef.current;
    if (!anchor) return;
    columnToggleAnchorRef.current = null;

    const viewport = scrollContainerRef.current;
    const headerViewport = headerScrollContainerRef.current ?? viewport;
    const headerRow = tableRef.current?.tHead?.rows[0];
    if (!viewport || !headerViewport || !headerRow || !viewport.clientWidth) return;

    const headerCells = Array.from(headerRow.cells);
    const groupHeader = headerCells.find((cell) => cell.dataset.columnGroup === anchor.groupId);
    const header = groupHeader ?? (headerRow.contains(anchor.header) ? anchor.header : null);
    if (!header) return;

    const viewportWidth = Math.min(viewport.clientWidth, headerViewport.clientWidth);
    const stickyWidth = headerCells.slice(0, stickyLeftCount)
      .reduce((width, cell) => width + cell.getBoundingClientRect().width, 0);
    const visibleStart = stickyWidth < viewportWidth ? stickyWidth : 0;
    const headerBounds = header.getBoundingClientRect();
    const rightmostOffset = Math.max(visibleStart, viewportWidth - headerBounds.width);
    // Keep the clicked column in place when possible, with room for its subcolumns.
    const offset = Math.min(Math.max(anchor.offset, visibleStart), rightmostOffset);
    const currentOffset = headerBounds.left - headerViewport.getBoundingClientRect().left;
    viewport.scrollLeft = headerViewport.scrollLeft + currentOffset - offset;
    lastScrollLeftRef.current = viewport.scrollLeft;
    if (headerViewport !== viewport) {
      headerViewport.scrollLeft = viewport.scrollLeft;
    }
  }, [collapsed, stickyLeftCount]);

  useLayoutEffect(() => {
    const viewport = scrollContainerRef.current;
    const table = tableRef.current;
    if (!viewport) return;

    viewport.scrollTo({ top: 0, left: 0 });
    if (!scrollViewportHeight || !table) return;

    const updateScrollContainment = () => {
      viewport.style.overscrollBehaviorY = viewport.scrollHeight > viewport.clientHeight ? "contain" : "";
    };

    updateScrollContainment();
    const resizeObserver =
      typeof ResizeObserver === "undefined" ? null : new ResizeObserver(updateScrollContainment);
    resizeObserver?.observe(viewport);
    resizeObserver?.observe(table);

    return () => {
      resizeObserver?.disconnect();
      viewport.style.overscrollBehaviorY = "";
    };
  }, [scrollViewportHeight]);

  useEffect(() => {
    const updateZoomAndStickyMeasurements = () => {
      const dpr = getSafeDevicePixelRatio();
      setDevicePixelRatio((current) =>
        Math.abs(current - dpr) < 0.0001 ? current : dpr
      );

      const table = tableRef.current;
      if (!table || stickyLeftCount === 0) {
        setMeasuredStickyWidths((current) =>
          current.length === 0 ? current : []
        );
        return;
      }

      const headerCells = Array.from(
        table.querySelectorAll<HTMLElement>(
          "thead [data-sticky-col-index]"
        )
      )
        .sort(
          (a, b) =>
            Number(a.dataset.stickyColIndex || 0) -
            Number(b.dataset.stickyColIndex || 0)
        )
        .slice(0, stickyLeftCount);

      if (headerCells.length !== stickyLeftCount) return;

      const nextWidths = headerCells.map((cell) => {
        const width = cell.getBoundingClientRect().width;
        return snapToDevicePixel(width, dpr);
      });

      setMeasuredStickyWidths((current) => {
        const unchanged =
          current.length === nextWidths.length &&
          current.every(
            (width, index) => Math.abs(width - nextWidths[index]) < 0.01
          );

        return unchanged ? current : nextWidths;
      });
    };

    updateZoomAndStickyMeasurements();

    const table = bodyTableRef.current ?? tableRef.current;
    const resizeObserver =
      table && typeof ResizeObserver !== "undefined"
        ? new ResizeObserver(updateZoomAndStickyMeasurements)
        : null;

    if (table) {
      resizeObserver?.observe(table);
    }

    window.addEventListener("resize", updateZoomAndStickyMeasurements);
    window.visualViewport?.addEventListener(
      "resize",
      updateZoomAndStickyMeasurements
    );

    return () => {
      resizeObserver?.disconnect();
      window.removeEventListener("resize", updateZoomAndStickyMeasurements);
      window.visualViewport?.removeEventListener(
        "resize",
        updateZoomAndStickyMeasurements
      );
    };
  }, [
    stickyLeftCount,
    visibleLeafCols.length,
    shouldPreserveColumnWidths,
    requiredTableWidth,
    anyGroupExpanded,
  ]);

  useEffect(() => {
    return () => {
      if (scrollStopTimeoutRef.current) {
        clearTimeout(scrollStopTimeoutRef.current);
      }
    };
  }, []);

  /* ---------------- Row 2 Headers ---------------- */
  type Row2Cell<RowT> =
    | { kind: "col"; col: LeafCol<RowT>; colSpan: 1 }
    | { kind: "blank"; key: string; colSpan: number };



  const row2Cells = useMemo<LeafCol<RowT>[]>(() => {
    if (!anyGroupExpanded) return [];

    const cols: LeafCol<RowT>[] = [];
    for (const item of resolvedLayout) {
      if (item.type !== "group") continue;
      const g = groupMap.get(item.id);
      if (!g) continue;

      if (collapsed[g.id] === false) {
        cols.push(...g.expandedCols);
      }
    }
    return cols;
  }, [anyGroupExpanded, resolvedLayout, collapsed, groupMap]);

  const visibleCount = visibleLeafCols.length;
  const valueCols = summary?.valueCols ?? 2;
  const labelColSpan = Math.max(visibleCount - valueCols, 1);
  const midColSpan = 1;
  const endColSpan = 1;

  useEffect(() => {
    const table = bodyTableRef.current ?? tableRef.current;

    if (!table || visibleCount === 0) {
      setSummaryEndColumnWidth(null);
      return;
    }

    const measureSummaryEndColumn = () => {
      const endCell =
        table.querySelector<HTMLElement>("[data-summary-main-value-cell='true']") ??
        table.querySelector<HTMLElement>("tfoot tr td:last-child") ??
        table.querySelector<HTMLElement>("tbody tr td:last-child") ??
        table.querySelector<HTMLElement>("thead tr:last-child th:last-child");
      const measuredWidth = endCell?.getBoundingClientRect().width;

      if (!measuredWidth || measuredWidth <= 0) return;

      const roundedWidth = Math.round(measuredWidth * 100) / 100;

      setSummaryEndColumnWidth((currentWidth) =>
        currentWidth !== null && Math.abs(currentWidth - roundedWidth) < 0.1
          ? currentWidth
          : roundedWidth
      );
    };

    measureSummaryEndColumn();

    const resizeObserver =
      typeof ResizeObserver !== "undefined"
        ? new ResizeObserver(measureSummaryEndColumn)
        : null;

    resizeObserver?.observe(table);
    window.addEventListener("resize", measureSummaryEndColumn);

    return () => {
      resizeObserver?.disconnect();
      window.removeEventListener("resize", measureSummaryEndColumn);
    };
  }, [visibleCount, shouldPreserveColumnWidths, requiredTableWidth, anyGroupExpanded]);

  const cellPadding = "px-2 sm:px-3 py-3";
  const thBase =
    `whitespace-normal break-words leading-tight border-0 border-r border-b border-gray-300 ${cellPadding}`;

  const getResolvedStickyWidth = (colIndex: number) => {
    const measured = measuredStickyWidths[colIndex];

    if (Number.isFinite(measured) && measured > 0) {
      return measured;
    }

    const col = visibleLeafCols[colIndex];
    return col ? getStickyLeftWidthForCol(col) : 0;
  };

  const stickyLeftDrawerWidth = snapToDevicePixel(
    Array.from({ length: stickyLeftCount }).reduce<number>(
      (sum, _, colIndex) => sum + getResolvedStickyWidth(colIndex),
      0
    )
  );

  const shouldHideStickyLeftDrawer =
    hideStickyLeftColsWhileScrolling &&
    isStickyLeftDrawerHidden &&
    stickyLeftDrawerWidth > 0;

  const getStickyLeftOffset = (colIndex: number) =>
    snapToDevicePixel(
      Array.from({ length: Math.min(colIndex, stickyLeftCount) }).reduce<number>(
        (sum, _, index) => sum + getResolvedStickyWidth(index),
        0
      )
    );

  const getStickyLeftStyle = (
    colIndex: number,
    surface: "header" | "body" | "sign" = "body"
  ): React.CSSProperties | undefined => {
    if (colIndex >= stickyLeftCount) return undefined;

    const dividerColor =
      surface === "header" ? "rgb(209 213 219)" : "rgb(229 231 235)";
    const verticalDividerColor = dividerColor;
    const outerLeftDivider =
      showStickyLeftOuterBorder && colIndex === 0
        ? `inset 1px 0 0 ${verticalDividerColor}`
        : "";
    return {
      left: `${getStickyLeftOffset(colIndex)}px`,

      // The visible sticky separators are painted by absolute overlays.
      // Keeping the sticky cell's own right/bottom border as well can create
      // doubled lines, so those two sides are disabled only for sticky cells.
      boxShadow: outerLeftDivider ? outerLeftDivider : undefined,
      borderColor: dividerColor,
      borderRightWidth: 0,
      borderBottomWidth: 0,
      backgroundImage: "none",

      // Do not force a compositor layer while the sticky drawer is idle.
      transform: shouldHideStickyLeftDrawer
        ? `translateX(-${stickyLeftDrawerWidth}px)`
        : undefined,
      transition: "transform 180ms ease",
      willChange: shouldHideStickyLeftDrawer ? "transform" : undefined,
    };
  };

  const getStickyBoundaryNeighborStyle = (
    colIndex: number
  ): React.CSSProperties | undefined => {
    if (
      stickyLeftCount === 0 ||
      colIndex !== stickyLeftCount ||
      shouldHideStickyLeftDrawer
    ) {
      return undefined;
    }

    // The last sticky cell paints this boundary itself.
    // Do not suppress the first non-sticky column border here.
    return undefined;
  };

  const getStickyLeftClassName = (
    colIndex: number,
    surface: "header" | "body" | "sign" = "body"
  ) => {
    if (colIndex >= stickyLeftCount) return "";

    return [
      "sticky",
      surface === "header" ? "z-30" : "z-10",
    ]
      .filter(Boolean)
      .join(" ");
  };

  const renderStickyLeftHorizontalDivider = (
    colIndex: number,
    surface: "header" | "body" | "sign" = "body"
  ) => {
    if (colIndex >= stickyLeftCount) return null;

    const dividerColor =
      surface === "header" ? "rgb(209 213 219)" : "rgb(229 231 235)";

    const separatorSize = `${stickySeparatorCssPx}px`;

    return (
      <>
        {/* Zoom-safe horizontal row separator */}
        <span
          aria-hidden="true"
          style={{
            position: "absolute",
            left: 0,
            right: 0,
            bottom: 0,
            height: separatorSize,
            backgroundColor: dividerColor,
            pointerEvents: "none",
            zIndex: 2,
          }}
        />

        {/* Zoom-safe vertical column separator */}
        <span
          aria-hidden="true"
          style={{
            position: "absolute",
            top: 0,
            bottom: 0,
            right: 0,
            width: separatorSize,
            backgroundColor: dividerColor,
            pointerEvents: "none",
            zIndex: 2,
          }}
        />
      </>
    );
  };

  const getStickyBodyBackgroundClassName = (rowClassName?: string) => {
    if (rowClassName?.includes("bg-[#FFF1F2]")) return "bg-[#FFF1F2]";
    if (rowClassName?.includes("bg-[#EFEFEF]")) return "bg-[#EFEFEF]";
    if (rowClassName?.includes("bg-[#F8F8F8]")) return "bg-[#F8F8F8]";
    if (rowClassName?.includes("bg-gray-50")) return "bg-gray-50";
    if (rowClassName?.includes("bg-gray-100")) return "bg-gray-100";
    if (rowClassName?.includes("bg-white")) return "bg-white";

    return "bg-white";
  };

  const getSummaryLabelContentStyle = (
    leftOffsetPx = 12
  ): React.CSSProperties => ({
    position: "sticky",
    left: `${leftOffsetPx}px`,
    zIndex: 12,
    maxWidth: `min(520px, calc(100vw - ${leftOffsetPx + 260}px))`,
  });

  const summaryChildLabelContentStyle: React.CSSProperties = {
    position: "sticky",
    left: "150px",
    zIndex: 12,
    maxWidth: "min(420px, calc(100vw - 620px))",
  };

  const getSummaryValueStyle = (
    backgroundColor: string,
    rightOffset: number | string = 0,
    showRightDivider = false
  ): React.CSSProperties => ({
    position: "sticky",
    right: typeof rightOffset === "number" ? `${rightOffset}px` : rightOffset,
    zIndex: 14,
    backgroundColor,
    borderLeftWidth: 0,
    borderRightWidth: showRightDivider ? 0 : undefined,
    boxShadow: [
      "inset 1px 0 0 rgb(209 213 219)",
      showRightDivider ? "inset -1px 0 0 rgb(209 213 219)" : "",
    ].filter(Boolean).join(", "),
  });

  const summaryBeforeValueCellStyle: React.CSSProperties = {
    borderRightWidth: 0,
  };

  const summaryAfterChildValueCellStyle: React.CSSProperties = {
    borderLeftWidth: 0,
  };

  const handleScroll = (event: React.UIEvent<HTMLDivElement>) => {
    const nextScrollLeft = event.currentTarget.scrollLeft;

    if (
      headerScrollContainerRef.current &&
      Math.abs(headerScrollContainerRef.current.scrollLeft - nextScrollLeft) > 0.5
    ) {
      headerScrollContainerRef.current.scrollLeft = nextScrollLeft;
    }

    const didScrollHorizontally =
      Math.abs(nextScrollLeft - lastScrollLeftRef.current) > 0.5;

    lastScrollLeftRef.current = nextScrollLeft;

    if (!hideStickyLeftColsWhileScrolling || stickyLeftCount === 0) return;
    if (!didScrollHorizontally) return;

    if (scrollStopTimeoutRef.current) {
      clearTimeout(scrollStopTimeoutRef.current);
    }

    const shouldHideDrawer = nextScrollLeft >= Math.max(stickyLeftDrawerWidth - 8, 0);

    setIsStickyLeftDrawerHidden(shouldHideDrawer);

    scrollStopTimeoutRef.current = setTimeout(() => {
      setIsStickyLeftDrawerHidden(false);
    }, 220);
  };

  const handleTableDragOver = (event: React.DragEvent<HTMLDivElement>) => {
    if (!draggingColumnKey) return;

    const scrollContainer = scrollContainerRef.current;
    if (!scrollContainer) return;

    const bounds = scrollContainer.getBoundingClientRect();
    const edgeZone = Math.min(88, bounds.width * 0.16);
    let direction = 0;
    let proximity = 0;

    if (event.clientX < bounds.left + edgeZone) {
      direction = -1;
      proximity = (bounds.left + edgeZone - event.clientX) / edgeZone;
    } else if (event.clientX > bounds.right - edgeZone) {
      direction = 1;
      proximity = (event.clientX - (bounds.right - edgeZone)) / edgeZone;
    }

    if (!direction) return;

    const maxScrollLeft = scrollContainer.scrollWidth - scrollContainer.clientWidth;
    const scrollStep = Math.min(42, 10 + Math.round(Math.min(proximity, 1) * 32));
    const nextScrollLeft = Math.max(
      0,
      Math.min(maxScrollLeft, scrollContainer.scrollLeft + direction * scrollStep)
    );

    if (Math.abs(nextScrollLeft - scrollContainer.scrollLeft) < 0.5) return;
    scrollContainer.scrollLeft = nextScrollLeft;
    if (headerScrollContainerRef.current) {
      headerScrollContainerRef.current.scrollLeft = nextScrollLeft;
    }
  };

  /* ---------------- Render ---------------- */

  /* ---------------- Render ---------------- */

  const renderColGroup = () => (
    <colgroup>
      {visibleLeafCols.map((c, index) => {
        const fixedWidth = getMinWidthForCol(c);

        const widthStyle: React.CSSProperties = shouldPreserveColumnWidths
          ? {
            width: `${fixedWidth}px`,
            minWidth: `${fixedWidth}px`,
          }
          : c.width
            ? { width: c.width }
            : {};

        return (
          <col
            key={`${c.key}-${index}`}
            style={widthStyle}
          />
        );
      })}
    </colgroup>
  );

  const renderTableHead = () => (
    <thead className={useCombinedTable ? "sticky top-0 z-20 font-bold" : "font-bold"}>
      {/* -------- Header Row 1 -------- */}
      <tr className={headerRow1ClassName}>
        {leftCols.map((c, colIndex) => (
          <th
            key={c.key}
            data-sticky-col-index={colIndex}
            rowSpan={anyGroupExpanded ? 2 : 1}
            style={getStickyLeftStyle(colIndex, "header")}
            className={`${thBase} ${getStickyLeftClassName(colIndex, "header")} ${colIndex < stickyLeftCount ? "bg-[#5EA68E]" : ""} ${alignClass(c.align)} ${c.thClassName || ""} ${c.sortable ? "cursor-pointer select-none" : ""
              }`}
          >
            {renderHeaderContent(c)}
            {renderStickyLeftHorizontalDivider(colIndex, "header")}
          </th>
        ))}

        {resolvedLayout.map((item, itemIndex) => {
          if (item.type === "group") {
            const g = groupMap.get(item.id);
            if (!g) return null;
            const isCollapsed = collapsed[g.id] ?? true;
            const toggleIsCollapsed =
              getGroupToggleCollapsedState?.(g.id, isCollapsed) ?? isCollapsed;
            const cols = isCollapsed ? g.collapsedCols : g.expandedCols;
            if (cols.length === 0) return null;

            const groupRowSpan = anyGroupExpanded ? (isCollapsed ? 2 : 1) : 1;

            const sortCol = isCollapsed
              ? cols.find((col) => col.sortable)
              : null;

            return (
              <th
                key={g.id}
                data-column-group={preserveColumnTogglePosition ? g.id : undefined}
                data-drag-boundary={canDragColumn(g.id) ? "left right top" : undefined}
                colSpan={cols.length}
                rowSpan={groupRowSpan}
                style={itemIndex === 0 ? getStickyBoundaryNeighborStyle(stickyLeftCount) : undefined}
                className={`${thBase} text-center ${getDragContextClassName(g.id)} ${canDragColumn(g.id) ? "cursor-grab sku-draggable-boundary-cell" : shouldShowDropTargetCue(g.id) ? "cursor-copy" : ""} ${draggingColumnKey && shouldShowDropTargetCue(g.id) ? "ring-2 ring-inset ring-[#f8edcf]" : ""} ${g.headerClassName || ""}`}
                {...dragColumnProps(g.id, g.id)}
              >
                <div className="flex w-full min-w-0 flex-col items-center justify-center gap-1 text-center leading-tight">
                  {/* Title row */}
                  <span className="block w-full min-w-0 whitespace-normal break-words text-center">
                    {g.label}
                  </span>

                  {/* Icons row */}
                  <div className="flex items-center justify-center gap-1">
                    {g.info && (
                      <span className="inline-flex shrink-0 items-center">
                        {g.info}
                      </span>
                    )}

                    {sortCol && (
                      <button
                        type="button"
                        data-sort-control="true"
                        onClick={(e) => {
                          e.preventDefault();
                          e.stopPropagation();
                          handleSort(sortCol.key);
                        }}
                        className="inline-flex shrink-0 items-center"
                        title="Click to sort"
                      >
                        {renderSortArrow(sortCol.key)}
                      </button>
                    )}

                    {g.expandable !== false && (
                      <button
                        type="button"
                        onClick={(e) => {
                          e.preventDefault();
                          e.stopPropagation();
                          toggleGroup(g.id, e.currentTarget);
                        }}
                        className={iconButtonClass}
                        title="Click to expand/collapse"
                      >
                        {toggleIsCollapsed ? "+" : "−"}
                      </button>
                    )}
                  </div>
                </div>
              </th>
            );
          }

          const c = singleMap.get(item.key);
          if (!c) return null;

          const targetGroupId = toggleGroupByColKey?.[c.key];
          const isExpandable = Boolean(targetGroupId);
          const isTargetCollapsed = targetGroupId ? (collapsed[targetGroupId] ?? true) : true;

          return (
            <th
              key={c.key}
              {...dragBoundaryCellProps(c.key, false, true)}
              rowSpan={anyGroupExpanded ? 2 : 1}
              style={itemIndex === 0 ? getStickyBoundaryNeighborStyle(stickyLeftCount) : undefined}
              className={`${thBase} ${alignClass(c.align)} ${getDragBoundaryEdges(c.key, false, true) ? "sku-draggable-boundary-cell" : ""} ${getDragContextClassName(c.key)} ${c.thClassName || ""} ${canDragColumn(c.key) ? "cursor-grab" : shouldShowDropTargetCue(c.key) ? "cursor-copy" : ""} ${draggingColumnKey && shouldShowDropTargetCue(c.key) ? "ring-2 ring-inset ring-[#f8edcf]" : ""} ${c.sortable ? "cursor-pointer select-none" : ""
                }`}
              {...dragColumnProps(c.key, c.key)}
            >
              {renderHeaderContent(c, {
                isExpandable,
                isCollapsed: isTargetCollapsed,
                onToggle: (e) => {
                  e.stopPropagation();
                  if (targetGroupId) toggleGroup(targetGroupId, e.currentTarget);
                },
              })}
            </th>
          );
        })}
      </tr>

      {/* -------- Header Row 2 -------- */}
      {anyGroupExpanded && (
        <tr className={headerRow2ClassName}>
          {row2Cells.map((c, colIndex) => (
            <th
              key={c.key}
              {...dragBoundaryCellProps(c.key, false, true)}
              style={colIndex === 0 ? getStickyBoundaryNeighborStyle(stickyLeftCount) : undefined}
              className={`${thBase} ${alignClass(c.align)} ${getDragBoundaryEdges(c.key, false, true) ? "sku-draggable-boundary-cell" : ""} ${getDragContextClassName(c.key)} ${canDragColumn(c.key) ? "cursor-grab" : shouldShowDropTargetCue(c.key) ? "cursor-copy" : ""} ${draggingColumnKey && shouldShowDropTargetCue(c.key) ? "ring-2 ring-inset ring-[#f8edcf]" : ""} ${c.thClassName || ""}`}
              {...dragColumnProps(c.key, c.key)}
            >
              {renderHeaderContent(c)}
            </th>
          ))}
        </tr>
      )}
    </thead>
  );

  const renderSignRow = () =>
    showSignRowInBody ? (
      <tr className="bg-white font-bold text-center">
        {visibleLeafCols.map((c, colIndex) => {
          const sign = getSignForCol?.(c.key);

          return (
            <td
              key={c.key}
              {...dragBoundaryCellProps(c.key)}
              data-sticky-col-index={colIndex < stickyLeftCount ? colIndex : undefined}
              style={getStickyLeftStyle(colIndex, "sign") ?? getStickyBoundaryNeighborStyle(colIndex)}
              className={`border-0 border-r border-b border-gray-200 ${cellPadding} ${getDragBoundaryEdges(c.key) ? "sku-draggable-boundary-cell" : ""} ${getDragContextClassName(c.key)} ${getStickyLeftClassName(colIndex, "sign")} ${colIndex < stickyLeftCount ? "bg-white" : ""} ${sign?.className || ""}`}
            >
              {sign?.text || ""}
              {renderStickyLeftHorizontalDivider(colIndex, "sign")}
            </td>
          );
        })}
      </tr>
    ) : null;

  const renderBodyRows = (rowsToRender: RowT[], startIndex = 0) =>
    rowsToRender.map((row, idx) => {
      const realIndex = startIndex + idx;
      const rowClassName = getRowClassName?.(row, realIndex);
      const stickyBodyBackgroundClassName =
        getStickyBodyBackgroundClassName(rowClassName);

      return (
        <tr
          key={getRowKey?.(row, realIndex) ?? realIndex}
          data-sticky-header-boundary={isTotalRow?.(row) ? "true" : undefined}
          onClick={(event) => onRowClick?.(row, realIndex, event)}
          className={rowClassName}
        >
          {visibleLeafCols.map((c, colIndex) => (
            <td
              key={c.key}
              {...dragBoundaryCellProps(c.key, Boolean(isTotalRow?.(row)))}
              {...dropColumnProps(c.key)}
              data-sticky-col-index={colIndex < stickyLeftCount ? colIndex : undefined}
          style={{
            ...(getStickyLeftStyle(colIndex, "body") ?? getStickyBoundaryNeighborStyle(colIndex)),
            ...(useCombinedTable && isTotalRow?.(row)
              ? {
                position: "sticky",
                bottom: 0,
                // Keep the frozen label cells above the other total cells
                // during horizontal scrolling, matching the regular rows.
                zIndex: colIndex < stickyLeftCount ? 30 : 20,
                backgroundColor: "#EFEFEF",
              }
              : {}),
          }}
              className={[
                "border-0 border-r border-b border-gray-200",
                cellPadding,
                getStickyLeftClassName(colIndex, "body"),
                colIndex < stickyLeftCount ? stickyBodyBackgroundClassName : "",
            useCombinedTable && isTotalRow?.(row) ? "!bg-[#EFEFEF]" : "",
                c.key === "sku" ? "text-left" : alignClass(c.align),
                "overflow-hidden truncate",
                getDragBoundaryEdges(c.key) ? "sku-draggable-boundary-cell" : "",
                getDragContextClassName(c.key),
                c.tdClassName || "",
              ].join(" ")}
            >
              {getValue(row, c.key, realIndex)}
              {renderStickyLeftHorizontalDivider(colIndex, "body")}
            </td>
          ))}
        </tr>
      );
    });

  const renderSummaryFooter = () => {
    const summaryRows =
      summary?.rows ??
      [
        ...(summary?.sections || []).map((section) => ({
          ...section,
          type: "section" as const,
        })),
        ...(summary?.fixedRows || []).map((row) => ({
          ...row,
          type: "fixed" as const,
        })),
      ];

    if (summary?.enabled === false || summaryRows.length === 0) {
      return null;
    }

    const boldSectionsByDefault = summary?.boldSectionsByDefault ?? true;
    const summaryLabelColSpan = labelColSpan + midColSpan;
    const summaryEndCol = visibleLeafCols[visibleCount - 1];
    const fallbackSummaryEndValueOffset =
      summaryEndCol && !shouldPreserveColumnWidths && summaryEndCol.width
        ? typeof summaryEndCol.width === "number"
          ? `${summaryEndCol.width}px`
          : summaryEndCol.width
        : summaryEndCol
          ? getMinWidthForCol(summaryEndCol)
          : 0;
    const summaryEndValueOffset =
      summaryEndColumnWidth ?? fallbackSummaryEndValueOffset;
    const summaryChildValueRightOffset =
      typeof summaryEndValueOffset === "number"
        ? Math.max(summaryEndValueOffset - 1, 0)
        : `calc(${summaryEndValueOffset} - 1px)`;

    return (
      <tfoot>
        {summaryRows.map((item) => {
          if (item.type === "section") {
            const sec = item;
            const isCollapsed = summaryCollapsed[sec.id] ?? true;
            const isBold = sec.bold ?? boldSectionsByDefault;

            return (
              <React.Fragment key={sec.id}>
                <tr
                  onClick={() => toggleSummary(sec.id)}
                  role="button"
                  className={[
                    "cursor-pointer bg-gray-50",
                    isBold ? "font-semibold" : "",
                  ].join(" ")}
                  title="Click to expand/collapse"
                >
                  <td
                    colSpan={summaryLabelColSpan}
                    style={summaryBeforeValueCellStyle}
                    className="border-0 border-r border-b border-gray-300 px-2 sm:px-3 py-3 text-left"
                  >
                    <span
                      style={getSummaryLabelContentStyle()}
                      className="inline-flex items-center gap-2 overflow-hidden whitespace-nowrap bg-gray-50 pr-3"
                    >
                      <span className="rounded border border-gray-400 px-1 text-xs">
                        {isCollapsed ? "+" : "−"}
                      </span>
                      <span className="min-w-0 truncate">{sec.label}</span>
                    </span>
                  </td>

                  <td
                    data-summary-main-value-cell="true"
                    colSpan={endColSpan}
                    style={getSummaryValueStyle("#ffffff")}
                    className="whitespace-nowrap border-0 border-r border-b border-gray-300 px-2 sm:px-3 py-3 text-center"
                  >
                    {sec.endValue}
                  </td>
                </tr>

                {!isCollapsed &&
                  sec.children.map((ch) => (
                    <tr key={ch.id}>
                      <td
                        colSpan={labelColSpan}
                        style={summaryBeforeValueCellStyle}
                        className="border-0 border-r border-b border-gray-300 px-2 sm:px-3 py-3 text-left"
                      >
                        <span
                          style={summaryChildLabelContentStyle}
                          className="inline-block overflow-hidden truncate whitespace-nowrap bg-white pr-4 text-right"
                        >
                          {ch.label}
                        </span>
                      </td>

                      <td
                        colSpan={midColSpan}
                        style={getSummaryValueStyle("#ffffff", summaryChildValueRightOffset, true)}
                        className="whitespace-nowrap border-0 border-r border-b border-gray-300 px-2 sm:px-3 py-3 text-center"
                      >
                        {ch.midValue ?? ""}
                      </td>

                      <td
                        colSpan={endColSpan}
                        style={summaryAfterChildValueCellStyle}
                        className="border-0 border-r border-b border-gray-300 px-2 sm:px-3 py-3"
                      />
                    </tr>
                  ))}
              </React.Fragment>
            );
          }

          const r = item;
          const isBold = r.bold === true;

          return (
            <tr key={r.id} className={isBold ? "font-semibold" : undefined}>
              <td
                colSpan={summaryLabelColSpan}
                style={summaryBeforeValueCellStyle}
                className="border-0 border-r border-b border-gray-300 px-2 sm:px-3 py-3 text-left"
              >
                <span
                  style={getSummaryLabelContentStyle()}
                  className="inline-flex items-center overflow-hidden whitespace-nowrap bg-white pr-3"
                >
                  <span className="min-w-0 truncate">{r.label}</span>
                </span>
              </td>

              <td
                data-summary-main-value-cell="true"
                colSpan={endColSpan}
                style={getSummaryValueStyle("#ffffff")}
                className="whitespace-nowrap border-0 border-r border-b border-gray-300 px-2 sm:px-3 py-3 text-center"
              >
                {r.endValue ?? ""}
              </td>
            </tr>
          );
        })}
      </tfoot>
    );
  };

  if (!useCombinedTable) {
    return (
      <div className={`w-full ${hasDraggableColumns ? "sku-column-boundary-pulse" : ""}`}>
        <div
          ref={headerScrollContainerRef}
          onDragOver={handleTableDragOver}
          className="relative z-10 w-full overflow-hidden bg-white"
          style={{
            visibility: isPageStickyHeaderVisible ? "visible" : "hidden",
          }}
        >
          <table ref={tableRef} className={tableClassName} style={tableStyle}>
            {renderColGroup()}
            {renderTableHead()}
          </table>
        </div>

        <div
          ref={scrollContainerRef}
          onScroll={handleScroll}
          onDragOver={handleTableDragOver}
          className="w-full overflow-x-auto"
        >
          <table ref={bodyTableRef} className={tableClassName} style={tableStyle}>
            {renderColGroup()}

            <tbody>
              {renderSignRow()}
              {renderBodyRows(scrollRows)}
              {pinnedRows.length > 0 && renderBodyRows(pinnedRows, scrollRows.length)}
            </tbody>

            {renderSummaryFooter()}
          </table>
        </div>
      </div>
    );
  }

  return (
    <div
      ref={scrollContainerRef}
      onScroll={handleScroll}
      onDragOver={handleTableDragOver}
      className={`w-full overflow-auto ${hasDraggableColumns ? "sku-column-boundary-pulse" : ""}`}
      style={{ height: scrollViewportHeight, maxHeight: bodyMaxHeight }}
    >
      <table ref={tableRef} className={tableClassName} style={tableStyle}>
        {renderColGroup()}
        {renderTableHead()}

        <tbody>
          {renderSignRow()}
          {renderBodyRows(scrollRows)}
          {pinnedRows.length > 0 && renderBodyRows(pinnedRows, scrollRows.length)}
        </tbody>

        {renderSummaryFooter()}
      </table>
    </div>
  );
}
