
"use client";

import React from "react";

type ComparisonRow = {
  label: string;
  valueText: string;
  deltaText: React.ReactNode;
  deltaClassName?: string;
};

type SummaryMetricCardProps = {
  title: string;
  value: React.ReactNode;
  className?: string;
  titleClassName?: string;
  valueClassName?: string;
  comparisons?: ComparisonRow[];
  truncateComparisonValues?: boolean;
  variant?: "default" | "sales";
};

const SummaryMetricCard: React.FC<SummaryMetricCardProps> = ({
  title,
  value,
  className = "",
  titleClassName = "",
  valueClassName = "",
  comparisons = [],
  truncateComparisonValues = false,
  variant = "default",
}) => {
  const salesStyle = variant === "sales";
  return (
    <div
      className={[
        // Smaller laptop: current compact layout
        "box-border flex h-full min-h-0 min-w-0 w-full flex-col",
        "rounded-xl border",
        salesStyle ? "justify-between p-2.5 sm:p-3" : "p-3 sm:p-3.5 xl:p-4 2xl:justify-between 2xl:p-3",
        "shadow-sm",

        className,
      ].join(" ")}
    >
      <div className="flex shrink-0 items-center justify-between">
        <span
          className={[
            salesStyle
              ? "text-[10px] sm:text-[10px] 2xl:text-xs font-medium leading-tight truncate"
              : "text-[11px] font-medium leading-tight sm:text-xs 2xl:text-xs",
            titleClassName || "text-charcoal-500",
          ].join(" ")}
        >
          {title}
        </span>
      </div>

      <div
        className={[
          salesStyle ? "mt-1 text-sm 2xl:text-lg" : "mt-1.5 text-lg",
          "min-w-0 shrink-0 font-semibold leading-tight tabular-nums",
          "text-charcoal-500",
          valueClassName,
        ].join(" ")}
      >
        {value}
      </div>

      {!!comparisons.length && (
        <div className={salesStyle ? "mt-2 min-w-0 space-y-2" : "mt-auto min-w-0 pt-2 xl:pt-3 2xl:mt-2 2xl:space-y-2 2xl:pt-0"}>
          {comparisons.map((row, idx) => (
            <div
              key={`${row.label}-${idx}`}
              className={[
                "flex min-w-0 justify-between gap-2 leading-tight tabular-nums",
                salesStyle
                  ? "items-end text-[9.5px] sm:text-[10px] 2xl:text-xs"
                  : "items-center text-[10px] xl:text-[11px] 2xl:mt-2 2xl:items-end 2xl:gap-3 2xl:text-xs",
              ].join(" ")}
            >
              <div className={salesStyle ? "flex min-w-0 flex-1 flex-col text-charcoal-500" : "flex min-w-0 flex-1 flex-wrap items-baseline gap-x-1 gap-y-0.5 text-charcoal-500 2xl:block"}>
                <span className={salesStyle ? "truncate" : "shrink-0 2xl:block"}>
                  {row.label}:
                </span>

                <span
                  className={truncateComparisonValues
                    ? "block min-w-0 max-w-full truncate font-medium"
                    : salesStyle ? "min-w-0 break-words font-medium" : "min-w-0 break-words font-medium 2xl:whitespace-nowrap"}
                  title={truncateComparisonValues ? row.valueText : undefined}
                >
                  {row.valueText}
                </span>
              </div>

              <div
                className={[
                  "shrink-0 whitespace-nowrap font-semibold",
                  row.deltaClassName ?? "text-gray-400",
                ].join(" ")}
              >
                {row.deltaText}
              </div>
            </div>
          ))}
        </div>
      )}
    </div>
  );
};

export default SummaryMetricCard;
