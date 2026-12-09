"use client";

import Link from "next/link";
import { Bell, CircleCheck, Clock3, X } from "lucide-react";
import { useEffect, useMemo, useState } from "react";
import type { MouseEvent } from "react";
import type { DashboardActionItem } from "@/components/dashboard/DashboardActionItemsTab";
import { openActionItemsOnCurrentPage } from "@/lib/dashboard/actionItems";
import type { ActionStatus } from "@/lib/dashboard/actionLifecycle";
import { Dropdown } from "../ui/dropdown/Dropdown";

const statusAppearance = {
  "Action Taken": {
    icon: Clock3,
    row: "border-s-sky-500 bg-sky-50/50 dark:border-s-sky-400 dark:bg-sky-950/30",
    badge: "border-sky-200 bg-sky-100 text-sky-800 dark:border-sky-800 dark:bg-sky-950 dark:text-sky-200",
  },
  "Action Resolved": {
    icon: CircleCheck,
    row: "border-s-emerald-500 bg-emerald-50/50 dark:border-s-emerald-400 dark:bg-emerald-950/30",
    badge: "border-emerald-200 bg-emerald-100 text-emerald-800 dark:border-emerald-800 dark:bg-emerald-950 dark:text-emerald-200",
  },
} satisfies Record<ActionStatus, { icon: typeof Clock3; row: string; badge: string }>;

export default function NotificationDropdown({
  items,
  resolvedItems,
  loading,
  error,
  viewAllHref,
  isOpen,
  onToggle,
  onClose,
}: {
  items: DashboardActionItem[];
  resolvedItems: DashboardActionItem[];
  loading: boolean;
  error?: string | null;
  viewAllHref: string | null;
  isOpen: boolean;
  onToggle: (event: MouseEvent<HTMLElement>) => void;
  onClose: () => void;
}) {
  const [seenIds, setSeenIds] = useState<Set<string>>(new Set());
  const statusKey = (item: DashboardActionItem) => `${viewAllHref}:${item.id}:${item.status ?? "open"}:${item.statusUpdatedAt ?? 0}`;
  const notifications = useMemo(() => [...resolvedItems, ...items].sort(
    (a, b) => (b.statusUpdatedAt ?? 0) - (a.statusUpdatedAt ?? 0)
  ), [items, resolvedItems]);
  const total = items.length + resolvedItems.filter((item) => !seenIds.has(statusKey(item))).length;
  const preview = useMemo(() => notifications.slice(0, Math.ceil(notifications.length / 2)), [notifications]);

  useEffect(() => {
    if (isOpen) setSeenIds((previous) => new Set([
      ...previous, ...preview.map((item) => `${viewAllHref}:${item.id}:${item.status ?? "open"}:${item.statusUpdatedAt ?? 0}`),
    ]));
  }, [isOpen, preview, viewAllHref]);

  const unread = !isOpen ? preview.map(statusKey).filter((key) => !seenIds.has(key)).join("|") : "";

  return (
    <div className="relative">
      <button
        type="button"
        aria-label={`Action Item notifications (${total})`}
        aria-expanded={isOpen}
        className="dropdown-toggle relative flex h-7 w-7 items-center justify-center rounded-full bg-blue-700 text-yellow-200 sm:h-8 sm:w-8"
        onClick={onToggle}
      >
        <Bell aria-hidden="true" size={16} />
        {total > 0 && (
          <span aria-hidden="true" className="absolute -right-1.5 -top-1.5 flex h-4 min-w-4">
            {unread && (
              <span key={unread} className="absolute inset-0 rounded-full bg-[#B75A5A] motion-safe:animate-ping motion-safe:[animation-iteration-count:3]" />
            )}
            <span className="relative flex min-w-4 items-center justify-center rounded-full bg-[#B75A5A] px-1 text-[10px] font-bold leading-none text-white ring-1 ring-white">
              {total}
            </span>
          </span>
        )}
      </button>

      <Dropdown
        isOpen={isOpen}
        onClose={onClose}
        className="absolute right-0 mt-3 flex max-h-[min(30rem,75vh)] w-[22rem] max-w-[calc(100vw-2rem)] flex-col overflow-hidden rounded-xl border border-slate-200 bg-white shadow-theme-lg max-sm:-right-9 dark:border-slate-700 dark:bg-gray-900"
      >
        <div className="flex items-center justify-between gap-3 border-b border-slate-200 px-4 py-3 dark:border-slate-700">
          <h2 className="font-semibold text-slate-900 dark:text-white">Action Items</h2>
          <button type="button" aria-label="Close notifications" onClick={onClose} className="rounded p-1 text-slate-500 hover:bg-slate-100 dark:hover:bg-slate-800">
            <X aria-hidden="true" size={18} />
          </button>
        </div>

        {preview.length > 0 ? (
          <ul className="divide-y divide-slate-100 overflow-y-auto dark:divide-slate-800">
            {preview.map((item) => {
              const appearance = item.status && statusAppearance[item.status];
              const StatusIcon = appearance?.icon;
              return (
                <li key={statusKey(item)} className={`border-s-2 py-3 ps-3.5 pe-4 ${appearance?.row ?? "border-s-transparent"}`}>
                  {appearance && StatusIcon ? (
                    <span className={`inline-flex items-center gap-1.5 rounded-full border px-2 py-0.5 text-[11px] font-semibold leading-4 ${appearance.badge}`}>
                      <StatusIcon aria-hidden="true" size={13} />
                      {item.status}
                    </span>
                  ) : (
                    <p className="text-xs font-medium text-slate-500 dark:text-slate-400">{item.priority}</p>
                  )}
                  <p className={`${appearance ? "mt-1.5" : "mt-0.5"} text-sm font-semibold text-slate-900 dark:text-white`}>{item.title}</p>
                  <p className="mt-1 text-xs text-slate-600 dark:text-slate-300">{item.status === "Action Resolved" ? "Latest data confirms the issue is cleared." : item.reason}</p>
                </li>
              );
            })}
          </ul>
        ) : (
          <p role="status" className="px-4 py-6 text-sm text-slate-600 dark:text-slate-300">
            {loading ? "Loading action items…" : error || "No action items for this period."}
          </p>
        )}

        {viewAllHref && (
          <Link
            href={viewAllHref}
            onClick={(event) => {
              setSeenIds((previous) => new Set([...previous, ...notifications.map(statusKey)]));
              openActionItemsOnCurrentPage(event, viewAllHref);
              onClose();
            }}
            className="block shrink-0 border-t border-slate-200 px-4 py-3 text-center text-sm font-semibold text-[#087764] hover:bg-slate-50 dark:border-slate-700 dark:text-[#8ED6C5] dark:hover:bg-slate-800"
          >
            View all
          </Link>
        )}
      </Dropdown>
    </div>
  );
}
