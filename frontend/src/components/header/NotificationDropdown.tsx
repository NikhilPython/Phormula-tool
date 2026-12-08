"use client";

import Link from "next/link";
import { Bell, X } from "lucide-react";
import { useEffect, useState } from "react";
import type { MouseEvent } from "react";
import type { DashboardActionItem } from "@/components/dashboard/DashboardActionItemsTab";
import { openActionItemsOnCurrentPage } from "@/lib/dashboard/actionItems";
import { Dropdown } from "../ui/dropdown/Dropdown";

export default function NotificationDropdown({
  items,
  loading,
  error,
  viewAllHref,
  isOpen,
  onToggle,
  onClose,
}: {
  items: DashboardActionItem[];
  loading: boolean;
  error?: string | null;
  viewAllHref: string;
  isOpen: boolean;
  onToggle: (event: MouseEvent<HTMLElement>) => void;
  onClose: () => void;
}) {
  const [seenIds, setSeenIds] = useState<Set<string>>(new Set());

  useEffect(() => {
    if (isOpen) setSeenIds(new Set(items.map((item) => item.id)));
  }, [isOpen, items]);

  const total = items.length;
  const preview = items.slice(0, Math.ceil(total / 2));
  const unread = !isOpen && items.some((item) => !seenIds.has(item.id));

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
              <span className="absolute inset-0 rounded-full bg-[#B75A5A] motion-safe:animate-ping motion-safe:[animation-iteration-count:3]" />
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
            {preview.map((item) => (
              <li key={item.id} className="px-4 py-3">
                <p className="text-xs font-medium text-slate-500 dark:text-slate-400">{item.priority}</p>
                <p className="mt-0.5 text-sm font-semibold text-slate-900 dark:text-white">{item.title}</p>
                <p className="mt-1 text-xs text-slate-600 dark:text-slate-300">{item.reason}</p>
              </li>
            ))}
          </ul>
        ) : (
          <p role="status" className="px-4 py-6 text-sm text-slate-600 dark:text-slate-300">
            {loading ? "Loading action items…" : error || "No action items for this period."}
          </p>
        )}

        <Link
          href={viewAllHref}
          onClick={(event) => {
            openActionItemsOnCurrentPage(event, viewAllHref);
            onClose();
          }}
          className="block shrink-0 border-t border-slate-200 px-4 py-3 text-center text-sm font-semibold text-[#087764] hover:bg-slate-50 dark:border-slate-700 dark:text-[#8ED6C5] dark:hover:bg-slate-800"
        >
          View all
        </Link>
      </Dropdown>
    </div>
  );
}
