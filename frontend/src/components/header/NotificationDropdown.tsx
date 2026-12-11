"use client";

import Link from "next/link";
import { Bell, CircleCheck, Clock3, X } from "lucide-react";
import { useEffect, useMemo, useState } from "react";
import type { MouseEvent } from "react";
import type { DashboardActionItem } from "@/components/dashboard/DashboardActionItemsTab";
import { getActionItemsHref, openActionItemsOnCurrentPage } from "@/lib/dashboard/actionItems";
import type { ActionStatus } from "@/lib/dashboard/actionLifecycle";
import { useTeamAssignments } from "@/components/context/TeamAssignmentsContext";
import { assignmentStatusStyle, formatAssignmentDate, matchesAssignment } from "@/lib/dashboard/teamAssignments";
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
  const [showAllAssignments, setShowAllAssignments] = useState(false);
  const [showAllComments, setShowAllComments] = useState(false);
  const { role, assignments, refresh, openAssignment } = useTeamAssignments();
  const unreadComments = useMemo(() => assignments.flatMap(({ id, item, unread_comment }) => (
    unread_comment ? [{ assignmentId: id, title: item.title, comment: unread_comment }] : []
  )).sort((a, b) => Date.parse(b.comment.at) - Date.parse(a.comment.at)), [assignments]);
  const commentPreview = showAllComments ? unreadComments : unreadComments.slice(0, 3);
  const sortedAssignments = useMemo(() => [...assignments].sort((a, b) => {
    const byAssignee = role === "member" ? Number(b.can_act) - Number(a.can_act) : 0;
    const byUnread = role === "member" && a.can_act && b.can_act ? Number(Boolean(a.seen_at)) - Number(Boolean(b.seen_at)) : 0;
    const updatedAt = (row: typeof a) => Date.parse(row.resolved_at ?? row.taken_at ?? row.assigned_at);
    return byAssignee || byUnread || updatedAt(b) - updatedAt(a);
  }), [assignments, role]);
  const assignedPreview = showAllAssignments ? sortedAssignments : sortedAssignments.slice(0, 3);
  const assignedUnread = role === "member" ? assignments.filter((row) => row.can_act && !row.seen_at) : [];
  const unassignedItems = useMemo(() => items.filter((item) => !assignments.some((row) => (
    row.status !== "Resolved" && matchesAssignment(row, item, row) &&
    getActionItemsHref(row.country, row.month, String(row.year)).toLowerCase() === viewAllHref?.toLowerCase()
  ))), [assignments, items, viewAllHref]);
  const statusKey = (item: DashboardActionItem) => `${viewAllHref}:${item.id}:${item.status ?? "open"}:${item.statusUpdatedAt ?? 0}`;
  const notifications = useMemo(() => [...resolvedItems, ...unassignedItems].sort(
    (a, b) => (b.statusUpdatedAt ?? 0) - (a.statusUpdatedAt ?? 0)
  ), [unassignedItems, resolvedItems]);
  const total = unassignedItems.length + resolvedItems.filter((item) => !seenIds.has(statusKey(item))).length + assignedUnread.length +
    unreadComments.reduce((count, { comment }) => count + comment.count, 0);
  const preview = useMemo(() => notifications.slice(0, Math.ceil(notifications.length / 2)), [notifications]);

  useEffect(() => {
    if (isOpen) setSeenIds((previous) => new Set([
      ...previous, ...preview.map((item) => `${viewAllHref}:${item.id}:${item.status ?? "open"}:${item.statusUpdatedAt ?? 0}`),
    ]));
  }, [isOpen, preview, viewAllHref]);

  const unread = !isOpen ? [
    ...preview.map(statusKey).filter((key) => !seenIds.has(key)),
    ...assignedUnread.map((row) => `${row.id}:${row.assigned_at}`),
    ...unreadComments.map(({ comment }) => comment.id),
  ].join("|") : "";

  const dashboardPreview = preview.length > 0 ? (
    <ul className="divide-y divide-slate-100 dark:divide-slate-800">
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
  ) : null;

  return (
    <div className="relative">
      <button
        type="button"
        aria-label={`Action Item notifications (${total})`}
        aria-expanded={isOpen}
        className="dropdown-toggle relative flex h-7 w-7 items-center justify-center rounded-full bg-blue-700 text-yellow-200 sm:h-8 sm:w-8"
        onClick={(event) => {
          if (!isOpen) {
            setShowAllAssignments(false);
            setShowAllComments(false);
            void refresh();
          }
          onToggle(event);
        }}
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

        <div className="min-h-0 overflow-y-auto">
        {commentPreview.length > 0 && (
          <section aria-label="New Action Item comments" className="border-b border-slate-200 dark:border-slate-700">
            <p className="px-4 pb-1 pt-3 text-xs font-semibold text-slate-600 dark:text-slate-300">New comments</p>
            <ul className="divide-y divide-slate-100 dark:divide-slate-800">
              {commentPreview.map(({ assignmentId, title, comment }) => <li key={assignmentId}>
                <button type="button" onClick={() => { openAssignment(assignmentId, comment.id); onClose(); }} className="block w-full border-s-2 border-[#5AA48F] px-4 py-2.5 text-start hover:bg-slate-50 dark:hover:bg-slate-800">
                  <span className="text-[11px] font-semibold text-[#087764] dark:text-[#8ED6C5]">{comment.count === 1 ? "New comment" : `${comment.count} new comments`}</span>
                  <p className="mt-1 text-sm font-semibold text-slate-900 dark:text-white">{title}</p>
                  <p className="mt-0.5 line-clamp-2 break-words text-xs text-slate-600 dark:text-slate-300"><strong>{comment.author_name}</strong> · {comment.preview}</p>
                  <time className="mt-0.5 block text-xs text-slate-600 dark:text-slate-300" dateTime={comment.at}>{formatAssignmentDate(comment.at)}</time>
                </button>
              </li>)}
            </ul>
            {unreadComments.length > 3 && <button type="button" onClick={() => setShowAllComments((show) => !show)} aria-expanded={showAllComments}
              className="block w-full px-4 py-2 text-start text-sm font-semibold text-[#087764] hover:bg-slate-50 dark:text-[#8ED6C5] dark:hover:bg-slate-800">
              {showAllComments ? "Show fewer comments" : "Show all new comments"}
            </button>}
          </section>
        )}
        {role === "owner" && dashboardPreview}
        {assignedPreview.length > 0 && (
          <section aria-label="Assigned action items" className="border-b border-slate-200 dark:border-slate-700">
            <p className="px-4 pb-1 pt-3 text-xs font-semibold text-slate-600 dark:text-slate-300">Team assignments</p>
            <ul className="divide-y divide-slate-100 dark:divide-slate-800">
              {assignedPreview.map((row) => <li key={row.id}>
                <button type="button" onClick={() => { openAssignment(row.id); onClose(); }} className="block w-full px-4 py-2.5 text-start hover:bg-slate-50 dark:hover:bg-slate-800">
                  <span className={`rounded-full px-2 py-0.5 text-[11px] font-semibold ${assignmentStatusStyle[row.status]}`}>{row.status}</span>
                  {role === "member" && row.can_act && !row.seen_at && <span className="ms-2 text-[11px] font-semibold text-[#087764] dark:text-[#8ED6C5]">New</span>}
                  <p className="mt-1 text-sm font-semibold text-slate-900 dark:text-white">{row.item.title}</p>
                  {row.item.category === "Custom" && <p className="mt-1 line-clamp-2 whitespace-pre-line break-words text-xs text-slate-600 dark:text-slate-300">{row.item.reason}</p>}
                  <p className="text-xs capitalize text-slate-600 dark:text-slate-300">{row.country.toUpperCase()} · {row.month} {row.year} · {role === "member" && row.can_act ? "Assigned to you" : row.member_name}</p>
                  <p className="mt-0.5 text-xs text-slate-600 dark:text-slate-300">{row.assigned_by_name ? `Assigned by ${row.assigned_by_name} · ` : "Assigned "}<time dateTime={row.assigned_at}>{formatAssignmentDate(row.assigned_at)}</time></p>
                </button>
              </li>)}
            </ul>
            {sortedAssignments.length > 3 && <button type="button" onClick={() => setShowAllAssignments((show) => !show)} aria-expanded={showAllAssignments}
              className="block w-full px-4 py-2 text-start text-sm font-semibold text-[#087764] hover:bg-slate-50 dark:text-[#8ED6C5] dark:hover:bg-slate-800">
              {showAllAssignments ? "Show fewer assignments" : "Show all assignments"}
            </button>}
          </section>
        )}
        {role !== "owner" && dashboardPreview}
        {preview.length === 0 && assignedPreview.length === 0 && commentPreview.length === 0 && (
          <p role="status" className="px-4 py-6 text-sm text-slate-600 dark:text-slate-300">
            {loading ? "Loading action items…" : error || "No action items for this period."}
          </p>
        )}
        </div>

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
