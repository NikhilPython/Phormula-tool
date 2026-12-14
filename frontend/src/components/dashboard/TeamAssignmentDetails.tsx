"use client";

import Link from "next/link";
import { useSearchParams } from "next/navigation";
import { Suspense, useEffect, useRef, useState, type FormEvent, type ReactNode } from "react";
import { useTeamAssignments } from "@/components/context/TeamAssignmentsContext";
import { Modal } from "@/components/ui/modal";
import {
  assignedActionDestination, assignmentRequest, assignmentStatusStyle, formatAssignmentDate,
  getAssignmentId, updateMemberAssignment, type AssignmentEvent, type TeamAssignment,
} from "@/lib/dashboard/teamAssignments";
import AssignActionItemDialog from "./AssignActionItemDialog";

function AssignmentLink() {
  const search = useSearchParams();
  const { openAssignment, closeAssignment, saveAssignment, refresh } = useTeamAssignments();
  const linkedId = getAssignmentId(search.toString());
  const [rejectedId, setRejectedId] = useState<string | null>(null);

  useEffect(() => {
    if (!linkedId) return;
    const controller = new AbortController();
    setRejectedId(null);
    void assignmentRequest<{ assignment: TeamAssignment }>(`/${linkedId}/link`, { signal: controller.signal })
      .then(({ assignment }) => {
        if (controller.signal.aborted) return;
        saveAssignment(assignment);
        openAssignment(assignment.id);
        void refresh();
      })
      .catch(() => { if (!controller.signal.aborted) setRejectedId(linkedId); });
    return () => controller.abort();
  }, [linkedId, openAssignment, saveAssignment, refresh]);

  if (!linkedId || rejectedId !== linkedId) return null;
  return <Modal isOpen onClose={closeAssignment} className="mx-4 max-w-sm border border-slate-200 p-6 shadow-xl dark:border-slate-700">
    <section role="dialog" aria-modal="true" aria-labelledby="assignment-link-title">
      <h2 id="assignment-link-title" className="font-semibold text-slate-900 dark:text-white">Assignment link unavailable</h2>
      <p className="mt-2 text-sm text-slate-600 dark:text-slate-300">Open this link while signed in as the assigned team member.</p>
      <button type="button" onClick={closeAssignment} className="mt-4 rounded-lg border border-slate-300 px-3 py-2 text-sm dark:border-slate-600">Close</button>
    </section>
  </Modal>;
}

const ACTIVITY_PAGE_SIZE = 3;
const detailsBodyClass = "min-h-24 overflow-y-auto overscroll-contain px-4 py-4 sm:px-6";

function AssignmentActivity({ id, updatedAt, unreadCommentId, children }: {
  id: string;
  updatedAt: string | null;
  unreadCommentId?: string;
  children: ReactNode;
}) {
  const { activeCommentId, saveAssignment } = useTeamAssignments();
  const [events, setEvents] = useState<AssignmentEvent[] | null>(null);
  const [comment, setComment] = useState("");
  const [posting, setPosting] = useState(false);
  const [loadError, setLoadError] = useState("");
  const [postError, setPostError] = useState("");
  const [retry, setRetry] = useState(0);
  const [readRetry, setReadRetry] = useState(0);
  const [readError, setReadError] = useState(false);
  const [visibleCount, setVisibleCount] = useState(ACTIVITY_PAGE_SIZE);
  const pendingComment = useRef<{ text: string; id: string } | null>(null);
  const selectedComment = useRef<HTMLLIElement | null>(null);
  const focusedCommentId = useRef<string | null>(null);
  const firstVisibleIndex = Math.max(0, (events?.length ?? 0) - visibleCount);
  // Keep a linked comment in view even if it falls outside the recent entries.
  const visibleEvents = events?.filter((event, index) => index >= firstVisibleIndex || (event.type === "comment" && event.id === activeCommentId)) ?? [];
  const remainingCount = (events?.length ?? 0) - visibleEvents.length;
  const displayedUnreadId = unreadCommentId && events?.some((event) => event.type === "comment" && event.id === unreadCommentId) ? unreadCommentId : null;

  useEffect(() => {
    const controller = new AbortController();
    void assignmentRequest<{ activity: AssignmentEvent[] }>(`/${id}/activity`, { signal: controller.signal })
      .then(({ activity }) => {
        if (controller.signal.aborted) return;
        setEvents((current) => !current || current.length <= activity.length ? activity : current);
        setLoadError("");
      })
      .catch((error) => {
        if (!controller.signal.aborted) setLoadError(error instanceof Error ? error.message : "Could not load activity.");
      });
    return () => controller.abort();
  }, [id, updatedAt, retry]);

  useEffect(() => {
    if (!activeCommentId || !selectedComment.current || focusedCommentId.current === activeCommentId) return;
    focusedCommentId.current = activeCommentId;
    selectedComment.current.focus({ preventScroll: true });
    selectedComment.current.scrollIntoView({ block: "nearest" });
  }, [activeCommentId, events]);

  useEffect(() => {
    if (!displayedUnreadId) return;
    const controller = new AbortController();
    void assignmentRequest<{ assignment: TeamAssignment }>(`/${id}/activity/seen`, {
      method: "POST", body: JSON.stringify({ comment_id: displayedUnreadId }), signal: controller.signal,
    }).then(({ assignment }) => {
      if (controller.signal.aborted) return;
      setReadError(false);
      saveAssignment(assignment);
    }).catch(() => { if (!controller.signal.aborted) setReadError(true); });
    return () => controller.abort();
  }, [id, displayedUnreadId, readRetry, saveAssignment]);

  async function postComment(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    const text = comment.trim();
    if (!text || posting) return;
    setPosting(true);
    setPostError("");
    try {
      if (pendingComment.current?.text !== text) pendingComment.current = { text, id: crypto.randomUUID() };
      const { activity } = await assignmentRequest<{ activity: AssignmentEvent[] }>(`/${id}/comments`, {
        method: "POST", body: JSON.stringify({ comment: text, request_id: pendingComment.current.id }),
      });
      setEvents((current) => !current || current.length <= activity.length ? activity : current);
      setLoadError("");
      setComment("");
      pendingComment.current = null;
    } catch (error) {
      setPostError(error instanceof Error ? error.message : "Could not post your comment.");
    } finally {
      setPosting(false);
    }
  }

  return <>
    <div className={detailsBodyClass}>
      {children}
      <section className="mt-4 border-t border-slate-200 pt-3 dark:border-slate-700" aria-labelledby="assignment-activity-title">
        <div className="sticky top-0 z-10 flex flex-wrap items-center justify-between gap-x-3 gap-y-1 bg-white py-1 dark:bg-gray-900">
          <h3 id="assignment-activity-title" className="text-sm font-semibold text-slate-900 dark:text-white">Activity</h3>
          <div className="flex flex-wrap gap-x-3 text-xs font-semibold text-[#087D68] dark:text-[#8ED6C5]">
            {remainingCount > 0 && <button type="button" aria-controls="assignment-activity-history" className="rounded py-1 hover:underline"
              onClick={() => setVisibleCount((count) => count + ACTIVITY_PAGE_SIZE)}>Show earlier ({remainingCount})</button>}
            {visibleCount > ACTIVITY_PAGE_SIZE && <button type="button" aria-controls="assignment-activity-history" className="rounded py-1 hover:underline"
              onClick={() => setVisibleCount(ACTIVITY_PAGE_SIZE)}>Show recent</button>}
          </div>
        </div>
        {visibleEvents.length > 0 && <ol id="assignment-activity-history" className="mt-2.5 space-y-2.5 border-s-2 border-[#BBD7D0] ps-3" aria-label="Action item history">
          {visibleEvents.map((event) => {
            const selected = event.type === "comment" && event.id === activeCommentId;
            return <li key={event.type === "comment" ? event.id : `${event.type}-${event.at}`} ref={selected ? selectedComment : undefined} tabIndex={selected ? -1 : undefined}
              className={`text-sm text-slate-700 dark:text-slate-200 ${selected ? "scroll-mt-10 rounded-lg bg-[#EDF8F5] p-2 ring-1 ring-[#9FD1C6] dark:bg-slate-800" : ""}`}>
              <div className="flex flex-wrap justify-between gap-x-3">
                <p className="min-w-0 break-words"><strong>{event.actor_name}</strong>{" "}
                  {event.type === "assigned" ? <>assigned this item to <strong>{event.assignee_name}</strong></> :
                    event.type === "reassigned" ? <>reassigned this item to <strong>{event.assignee_name}</strong></> :
                    event.type === "taken" ? "marked Action Taken" : event.type === "resolved" ? "marked Resolved" : "commented"}
                </p>
                <time dateTime={event.at} className="text-xs text-slate-500 dark:text-slate-400">{formatAssignmentDate(event.at)}</time>
              </div>
              {event.type === "comment" && <p className="mt-1 whitespace-pre-wrap break-words rounded-lg bg-slate-50 p-2.5 dark:bg-slate-800">{event.comment}</p>}
            </li>;
          })}
        </ol>}
        {!events && !loadError && <p role="status" className="mt-2 text-xs text-slate-500 dark:text-slate-400">Loading activity…</p>}
        {loadError && <p role="alert" className="mt-2 text-sm text-red-700 dark:text-red-300">{loadError}{" "}
          <button type="button" className="font-semibold underline" onClick={() => setRetry((value) => value + 1)}>Retry</button>
        </p>}
        {displayedUnreadId && readError && <p role="status" className="mt-2 text-xs text-slate-600 dark:text-slate-300">
          Comment notification is still unread. <button type="button" className="font-semibold underline" onClick={() => setReadRetry((value) => value + 1)}>Retry</button>
        </p>}
      </section>
    </div>
    <form onSubmit={postComment} className="grid shrink-0 grid-cols-[minmax(0,1fr)_auto] items-end gap-x-2 gap-y-1.5 border-t border-slate-200 px-4 py-3 sm:px-6 dark:border-slate-700">
      <label htmlFor="assignment-comment" className="col-span-2 text-sm font-medium text-slate-700 dark:text-slate-200">Add a comment</label>
      <textarea id="assignment-comment" rows={2} maxLength={2000} required disabled={posting} value={comment}
        onChange={(event) => setComment(event.target.value)} className="block w-full resize-none rounded-lg border border-slate-300 bg-white p-2.5 text-sm dark:border-slate-600 dark:bg-slate-900" />
      <button type="submit" disabled={posting || !comment.trim()} className="rounded-lg border border-[#AFC9C3] px-3 py-2 text-sm font-semibold text-[#087D68] disabled:opacity-50 dark:text-[#8ED6C5]">
        {posting ? "Posting…" : "Post comment"}
      </button>
      {postError && <p role="alert" className="col-span-2 text-sm text-red-700 dark:text-red-300">{postError}</p>}
    </form>
  </>;
}

function AssignmentDetails({ row, onReassign }: { row: TeamAssignment; onReassign: () => void }) {
  const { role, saveAssignment, closeAssignment } = useTeamAssignments();
  const [saving, setSaving] = useState(false);
  const [feedback, setFeedback] = useState("");
  const ownAssignment = role === "member" && row.can_act;
  const custom = row.item.category === "Custom";
  const unseenId = ownAssignment && !row.seen_at ? row.id : null;

  useEffect(() => {
    if (!unseenId) return;
    const controller = new AbortController();
    void updateMemberAssignment(unseenId, "seen", controller.signal)
      .then(({ assignment }) => { if (!controller.signal.aborted) saveAssignment(assignment); }).catch(() => {});
    return () => controller.abort();
  }, [unseenId, saveAssignment]);

  async function update(operation: "take" | "email" | "resolve") {
    setSaving(true);
    setFeedback("");
    try {
      const { assignment } = operation === "take"
        ? await updateMemberAssignment(row.id, "take")
        : await assignmentRequest<{ assignment: TeamAssignment }>(`/${row.id}/${operation}`, { method: "POST" });
      saveAssignment(assignment);
      if (operation === "email") setFeedback(assignment.email_sent_at ? "Assignment email sent." : "Email could not be sent. The assignment is visible in the member’s bell.");
    } catch (error) {
      setFeedback(error instanceof Error ? error.message : "Could not update this assignment.");
    } finally {
      setSaving(false);
    }
  }

  const summary = <>
    <p className="whitespace-pre-wrap break-words text-sm text-slate-700 dark:text-slate-200">
      {row.status === "Resolved" && !custom ? "Latest dashboard data confirms the issue is cleared." : row.item.reason}
    </p>
    {row.status !== "Resolved" && row.item.metrics.length > 0 && <dl className="mt-3 flex flex-wrap gap-x-5 gap-y-2">
      {row.item.metrics.map(({ label, value }) => <div key={label} className="flex flex-col-reverse gap-0.5">
        <dt className="text-xs text-slate-600 dark:text-slate-300">{label}</dt>
        <dd className="text-sm font-semibold text-slate-900 dark:text-white">{value}</dd>
      </div>)}
    </dl>}
    {!row.can_comment && <dl className="mt-4 space-y-2 rounded-lg bg-slate-50 p-3 text-sm dark:bg-slate-800">
      {([["Assigned", row.assigned_at], ["Action Taken", row.taken_at], ["Resolved", row.resolved_at]] as const).map(([label, value]) => (
        <div key={label} className="flex flex-wrap justify-between gap-x-3">
          <dt className="font-medium text-slate-700 dark:text-slate-200">{label}</dt>
          <dd className="text-slate-600 dark:text-slate-300">{value ? <time dateTime={value}>{formatAssignmentDate(value)}</time> : "—"}</dd>
        </div>
      ))}
    </dl>}
  </>;

  return <>
    <header className="grid shrink-0 grid-cols-[minmax(0,1fr)_auto] items-start gap-x-2 gap-y-1 border-b border-slate-200 px-4 py-4 sm:px-6 dark:border-slate-700">
      <h2 id="team-assignment-title" className="col-span-2 min-w-0 break-words text-lg font-semibold text-slate-900 sm:col-span-1 dark:text-white">{row.item.title}</h2>
      <p className="col-start-1 row-start-2 break-words text-sm text-slate-600 sm:col-span-2 dark:text-slate-300"><span className="capitalize">{row.country.toUpperCase()} · {row.month} {row.year}</span> · {ownAssignment ? "Assigned to you" : `Assigned to ${row.member_name}`}</p>
      <span className={`col-start-2 row-start-2 justify-self-end rounded-full px-2.5 py-1 text-xs font-semibold sm:row-start-1 ${assignmentStatusStyle[row.status]}`}>{row.status}</span>
    </header>
    {row.can_comment ? (
      <AssignmentActivity id={row.id} updatedAt={row.activity_updated_at} unreadCommentId={row.unread_comment?.id}>
        {summary}
      </AssignmentActivity>
    ) : <div className={detailsBodyClass}>{summary}</div>}
    <footer className="shrink-0 border-t border-slate-200 px-4 py-3 sm:px-6 dark:border-slate-700">
      {feedback && <p role="status" className="mb-2 text-sm text-slate-700 dark:text-slate-200">{feedback}</p>}
      <div className="flex flex-wrap justify-end gap-2">
        <button type="button" onClick={closeAssignment} className="rounded-lg border border-slate-300 px-3 py-2 text-sm dark:border-slate-600">Close</button>
        {!custom && row.status !== "Resolved" && (role === "owner" || ownAssignment) && <Link href={assignedActionDestination(row.item, row)} onClick={closeAssignment} className="rounded-lg border border-[#AFC9C3] px-3 py-2 text-sm font-semibold text-[#087D68] dark:text-[#8ED6C5]">
          {row.item.action}
        </Link>}
        {row.can_reassign && row.status !== "Resolved" && (
          <button type="button" onClick={onReassign} className="rounded-lg border border-[#AFC9C3] px-3 py-2 text-sm font-semibold text-[#087D68] dark:text-[#8ED6C5]">Reassign</button>
        )}
        {row.can_retry_email && row.status !== "Resolved" && !row.email_sent_at && (
          <button type="button" disabled={saving} onClick={() => void update("email")} className="rounded-lg border border-[#AFC9C3] px-3 py-2 text-sm font-semibold text-[#087D68] disabled:opacity-50 dark:text-[#8ED6C5]">{saving ? "Sending…" : "Retry email"}</button>
        )}
        {ownAssignment && row.status === "Pending" && (
          <button type="button" disabled={saving} onClick={() => void update("take")} className="rounded-lg bg-[#087D68] px-3 py-2 text-sm font-semibold text-white disabled:opacity-50">{saving ? "Saving…" : "Mark action taken"}</button>
        )}
        {custom && role === "owner" && row.status === "Action Taken" && (
          <button type="button" disabled={saving} onClick={() => void update("resolve")} className="rounded-lg bg-[#087D68] px-3 py-2 text-sm font-semibold text-white disabled:opacity-50">{saving ? "Saving…" : "Mark resolved"}</button>
        )}
      </div>
    </footer>
  </>;
}

export default function TeamAssignmentDetails() {
  const { activeAssignmentId, assignments, closeAssignment, loading, error } = useTeamAssignments();
  const [reassignment, setReassignment] = useState<TeamAssignment | null>(null);
  const row = assignments.find(({ id }) => id === activeAssignmentId);
  const reassigning = reassignment?.id === activeAssignmentId ? reassignment : null;

  return <>
    <Suspense fallback={null}><AssignmentLink /></Suspense>
    {reassigning && <AssignActionItemDialog item={reassigning.item} scope={reassigning} existing={reassigning} onClose={() => setReassignment(null)} />}
    {activeAssignmentId && !reassigning && <Modal isOpen onClose={closeAssignment} className="mx-3 flex max-h-[90dvh] max-w-xl flex-col overflow-y-auto border border-slate-200 shadow-xl sm:mx-4 dark:border-slate-700">
      <section role="dialog" aria-modal="true" aria-labelledby="team-assignment-title" className="flex min-h-0 flex-col">
        {row ? <AssignmentDetails key={row.id} row={row} onReassign={() => setReassignment(row)} /> : <div className="p-6">
          <h2 id="team-assignment-title" className="text-lg font-semibold text-slate-900 dark:text-white">Action item</h2>
          <p role="status" className="mt-2 text-sm text-slate-600 dark:text-slate-300">{loading ? "Loading assignment…" : error || "This assignment is unavailable for your account."}</p>
          <button type="button" onClick={closeAssignment} className="mt-4 rounded-lg border border-slate-300 px-3 py-2 text-sm dark:border-slate-600">Close</button>
        </div>}
      </section>
    </Modal>}
  </>;
}
