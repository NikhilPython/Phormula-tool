"use client";

import { createContext, useCallback, useContext, useEffect, useMemo, useRef, useState, type ReactNode } from "react";
import { useStore } from "react-redux";
import { useAppDispatch, useAppSelector } from "@/lib/hooks";
import type { RootState } from "@/lib/store";
import { consumeMemberAssignmentPrompt } from "@/lib/features/auth/authSlice";
import { readMemberSessionId } from "@/lib/memberCountryAccess";
import { assignmentRequest, type AssignmentList, type TeamAssignment } from "@/lib/dashboard/teamAssignments";

type TeamAssignmentsContextType = {
  role: AssignmentList["role"] | null;
  assignments: TeamAssignment[];
  loading: boolean;
  error: string | null;
  refresh: () => Promise<void>;
  saveAssignment: (assignment: TeamAssignment) => void;
  activeAssignmentId: string | null;
  activeCommentId: string | null;
  openAssignment: (id: string, commentId?: string) => void;
  closeAssignment: () => void;
};

const empty: TeamAssignmentsContextType = {
  role: null, assignments: [], loading: true, error: null,
  refresh: async () => {}, saveAssignment: () => {},
  activeAssignmentId: null, activeCommentId: null, openAssignment: () => {}, closeAssignment: () => {},
};
const TeamAssignmentsContext = createContext(empty);
const statusOrder = { Pending: 0, "Action Taken": 1, Resolved: 2 };

export function TeamAssignmentsProvider({ children }: { children: ReactNode }) {
  const token = useAppSelector((state) => state.auth.token);
  const dispatch = useAppDispatch();
  const store = useStore<RootState>();
  const sessionRole = useMemo(() => {
    if (!token) return null;
    return readMemberSessionId(token) ? "member" : "owner";
  }, [token]);
  const [state, setState] = useState<{ token: string; data: AssignmentList } | null>(null);
  const [failure, setFailure] = useState<{ token: string; message: string } | null>(null);
  const request = useRef<AbortController | null>(null);
  const [selection, setSelection] = useState<{ token: string | null; id: string; commentId?: string } | null>(null);
  const openAssignment = useCallback((id: string, commentId?: string) => setSelection({ token, id, commentId }), [token]);
  const closeAssignment = useCallback(() => {
    setSelection(null);
    const url = new URL(window.location.href);
    if (url.searchParams.has("assignment")) {
      url.searchParams.delete("assignment");
      window.history.replaceState(null, "", url);
    }
  }, []);

  const refresh = useCallback(async () => {
    if (!token) return;
    request.current?.abort();
    const controller = new AbortController();
    request.current = controller;
    try {
      const data = await assignmentRequest<AssignmentList>("", { signal: controller.signal }, token);
      if (!controller.signal.aborted) {
        setState({ token, data });
        setFailure(null);
        const auth = store.getState().auth;
        if (data.role === "member" && auth.token === token && auth.showMemberAssignmentPrompt) {
          dispatch(consumeMemberAssignmentPrompt());
          const pending = data.assignments.find((row) => row.can_act && row.status === "Pending" && !row.seen_at);
          if (pending && !new URLSearchParams(window.location.search).has("assignment")) {
            setSelection((current) => current?.token === token ? current : { token, id: pending.id });
          }
        }
      }
    } catch (error) {
      if (!controller.signal.aborted) {
        setState(null);
        setFailure({ token, message: error instanceof Error ? error.message : "Could not load assignments." });
      }
    }
  }, [token, dispatch, store]);

  useEffect(() => {
    if (!token) return;
    const refreshVisible = () => { if (document.visibilityState === "visible") void refresh(); };
    void refresh();
    const interval = window.setInterval(refreshVisible, 30_000);
    window.addEventListener("focus", refreshVisible);
    return () => {
      window.clearInterval(interval);
      window.removeEventListener("focus", refreshVisible);
      request.current?.abort();
    };
  }, [refresh, token]);

  const saveAssignment = useCallback((assignment: TeamAssignment) => {
    if (store.getState().auth.token !== token) return;
    request.current?.abort();
    setState((current) => {
      if (!token || !sessionRole) return current;
      if (!current || current.token !== token) return { token, data: { role: sessionRole, assignments: [assignment] } };
      const rows = current.data.assignments;
      const previous = rows.find(({ id }) => id === assignment.id);
      const order = previous ? Date.parse(assignment.assigned_at) - Date.parse(previous.assigned_at) : 1;
      if (previous && order < 0) return current;
      const commentState = previous && (previous.comment_updated_at ?? "") > (assignment.comment_updated_at ?? "") ? previous : assignment;
      const next = previous && order === 0 && previous.assigned_at === assignment.assigned_at ? {
        ...(statusOrder[previous.status] > statusOrder[assignment.status] ? previous : assignment),
        seen_at: assignment.seen_at ?? previous.seen_at,
        email_sent_at: assignment.email_sent_at ?? previous.email_sent_at,
        activity_updated_at: (previous.activity_updated_at ?? "") > (assignment.activity_updated_at ?? "") ? previous.activity_updated_at : assignment.activity_updated_at,
        unread_comment: commentState.unread_comment,
        comment_updated_at: commentState.comment_updated_at,
      } : assignment;
      return { ...current, data: { ...current.data, assignments: [next, ...rows.filter(({ id }) => id !== assignment.id)] } };
    });
  }, [sessionRole, token, store]);

  const data = state?.token === token ? state?.data : null;
  const error = failure?.token === token ? failure?.message ?? null : null;
  const activeAssignmentId = selection?.token === token ? selection?.id ?? null : null;
  const activeCommentId = selection?.token === token ? selection?.commentId ?? null : null;
  const value = useMemo(() => ({
    role: data?.role ?? sessionRole, assignments: data?.assignments ?? empty.assignments,
    loading: !data && !error, error, refresh, saveAssignment, activeAssignmentId, activeCommentId, openAssignment, closeAssignment,
  }), [data, error, refresh, saveAssignment, activeAssignmentId, activeCommentId, openAssignment, closeAssignment, sessionRole]);
  return <TeamAssignmentsContext.Provider value={value}>{children}</TeamAssignmentsContext.Provider>;
}

export function useTeamAssignments() {
  return useContext(TeamAssignmentsContext);
}
