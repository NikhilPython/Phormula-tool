"use client";

import { useEffect, useRef, useState, type FormEvent } from "react";
import { Modal } from "@/components/ui/modal";
import { useTeamAssignments } from "@/components/context/TeamAssignmentsContext";
import AddMemberModal, { type AddedTeamMember } from "@/components/header/AddMemberModal";
import { useAppSelector } from "@/lib/hooks";
import { assignmentRequest, type AssignmentMember, type AssignmentScope, type TeamAssignment } from "@/lib/dashboard/teamAssignments";
import type { DashboardActionItem } from "./DashboardActionItemsTab";

export default function AssignActionItemDialog({ item, scope, existing, onClose, onCreated }: {
  item?: DashboardActionItem;
  scope: AssignmentScope;
  existing?: TeamAssignment;
  onClose: () => void;
  onCreated?: () => void;
}) {
  const { role, saveAssignment } = useTeamAssignments();
  const token = useAppSelector((state) => state.auth.token);
  const [title, setTitle] = useState("");
  const [description, setDescription] = useState("");
  const [selectedCountry, setSelectedCountry] = useState("");
  const [members, setMembers] = useState<AssignmentMember[] | null>(null);
  const [selected, setSelected] = useState("");
  const [saving, setSaving] = useState(false);
  const [error, setError] = useState("");
  const [emailFailed, setEmailFailed] = useState(false);
  const [addingMember, setAddingMember] = useState(false);
  const [addedMember, setAddedMember] = useState<AddedTeamMember | null>(null);
  const [retry, setRetry] = useState(0);
  const [memberLoadError, setMemberLoadError] = useState("");
  const pendingRequest = useRef<{ payload: string; id: string } | null>(null);
  const chooseCountry = !item && scope.country.toLowerCase() === "global";
  const country = chooseCountry ? selectedCountry : scope.country;
  const recipients = members?.filter(({ id }) => id !== existing?.member_id);
  const canSend = Boolean(selected && country && !saving && Number(selected) !== existing?.member_id &&
    (item || (title.trim() && description.trim())));

  useEffect(() => {
    if (!country) return;
    const controller = new AbortController();
    const addedMemberId = addedMember?.id;
    const query = new URLSearchParams({ country });
    void assignmentRequest<{ members: AssignmentMember[] }>(`/members?${query}`, { signal: controller.signal })
      .then(({ members }) => {
        if (controller.signal.aborted) return;
        setMembers(members);
        setSelected((value) => {
          if (addedMemberId !== undefined && members.some(({ id }) => id === addedMemberId)) return String(addedMemberId);
          return members.some(({ id }) => String(id) === value) ? value : "";
        });
      })
      .catch((error) => { if (!controller.signal.aborted) setMemberLoadError(error instanceof Error ? error.message : "Could not load members."); });
    return () => controller.abort();
  }, [country, addedMember, retry]);

  async function assign(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    if (!canSend) return;
    setSaving(true);
    setError("");
    try {
      let requestBody: string;
      if (item) {
        requestBody = JSON.stringify({
          ...scope, signal_id: existing?.item.id ?? item.id, member_id: Number(selected),
          observations: item.reconciliationObservations, assignment_id: existing?.id, expected_assignee_id: existing?.member_id,
        });
      } else {
        const draft = { country, month: scope.month, year: scope.year, title: title.trim(), description: description.trim(), member_id: Number(selected) };
        const payload = JSON.stringify(draft);
        if (pendingRequest.current?.payload !== payload) pendingRequest.current = { payload, id: crypto.randomUUID() };
        requestBody = JSON.stringify({ ...draft, request_id: pendingRequest.current.id });
      }
      const { assignment } = await assignmentRequest<{ assignment: TeamAssignment }>(item ? "" : "/custom", { method: "POST", body: requestBody });
      saveAssignment(assignment);
      if (!item) onCreated?.();
      if (assignment.email_sent_at) onClose();
      else setEmailFailed(true);
    } catch (error) {
      setError(error instanceof Error ? error.message : "Could not assign this action item.");
    } finally {
      setSaving(false);
    }
  }

  if (addingMember) {
    return <AddMemberModal
      isOpen
      token={token ?? undefined}
      requiredCountry={country}
      onClose={() => setAddingMember(false)}
      onSuccess={(member) => {
        setMembers(null);
        setSelected("");
        setError("");
        setMemberLoadError("");
        setAddedMember(member);
        setAddingMember(false);
      }}
    />;
  }

  return (
    <Modal isOpen onClose={() => { if (!saving) onClose(); }} className="mx-4 max-h-[90vh] max-w-md overflow-y-auto border border-slate-200 p-6 shadow-xl dark:border-slate-700">
      <section role="dialog" aria-modal="true" aria-labelledby="assign-action-item-title">
        <h2 id="assign-action-item-title" className="text-lg font-semibold text-slate-900 dark:text-white">
          {!item ? "New action item" : existing ? "Reassign action item" : "Send action item"}
        </h2>
        {item && <p className="mt-1 text-sm text-slate-600 dark:text-slate-300">{item.title}</p>}
        {emailFailed ? (
          <div className="mt-4">
            <p role="status" className="text-sm text-amber-800 dark:text-amber-200">Assigned and visible in the member’s bell. Email could not be sent. Select the status on this item to retry.</p>
            <button type="button" onClick={onClose} className="mt-4 rounded-lg bg-[#087D68] px-4 py-2 text-sm font-semibold text-white">Done</button>
          </div>
        ) : (
          <form onSubmit={assign} className="mt-4 space-y-4">
            {!item && <>
              <label className="block text-sm font-medium text-slate-700 dark:text-slate-200" htmlFor="custom-action-title">Title</label>
              <input id="custom-action-title" autoFocus required maxLength={120} value={title} onChange={(event) => setTitle(event.target.value)}
                disabled={saving} className="w-full rounded-lg border border-slate-300 bg-white p-2 text-sm dark:border-slate-600 dark:bg-slate-900" />
              <label className="block text-sm font-medium text-slate-700 dark:text-slate-200" htmlFor="custom-action-description">Description</label>
              <textarea id="custom-action-description" required maxLength={2000} rows={4} value={description} onChange={(event) => setDescription(event.target.value)}
                disabled={saving} className="w-full rounded-lg border border-slate-300 bg-white p-2 text-sm dark:border-slate-600 dark:bg-slate-900" />
              {chooseCountry ? <>
                <label className="block text-sm font-medium text-slate-700 dark:text-slate-200" htmlFor="custom-action-country">Country</label>
                <select id="custom-action-country" required value={country} disabled={saving} onChange={(event) => {
                  setSelectedCountry(event.target.value);
                  setMembers(null);
                  setSelected("");
                  setAddedMember(null);
                  setMemberLoadError("");
                  setError("");
                }} className="w-full rounded-lg border border-slate-300 bg-white p-2 text-sm dark:border-slate-600 dark:bg-slate-900">
                  <option value="">Select a country</option>
                  <option value="us">United States</option>
                  <option value="uk">United Kingdom</option>
                  <option value="ca">Canada</option>
                </select>
              </> : <p className="text-sm text-slate-600 dark:text-slate-300">Country {country.toUpperCase()}</p>}
            </>}
            <div className="flex flex-wrap items-center justify-between gap-2">
              <label className="text-sm font-medium text-slate-700 dark:text-slate-200" htmlFor="action-item-member">Team member</label>
              {role === "owner" && country && country.toLowerCase() !== "global" && <button type="button" disabled={saving}
                onClick={() => setAddingMember(true)} className="rounded-md border border-[#AFC9C3] px-2.5 py-1 text-xs font-semibold text-[#087D68] hover:bg-[#EDF8F5] disabled:opacity-50 dark:text-[#8ED6C5] dark:hover:bg-slate-800">
                + Add member
              </button>}
            </div>
            <select autoFocus={Boolean(item)} id="action-item-member" value={selected} onChange={(event) => setSelected(event.target.value)}
              disabled={saving || !recipients?.length} required className="w-full rounded-lg border border-slate-300 bg-white p-2 text-sm dark:border-slate-600 dark:bg-slate-900">
              <option value="">{!country ? "Choose a country first" : members ? "Select a member" : memberLoadError ? "Members unavailable" : "Loading members…"}</option>
              {recipients?.map((member) => <option key={member.id} value={member.id}>
                {member.email && member.name !== member.email ? `${member.name} (${member.email})` : member.name}
              </option>)}
            </select>
            {recipients?.length === 0 && <p className="text-sm text-slate-600 dark:text-slate-300">
              {country.toLowerCase() === "global" ? "Open the action item in a country dashboard to send it." : `No eligible teammates have access to ${country.toUpperCase()}.`}
            </p>}
            {addedMember && <p role="status" className={`text-sm ${addedMember.invitationSent ? "text-[#087D68] dark:text-[#8ED6C5]" : "text-amber-800 dark:text-amber-200"}`}>
              {addedMember.invitationSent ? "Member added and invitation emailed." : "Member added. The invitation email could not be sent."}
            </p>}
            {memberLoadError && <p role="alert" className="text-sm text-red-700 dark:text-red-300">
              {memberLoadError}{" "}<button type="button" className="font-semibold underline" onClick={() => { setMemberLoadError(""); setRetry((value) => value + 1); }}>Retry</button>
            </p>}
            {error && <p role="alert" className="text-sm text-red-700 dark:text-red-300">{error}</p>}
            <div className="flex justify-end gap-2">
              <button type="button" disabled={saving} onClick={onClose} className="rounded-lg border border-slate-300 px-4 py-2 text-sm dark:border-slate-600">Cancel</button>
              <button type="submit" disabled={!canSend} className="rounded-lg bg-[#087D68] px-4 py-2 text-sm font-semibold text-white disabled:opacity-50">
                {saving ? "Sending…" : existing ? "Reassign" : item ? "Send" : "Create and send"}
              </button>
            </div>
          </form>
        )}
      </section>
    </Modal>
  );
}
