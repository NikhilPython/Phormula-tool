"use client";

import { useEffect, useRef, useState } from "react";
import { ChevronLeft, ChevronRight } from "lucide-react";
import { FiCheck, FiEdit, FiX } from "react-icons/fi";
import ReactCountryFlag from "react-country-flag";
import { useHeaderNotifications } from "@/components/context/NotificationContext";
import Button from "@/components/ui/button/Button";
import {
  ACTION_THRESHOLD_MARKETS,
  DEFAULT_ACTION_THRESHOLDS,
  normalizeActionThresholdMarket,
  requestActionThresholds,
  type ActionThresholdMarket,
  type ActionThresholds,
} from "@/lib/dashboard/actionThresholds";
import BusinessOverviewInfoCard from "./BusinessOverviewInfoCard";

const FIELDS: { key: keyof ActionThresholds; label: string; max?: number }[] = [
  { key: "tacos_percent", label: "TACoS" },
  { key: "promotional_rebate_percent", label: "Promotional rebates" },
  { key: "fee_variance_percent", label: "Referral & FBA fee variance" },
  { key: "return_rate_percent", label: "Product returns", max: 100 },
];

type Draft = Record<keyof ActionThresholds, string>;
const toDraft = (values: ActionThresholds) => Object.fromEntries(
  FIELDS.map(({ key }) => [key, String(values[key])])
) as Draft;

export default function ActionItemThresholdsCard({
  currentCountry,
  countries,
  canEdit,
}: {
  currentCountry: string;
  countries: string[];
  canEdit: boolean;
}) {
  const preferred = normalizeActionThresholdMarket(currentCountry);
  const marketKeys = [...new Set([preferred, ...countries.map(normalizeActionThresholdMarket)]
    .filter((value): value is ActionThresholdMarket => value !== null))];
  if (!marketKeys.length) marketKeys.push("uk");
  const [selection, setSelection] = useState<{ routeCountry: string; market: ActionThresholdMarket } | null>(null);
  const market = selection?.routeCountry === currentCountry && marketKeys.includes(selection.market)
    ? selection.market : marketKeys[0];
  const index = marketKeys.indexOf(market);
  const meta = ACTION_THRESHOLD_MARKETS[market];
  const [saved, setSaved] = useState<{ market: ActionThresholdMarket; thresholds: ActionThresholds; defaults: ActionThresholds } | null>(null);
  const [edit, setEdit] = useState<{ market: ActionThresholdMarket; values: Draft } | null>(null);
  const [loading, setLoading] = useState(true);
  const [saving, setSaving] = useState(false);
  const [error, setError] = useState("");
  const [message, setMessage] = useState("");
  const [retry, setRetry] = useState(0);
  const anchor = useRef<HTMLDivElement>(null);
  const form = useRef<HTMLFormElement>(null);
  const saveRequest = useRef<AbortController | null>(null);
  const { refreshNotifications } = useHeaderNotifications();

  useEffect(() => {
    if (window.location.hash !== "#action-item-thresholds") return;
    const frame = requestAnimationFrame(() => anchor.current?.scrollIntoView({ block: "start" }));
    return () => cancelAnimationFrame(frame);
  }, []);

  useEffect(() => {
    const controller = new AbortController();
    setLoading(true);
    setError("");
    setMessage("");
    requestActionThresholds(market, controller.signal).then((result) => {
      if (!controller.signal.aborted) setSaved({ market, ...result });
    }).catch((failure: Error) => {
      if (!controller.signal.aborted) setError(failure.message);
    }).finally(() => {
      if (!controller.signal.aborted) setLoading(false);
    });
    return () => controller.abort();
  }, [market, retry]);

  useEffect(() => {
    setSaving(false);
    return () => saveRequest.current?.abort();
  }, [market]);

  const current = saved?.market === market ? saved : null;
  const defaults = current?.defaults ?? DEFAULT_ACTION_THRESHOLDS;
  const draft = edit?.market === market ? edit.values : null;
  const setDraft = (values: Draft | null) => setEdit(values ? { market, values } : null);
  const select = (next: ActionThresholdMarket) => setSelection({ routeCountry: currentCountry, market: next });
  const navigationDisabled = Boolean(draft) || saving;
  const selectMarket = (offset: number) => {
    const next = (index + offset + marketKeys.length) % marketKeys.length;
    select(marketKeys[next]);
  };

  const save = async () => {
    if (!draft || saving || !canEdit) return;
    const next = { ...defaults };
    for (const { key, label, max } of FIELDS) {
      const value = Number(draft[key]);
      if (!draft[key].trim() || !Number.isFinite(value) || value < 0 || (max !== undefined && value > max)) {
        setError(max !== undefined ? `${label} must be between 0 and ${max}%.` : `${label} must be a non-negative percentage.`);
        return;
      }
      next[key] = value;
    }
    const controller = new AbortController();
    saveRequest.current = controller;
    setSaving(true);
    setError("");
    try {
      const result = await requestActionThresholds(market, controller.signal, next);
      if (controller.signal.aborted) return;
      setSaved({ market, ...result });
      setDraft(null);
      setMessage("Alert thresholds saved.");
      void refreshNotifications();
    } catch (failure) {
      if (!controller.signal.aborted) setError(failure instanceof Error ? failure.message : "Could not save alert thresholds.");
    } finally {
      if (!controller.signal.aborted) setSaving(false);
    }
  };

  return (
    <div ref={anchor} id="action-item-thresholds" className="scroll-mt-5">
      <BusinessOverviewInfoCard
        title="Action Item Thresholds"
        action={canEdit && (
          <div className="flex h-9 min-w-20 items-center justify-end gap-2">
            {draft ? (
              <>
                <Button size="icon" title="Save" disabled={saving} onClick={() => form.current?.requestSubmit()}>
                  <FiCheck aria-hidden="true" />
                  <span className="sr-only">{saving ? "Saving thresholds" : "Save thresholds"}</span>
                </Button>
                <Button size="icon" variant="outline" title="Cancel" disabled={saving} onClick={() => { setDraft(null); setError(""); }}>
                  <FiX aria-hidden="true" />
                  <span className="sr-only">Cancel edit</span>
                </Button>
              </>
            ) : current && !loading && !error && (
              <button
                type="button"
                aria-label="Edit alert thresholds"
                title="Edit alert thresholds"
                className="flex h-8 w-8 items-center justify-center text-gray-700 dark:text-gray-300"
                onClick={() => { setMessage(""); setDraft(toDraft(current.thresholds)); }}
              >
                <FiEdit aria-hidden="true" className="text-lg" />
              </button>
            )}
          </div>
        )}
      >
        <div className="mb-5 flex items-center justify-between gap-3">
          <h3 className="text-base font-bold text-green-500 2xl:text-xl">{meta.name}</h3>
          <div className="flex shrink-0 items-center gap-3">
            {canEdit && <button type="button" disabled={!draft || saving} className={`whitespace-nowrap text-xs font-semibold text-[#087D68] hover:underline disabled:opacity-50 ${draft ? "" : "invisible"}`} onClick={() => setDraft(toDraft(defaults))}>Use defaults</button>}
            {meta.flag && <ReactCountryFlag svg countryCode={meta.flag} aria-hidden="true" style={{ width: "2.1em", height: "1.5em", borderRadius: 3 }} />}
          </div>
        </div>
        <form ref={form} onSubmit={(event) => { event.preventDefault(); void save(); }}>
          <div className="grid grid-cols-1 gap-x-6 gap-y-5 sm:grid-cols-2">
            {FIELDS.map(({ key, label, max }) => (
              <div key={key}>
                <label htmlFor={draft ? `action-threshold-${key}` : undefined} className="mb-1 block text-xs text-gray-500">{label}</label>
                {draft ? (
                  <div className="flex h-8 w-full max-w-40 items-center gap-2 rounded-md border border-slate-200 bg-white px-2.5 focus-within:border-[#5EA68E]">
                    <input
                      id={`action-threshold-${key}`}
                      type="number"
                      min={0}
                      max={max}
                      step="any"
                      required
                      disabled={saving}
                      value={draft[key]}
                      aria-describedby={`action-threshold-default-${key}`}
                      onChange={(event) => setDraft({ ...draft, [key]: event.target.value })}
                      className="min-w-0 flex-1 py-1.5 text-sm text-slate-800 outline-none"
                    />
                    <span aria-hidden="true" className="text-xs text-slate-500">%</span>
                  </div>
                ) : (
                  <div className="flex h-8 items-center text-sm font-medium text-slate-800">{current ? `${current.thresholds[key]}%` : "—"}</div>
                )}
                <p id={`action-threshold-default-${key}`} className="mt-1 text-xs text-slate-500">Default {defaults[key]}%</p>
              </div>
            ))}
          </div>
          {draft && <button type="submit" hidden disabled={saving} />}
        </form>
        <div className="mt-3 min-h-4">
          {loading && <p role="status" className="text-xs text-slate-500">Loading alert thresholds…</p>}
          {message && <p role="status" className="text-xs text-[#087D68]">{message}</p>}
          {error && <p role="alert" className="text-xs text-red-700">{error} {!draft && <button type="button" className="underline" onClick={() => setRetry((value) => value + 1)}>Try again</button>}</p>}
        </div>
        {marketKeys.length > 1 && (
          <div className="mt-5 flex items-center justify-center gap-3" aria-label="Threshold marketplaces">
            <button type="button" aria-label="Previous marketplace" disabled={navigationDisabled} onClick={() => selectMarket(-1)} className="rounded-full border border-slate-200 p-2 text-[#37455F] hover:bg-slate-50 disabled:opacity-40"><ChevronLeft aria-hidden="true" size={16} /></button>
            {marketKeys.map((key) => (
              <button key={key} type="button" aria-label={ACTION_THRESHOLD_MARKETS[key].name} aria-current={key === market ? "true" : undefined} disabled={navigationDisabled} onClick={() => select(key)} className="px-0.5 py-2 disabled:opacity-40">
                <span className={`block h-2 rounded-full ${key === market ? "w-5 bg-[#5EA68E]" : "w-2 bg-slate-300"}`} />
              </button>
            ))}
            <button type="button" aria-label="Next marketplace" disabled={navigationDisabled} onClick={() => selectMarket(1)} className="rounded-full border border-slate-200 p-2 text-[#37455F] hover:bg-slate-50 disabled:opacity-40"><ChevronRight aria-hidden="true" size={16} /></button>
          </div>
        )}
      </BusinessOverviewInfoCard>
    </div>
  );
}
