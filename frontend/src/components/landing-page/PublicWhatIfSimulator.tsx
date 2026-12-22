"use client";

import { useEffect, useId, useState, type CSSProperties, type FormEvent } from "react";
import { resourceHeadingClass } from "./shared";

const RUN_LIMIT = 3;
const USAGE_KEY = "public-what-if-simulator:runs";
const CURRENCIES = ["USD", "GBP", "CAD", "EUR", "INR"] as const;
const fields = [
  { key: "units", label: "Units", accent: "border-[#FDD36F]", sliderMax: 1000, step: 1, min: 1, required: true },
  { key: "asp", label: "ASP", accent: "border-[#B75A5A]", sliderMax: 100, step: 0.01, min: 0.01, required: true, money: true },
  { key: "tacos", label: "Target TACoS", accent: "border-[#3A8EA4]", sliderMax: 100, step: 0.01, min: 0, max: 100, required: true, suffix: "%" },
  { key: "expense", label: "Additional expense", accent: "border-[#B8C78C]", sliderMax: 500, step: 0.01, min: 0, money: true },
] as const;
const costs = [
  { key: "fees", label: "Amazon fees", signed: false },
  { key: "taxes", label: "Net taxes", signed: false },
  { key: "credits", label: "Net credits or adjustments", signed: true },
] as const;

type Currency = (typeof CURRENCIES)[number];
type SliderField = (typeof fields)[number];
type Usage = { day: string; runs: number };
type Projection = { currency: Currency; sales: number; ads: number; cm1: number; cm2: number; cm1Margin: number; cm2Margin: number };

function readUsage(fallback: Usage | null): Usage {
  const day = new Date().toDateString();
  try {
    const saved = localStorage.getItem(USAGE_KEY);
    const usage = saved ? JSON.parse(saved) : null;
    if (usage?.day === day && Number.isInteger(usage.runs) && usage.runs >= 0) return usage;
  } catch {
    // Keep the current tab usable when browser storage is unavailable.
  }
  return fallback?.day === day ? fallback : { day, runs: 0 };
}

function ScenarioSlider({ field, value, currency, onChange }: {
  field: SliderField;
  value: string;
  currency: Currency;
  onChange: (value: string) => void;
}) {
  const id = useId();
  const numericValue = Number(value);
  const sliderValue = Number.isFinite(numericValue) ? Math.max(numericValue, 0) : 0;
  const sliderMax = "max" in field ? field.max : Math.max(field.sliderMax, sliderValue);
  return (
    <div className={`min-w-0 rounded-xl border border-t-4 bg-white p-4 shadow-sm ${field.accent}`}>
      <label htmlFor={id} className="text-sm font-medium text-charcoal-500">{field.label}</label>
      <div className="mt-2.5 flex items-center gap-2 rounded-lg border border-slate-200 bg-slate-50 px-3 py-2 focus-within:border-[#5EA68E] focus-within:ring-2 focus-within:ring-[#5EA68E]/15">
        {"money" in field && <span className="text-xs font-semibold text-slate-500">{currency}</span>}
        <input
          id={id}
          type="number"
          inputMode={field.step === 1 ? "numeric" : "decimal"}
          min={field.min}
          max={"max" in field ? field.max : undefined}
          step={field.step}
          required={"required" in field}
          placeholder="Enter value"
          value={value}
          onChange={(event) => onChange(event.target.value)}
          className="w-full min-w-0 bg-transparent text-sm font-semibold text-slate-900 outline-none"
        />
        {"suffix" in field && <span className="text-xs font-semibold text-slate-500">{field.suffix}</span>}
      </div>
      <input
        type="range"
        min={0}
        max={sliderMax}
        step={field.step}
        value={Math.min(sliderValue, sliderMax)}
        onChange={(event) => onChange(event.target.value)}
        aria-label={`${field.label} slider`}
        style={{ "--slider-progress": `${Math.min(sliderValue, sliderMax) / sliderMax * 100}%` } as CSSProperties}
        className="thin-range-slider mt-4"
      />
    </div>
  );
}

export default function PublicWhatIfSimulator() {
  const [currency, setCurrency] = useState<Currency>("USD");
  const [values, setValues] = useState({ units: "", asp: "", tacos: "", expense: "", fees: "", taxes: "", credits: "" });
  const [usage, setUsage] = useState<Usage | null>(null);
  const [result, setResult] = useState<Projection | null>(null);
  const [error, setError] = useState("");
  const currencyId = useId();

  useEffect(() => {
    const syncUsage = () => setUsage((previous) => readUsage(previous));
    syncUsage();
    window.addEventListener("storage", syncUsage);
    window.addEventListener("focus", syncUsage);
    return () => {
      window.removeEventListener("storage", syncUsage);
      window.removeEventListener("focus", syncUsage);
    };
  }, []);

  const remaining = usage ? Math.max(0, RUN_LIMIT - usage.runs) : RUN_LIMIT;
  const update = (key: keyof typeof values, value: string) => setValues((previous) => ({ ...previous, [key]: value }));

  function runSimulation(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    setError("");
    const used = readUsage(usage);
    if (used.runs >= RUN_LIMIT) {
      setUsage(used);
      return;
    }
    const sales = Number(values.units) * Number(values.asp);
    const ads = sales * Number(values.tacos) / 100;
    const cm1 = sales - Number(values.fees) - Number(values.taxes) - Number(values.credits);
    const cm2 = cm1 - ads - Number(values.expense);
    if (sales <= 0 || ![sales, ads, cm1, cm2, cm1 / sales, cm2 / sales].every(Number.isFinite)) {
      setError("Enter valid amounts and a positive number of units and ASP.");
      return;
    }
    const nextUsage = { ...used, runs: used.runs + 1 };
    try { localStorage.setItem(USAGE_KEY, JSON.stringify(nextUsage)); } catch { /* Use the current tab's run count. */ }
    setUsage(nextUsage);
    setResult({ currency, sales, ads, cm1, cm2, cm1Margin: cm1 / sales, cm2Margin: cm2 / sales });
  }

  const formatMoney = (amount: number) => new Intl.NumberFormat("en-US", {
    style: "currency", currency: result?.currency ?? currency,
  }).format(amount);
  const formatMargin = (margin: number) => new Intl.NumberFormat("en-US", {
    style: "percent", maximumFractionDigits: 2,
  }).format(margin);

  const metrics = [
    { label: "Projected sales", amount: result?.sales, note: "Units × ASP", accent: "border-[#75BBDA]" },
    { label: "Ads budget", amount: result?.ads, note: "Projected sales × target TACoS", accent: "border-[#C49466]" },
    { label: "Projected CM1", amount: result?.cm1, margin: result?.cm1Margin, note: "Sales less entered fees, taxes and net credits", accent: "border-[#7B9A6D]" },
    { label: "Projected CM2", amount: result?.cm2, margin: result?.cm2Margin, note: "CM1 less ads and additional expense", accent: "border-[#B8C78C]" },
  ];

  return (
    <section aria-labelledby="public-scenario-inputs" className="overflow-hidden rounded-2xl border border-[#DCE5E1] bg-white shadow-[0_8px_24px_rgba(55,69,95,0.06)]">
      <form className="space-y-5 p-4 sm:p-6 lg:p-7" onSubmit={runSimulation} onInvalid={(event) => {
        const assumptions = (event.target as HTMLElement).closest("details");
        if (assumptions) assumptions.open = true;
      }}>
        <div className="flex flex-wrap items-end justify-between gap-3">
          <div>
            <h2 id="public-scenario-inputs" className={resourceHeadingClass}>Scenario inputs</h2>
            <p className="mt-2 text-sm text-[#50627A]">Use sliders or enter exact values for one scenario at a time.</p>
          </div>
          <div>
            <label htmlFor={currencyId} className="mb-1 block text-xs font-medium text-slate-600">Currency</label>
            <select id={currencyId} value={currency} onChange={(event) => setCurrency(event.target.value as Currency)}
              className="h-9 rounded-lg border border-slate-200 bg-white px-2 text-sm font-medium text-slate-800">
              {CURRENCIES.map((code) => <option key={code}>{code}</option>)}
            </select>
          </div>
        </div>
        <div className="grid gap-4 sm:grid-cols-2 xl:grid-cols-4">
          {fields.map((field) => <ScenarioSlider key={field.key} field={field} value={values[field.key]} currency={currency} onChange={(value) => update(field.key, value)} />)}
        </div>
        <details className="rounded-xl border border-[#DCE5E1] bg-[#FAFBFA] px-4 py-3">
          <summary className="cursor-pointer text-sm font-medium text-slate-800">Cost assumptions</summary>
          <p className="mt-2 text-xs leading-5 text-slate-500">Enter totals for this scenario. Blank costs count as zero. Enter a negative adjustment for a credit that increases margin.</p>
          <div className="mt-3 grid gap-3 sm:grid-cols-3">
            {costs.map(({ key, label, signed }) => (
              <label key={key} className="block min-w-0 text-sm font-medium text-slate-700">
                {label}
                <input type="number" inputMode="decimal" min={signed ? undefined : 0} step="0.01" value={values[key]}
                  onChange={(event) => update(key, event.target.value)} placeholder="Optional"
                  className="mt-1 block h-10 w-full rounded-lg border border-slate-200 bg-slate-50 px-3 text-sm text-slate-900" />
              </label>
            ))}
          </div>
        </details>
        <div className="flex flex-wrap items-center gap-x-4 gap-y-2">
          <button type="submit" disabled={usage === null || remaining === 0} className="rounded-lg bg-[#087D68] px-4 py-2.5 text-sm font-semibold text-white hover:bg-[#066857] disabled:cursor-not-allowed disabled:opacity-60">
            Run simulation
          </button>
          <p role="status" className="text-xs text-slate-600">
            {remaining > 0 ? `${remaining} of ${RUN_LIMIT} runs left today in this browser.` : "Daily limit reached. You can run another simulation tomorrow."}
          </p>
        </div>
        {error && <p role="alert" className="text-sm text-red-700">{error}</p>}
      </form>
      <div className="border-t border-[#DCE5E1] bg-[#F1F7F3] p-4 sm:p-6 lg:p-7" aria-live="polite">
        {result && <p className="mb-2 text-xs font-medium text-slate-600">Last simulation · {result.currency}</p>}
        <dl className="grid gap-3 sm:grid-cols-2 xl:grid-cols-4">
          {metrics.map(({ label, amount, margin, note, accent }) => (
            <div key={label} className={`min-w-0 rounded-xl border border-t-4 bg-white p-4 shadow-sm ${accent}`}>
              <dt className="text-xs font-semibold uppercase tracking-wide text-slate-500">{label}</dt>
              <dd className="mt-2 break-words text-xl font-bold tabular-nums text-slate-900">
                {amount === undefined ? "—" : formatMoney(amount)}
                {margin !== undefined && <span className="ml-1.5 text-xs font-normal text-slate-500">({formatMargin(margin)})</span>}
                <span className="mt-1 block text-xs font-normal text-slate-500">{note}</span>
              </dd>
            </div>
          ))}
        </dl>
      </div>
    </section>
  );
}
