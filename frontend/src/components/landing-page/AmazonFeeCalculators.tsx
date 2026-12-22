"use client";

import { useId, useState } from "react";
import { resourceHeadingClass, resourcePanelClass } from "./shared";

const CURRENCIES = ["USD", "GBP", "CAD", "EUR", "INR"] as const;
type Currency = (typeof CURRENCIES)[number];
const fieldClass = "h-11 w-full rounded-lg border border-[#DCE5E1] bg-[#FAFBFA] px-3 text-sm text-slate-900 outline-none focus:border-[#087D68] focus:ring-2 focus:ring-[#087D68]/20";
const percent = new Intl.NumberFormat("en-US", { style: "percent", maximumFractionDigits: 2 });

function amountInCents(input: string, allowNegative = false) {
  if (!input.trim()) return null;
  const cents = Math.round(Number(input) * 100);
  return Number.isSafeInteger(cents) && (allowNegative || cents >= 0) ? cents : null;
}

function money(cents: number, currency: Currency) {
  return new Intl.NumberFormat("en-US", { style: "currency", currency }).format(cents / 100);
}

function CurrencyField({ value, onChange }: { value: Currency; onChange: (currency: Currency) => void }) {
  const id = useId();
  return (
    <div className="w-24">
      <label htmlFor={id} className="mb-1.5 block text-sm font-medium text-[#37455F]">Currency</label>
      <select id={id} className={fieldClass} value={value} onChange={(event) => onChange(event.target.value as Currency)}>
        {CURRENCIES.map((currency) => <option key={currency}>{currency}</option>)}
      </select>
    </div>
  );
}

function AmountField({ label, value, onChange, allowNegative = false }: {
  label: string;
  value: string;
  onChange: (value: string) => void;
  allowNegative?: boolean;
}) {
  const id = useId();
  return (
    <div className="min-w-0">
      <label htmlFor={id} className="mb-1.5 block text-sm font-medium text-[#37455F]">{label}</label>
      <input
        id={id}
        type="number"
        inputMode="decimal"
        min={allowNegative ? undefined : 0}
        step="0.01"
        className={fieldClass}
        value={value}
        onChange={(event) => onChange(event.target.value)}
      />
    </div>
  );
}

function Metric({ label, value }: { label: string; value: string }) {
  return (
    <div className="min-w-0 rounded-xl border border-[#D6E8DC] bg-[#F2F8F5] px-3 py-3 sm:px-4">
      <dt className="text-xs font-medium text-[#50627A]">{label}</dt>
      <dd className="mt-1 break-words text-xl font-semibold tabular-nums text-[#25334B]">{value}</dd>
    </div>
  );
}

export function FbaVarianceCalculator() {
  const [currency, setCurrency] = useState<Currency>("USD");
  const [applicable, setApplicable] = useState("300");
  const [charged, setCharged] = useState("330");
  const expected = amountInCents(applicable);
  const actual = amountInCents(charged, true);
  const difference = expected === null || actual === null ? null : Math.abs(actual) - expected;
  const variance = difference !== null && expected !== null && expected > 0 ? difference / expected : null;
  const result = difference === null
    ? "Enter an applicable fee of zero or more and a charged fee to compare."
    : expected === 0
      ? "A positive applicable fee is needed to calculate percentage variance."
      : difference > 0
        ? "Charged is higher than applicable. Review the related transactions."
        : difference < 0
          ? "Charged is lower than applicable."
          : "Charged and applicable fees match.";

  return (
    <section id="fba-variance-calculator" aria-labelledby="fba-calculator-title" className={`scroll-mt-24 lg:scroll-mt-28 ${resourcePanelClass}`}>
      <h2 id="fba-calculator-title" className={resourceHeadingClass}>FBA fee variance calculator</h2>
      <p className="mb-5 mt-2 text-sm leading-6 text-[#50627A]">
        Enter totals for the same SKU, period and currency. Charged fees can be pasted with a negative statement sign.
      </p>
      <div className="grid gap-4">
        <CurrencyField value={currency} onChange={setCurrency} />
        <div className="grid gap-4 sm:grid-cols-2">
          <AmountField label="Applicable FBA fees" value={applicable} onChange={setApplicable} />
          <AmountField label="Charged FBA fees" value={charged} onChange={setCharged} allowNegative />
        </div>
      </div>
      <div className="mt-5" role="status">
        <dl className="grid grid-cols-2 gap-3">
          <Metric label="Fee difference" value={difference === null ? "—" : money(difference, currency)} />
          <Metric label="Variance" value={variance === null ? "—" : percent.format(variance)} />
        </dl>
        <p className="mt-3 text-sm leading-6 text-[#50627A]">{result}</p>
      </div>
    </section>
  );
}
