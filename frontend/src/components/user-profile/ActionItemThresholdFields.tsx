import {
  CHARGE_BASELINE_OPTIONS,
  type ActionThresholds,
  type ChargeBaseline,
} from "@/lib/dashboard/actionThresholds";

type PercentageKey = Exclude<keyof ActionThresholds, "charge_baseline">;
const FIELDS: { key: PercentageKey; label: string; max?: number }[] = [
  { key: "tacos_percent", label: "TACoS" },
  { key: "promotional_rebate_percent", label: "Promotional rebates" },
  { key: "cm2_margin_percent", label: "Minimum CM2 margin", max: 100 },
  { key: "fee_variance_percent", label: "Referral & FBA fee variance" },
  { key: "return_rate_percent", label: "Product returns", max: 100 },
];

export type ThresholdDraft = Record<PercentageKey, string> & Pick<ActionThresholds, "charge_baseline">;

export function toThresholdDraft(values: ActionThresholds) {
  const percentages = Object.fromEntries(FIELDS.map(({ key }) => [key, String(values[key])]));
  return { ...percentages, charge_baseline: values.charge_baseline } as ThresholdDraft;
}

export function parseThresholdDraft(draft: ThresholdDraft): ActionThresholds {
  const values = { charge_baseline: draft.charge_baseline } as ActionThresholds;
  for (const { key, label, max } of FIELDS) {
    const value = Number(draft[key]);
    if (!draft[key].trim() || !Number.isFinite(value) || value < 0 || (max !== undefined && value > max)) {
      throw new Error(max !== undefined ? `${label} must be between 0 and ${max}%.` : `${label} must be a non-negative percentage.`);
    }
    values[key] = value;
  }
  return values;
}

export default function ActionItemThresholdFields({ current, defaults, draft, onChange, disabled }: {
  current?: ActionThresholds;
  defaults: ActionThresholds;
  draft: ThresholdDraft | null;
  onChange: (next: ThresholdDraft) => void;
  disabled: boolean;
}) {
  return <div className="grid grid-cols-2 gap-x-4 gap-y-5 sm:grid-cols-3 sm:gap-x-6">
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
              disabled={disabled}
              value={draft[key]}
              aria-describedby={`action-threshold-default-${key}`}
              onChange={(event) => onChange({ ...draft, [key]: event.target.value })}
              className="min-w-0 flex-1 py-1.5 text-sm text-slate-800 outline-none"
            />
            <span aria-hidden="true" className="text-xs text-slate-500">%</span>
          </div>
        ) : (
          <div className="flex h-8 items-center text-sm font-medium text-slate-800">{current ? `${current[key]}%` : "—"}</div>
        )}
        <p id={`action-threshold-default-${key}`} className="mt-1 text-xs text-slate-500">Default {defaults[key]}%</p>
      </div>
    ))}
    <div className="min-w-0">
      <label htmlFor={draft ? "action-threshold-charge-baseline" : undefined} className="mb-1 block text-xs text-gray-500">
        Fees Charge
      </label>
      {draft ? (
        <select
          id="action-threshold-charge-baseline"
          value={draft.charge_baseline}
          onChange={(event) => onChange({ ...draft, charge_baseline: event.target.value as ChargeBaseline })}
          disabled={disabled}
          aria-describedby="charge-baseline-default charge-baseline-help"
          className="h-8 w-full max-w-48 rounded-md border border-slate-200 bg-white px-2 text-xs text-slate-800 focus:border-[#5EA68E] focus:outline-none"
        >
          {Object.entries(CHARGE_BASELINE_OPTIONS).map(([value, label]) => (
            <option key={value} value={value}>{label}</option>
          ))}
        </select>
      ) : (
        <div className="flex min-h-8 items-center text-sm font-medium text-slate-800">
          {current ? CHARGE_BASELINE_OPTIONS[current.charge_baseline] : "—"}
        </div>
      )}
      <p id="charge-baseline-default" className="mt-1 text-xs text-slate-500">
        Default {CHARGE_BASELINE_OPTIONS[defaults.charge_baseline]}
      </p>
    </div>
    {draft && (
      <p id="charge-baseline-help" className="col-span-full text-xs text-slate-500">
        Fees Charge includes Shipping charges, Storage fees, Inventory charges, and Disbursement.
      </p>
    )}
  </div>;
}
