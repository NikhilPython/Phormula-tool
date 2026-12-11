import type { ActionThresholds } from "@/lib/dashboard/actionThresholds";

const FIELDS: { key: keyof ActionThresholds; label: string; max?: number }[] = [
  { key: "tacos_percent", label: "TACoS" },
  { key: "promotional_rebate_percent", label: "Promotional rebates" },
  { key: "cm2_margin_percent", label: "Minimum CM2 margin", max: 100 },
  { key: "fee_variance_percent", label: "Referral & FBA fee variance" },
  { key: "return_rate_percent", label: "Product returns", max: 100 },
];

export type ThresholdDraft = Record<keyof ActionThresholds, string>;

export function toThresholdDraft(values: ActionThresholds) {
  return Object.fromEntries(FIELDS.map(({ key }) => [key, String(values[key])])) as ThresholdDraft;
}

export function parseThresholdDraft(draft: ThresholdDraft): ActionThresholds {
  const values = {} as ActionThresholds;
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
  </div>;
}
