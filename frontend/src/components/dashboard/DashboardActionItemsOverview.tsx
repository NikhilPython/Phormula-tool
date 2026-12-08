import type { DashboardActionItem } from "@/components/dashboard/DashboardActionItemsTab";
import { actionItemPriorityStyles } from "./actionItemPriorityStyles";

export type DashboardActionItemsPreview = {
  items: DashboardActionItem[];
  loading: boolean;
  error?: string | null;
};

export default function DashboardActionItemsOverview({
  items,
  loading,
  error,
}: DashboardActionItemsPreview) {
  if (!items.length) {
    return (
      <p role="status" className="text-sm text-slate-600">
        {loading ? "Loading action items…" : error || "No action items for this period."}
      </p>
    );
  }

  return (
    <ul className="grid gap-3 lg:grid-cols-3 2xl:gap-4">
      {items.slice(0, 3).map((item) => (
        <li
          key={item.id}
          className={`flex min-h-[120px] flex-col rounded-xl border border-t-4 bg-white p-3.5 shadow-sm sm:p-4 2xl:min-h-[132px] 2xl:p-5 ${actionItemPriorityStyles[item.priority].card}`}
        >
          <h3 className="text-sm font-semibold text-slate-900">{item.title}</h3>
          <p className="mt-1 text-xs leading-5 text-slate-600">{item.reason}</p>
          <div className="mt-auto flex flex-wrap items-center gap-2 pt-3 text-xs font-medium">
            {item.status && <span className="rounded-full bg-sky-50 px-2 py-0.5 text-sky-700">{item.status}</span>}
            <span className={`ml-auto rounded border px-2 py-0.5 ${actionItemPriorityStyles[item.priority].badge}`}>{item.priority}</span>
          </div>
        </li>
      ))}
    </ul>
  );
}
