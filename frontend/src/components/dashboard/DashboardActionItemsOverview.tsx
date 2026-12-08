import type { DashboardActionItem } from "@/components/dashboard/DashboardActionItemsTab";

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
        <li key={item.id} className="rounded-xl border border-slate-200 bg-white p-3.5 shadow-sm sm:p-4">
          <p className="text-xs font-medium text-slate-500">{item.priority}</p>
          <h3 className="mt-1 text-sm font-semibold text-slate-900">{item.title}</h3>
          <p className="mt-1 text-xs leading-5 text-slate-600">{item.reason}</p>
        </li>
      ))}
    </ul>
  );
}
