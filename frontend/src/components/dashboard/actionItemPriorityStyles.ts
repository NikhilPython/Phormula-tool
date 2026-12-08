import type { ActionItemPriority } from "./DashboardActionItemsTab";

export const actionItemPriorityStyles: Record<ActionItemPriority, { card: string; badge: string }> = {
  Critical: {
    card: "border-[#FFB8B8] border-t-[#E83D3D]",
    badge: "border-[#FFB8B8] bg-[#FFF2F2] text-[#E83D3D]",
  },
  High: {
    card: "border-[#FFD0B5] border-t-[#E56A25]",
    badge: "border-[#FFD0B5] bg-[#FFF6EF] text-[#E56A25]",
  },
  Medium: {
    card: "border-[#F3D99B] border-t-[#D59000]",
    badge: "border-[#F3D99B] bg-[#FFF9EA] text-[#D59000]",
  },
  Opportunity: {
    card: "border-[#A9DDCF] border-t-[#168A70]",
    badge: "border-[#A9DDCF] bg-[#EFFAF6] text-[#168A70]",
  },
};
