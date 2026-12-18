import React from "react";
import { ScrollView, StyleSheet, TouchableOpacity, View, useWindowDimensions } from "react-native";
import { Ionicons } from "@expo/vector-icons";
import { Text } from "../typography";
import { COLORS } from "../../constants/colors";

export type PeriodRange = "monthly" | "quarterly" | "yearly" | "last12months";
export type FinancePeriod = { range: PeriodRange; month: number; quarter: number; year: number };
export function previousFinancePeriodLabel(period: FinancePeriod): string {
  if (period.range === "last12months") return "Previous 12 months";
  if (period.range === "yearly") return String(period.year - 1);
  if (period.range === "quarterly") {
    const previousQuarter = period.quarter === 1 ? 4 : period.quarter - 1;
    const previousYear = period.quarter === 1 ? period.year - 1 : period.year;
    return `Q${previousQuarter}'${String(previousYear).slice(-2)}`;
  }
  const previousMonth = new Date(period.year, period.month - 2, 1);
  const month = previousMonth.toLocaleString("en-US", { month: "short" });
  return `${month}'${String(previousMonth.getFullYear()).slice(-2)}`;
}
export function normalizeFinancePeriod(period: FinancePeriod, now = new Date()): FinancePeriod {
  const currentYear = now.getFullYear();
  const currentMonth = now.getMonth() + 1;
  if (period.range === "monthly" && period.year >= currentYear && period.month >= currentMonth) {
    const previousMonth = new Date(currentYear, currentMonth - 2, 1);
    return { ...period, year: previousMonth.getFullYear(), month: previousMonth.getMonth() + 1 };
  }
  // The web filter permits a quarter only after its first month has passed.
  const lastQuarter = Math.ceil((currentMonth - 1) / 3);
  if (period.range === "quarterly" && period.year >= currentYear && period.quarter > lastQuarter) {
    return lastQuarter > 0
      ? { ...period, year: currentYear, quarter: lastQuarter }
      : { ...period, year: currentYear - 1, quarter: 4 };
  }
  return period;
}
type Option<T extends string | number> = { value: T; label: string };
const ranges: Option<PeriodRange>[] = [
  { value: "monthly", label: "Monthly" }, { value: "quarterly", label: "Quarterly" },
  { value: "yearly", label: "Yearly" }, { value: "last12months", label: "Last 12 Months" },
];
const months = ["January", "February", "March", "April", "May", "June", "July", "August", "September", "October", "November", "December"];

function Dropdown<T extends string | number>({ label, value, options, onChange, open, onToggle }: { label: string; value: T; options: Option<T>[]; onChange: (value: T) => void; open: boolean; onToggle: () => void }) {
  const { height } = useWindowDimensions();
  const selected = options.find((option) => option.value === value);
  const menuHeight = Math.min(options.length * 44 + 8, height * 0.68);
  return <View style={[styles.dropdownWrap, open && styles.openDropdown]}>
    <TouchableOpacity accessibilityRole="button" accessibilityLabel={`${label}: ${selected?.label ?? label}`} accessibilityState={{ expanded: open }} onPress={onToggle} style={styles.trigger}>
      <Text style={styles.triggerText} numberOfLines={1}>{selected?.label ?? label}</Text>
      <Ionicons name="chevron-down" size={14} color={COLORS.charcoal} />
    </TouchableOpacity>
    {open && <View style={[styles.menu, label === "Period" && styles.periodMenu, { maxHeight: menuHeight }]}>
          <ScrollView style={[styles.menuList, { maxHeight: menuHeight - 8 }]} nestedScrollEnabled showsVerticalScrollIndicator>
            {options.map((option) => <TouchableOpacity key={String(option.value)} accessibilityRole="button" accessibilityState={{ selected: value === option.value }} onPress={() => { onChange(option.value); onToggle(); }} style={[styles.item, value === option.value && styles.itemSelected]}>
              <Text style={[styles.itemText, value === option.value && styles.itemSelectedText]}>{option.label}</Text>
              {value === option.value && <Ionicons name="checkmark" size={16} color={COLORS.green} />}
            </TouchableOpacity>)}
          </ScrollView>
    </View>}
  </View>;
}

export default function PeriodSelector({ value, onChange, openDropdown, onOpenDropdownChange }: { value: FinancePeriod; onChange: (period: FinancePeriod) => void; openDropdown: string | null; onOpenDropdownChange: (name: string | null) => void }) {
  const currentYear = new Date().getFullYear();
  const currentMonth = new Date().getMonth() + 1;
  const toggle = (name: string) => onOpenDropdownChange(openDropdown === name ? null : name);
  const lastMonth = value.year === currentYear ? currentMonth - 1 : 12;
  const lastQuarter = value.year === currentYear ? Math.ceil((currentMonth - 1) / 3) : 4;
  const change = (period: FinancePeriod) => onChange(normalizeFinancePeriod(period));
  return <View style={styles.row}>
    <Dropdown label="Period" value={value.range} options={ranges} open={openDropdown === "period"} onToggle={() => toggle("period")} onChange={(range) => change({ ...value, range })} />
    {value.range === "monthly" && <Dropdown label="Month" value={value.month} options={months.slice(0, lastMonth).map((label, index) => ({ value: index + 1, label }))} open={openDropdown === "month"} onToggle={() => toggle("month")} onChange={(month) => change({ ...value, month })} />}
    {value.range === "quarterly" && <Dropdown label="Quarter" value={value.quarter} options={Array.from({ length: lastQuarter }, (_, index) => ({ value: index + 1, label: `Q${index + 1}` }))} open={openDropdown === "quarter"} onToggle={() => toggle("quarter")} onChange={(quarter) => change({ ...value, quarter })} />}
    {value.range !== "last12months" && <Dropdown label="Year" value={value.year} options={Array.from({ length: currentYear - 2024 + 1 }, (_, index) => ({ value: currentYear - index, label: String(currentYear - index) })).filter((option) => option.value < currentYear || value.range === "yearly" || currentMonth > 1)} open={openDropdown === "year"} onToggle={() => toggle("year")} onChange={(year) => change({ ...value, year })} />}
  </View>;
}

const styles = StyleSheet.create({
  row: { width: "100%", flexDirection: "row", gap: 8, marginBottom: 16, zIndex: 20, elevation: 20 },
  dropdownWrap: { flexGrow: 1, flexShrink: 1, flexBasis: 0, minWidth: 0 },
  openDropdown: { zIndex: 21, elevation: 21 },
  trigger: { minHeight: 38, flexDirection: "row", alignItems: "center", justifyContent: "space-between", gap: 4, paddingHorizontal: 10, borderWidth: 1, borderColor: "#D1D5DB", borderRadius: 8, backgroundColor: "#FFFFFF" },
  triggerText: { flexShrink: 1, color: COLORS.charcoal, fontSize: 12 },
  menu: { position: "absolute", top: 42, left: 0, right: 0, padding: 4, borderWidth: 1, borderColor: "#D1D5DB", borderRadius: 8, backgroundColor: "#FFFFFF", elevation: 22, shadowColor: "#000000", shadowOpacity: 0.14, shadowRadius: 8 },
  periodMenu: { minWidth: 150 },
  menuList: { flexShrink: 1 },
  item: { minHeight: 44, flexDirection: "row", alignItems: "center", justifyContent: "space-between", paddingHorizontal: 12, borderRadius: 7 },
  itemSelected: { backgroundColor: "#EAF4EF" },
  itemText: { color: COLORS.charcoal, fontSize: 14 },
  itemSelectedText: { color: COLORS.green, fontWeight: "700" },
});
