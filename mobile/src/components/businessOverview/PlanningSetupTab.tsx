import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { ActivityIndicator, Modal, PanResponder, StyleSheet, TouchableOpacity, View } from "react-native";
import Animated, { SlideInLeft, SlideInRight, SlideOutLeft, SlideOutRight } from "react-native-reanimated";
import { Ionicons } from "@expo/vector-icons";
import { Text, TextInput } from "../typography";
import SegmentedToggle from "../ui/SegmentedToggle";
import { API_BASE_URL } from "../../constants/config";
import { COLORS } from "../../constants/colors";

type Profile = Record<string, any>;
type CountryObjective = {
  growth_intent: string;
  profit_priority: string;
  inventory_clearance_priority: boolean;
  business_context?: string | null;
  website_url?: string | null;
  ppt_file_name?: string | null;
};
type ChargeBaseline = "current_year" | "last_12_months" | "last_6_months";
type ThresholdValues = {
  tacos_percent: number;
  promotional_rebate_percent: number;
  fee_variance_percent: number;
  return_rate_percent: number;
  cm2_margin_percent: number;
  charge_baseline: ChargeBaseline;
};
type PercentageThresholdKey = Exclude<keyof ThresholdValues, "charge_baseline">;
type ThresholdDraft = Record<PercentageThresholdKey, string> & Pick<ThresholdValues, "charge_baseline">;

const DEFAULT_THRESHOLDS: ThresholdValues = {
  tacos_percent: 20,
  promotional_rebate_percent: 5,
  fee_variance_percent: 5,
  return_rate_percent: 2,
  cm2_margin_percent: 0,
  charge_baseline: "current_year",
};
const CHARGE_BASELINE_OPTIONS: Record<ChargeBaseline, string> = {
  current_year: "Current Year Avg",
  last_12_months: "Last 12 Months Avg",
  last_6_months: "Last 6 Months Avg",
};
const THRESHOLD_FIELDS: Array<{ key: PercentageThresholdKey; label: string; max?: number }> = [
  { key: "tacos_percent", label: "TACoS" },
  { key: "promotional_rebate_percent", label: "Promotional rebates" },
  { key: "cm2_margin_percent", label: "Minimum CM2 margin", max: 100 },
  { key: "fee_variance_percent", label: "Referral & FBA fee variance" },
  { key: "return_rate_percent", label: "Product returns", max: 100 },
];
const GROWTH_OPTIONS = ["conservative", "balanced", "aggressive"];
const PROFIT_OPTIONS = [
  { value: "high", label: "High" },
  { value: "protect_growth", label: "Protect Growth" },
  { value: "sacrifice_short_term", label: "Sacrifice Short Term" },
];
const COUNTRY_INFO: Record<string, { name: string; flag: string; currency: string }> = {
  uk: { name: "United Kingdom", flag: "🇬🇧", currency: "GBP" },
  us: { name: "United States", flag: "🇺🇸", currency: "USD" },
  ca: { name: "Canada", flag: "🇨🇦", currency: "CAD" },
  global: { name: "Global", flag: "🌐", currency: "USD" },
};
const CURRENCY_SYMBOLS: Record<string, string> = { GBP: "£", USD: "$", CAD: "C$", EUR: "€", AUD: "A$", INR: "₹" };
const MARKETPLACE_COUNTRIES: Record<string, string> = {
  ATVPDKIKX0DER: "us",
  A1F83G8C2ARO7P: "uk",
  A2EUQ1WTGCTBG2: "ca",
};

function monthKey(date: Date) {
  return `${date.getFullYear()}-${String(date.getMonth() + 1).padStart(2, "0")}`;
}

function normalizeMarket(value: unknown) {
  const key = String(value || "").trim().toLowerCase();
  if (["uk", "gb", "united kingdom", "great britain"].includes(key)) return "uk";
  if (["us", "usa", "united states", "united states of america"].includes(key)) return "us";
  if (["ca", "canada"].includes(key)) return "ca";
  return key;
}

function toThresholdDraft(values: ThresholdValues): ThresholdDraft {
  return {
    ...Object.fromEntries(THRESHOLD_FIELDS.map(({ key }) => [key, String(values[key])])),
    charge_baseline: values.charge_baseline,
  } as ThresholdDraft;
}

function InfoCard({ title, children, action }: { title: string; children: React.ReactNode; action?: React.ReactNode }) {
  return <View style={styles.card}>
    <View style={styles.cardHeader}>
      <Text style={styles.cardTitle}>{title}</Text>
      {action}
    </View>
    <View style={styles.cardBody}>{children}</View>
  </View>;
}

function IconButton({ icon, label, onPress, primary, disabled }: { icon: keyof typeof Ionicons.glyphMap; label: string; onPress: () => void; primary?: boolean; disabled?: boolean }) {
  return <TouchableOpacity accessibilityRole="button" accessibilityLabel={label} disabled={disabled} onPress={onPress} style={[styles.iconButton, primary && styles.iconButtonPrimary, disabled && styles.disabled]}>
    <Ionicons name={icon} size={18} color={primary ? COLORS.white : COLORS.darkText} />
  </TouchableOpacity>;
}

export default function PlanningSetupTab({ profile, token, initialSection = "objectives", startInEditMode = false, initialCountry }: { profile: Profile; token: string | null; initialSection?: "objectives" | "thresholds"; startInEditMode?: boolean; initialCountry?: string }) {
  const [countries, setCountries] = useState<string[]>([]);
  const [country, setCountry] = useState(normalizeMarket(initialCountry || profile.country || profile.country_name || "uk"));
  const [planningSection, setPlanningSection] = useState<"objectives" | "thresholds">(initialSection);
  const [countrySlideDirection, setCountrySlideDirection] = useState<"left" | "right">("right");
  const [objective, setObjective] = useState<CountryObjective>({ growth_intent: "balanced", profit_priority: "protect_growth", inventory_clearance_priority: false });
  const [target, setTarget] = useState(0);
  const [thresholds, setThresholds] = useState<ThresholdValues>(DEFAULT_THRESHOLDS);
  const [thresholdDefaults, setThresholdDefaults] = useState<ThresholdValues>(DEFAULT_THRESHOLDS);
  const [objectiveDraft, setObjectiveDraft] = useState<CountryObjective | null>(null);
  const [targetDraft, setTargetDraft] = useState("");
  const [thresholdDraft, setThresholdDraft] = useState<ThresholdDraft | null>(null);
  const [loading, setLoading] = useState(true);
  const hasLoadedPlanning = useRef(false);
  const autoEditStarted = useRef(false);
  const [saving, setSaving] = useState(false);
  const [loadError, setLoadError] = useState("");
  const [feedback, setFeedback] = useState("");

  const canEdit = !profile.is_member;
  const currencyCode = COUNTRY_INFO[country]?.currency || String(profile.homeCurrency || "USD").toUpperCase();
  const currencySymbol = CURRENCY_SYMBOLS[currencyCode] || currencyCode;

  useEffect(() => {
    if (!token) return;
    const controller = new AbortController();
    void fetch(`${API_BASE_URL}/amazon_api/connections`, { headers: { Authorization: `Bearer ${token}` }, signal: controller.signal })
      .then(async (response) => {
        const result = await response.json().catch(() => ({}));
        const connected = response.ok && result?.success
          ? (Array.isArray(result.connections) ? result.connections : []).map((item: Profile) => MARKETPLACE_COUNTRIES[String(item.marketplace_id || "")] || "").filter(Boolean)
          : [];
        const profileCountries = Array.isArray(profile.countries) ? profile.countries.map(normalizeMarket) : [];
        const values = Array.from(new Set([...connected, ...profileCountries, normalizeMarket(profile.country || profile.country_name)].filter((value) => ["uk", "us", "ca"].includes(value))));
        const resultCountries = values.length ? values : ["uk"];
        setCountries(resultCountries);
        setCountry((current) => resultCountries.includes(current) ? current : resultCountries[0]);
      })
      .catch(() => {
        if (!controller.signal.aborted) {
          const normalizedFallback = normalizeMarket(profile.country || profile.country_name || "uk");
          const fallback = ["uk", "us", "ca"].includes(normalizedFallback) ? normalizedFallback : "uk";
          setCountries([fallback]);
          setCountry(fallback);
        }
      });
    return () => controller.abort();
  }, [token, profile.country, profile.country_name, profile.countries]);

  const loadPlanning = useCallback(async () => {
    if (!token) { setLoading(false); setLoadError("Authentication token is missing."); return; }
    if (!hasLoadedPlanning.current) setLoading(true);
    setLoadError("");
    setFeedback("");
    const now = new Date();
    const month = monthKey(now);
    const monthName = now.toLocaleString("en-US", { month: "long" });
    const targetParams = new URLSearchParams({ country, month: monthName, year: String(now.getFullYear()) });
    const objectiveParams = new URLSearchParams({ country, month });
    const requests = await Promise.allSettled([
      fetch(`${API_BASE_URL}/objective?${objectiveParams}`, { headers: { Authorization: `Bearer ${token}` } }),
      fetch(`${API_BASE_URL}/target-summary?${targetParams}`, { headers: { Authorization: `Bearer ${token}` } }),
      fetch(`${API_BASE_URL}/dashboard/action-item-thresholds/${country}`, { headers: { Authorization: `Bearer ${token}` } }),
    ]);
    try {
      const readJson = async (item: PromiseSettledResult<Response>, label: string) => {
        if (item.status !== "fulfilled") throw item.reason;
        const value = await item.value.json().catch(() => ({}));
        if (!item.value.ok) throw new Error(value?.error || `Could not load ${label}.`);
        return value;
      };
      const objectiveResult = await readJson(requests[0], "objectives");
      const targetResult = await readJson(requests[1], "target");
      setObjective({
        growth_intent: objectiveResult?.objective?.growth_intent || "balanced",
        profit_priority: objectiveResult?.objective?.profit_priority || "protect_growth",
        inventory_clearance_priority: Boolean(objectiveResult?.objective?.inventory_clearance_priority),
        business_context: objectiveResult?.objective?.business_context || null,
        website_url: objectiveResult?.objective?.website_url || null,
        ppt_file_name: objectiveResult?.objective?.ppt_file_name || null,
      });
      setTarget(Number(targetResult?.data?.target_sales || 0));
      if (requests[2].status === "fulfilled") {
        const thresholdResult = await requests[2].value.json().catch(() => ({}));
        if (requests[2].value.ok && thresholdResult?.thresholds && thresholdResult?.defaults) {
          const current = { ...DEFAULT_THRESHOLDS, ...thresholdResult.thresholds };
          setThresholds(current);
          setThresholdDefaults({ ...DEFAULT_THRESHOLDS, ...thresholdResult.defaults });
        } else if (!requests[2].value.ok) {
          throw new Error(thresholdResult?.error || "Could not load action thresholds.");
        }
      }
    } catch (error) {
      setLoadError(error instanceof Error ? error.message : "Could not load planning settings.");
    } finally {
      hasLoadedPlanning.current = true;
      setLoading(false);
    }
  }, [token, country]);

  useEffect(() => { void loadPlanning(); }, [loadPlanning]);

  useEffect(() => {
    if (!startInEditMode || loading || loadError || autoEditStarted.current || planningSection !== initialSection) return;
    autoEditStarted.current = true;
    if (initialSection === "thresholds") setThresholdDraft(toThresholdDraft(thresholds));
    else {
      setObjectiveDraft({ ...objective });
      setTargetDraft(String(target));
    }
  }, [startInEditMode, initialSection, loading, loadError, planningSection, thresholds, objective, target]);

  const cancelEdit = () => {
    setObjectiveDraft(null);
    setThresholdDraft(null);
    setTargetDraft("");
    setFeedback("");
  };

  const startEdit = () => {
    setFeedback("");
    if (planningSection === "objectives") {
      setObjectiveDraft({ ...objective });
      setTargetDraft(String(target));
    } else {
      setThresholdDraft(toThresholdDraft(thresholds));
    }
  };

  const savePlanning = async () => {
    if (!token) return;
    setSaving(true);
    setFeedback("");
    const now = new Date();
    const month = monthKey(now);
    const monthName = now.toLocaleString("en-US", { month: "long" });
    try {
      if (planningSection === "objectives" && objectiveDraft) {
        const nextTarget = Number(targetDraft);
        if (!targetDraft.trim() || !Number.isFinite(nextTarget) || nextTarget < 0) throw new Error("Please enter a valid target.");
        const [objectiveResponse, targetResponse] = await Promise.all([
          fetch(`${API_BASE_URL}/objective`, {
            method: "POST", headers: { "Content-Type": "application/json", Authorization: `Bearer ${token}` },
            body: JSON.stringify({ country, month, ...objectiveDraft, ppt_file_name: objectiveDraft.ppt_file_name || null }),
          }),
          fetch(`${API_BASE_URL}/target-summary`, {
            method: "POST", headers: { "Content-Type": "application/json", Authorization: `Bearer ${token}` },
            body: JSON.stringify({ country, month: monthName, year: now.getFullYear(), target_sales: nextTarget }),
          }),
        ]);
        const [objectiveResult, targetResult] = await Promise.all([objectiveResponse.json().catch(() => ({})), targetResponse.json().catch(() => ({}))]);
        if (!objectiveResponse.ok) throw new Error(objectiveResult?.error || "Failed to save objectives.");
        if (!targetResponse.ok) throw new Error(targetResult?.error || "Failed to save monthly target.");
        setObjective(objectiveDraft);
        setTarget(nextTarget);
        setObjectiveDraft(null);
        setTargetDraft("");
      } else if (planningSection === "thresholds" && thresholdDraft) {
        const parsed = {} as ThresholdValues;
        for (const { key, label, max } of THRESHOLD_FIELDS) {
          const value = Number(thresholdDraft[key]);
          if (!thresholdDraft[key].trim() || !Number.isFinite(value) || value < 0 || (max !== undefined && value > max)) {
            throw new Error(max !== undefined ? `${label} must be between 0 and ${max}%.` : `${label} must be a non-negative percentage.`);
          }
          parsed[key] = value;
        }
        parsed.charge_baseline = thresholdDraft.charge_baseline;
        const response = await fetch(`${API_BASE_URL}/dashboard/action-item-thresholds/${country}`, {
          method: "PUT", headers: { "Content-Type": "application/json", Authorization: `Bearer ${token}` },
          body: JSON.stringify({ thresholds: parsed }),
        });
        const result = await response.json().catch(() => ({}));
        if (!response.ok) throw new Error(result?.error || "Could not save action thresholds.");
        setThresholds({ ...DEFAULT_THRESHOLDS, ...result.thresholds });
        setThresholdDefaults({ ...DEFAULT_THRESHOLDS, ...result.defaults });
        setThresholdDraft(null);
      }
      setFeedback("Settings saved.");
    } catch (error) {
      setFeedback(error instanceof Error ? error.message : "Could not save settings.");
    } finally { setSaving(false); }
  };

  const useThresholdDefaults = () => setThresholdDraft(toThresholdDraft(thresholdDefaults));

  const startCountryEdit = useCallback((nextCountry: string, slideDirection?: "left" | "right") => {
    const currentIndex = countries.indexOf(country);
    const nextIndex = countries.indexOf(nextCountry);
    if (nextIndex !== currentIndex) {
      const movingForward = (nextIndex - currentIndex + countries.length) % countries.length <= countries.length / 2;
      setCountrySlideDirection(slideDirection || (movingForward ? "right" : "left"));
    }
    setCountry(nextCountry);
    setObjectiveDraft(null);
    setThresholdDraft(null);
  }, [countries, country]);

  const countrySwipeResponder = useMemo(() => PanResponder.create({
    onStartShouldSetPanResponder: () => false,
    onMoveShouldSetPanResponder: (_event, gesture) => countries.length > 1
      && !objectiveDraft && !thresholdDraft
      && Math.abs(gesture.dx) > 20
      && Math.abs(gesture.dx) > Math.abs(gesture.dy) * 1.25,
    onPanResponderRelease: (_event, gesture) => {
      if (Math.abs(gesture.dx) < 50 || countries.length < 2) return;
      const currentIndex = Math.max(0, countries.indexOf(country));
      const nextIndex = gesture.dx < 0
        ? (currentIndex + 1) % countries.length
        : (currentIndex - 1 + countries.length) % countries.length;
      startCountryEdit(countries[nextIndex], gesture.dx < 0 ? "right" : "left");
    },
  }), [countries, country, objectiveDraft, thresholdDraft, startCountryEdit]);

  const currency = useMemo(() => CURRENCY_SYMBOLS[currencyCode] || currencyCode, [currencyCode]);

  return <View style={styles.stack}>
    <View style={styles.columns}>
      <InfoCard
        title={planningSection === "objectives" ? "Objectives" : "Thresholds"}
        action={<View style={styles.objectiveHeaderActions}>
          <SegmentedToggle value={planningSection} compact options={[{ value: "objectives", label: "Objectives" }, { value: "thresholds", label: "Thresholds" }]} onChange={(value) => { setPlanningSection(value); setObjectiveDraft(null); setThresholdDraft(null); setFeedback(""); }} />
          {canEdit ? objectiveDraft || thresholdDraft
            ? <View style={styles.headerIconPair}><IconButton icon="checkmark" label="Save planning settings" primary disabled={saving} onPress={() => void savePlanning()} /><IconButton icon="close" label="Cancel editing" disabled={saving} onPress={cancelEdit} /></View>
            : <TouchableOpacity accessibilityRole="button" accessibilityLabel="Edit planning settings" disabled={loading || (planningSection === "thresholds" && !thresholds)} onPress={startEdit} style={styles.editButton}><Ionicons name="create-outline" size={19} color={COLORS.darkText} /></TouchableOpacity>
            : null}
        </View>}
      >
        {loading ? <View style={styles.loading}><ActivityIndicator color={COLORS.green} /><Text style={styles.muted}>Loading planning settings…</Text></View> : loadError ? <View style={styles.loading}><Text style={styles.error}>{loadError}</Text><TouchableOpacity onPress={() => void loadPlanning()}><Text style={styles.linkText}>Try again</Text></TouchableOpacity></View> : <>
          <Animated.View
            key={country}
            entering={(countrySlideDirection === "right" ? SlideInRight : SlideInLeft).duration(260)}
            exiting={(countrySlideDirection === "right" ? SlideOutLeft : SlideOutRight).duration(180)}
            style={styles.countrySlide}
            {...countrySwipeResponder.panHandlers}
          >
          <View style={styles.countryRow}>
            <Text style={styles.countryName}>{COUNTRY_INFO[country]?.name || country.toUpperCase()}</Text>
            <Text style={styles.flag}>{COUNTRY_INFO[country]?.flag || "🌐"}</Text>
          </View>
          {planningSection === "objectives" ? <View style={styles.objectiveGrid}>
            <PlanningField label="Growth" value={(objectiveDraft?.growth_intent || objective.growth_intent).replace(/^./, (letter) => letter.toUpperCase())}>
              {objectiveDraft ? <PickerField value={objectiveDraft.growth_intent} options={GROWTH_OPTIONS.map((item) => ({ value: item, label: item[0].toUpperCase() + item.slice(1) }))} onChange={(value) => setObjectiveDraft({ ...objectiveDraft, growth_intent: value })} /> : null}
            </PlanningField>
            <PlanningField label="Profit" value={PROFIT_OPTIONS.find((item) => item.value === objective.profit_priority)?.label || objective.profit_priority}>
              {objectiveDraft ? <PickerField value={objectiveDraft.profit_priority} options={PROFIT_OPTIONS} onChange={(value) => setObjectiveDraft({ ...objectiveDraft, profit_priority: value })} /> : null}
            </PlanningField>
            <PlanningField label="Inventory Dilution" value={objective.inventory_clearance_priority ? "Yes" : "No"}>
              {objectiveDraft ? <PickerField value={objectiveDraft.inventory_clearance_priority ? "yes" : "no"} options={[{ value: "yes", label: "Yes" }, { value: "no", label: "No" }]} onChange={(value) => setObjectiveDraft({ ...objectiveDraft, inventory_clearance_priority: value === "yes" })} /> : null}
            </PlanningField>
            <PlanningField label={`Target (${currencyCode})`} value={`${currency}${target.toLocaleString("en-GB", { minimumFractionDigits: 2, maximumFractionDigits: 2 })}`}>
              {objectiveDraft ? <TextInput value={targetDraft} onChangeText={setTargetDraft} keyboardType="decimal-pad" style={styles.numberInput} /> : null}
            </PlanningField>
          </View> : <>
            <View style={styles.thresholdGrid}>
              {THRESHOLD_FIELDS.map(({ key, label }) => <View key={key} style={styles.thresholdField}>
                <Text style={styles.fieldLabel}>{label}</Text>
                {thresholdDraft ? <View style={styles.thresholdInputWrap}><TextInput value={thresholdDraft[key]} onChangeText={(value) => setThresholdDraft({ ...thresholdDraft, [key]: value })} keyboardType="decimal-pad" style={styles.thresholdInput} /><Text style={styles.percent}>%</Text></View> : <Text style={styles.fieldValue}>{thresholds[key]}%</Text>}
                <Text style={styles.defaultText}>Default {thresholdDefaults[key]}%</Text>
              </View>)}
              <View style={[styles.thresholdField, styles.thresholdDropdownField]}>
                <Text style={styles.fieldLabel}>Fees Charge</Text>
                {thresholdDraft
                  ? <InlineDropdownField value={thresholdDraft.charge_baseline} options={Object.entries(CHARGE_BASELINE_OPTIONS).map(([value, label]) => ({ value, label }))} onChange={(value) => setThresholdDraft({ ...thresholdDraft, charge_baseline: value as ChargeBaseline })} />
                  : <Text style={styles.fieldValue}>{CHARGE_BASELINE_OPTIONS[thresholds.charge_baseline] || CHARGE_BASELINE_OPTIONS.current_year}</Text>}
                <Text style={styles.defaultText}>Default {CHARGE_BASELINE_OPTIONS[thresholdDefaults.charge_baseline] || CHARGE_BASELINE_OPTIONS.current_year}</Text>
              </View>
            </View>
            {thresholdDraft ? <Text style={styles.muted}>Fees Charge includes Shipping charges, Storage fees, Inventory charges, and Disbursement.</Text> : null}
            {thresholdDraft ? <TouchableOpacity onPress={useThresholdDefaults} style={styles.defaultButton}><Text style={styles.linkText}>Use defaults</Text></TouchableOpacity> : null}
          </>}
          </Animated.View>
          {countries.length > 1 ? <View style={styles.countryPager}>
            <TouchableOpacity accessibilityRole="button" accessibilityLabel="Previous country" onPress={() => startCountryEdit(countries[(countries.indexOf(country) - 1 + countries.length) % countries.length])} disabled={Boolean(objectiveDraft || thresholdDraft)} style={styles.pagerButton}><Ionicons name="chevron-back" size={16} color={COLORS.mutedText} /></TouchableOpacity>
            <View style={styles.pagerDots}>{countries.map((item) => <TouchableOpacity key={item} accessibilityRole="button" accessibilityLabel={`Show ${COUNTRY_INFO[item]?.name || item} objectives`} onPress={() => startCountryEdit(item)} disabled={Boolean(objectiveDraft || thresholdDraft)} style={[styles.pagerDot, item === country && styles.pagerDotSelected]} />)}</View>
            <TouchableOpacity accessibilityRole="button" accessibilityLabel="Next country" onPress={() => startCountryEdit(countries[(countries.indexOf(country) + 1) % countries.length])} disabled={Boolean(objectiveDraft || thresholdDraft)} style={styles.pagerButton}><Ionicons name="chevron-forward" size={16} color={COLORS.mutedText} /></TouchableOpacity>
          </View> : null}
          {feedback ? <Text style={[styles.feedback, feedback === "Settings saved." ? styles.successText : styles.error]}>{feedback}</Text> : null}
        </>}
      </InfoCard>

    </View>
  </View>;
}

function PlanningField({ label, value, children }: { label: string; value: string; children?: React.ReactNode }) {
  return <View style={styles.planningField}>
    <Text style={styles.fieldLabel}>{label}</Text>
    <View style={styles.valueSlot}>{children || <Text style={styles.fieldValue}>{value}</Text>}</View>
  </View>;
}

function PickerField({ value, options, onChange }: { value: string; options: Array<{ value: string; label: string }>; onChange: (value: string) => void }) {
  const [open, setOpen] = useState(false);
  const selected = options.find((item) => item.value === value)?.label || value;
  return <>
    <TouchableOpacity onPress={() => setOpen(true)} style={styles.pickerButton}><Text numberOfLines={1} style={styles.pickerText}>{selected}</Text><Ionicons name="chevron-down" size={15} color={COLORS.mutedText} /></TouchableOpacity>
    <Modal visible={open} transparent animationType="fade" onRequestClose={() => setOpen(false)}>
      <TouchableOpacity activeOpacity={1} onPress={() => setOpen(false)} style={styles.pickerBackdrop}>
        <View style={styles.pickerMenu}>{options.map((item) => <TouchableOpacity key={item.value} onPress={() => { onChange(item.value); setOpen(false); }} style={styles.pickerOption}><Text style={styles.pickerText}>{item.label}</Text>{item.value === value ? <Ionicons name="checkmark" size={17} color={COLORS.green} /> : null}</TouchableOpacity>)}</View>
      </TouchableOpacity>
    </Modal>
  </>;
}

function InlineDropdownField({ value, options, onChange }: { value: string; options: Array<{ value: string; label: string }>; onChange: (value: string) => void }) {
  const [open, setOpen] = useState(false);
  const selected = options.find((item) => item.value === value)?.label || value;
  return <View style={styles.inlineDropdownWrap}>
    <TouchableOpacity
      accessibilityRole="button"
      accessibilityState={{ expanded: open }}
      accessibilityLabel={`Fees Charge: ${selected}`}
      onPress={() => setOpen((current) => !current)}
      style={styles.pickerButton}
    >
      <Text numberOfLines={1} style={styles.pickerText}>{selected}</Text>
      <Ionicons name={open ? "chevron-up" : "chevron-down"} size={15} color={COLORS.mutedText} />
    </TouchableOpacity>
    {open ? <View style={styles.inlineDropdownMenu}>
      {options.map((item) => <TouchableOpacity
        key={item.value}
        accessibilityRole="button"
        accessibilityState={{ selected: item.value === value }}
        onPress={() => { onChange(item.value); setOpen(false); }}
        style={styles.inlineDropdownOption}
      >
        <Text style={styles.pickerText}>{item.label}</Text>
        {item.value === value ? <Ionicons name="checkmark" size={16} color={COLORS.green} /> : null}
      </TouchableOpacity>)}
    </View> : null}
  </View>;
}

const styles = StyleSheet.create({
  stack: { gap: 14 }, columns: { gap: 14 }, card: { borderWidth: 1, borderColor: COLORS.lightGray, borderRadius: 17, overflow: "hidden", backgroundColor: COLORS.bgCard }, cardHeader: { minHeight: 58, flexDirection: "row", alignItems: "center", justifyContent: "space-between", flexWrap: "wrap", gap: 10, paddingHorizontal: 16, paddingVertical: 12, borderBottomWidth: 1, borderBottomColor: COLORS.borderLine }, cardTitle: { flex: 1, color: "#37455F", fontSize: 14, fontWeight: "700" }, cardBody: { padding: 16, gap: 15 }, objectiveHeaderActions: { flexDirection: "row", alignItems: "center", justifyContent: "flex-end", flexWrap: "wrap", gap: 7 }, headerIconPair: { flexDirection: "row", gap: 6 }, iconButton: { width: 34, height: 33, alignItems: "center", justifyContent: "center", borderWidth: 1, borderColor: COLORS.lightGray, borderRadius: 9, backgroundColor: COLORS.bgCard }, iconButtonPrimary: { borderColor: "#37455F", backgroundColor: "#37455F" }, editButton: { width: 34, height: 34, alignItems: "center", justifyContent: "center" }, disabled: { opacity: 0.5 },
  countrySlide: { gap: 15 }, countryRow: { flexDirection: "row", alignItems: "center", justifyContent: "space-between", marginBottom: 2 }, countryName: { color: COLORS.green, fontSize: 18, fontWeight: "700" }, flag: { fontSize: 25 }, objectiveGrid: { flexDirection: "row", flexWrap: "wrap", rowGap: 14 }, planningField: { width: "50%", minWidth: 130, gap: 6, paddingRight: 8 }, fieldLabel: { color: COLORS.mutedText, fontSize: 11 }, fieldValue: { color: COLORS.darkText, fontSize: 14, minHeight: 26 }, valueSlot: { minHeight: 37, justifyContent: "center" }, controlWrap: { alignSelf: "flex-start", maxWidth: "100%" }, pickerButton: { minHeight: 36, flexDirection: "row", alignItems: "center", justifyContent: "space-between", gap: 7, paddingHorizontal: 9, borderWidth: 1, borderColor: COLORS.lightGray, borderRadius: 8, backgroundColor: COLORS.bgCard }, pickerText: { flex: 1, color: COLORS.darkText, fontSize: 12 }, numberInput: { minHeight: 36, paddingHorizontal: 9, borderWidth: 1, borderColor: COLORS.lightGray, borderRadius: 8, color: COLORS.darkText, fontSize: 13 },
  thresholdGrid: { flexDirection: "row", flexWrap: "wrap", rowGap: 16 }, thresholdField: { width: "50%", minWidth: 130, gap: 5, paddingRight: 10 }, thresholdDropdownField: { zIndex: 90, elevation: 90 }, thresholdInputWrap: { maxWidth: 145, minHeight: 36, flexDirection: "row", alignItems: "center", gap: 7, paddingHorizontal: 9, borderWidth: 1, borderColor: COLORS.lightGray, borderRadius: 8 }, thresholdInput: { flex: 1, minWidth: 0, color: COLORS.darkText, fontSize: 13 }, inlineDropdownWrap: { width: "100%", position: "relative", zIndex: 100, elevation: 100 }, inlineDropdownMenu: { position: "absolute", top: 39, left: 0, right: 10, zIndex: 101, elevation: 101, overflow: "hidden", borderWidth: 1, borderColor: COLORS.lightGray, borderRadius: 8, backgroundColor: COLORS.bgCard, shadowColor: "#000000", shadowOpacity: 0.14, shadowRadius: 6, shadowOffset: { width: 0, height: 3 } }, inlineDropdownOption: { minHeight: 38, flexDirection: "row", alignItems: "center", justifyContent: "space-between", gap: 5, paddingHorizontal: 8, borderBottomWidth: 1, borderBottomColor: COLORS.borderLine, backgroundColor: COLORS.bgCard }, percent: { color: COLORS.mutedText, fontSize: 12 }, defaultText: { color: COLORS.mutedText, fontSize: 10 }, defaultButton: { alignSelf: "flex-start" }, feedback: { fontSize: 12 }, successText: { color: COLORS.green }, error: { color: COLORS.red, fontSize: 12 }, countryPager: { flexDirection: "row", alignItems: "center", justifyContent: "center", gap: 13, paddingTop: 5 }, pagerButton: { width: 34, height: 34, alignItems: "center", justifyContent: "center", borderWidth: 1, borderColor: COLORS.lightGray, borderRadius: 18 }, pagerDots: { flexDirection: "row", alignItems: "center", gap: 7 }, pagerDot: { width: 8, height: 8, borderRadius: 5, backgroundColor: "#D1D5DB" }, pagerDotSelected: { width: 20, backgroundColor: COLORS.green },
  muted: { color: COLORS.mutedText, fontSize: 11, lineHeight: 16 }, linkText: { color: COLORS.green, fontSize: 12, fontWeight: "600" }, loading: { minHeight: 110, alignItems: "center", justifyContent: "center", gap: 10 },
  pickerBackdrop: { flex: 1, justifyContent: "center", padding: 26, backgroundColor: "rgba(0,0,0,0.35)" }, pickerMenu: { overflow: "hidden", borderRadius: 13, backgroundColor: COLORS.bgCard }, pickerOption: { minHeight: 48, flexDirection: "row", alignItems: "center", justifyContent: "space-between", paddingHorizontal: 16, borderBottomWidth: 1, borderBottomColor: COLORS.borderLine },
});
