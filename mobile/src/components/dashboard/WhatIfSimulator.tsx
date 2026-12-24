import React, { useEffect, useMemo, useState } from "react";
import { ActivityIndicator, ScrollView, StyleSheet, TouchableOpacity, View } from "react-native";
import { useSafeAreaInsets } from "react-native-safe-area-context";
import OverviewPageHeader from "../navigation/OverviewPageHeader";
import PreviewModeOverlay from "../ui/PreviewModeOverlay";
import Loader from "../ui/Loader";
import { Text } from "../typography";
import { COLORS } from "../../constants/colors";
import { API_BASE_URL } from "../../constants/config";
import { useAuth } from "../../services/auth/AuthContext";
import { useSidebarDrawer } from "../navigation/SidebarDrawerContext";
import { useMarketplacePreview } from "../../hooks/useMarketplacePreview";
import { useUserProfile } from "../../services/auth/useUserProfile";
import ScenarioSliderCard from "./ScenarioSliderCard";

type Baseline = { month: string; units: number; sales: number; ads: number; fees: number; taxes: number; credits: number; extra: number };
type HistoricalRecord = { month: string; units: number; sales: number; ads: number; asp: number; cm2: number };
type InventoryPosition = { onHand: number; inbound: number; monthLabel: string; partial: boolean };
const MONTHS = ["January", "February", "March", "April", "May", "June", "July", "August", "September", "October", "November", "December"];
const num = (value: unknown) => { const parsed = Number(String(value ?? "").replace(/,/g, "").replace(/[^\d.-]/g, "")); return Number.isFinite(parsed) ? parsed : 0; };
const money = (value: number, currency: string) => { try { return new Intl.NumberFormat("en-US", { style: "currency", currency, maximumFractionDigits: 0 }).format(Number.isFinite(value) ? value : 0); } catch { return `${currency} ${Math.round(value).toLocaleString()}`; } };
const fmt = (value: number) => Math.round(Number(value) || 0).toLocaleString();
function field(row: Record<string, any>, keys: string[]) { const entries = new Map(Object.entries(row).map(([key, value]) => [key.toLowerCase().replace(/[^a-z0-9]/g, ""), value])); for (const key of keys) { const value = num(entries.get(key.toLowerCase().replace(/[^a-z0-9]/g, ""))); if (value !== 0) return value; } return 0; }
function inventoryPositionFromResponse(payload: any, monthLabel: string): InventoryPosition | null {
  const countries: any[] = payload?.country_results && typeof payload.country_results === "object" ? Object.values(payload.country_results) : [payload];
  let onHand = 0; let inbound = 0; let found = false; let partial = false;
  for (const countryResult of countries) {
    const rows: Record<string, any>[] = Array.isArray(countryResult?.rows) ? countryResult.rows.filter((row: any) => row && typeof row === "object") : [];
    if (countries.length > 1 && (countryResult?.success === false || !rows.length)) partial = true;
    const products = rows.filter((row) => ![row.sku, row.product_name, row.product].some((value) => ["total", "grand total", "grand_total", "percentage", "% of total"].includes(String(value ?? "").trim().toLowerCase())));
    const source = products.length ? products : rows.slice(0, 1);
    for (const row of source) {
      const names = new Set(Object.keys(row).map((name) => name.toLowerCase().replace(/[^a-z0-9]/g, "")));
      const has = (aliases: string[]) => aliases.some((name) => names.has(name.toLowerCase().replace(/[^a-z0-9]/g, "")));
      const stockAliases = ["total_stock", "Total Sellable Inventory In Stock", "Total Sellable In Stock"];
      const sellableAliases = ["Sellable Units", "sellable_units", "sellableUnits", "sellable_sum_last"];
      const transitAliases = ["total_transit", "Total Sellable Inventory In Transit", "Total Sellable In Transit"];
      const totalStock = field(row, ["total_stock", "Total Sellable Inventory In Stock", "Total Sellable In Stock"]);
      const sellable = field(row, ["Sellable Units", "sellable_units", "sellableUnits", "sellable_sum_last"]);
      const available = field(row, ["available", "available_quantity", "fulfillable_quantity", "afn_fulfillable_quantity"]);
      const transfer = field(row, ["fc-transfer", "fc_transfer", "fcTransfer", "reserved_fc_transfer"]);
      const awd = field(row, ["total_onhand_quantity", "Current Inventory AWD", "current_inventory_awd"]);
      const transit = field(row, ["total_transit", "Total Sellable Inventory In Transit", "Total Sellable In Transit"]);
      const fbaInbound = field(row, ["inbound-shipped", "In Transit FBA", "in_transit_fba", "inbound_quantity"]);
      const awdInbound = field(row, ["total_inbound_quantity", "In Transit AWD", "in_transit_awd", "inbound_awd"]);
      if (has([...stockAliases, ...sellableAliases, "available", "available_quantity", "fulfillable_quantity", "afn_fulfillable_quantity", "fc-transfer", "fc_transfer", "fcTransfer", "reserved_fc_transfer", "total_onhand_quantity", "Current Inventory AWD", "current_inventory_awd", ...transitAliases, "inbound-shipped", "In Transit FBA", "in_transit_fba", "inbound_quantity", "total_inbound_quantity", "In Transit AWD", "in_transit_awd", "inbound_awd"])) {
        onHand += Math.max(0, has(stockAliases) ? totalStock : (has(sellableAliases) ? sellable : available + transfer) + awd);
        inbound += Math.max(0, has(transitAliases) ? transit : fbaInbound + awdInbound);
        found = true;
      }
    }
  }
  return found ? { onHand, inbound, monthLabel, partial } : null;
}
export default function WhatIfSimulator() {
  const insets = useSafeAreaInsets();
  const preview = useMarketplacePreview();
  const profile = useUserProfile();
  const { token } = useAuth();
  const { selectedCountry, setSelectedCountry } = useSidebarDrawer();
  const country = selectedCountry.toLowerCase();
  const homeCurrency = String((profile as any)?.homeCurrency ?? (profile as any)?.home_currency ?? "USD").toUpperCase();
  const currency = country === "global" ? homeCurrency : country === "uk" ? "GBP" : country === "ca" ? "CAD" : country === "india" ? "INR" : "USD";
  const currencySymbol = currency === "GBP" ? "£" : currency === "CAD" ? "C$" : currency === "INR" ? "₹" : currency === "EUR" ? "€" : "$";
  const [baseline, setBaseline] = useState<Baseline | null>(preview ? { month: "Sample baseline", units: 1200, sales: 30000, ads: 3600, fees: 7200, taxes: 900, credits: 200, extra: 1200 } : null);
  const [historicalRecords, setHistoricalRecords] = useState<HistoricalRecord[]>([]);
  const [historyLoading, setHistoryLoading] = useState(!preview);
  const [inventoryPosition, setInventoryPosition] = useState<InventoryPosition | null>(null);
  const [inventoryLoading, setInventoryLoading] = useState(false);
  const [inventoryError, setInventoryError] = useState("");
  const [loading, setLoading] = useState(!preview);
  const [error, setError] = useState("");
  const [units, setUnits] = useState(0);
  const [asp, setAsp] = useState(0);
  const [tacos, setTacos] = useState(0);
  const [extra, setExtra] = useState(0);
  const [changedInputs, setChangedInputs] = useState({ units: false, asp: false });
  const [inputDirections, setInputDirections] = useState<{ units: "up" | "down" | null; asp: "up" | "down" | null }>({ units: null, asp: null });
  const [tacosChanged, setTacosChanged] = useState(false);
  const [extraChanged, setExtraChanged] = useState(false);
  const [aiText, setAiText] = useState("");
  const [aiError, setAiError] = useState("");
  const [aiLoading, setAiLoading] = useState(false);
  useEffect(() => {
    if (preview) { const sample: Baseline = { month: "Sample baseline", units: 1200, sales: 30000, ads: 3600, fees: 7200, taxes: 900, credits: 200, extra: 1200 }; setBaseline(sample); setHistoricalRecords([{ month: sample.month, units: sample.units, sales: sample.sales, ads: sample.ads, asp: 25, cm2: sample.sales - sample.fees - sample.taxes - sample.credits - sample.ads }]); setHistoryLoading(false); setUnits(1200); setAsp(25); setTacos(12); setExtra(1200); setLoading(false); return; }
    if (!token) return;
    const now = new Date(); const prior = new Date(now.getFullYear(), now.getMonth() - 1, 1);
    const month = MONTHS[prior.getMonth()]; const year = prior.getFullYear(); const controller = new AbortController();
    const url = new URL(`${API_BASE_URL}/skutableprofit`); url.searchParams.set("country", country); url.searchParams.set("month", month.toLowerCase()); url.searchParams.set("year", String(year)); url.searchParams.set("benchmarkOnly", "true"); if (country === "global") url.searchParams.set("homeCurrency", homeCurrency.toLowerCase());
    setLoading(true); setBaseline(null); setHistoricalRecords([]); setHistoryLoading(true); setInventoryPosition(null); setInventoryError(""); setInventoryLoading(true); setChangedInputs({ units: false, asp: false }); setInputDirections({ units: null, asp: null }); setTacosChanged(false); setExtraChanged(false); setError("");
    void fetch(url.toString(), { headers: { Accept: "application/json", Authorization: `Bearer ${token}` }, signal: controller.signal }).then(async (response) => {
      const payload = await response.json(); if (!response.ok) throw new Error(payload?.error || "Could not load previous-month data.");
      const rows: Record<string, any>[] = Array.isArray(payload?.current_data) ? payload.current_data : []; const total = rows.find((row) => [row.sku, row.product_name, row.product].some((value) => String(value ?? "").toLowerCase().includes("total"))) ?? rows[rows.length - 1] ?? {};
      const count = rows.filter((row) => !String(row.sku ?? row.product_name ?? "").toLowerCase().includes("total")).reduce((sum, row) => sum + Math.max(0, field(row, ["total_quantity", "net_quantity", "quantity", "units"])), 0) || field(total, ["total_quantity", "net_quantity", "quantity", "units"]);
      const sales = Math.abs(field(total, ["net_sales", "total_sales", "sales"])); const ads = Math.abs(field(total, ["total_ads", "advertising_total", "ads_spend"]));
      const shipping = Math.abs(field(total, ["shipping_charges", "shipment_charges", "shipping_charges_total", "shipment_fees"])); const storage = Math.abs(field(total, ["storage_fee", "storage_fees", "storage_fees_total", "platform_fee_inventory_storage"])) || Math.abs(field(total, ["short_term_storage_fee", "short_term_storage"])) + Math.abs(field(total, ["long_term_storage_fee", "long_term_storage"]));
      const inventory = Math.abs(field(total, ["inventory_charges_and_reimbursement", "inventory_charges_reimbursement"])) || Math.abs(field(total, ["inventory_charges", "inventory_charge", "fba_disposal"])) - Math.abs(field(total, ["reimbursement_lost_inventory_amount", "lost_total"])); const platform = ["uk", "gb", "united kingdom"].includes(country) ? Math.abs(field(total, ["platformfeenew"])) : ["us", "usa", "united states", "global"].includes(country) ? Math.abs(field(total, ["platform_management_fees"]) - field(total, ["other_adjustment"])) : Math.abs(field(total, ["platformfeenew", "platform_management_fees"]));
      const baselineValue: Baseline = { month: `${month} ${year}`, units: count, sales, ads, fees: Math.abs(field(total, ["amazon_fee", "amazon_fees", "marketplace_fees", "fba_fees"])), taxes: Math.abs(field(total, ["net_taxes", "tax"])), credits: field(total, ["net_credits", "credits"]), extra: shipping + storage + inventory + platform };
      if (!controller.signal.aborted) { setBaseline(baselineValue); setUnits(Math.round(count)); setAsp(count ? Number((sales / count).toFixed(2)) : 0); setTacos(sales ? Number((ads / sales * 100).toFixed(2)) : 0); setExtra(Math.round(baselineValue.extra)); setHistoricalRecords([{ month: baselineValue.month, units: count, sales, ads, asp: count ? sales / count : 0, cm2: sales - baselineValue.fees - baselineValue.taxes - baselineValue.credits - ads }]); setLoading(false); }
      const supported = ["uk", "gb", "united kingdom", "us", "usa", "united states", "global"].includes(country);
      if (!supported) { if (!controller.signal.aborted) { setInventoryError("Inventory comparison is available for UK and US marketplaces."); setInventoryLoading(false); } }
      else { const inventoryCountry = ["gb", "united kingdom"].includes(country) ? "uk" : ["usa", "united states"].includes(country) ? "us" : country; const inventoryUrl = new URL(`${API_BASE_URL}/inventory_current`); inventoryUrl.searchParams.set("country_key", inventoryCountry); inventoryUrl.searchParams.set("range_type", "monthly"); inventoryUrl.searchParams.set("month_name", month.toLowerCase()); inventoryUrl.searchParams.set("year", String(year)); void fetch(inventoryUrl.toString(), { headers: { Accept: "application/json", Authorization: `Bearer ${token}` }, signal: controller.signal }).then(async (inventoryResponse) => { const inventoryPayload = await inventoryResponse.json().catch(() => ({})); if (!inventoryResponse.ok || inventoryPayload?.success === false) throw new Error(inventoryPayload?.message || inventoryPayload?.error || "Inventory data is unavailable."); const selectedMonth = String(inventoryPayload?.selected_month || month); const position = inventoryPositionFromResponse(inventoryPayload, `${selectedMonth.charAt(0).toUpperCase()}${selectedMonth.slice(1)} ${inventoryPayload?.year || year}`); if (!position) throw new Error("No inventory quantities were returned."); if (!controller.signal.aborted) setInventoryPosition(position); }).catch((reason) => { if (!controller.signal.aborted && reason?.name !== "AbortError") setInventoryError(reason instanceof Error ? reason.message : "Inventory data is unavailable."); }).finally(() => { if (!controller.signal.aborted) setInventoryLoading(false); }); }
      const priorPeriods = Array.from({ length: 11 }, (_, index) => { const date = new Date(prior.getFullYear(), prior.getMonth() - index - 1, 1); return { month: MONTHS[date.getMonth()], year: date.getFullYear() }; });
      const historical = await Promise.all(priorPeriods.map(async (period) => { const historyUrl = new URL(`${API_BASE_URL}/skutableprofit`); historyUrl.searchParams.set("country", country); historyUrl.searchParams.set("month", period.month.toLowerCase()); historyUrl.searchParams.set("year", String(period.year)); historyUrl.searchParams.set("benchmarkOnly", "true"); if (country === "global") historyUrl.searchParams.set("homeCurrency", homeCurrency.toLowerCase()); const historyResponse = await fetch(historyUrl.toString(), { headers: { Accept: "application/json", Authorization: `Bearer ${token}` }, signal: controller.signal }); if (!historyResponse.ok) return null; const historyPayload = await historyResponse.json(); const historyRows: Record<string, any>[] = Array.isArray(historyPayload?.current_data) ? historyPayload.current_data : []; const historyTotal = historyRows.find((row) => [row.sku, row.product_name, row.product].some((value) => String(value ?? "").toLowerCase().includes("total"))) ?? historyRows[historyRows.length - 1] ?? {}; const historyUnits = historyRows.filter((row) => !String(row.sku ?? row.product_name ?? "").toLowerCase().includes("total")).reduce((sum, row) => sum + Math.max(0, field(row, ["total_quantity", "net_quantity", "quantity", "units"])), 0) || field(historyTotal, ["total_quantity", "net_quantity", "quantity", "units"]); const historySales = Math.abs(field(historyTotal, ["net_sales", "total_sales", "sales"])); if (!(historyUnits > 0 && historySales > 0)) return null; const historyAds = Math.abs(field(historyTotal, ["total_ads", "advertising_total", "ads_spend"])); const historyFees = Math.abs(field(historyTotal, ["amazon_fee", "amazon_fees", "marketplace_fees", "fba_fees"])); const historyTaxes = Math.abs(field(historyTotal, ["net_taxes", "tax"])); const historyCredits = field(historyTotal, ["net_credits", "credits"]); return { month: `${period.month} ${period.year}`, units: historyUnits, sales: historySales, ads: historyAds, asp: historySales / historyUnits, cm2: historySales - historyFees - historyTaxes - historyCredits - historyAds }; })); if (!controller.signal.aborted) setHistoricalRecords((current) => [...current.slice(0, 1), ...historical.filter((item): item is HistoricalRecord => item !== null)]);
    }).catch((reason) => { if (!controller.signal.aborted) setError(reason instanceof Error ? reason.message : "Could not load previous-month data."); }).finally(() => { if (!controller.signal.aborted) { setLoading(false); setHistoryLoading(false); setInventoryLoading(false); } });
    return () => controller.abort();
  }, [token, country, homeCurrency, preview]);
  const sales = units * asp; const adsBudget = sales * tacos / 100; const scale = baseline?.units ? units / baseline.units : 1; const cm1 = sales - (baseline?.fees ?? 0) * scale - (baseline?.taxes ?? 0) * scale - (baseline?.credits ?? 0) * scale; const cm2 = cm1 - adsBudget - extra; const margin = sales ? cm2 / sales * 100 : 0;
  const generateAnalysis = async () => { if (!token || !baseline) return; setAiLoading(true); setAiError(""); try { const response = await fetch(`${API_BASE_URL}/api/agent/what-if-analysis`, { method: "POST", headers: { Accept: "application/json", "Content-Type": "application/json", Authorization: `Bearer ${token}` }, body: JSON.stringify({ country, currency, baseline: { month: baseline.month, units: baseline.units, asp: baseline.units ? baseline.sales / baseline.units : 0, ads: baseline.ads, net_sales: baseline.sales, cm1: baseline.sales - baseline.fees - baseline.taxes - baseline.credits, cm2: baseline.sales - baseline.fees - baseline.taxes - baseline.credits - baseline.ads, cm2_margin: baseline.sales ? (baseline.sales - baseline.fees - baseline.taxes - baseline.credits - baseline.ads) / baseline.sales * 100 : 0 }, scenario: { month: "Current scenario", units, asp, ads: adsBudget, net_sales: sales, cm1, cm2, cm2_margin: margin, target_tacos_goal: tacos, additional_expense: extra } }) }); const result = await response.json(); if (!response.ok || !result?.analysis) throw new Error(result?.error || "AI scenario analysis failed."); setAiText(result.analysis); } catch (reason) { setAiError(reason instanceof Error ? reason.message : "AI scenario analysis failed."); } finally { setAiLoading(false); } };
  const currencyText = (value: number, precision = 0) => { try { return new Intl.NumberFormat("en-US", { style: "currency", currency, maximumFractionDigits: precision, minimumFractionDigits: precision }).format(value); } catch { return `${currency} ${value.toFixed(precision)}`; } };
  const baselineAsp = baseline?.units ? baseline.sales / baseline.units : 0;
  const historyUnitsCap = Math.max(0, ...historicalRecords.map((item) => item.units));
  const historyAspCap = Math.max(0, ...historicalRecords.map((item) => item.asp));
  const unitsCap = Math.max(100, Math.ceil(Math.max(baseline?.units ?? 0, historyUnitsCap, 1) * 3));
  const aspCap = Math.max(1, baselineAsp * 3, historyAspCap * 3);
  const tacosCap = Math.max(100, baseline?.sales ? baseline.ads / baseline.sales * 100 : 0);
  const extraCap = Math.max(1000, Math.ceil((baseline?.extra ?? 0) * 3));
  const scenarioInputsChanged = changedInputs.units || changedInputs.asp || tacosChanged || extraChanged;
  const unitRecords = historicalRecords;
  const adsRecords = historicalRecords;
  const cm2Records = historicalRecords.filter((item) => item.units > 0 && item.sales > 0);
  const lowestUnitsMonth = unitRecords.length ? unitRecords.reduce((low, item) => item.units < low.units ? item : low) : null;
  const highestUnitsMonth = unitRecords.length ? unitRecords.reduce((high, item) => item.units > high.units ? item : high) : null;
  const lowestAdsMonth = adsRecords.length ? adsRecords.reduce((low, item) => item.ads < low.ads ? item : low) : null;
  const highestAdsMonth = adsRecords.length ? adsRecords.reduce((high, item) => item.ads > high.ads ? item : high) : null;
  const lowestCm2Month = cm2Records.length ? cm2Records.reduce((low, item) => item.cm2 < low.cm2 ? item : low) : null;
  const highestCm2Month = cm2Records.length ? cm2Records.reduce((high, item) => item.cm2 > high.cm2 ? item : high) : null;
  const unitDirection = inputDirections.units ?? "up";
  const unitRecordMonth = unitDirection === "down" ? lowestUnitsMonth : highestUnitsMonth;
  const unitCm2Month = unitDirection === "down" ? lowestCm2Month : highestCm2Month;
  const unitsMatchesCm2Month = unitCm2Month && Math.abs(units - Math.round(unitCm2Month.units)) <= 1;
  const unitComparison = unitRecordMonth ? unitDirection === "down" ? units < unitRecordMonth.units ? "Your plan is below that low." : units === unitRecordMonth.units ? "Your plan matches that low." : "Your plan is still above that low." : units > unitRecordMonth.units ? "You’ve exceeded that high." : units === unitRecordMonth.units ? "Your plan matches that high." : "Your plan is still below that high." : "";
  const inventoryInsight = inventoryPosition ? inventoryPosition.partial ? `Available inventory data for ${inventoryPosition.monthLabel} shows ${fmt(inventoryPosition.onHand)} units on hand and ${fmt(inventoryPosition.inbound)} inbound. Another marketplace is missing data, so confirm its stock before deciding dispatch quantities.` : units > inventoryPosition.onHand + inventoryPosition.inbound ? `At ${inventoryPosition.monthLabel}, you had ${fmt(inventoryPosition.onHand)} units on hand and ${fmt(inventoryPosition.inbound)} inbound. This plan is short by about ${fmt(units - inventoryPosition.onHand - inventoryPosition.inbound)} units; prepare dispatch or replenishment.` : units > inventoryPosition.onHand ? `At ${inventoryPosition.monthLabel}, you had ${fmt(inventoryPosition.onHand)} units on hand and ${fmt(inventoryPosition.inbound)} inbound. Incoming stock can cover this plan’s ${fmt(units - inventoryPosition.onHand)}-unit gap; confirm transfer/arrival.` : `At ${inventoryPosition.monthLabel}, you had ${fmt(inventoryPosition.onHand)} units on hand. This plan leaves about ${fmt(inventoryPosition.onHand - units)} units before inbound stock; if demand supports it, you have room to plan more.` : inventoryError;
  const unitsHistoryInsight = unitRecordMonth ? `Your ${unitDirection === "down" ? "lowest" : "highest"} monthly units were ${fmt(unitRecordMonth.units)} in ${unitRecordMonth.month}. ${unitComparison}${unitsMatchesCm2Month && unitCm2Month ? ` At about ${fmt(unitCm2Month.units)} units, CM2 was ${unitDirection === "down" ? "lowest" : "highest"} at ${currencyText(unitCm2Month.cm2)} in ${unitCm2Month.month}.` : ""}`.trim() : "No past unit data was found for comparison.";
  const aspDirection = inputDirections.asp ?? "up";
  const aspRecordMonth = aspDirection === "down" ? lowestCm2Month : highestCm2Month;
  const aspMatchesCm2Month = aspRecordMonth && asp.toFixed(2) === aspRecordMonth.asp.toFixed(2);
  const aspHistoryInsight = aspRecordMonth ? `CM2 was ${aspDirection === "down" ? "lowest" : "highest"} at ${currencyText(aspRecordMonth.cm2)} in ${aspRecordMonth.month}, when ASP was ${currencyText(aspRecordMonth.asp, 2)}. ${aspMatchesCm2Month ? "Your scenario matches that ASP." : asp > aspRecordMonth.asp ? "Your scenario ASP is above that level." : "Your scenario ASP is below that level."}` : "No past sales data was found to compare ASP and CM2.";
  const aspImpact = units * (asp - baselineAsp);
  const adsImpact = aspImpact * tacos / 100;
  const aspImpactInsight = `At ${fmt(units)} units, ASP ${currencyText(baselineAsp, 2)} → ${currencyText(asp, 2)} changes projected sales and CM1 by ${aspImpact >= 0 ? "+" : "−"}${currencyText(Math.abs(aspImpact))}. The ads budget changes by ${adsImpact >= 0 ? "+" : "−"}${currencyText(Math.abs(adsImpact))}, so CM2 changes by ${(aspImpact - adsImpact) >= 0 ? "+" : "−"}${currencyText(Math.abs(aspImpact - adsImpact))}.`;
  const adsDirection = adsBudget >= (baseline?.ads ?? 0) ? "up" : "down";
  const adsRecordMonth = adsDirection === "down" ? lowestAdsMonth : highestAdsMonth;
  const adsHistoryInsight = adsRecordMonth ? `Your ${adsDirection === "down" ? "lowest" : "highest"} monthly ads spend was ${currencyText(adsRecordMonth.ads)} in ${adsRecordMonth.month}. ${adsBudget > adsRecordMonth.ads ? "This budget is above that level." : adsBudget === adsRecordMonth.ads ? "This budget matches that level." : "This budget is below that level."}` : "No past ads data was found for comparison.";
  const adsImpactInsight = `Target TACoS sets ads budget to ${currencyText(adsBudget)}. Compared with previous-month ads of ${currencyText(baseline?.ads ?? 0)}, this changes CM2 by ${adsBudget <= (baseline?.ads ?? 0) ? "+" : "−"}${currencyText(Math.abs((baseline?.ads ?? 0) - adsBudget))}.`;
  const targetTacosGoalInsight = `Target TACoS ${tacos.toFixed(2)}% calculates an ads budget of ${currencyText(adsBudget)} from projected sales.`;
  const additionalExpenseInsight = `Additional expense of ${currencyText(extra)} is deducted from CM2.`;
  const scenarioInsightsLoading = scenarioInputsChanged && (historyLoading || (changedInputs.units && inventoryLoading));
  const insights = useMemo(() => [changedInputs.units ? unitsHistoryInsight : null, changedInputs.units ? inventoryInsight || null : null, changedInputs.asp ? aspHistoryInsight : null, changedInputs.asp ? aspImpactInsight : null, (changedInputs.units || changedInputs.asp || tacosChanged) ? adsHistoryInsight : null, (changedInputs.units || changedInputs.asp || tacosChanged) ? adsImpactInsight : null, tacosChanged ? targetTacosGoalInsight : null, extraChanged ? additionalExpenseInsight : null].filter((item): item is string => Boolean(item)), [changedInputs, unitsHistoryInsight, inventoryInsight, aspHistoryInsight, aspImpactInsight, tacosChanged, adsHistoryInsight, adsImpactInsight, targetTacosGoalInsight, extraChanged, additionalExpenseInsight]);
  return <View style={[styles.container, { paddingTop: insets.top + 2 }]}><ScrollView showsVerticalScrollIndicator={false} contentContainerStyle={styles.content}><OverviewPageHeader title="What-If Simulator" subtitle="Plan scenarios and see the impact on profitability" activeItem="What-If Simulator" activeSection="WHAT-IF SIMULATOR" previewMode={preview} country={selectedCountry} onCountryChange={setSelectedCountry} />
    {error ? <Text style={styles.error}>{error}</Text> : null}
    {baseline ? <>
    <Text style={styles.sectionTitle}>Projected Results</Text>
      <View style={styles.metrics}><Metric label="Projected Sales" value={currencyText(sales)} color="#75BBDA" /><Metric label="Ads budget" value={currencyText(adsBudget)} color="#C49466" /><Metric label="Projected CM1" value={currencyText(cm1)} percentage={`${sales ? (cm1 / sales * 100).toFixed(2) : "0.00"}%`} color="#7B9A6D" /><Metric label="Projected CM2" value={currencyText(cm2)} percentage={`${margin.toFixed(2)}%`} color="#B8C78C" /></View>
    <Text style={[styles.sectionTitle, styles.scenarioInputsTitle]}>Scenario Inputs</Text><Text style={styles.body}>Adjust values to update your projections.</Text>
      <View style={styles.inputGrid}>
        <ScenarioSliderCard label="Units" value={units} max={unitsCap} step={1} color="#FDD36F" onChange={(value) => { if (value !== units) setInputDirections((current) => ({ ...current, units: value > units ? "up" : "down" })); setChangedInputs((current) => ({ ...current, units: true })); setUnits(value); }} />
        <ScenarioSliderCard label="ASP" value={asp} max={aspCap} step={0.01} prefix={currencySymbol} color="#B75A5A" onChange={(value) => { if (value !== asp) setInputDirections((current) => ({ ...current, asp: value > asp ? "up" : "down" })); setChangedInputs((current) => ({ ...current, asp: true })); setAsp(value); }} />
        <ScenarioSliderCard label="Target TACoS" value={tacos} max={tacosCap} step={0.01} suffix="%" color="#3A8EA4" onChange={(value) => { setTacosChanged(true); setTacos(value); }} />
        <ScenarioSliderCard label="Additional expense" value={extra} max={extraCap} step={1} prefix={currencySymbol} color="#EDA052" onChange={(value) => { setExtraChanged(true); setExtra(value); }} />
      </View>
      {scenarioInputsChanged ? <View style={styles.panel}><Text style={styles.panelTitle}>Scenario insights</Text><Text style={styles.insightIntro}>How your changed inputs compare with past results and affect this projection.</Text>{scenarioInsightsLoading ? <Text style={styles.insightLoading}>Comparing this scenario with your past results…</Text> : <View style={styles.insightList}>{insights.map((item, index) => <Text key={`${index}-${item}`} style={styles.insight}>• {item}</Text>)}</View>}</View> : null}
      {/* <View style={styles.panel}><Text style={styles.panelTitle}>AI scenario analysis</Text><Text style={styles.body}>Get an explanation of this projection compared with the previous-month baseline.</Text><TouchableOpacity disabled={aiLoading || loading || preview} onPress={() => void generateAnalysis()} style={[styles.aiButton, (aiLoading || preview) && styles.disabled]}><Text style={styles.aiButtonText}>{aiLoading ? "Analyzing scenario…" : aiText ? "Refresh AI analysis" : "Generate AI analysis"}</Text></TouchableOpacity>{aiLoading ? <ActivityIndicator color={COLORS.green} /> : null}{aiError ? <Text style={styles.error}>{aiError}</Text> : aiText ? <Text style={styles.body}>{aiText}</Text> : null}<Text style={styles.finePrint}>CM1 and CM2 figures come from the simulator formulas; AI only explains the results.</Text></View> */}
    </> : null}</ScrollView>{loading && !baseline ? <Loader size={120} label="Loading previous-month values…" fullscreen transparent={false} /> : null}<PreviewModeOverlay visible={preview} /></View>;
}

function Metric({ label, value, percentage, color }: { label: string; value: string; percentage?: string; color: string }) { return <View style={[styles.metric, { borderColor: color, borderTopColor: color }]}><Text style={styles.metricLabel}>{label}</Text><View style={styles.metricValueRow}><Text style={styles.metricValue}>{value}</Text>{percentage ? <Text style={styles.metricPercentage}>({percentage})</Text> : null}</View></View>; }
const styles = StyleSheet.create({ container: { flex: 1, backgroundColor: "#F7F9F8", paddingHorizontal: 16 }, content: { width: "100%", flexGrow: 1, paddingBottom: 130 }, hero: { marginBottom: 16, padding: 16, borderRadius: 14, backgroundColor: "#FFFFFF", borderWidth: 1, borderColor: COLORS.lightGray }, eyebrow: { color: COLORS.green, fontSize: 10, fontWeight: "700", letterSpacing: 1 }, title: { marginTop: 5, color: COLORS.darkText, fontSize: 22, fontWeight: "700" }, body: { marginTop: 5, color: COLORS.mutedText, fontSize: 12, lineHeight: 18 }, baseline: { marginTop: 12, color: COLORS.darkText, fontSize: 12, fontWeight: "600" }, sectionTitle: { color: COLORS.darkText, fontSize: 17, fontWeight: "700", marginBottom: 2 }, scenarioInputsTitle: { marginTop: 24 }, inputGrid: { flexDirection: "row", flexWrap: "wrap", justifyContent: "space-between", rowGap: 10, marginTop: 10 }, panel: { marginTop: 12, padding: 14, borderRadius: 13, borderWidth: 1, borderTopWidth: 4, borderColor: COLORS.lightGray, backgroundColor: COLORS.white, gap: 8 }, metrics: { flexDirection: "row", flexWrap: "wrap", gap: 9, marginTop: 12 }, metric: { width: "48%", minHeight: 72, justifyContent: "flex-start", paddingVertical: 10, paddingHorizontal: 12, borderRadius: 12, borderWidth: 1, borderTopWidth: 4, borderColor: COLORS.lightGray, backgroundColor: COLORS.bgCard }, metricLabel: { color: COLORS.mutedText, fontSize: 11, fontWeight: "700", letterSpacing: 0.4 }, metricValueRow: { flexDirection: "row", alignItems: "baseline", flexWrap: "wrap", columnGap: 6, marginTop: 8 }, metricValue: { flexShrink: 1, color: COLORS.darkText, fontSize: 16, fontWeight: "700" }, metricPercentage: { color: COLORS.mutedText, fontSize: 11, fontWeight: "400" }, panelTitle: { color: COLORS.darkText, fontSize: 15, fontWeight: "700" }, insightIntro: { color: COLORS.mutedText, fontSize: 10, lineHeight: 15 }, insightList: { gap: 8 }, insight: { color: COLORS.darkText, fontSize: 12, lineHeight: 18 }, insightLoading: { marginTop: 4, color: COLORS.mutedText, fontSize: 12 }, aiButton: { marginTop: 8, alignItems: "center", justifyContent: "center", minHeight: 42, borderRadius: 9, backgroundColor: "#37455F" }, aiButtonText: { color: COLORS.lightYellow, fontSize: 12, fontWeight: "700" }, disabled: { opacity: 0.55 }, finePrint: { color: COLORS.mutedText, fontSize: 10 }, error: { marginTop: 10, padding: 10, borderRadius: 8, color: COLORS.red, backgroundColor: "#FFF1F1", fontSize: 12 } });
