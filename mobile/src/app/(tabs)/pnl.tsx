import React, { useEffect, useState } from "react";
import { View, StyleSheet, ScrollView, ActivityIndicator, Pressable } from "react-native";
import { useSafeAreaInsets } from "react-native-safe-area-context";
import OverviewPageHeader from "../../components/navigation/OverviewPageHeader";
import PeriodSelector, { normalizeFinancePeriod, previousFinancePeriodLabel, type FinancePeriod } from "../../components/finance/PeriodSelector";
import AmazonStatCard from "../../components/dashboard/AmazonStatCard";
import SegmentedToggle from "../../components/ui/SegmentedToggle";
import { Text } from "../../components/typography";
import { COLORS } from "../../constants/colors";
import { API_BASE_URL } from "../../constants/config";
import { useAuth } from "../../services/auth/AuthContext";
import { useSidebarDrawer } from "../../components/navigation/SidebarDrawerContext";
import PreviewModeOverlay from "../../components/ui/PreviewModeOverlay";
import { useMarketplacePreview } from "../../hooks/useMarketplacePreview";
import FinanceGraphs from "../../components/finance/FinanceGraphs";
import CashFlowTab from "../../components/finance/CashFlowTab";

type CardMetrics = { current: Record<string, number>; previous: Record<string, number>; deltas: Record<string, number | null> };
type PnlTab = "finance" | "cashflow";

const cards = [
  { key: "units", label: "Units", color: "#FDD36F", kind: "units" },
  { key: "asp", label: "ASP", color: "#ED9F50", kind: "asp" },
  { key: "net_sales", label: "Net Sales", color: "#75BBDA", kind: "money", perUnit: "net_sales_per_unit" },
  { key: "marketplace_fees", label: "Marketplace Fees", color: "#B75A5A", kind: "money", perUnit: "marketplace_fees_per_unit", inverse: true },
  { key: "cost_of_ads", label: "Cost of Advertisement", color: "#C49466", kind: "money", perUnit: "cost_of_ads_per_unit", inverse: true },
  { key: "tacos_pct", label: "TACoS", color: "#3A8EA4", kind: "percent", inverse: true },
  { key: "cm2_profit", label: "CM2 Profit", color: "#B8C78C", kind: "money", secondary: "cm2_margin_pct" },
  { key: "promotions", label: "Promotions", color: "#7B9A6D", kind: "money", secondary: "promotions_pct", inverse: true },
] as const;

export default function PnlScreen() {
  const previewMode = useMarketplacePreview();
  const insets = useSafeAreaInsets();
  const { token } = useAuth();
  const { selectedCountry: country, setSelectedCountry: setCountry } = useSidebarDrawer();
  const [financeMarket, setFinanceMarket] = useState<"global" | "uk" | "us">("global");
  const selectedMarket = country === "global" ? financeMarket : country;
  const isGlobalUkSelection = country === "global" && financeMarket === "uk";

  // Global dashboard uses the home currency (USD).
  // Individual Amazon UK must continue using GBP.
  const requestCurrency = country === "global" ? "usd" : undefined;
  const [period, setPeriod] = useState<FinancePeriod>(() => normalizeFinancePeriod({ range: "yearly", month: new Date().getMonth() + 1, quarter: Math.ceil((new Date().getMonth() + 1) / 3), year: new Date().getFullYear() }));
  const [openPeriodDropdown, setOpenPeriodDropdown] = useState<string | null>(null);
  const [metrics, setMetrics] = useState<CardMetrics | null>(null);
  const [financeResponse, setFinanceResponse] = useState<Record<string, any> | null>(null);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [activeTab, setActiveTab] = useState<"finance" | "cashflow">("finance");

  useEffect(() => {
    if (activeTab !== "finance") {
      setLoading(false);
      setError(null);
      return;
    }

    if (!token || previewMode) {
      setMetrics(null);
      setFinanceResponse(null);
      return;
    }

    if (!token || previewMode) { setMetrics(null); setFinanceResponse(null); return; }
    const safePeriod = normalizeFinancePeriod(period);
    if (safePeriod.year !== period.year || safePeriod.month !== period.month || safePeriod.quarter !== period.quarter) {
      setPeriod(safePeriod);
      return;
    }
    const controller = new AbortController();
    const url = new URL(`${API_BASE_URL}/${period.range === "monthly" ? "skutableprofit" : period.range === "quarterly" ? "quarterlyskutable" : period.range === "yearly" ? "YearlySKU" : "MonthsforBI/rolling-12-months"}`);
    if (period.range === "last12months") {
      url.searchParams.set("countryName", selectedMarket);
      url.searchParams.set("allowAfterCm1", "true");
    } else {
      url.searchParams.set("country", selectedMarket);
      url.searchParams.set("year", String(period.year));
      if (period.range === "monthly") url.searchParams.set("month", new Date(period.year, period.month - 1).toLocaleString("en-US", { month: "long" }).toLowerCase());
      if (period.range === "quarterly") url.searchParams.set("quarter", `quarter${period.quarter}`);
    }
    url.searchParams.set("promotionsPlacement", "in_net_sales");
    url.searchParams.set("amazonFeesPlacement", "before_cm1");
    setLoading(true);
    setError(null);
    setMetrics(null);
    setFinanceResponse(null);
    if (requestCurrency) {
      url.searchParams.set("homeCurrency", requestCurrency);
    }
    void fetch(url.toString(), { headers: { Accept: "application/json", Authorization: `Bearer ${token}` }, signal: controller.signal })
      .then(async (response) => {
        const data = await response.json();
        if (!response.ok) throw new Error(data?.error || "Could not load financial metrics.");
        if (!controller.signal.aborted) {
          setMetrics(data?.card_metrics ?? null);
          setFinanceResponse(data);
        }
      })
      .catch((reason) => { if (!controller.signal.aborted) setError(reason instanceof Error ? reason.message : "Could not load financial metrics."); })
      .finally(() => { if (!controller.signal.aborted) setLoading(false); });
    return () => controller.abort();
  }, [token, previewMode, selectedMarket, period, activeTab, requestCurrency]);

  const comparisonLabel = previousFinancePeriodLabel(period);
  const currency =
    country === "global"
      ? "$"
      : selectedMarket === "us"
        ? "$"
        : selectedMarket === "ca"
          ? "C$"
          : "£";
  const fullWidthFilters = country === "global" && (period.range === "monthly" || period.range === "quarterly");
  return (
    <View style={[styles.container, { paddingTop: insets.top + 2 }]}>
      <ScrollView showsVerticalScrollIndicator={false} contentContainerStyle={styles.content}>
        {openPeriodDropdown && <Pressable accessibilityRole="button" accessibilityLabel="Close period dropdown" onPress={() => setOpenPeriodDropdown(null)} style={styles.dropdownDismissArea} />}
        <OverviewPageHeader title="Financial Metrics" subtitle="Track your profitability and key metrics" activeItem="Finance Dashboard" activeSection="FINANCIAL METRICS" previewMode={previewMode} country={country} onCountryChange={setCountry} />
        <View style={styles.tabContainer}>
          <SegmentedToggle
            value={activeTab}
            options={[
              { value: "finance", label: "Finance Dashboard" },
              { value: "cashflow", label: "Cash Flow" },
            ]}
            onChange={(value) => setActiveTab(value as PnlTab)}
          />
        </View>
        <View style={[styles.filtersRow, fullWidthFilters && styles.filtersRowStacked]}>
          {country === "global" && <SegmentedToggle value={financeMarket} options={[{ value: "global", label: "Global" }, { value: "uk", label: "UK" }, { value: "us", label: "US" }]} onChange={setFinanceMarket} />}
          <View style={[styles.periodFilters, fullWidthFilters && styles.periodFiltersStacked, country !== "global" && styles.periodFiltersFull]}><PeriodSelector value={period} onChange={setPeriod} openDropdown={openPeriodDropdown} onOpenDropdownChange={setOpenPeriodDropdown} /></View>
        </View>
        {activeTab === "finance" && (
          <>
            {loading && <ActivityIndicator color={COLORS.green} />}

            {error && <Text style={styles.message}>{error}</Text>}

            {!loading && !error && metrics?.current && (
              <View style={styles.cardsGrid}>
                {cards.map((card) => (
                  <AmazonStatCard
                    key={card.key}
                    label={card.label}
                    current={metrics.current[card.key]}
                    previous={metrics.previous?.[card.key] ?? null}
                    loading={false}
                    formatter={(amount) =>
                      card.kind === "units"
                        ? Math.round(amount).toLocaleString("en-GB")
                        : card.kind === "percent"
                          ? `${amount.toFixed(2)}%`
                          : `${currency}${card.kind === "asp" ? amount.toFixed(2) : Math.round(amount).toLocaleString("en-GB")}`
                    }
                    bottomLabel={comparisonLabel}
                    deltaPct={metrics.deltas?.[card.key] ?? null}
                    inverseDelta={"inverse" in card && card.inverse}
                    currentPerUnit={"perUnit" in card ? metrics.current[card.perUnit] : undefined}
                    previousPerUnit={"perUnit" in card ? metrics.previous?.[card.perUnit] : undefined}
                    perUnitFormatter={(amount) =>
                      `${currency}${Math.round(amount).toLocaleString("en-GB")}`
                    }
                    currentSecondaryPct={"secondary" in card ? metrics.current[card.secondary] : undefined}
                    previousSecondaryPct={"secondary" in card ? metrics.previous?.[card.secondary] : undefined}
                    secondaryIsAbsolute={card.key === "promotions"}
                    borderColor={card.color}
                  />
                ))}
              </View>
            )}

            {!loading && !error && financeResponse && (
              <FinanceGraphs
                period={period}
                country={selectedMarket}
                token={token}
                response={financeResponse}
                homeCurrency={requestCurrency?.toUpperCase()}
              />
            )}

            {!loading && !error && !metrics?.current && !previewMode && (
              <Text style={styles.message}>
                No financial metrics found for this period.
              </Text>
            )}
          </>
        )}

        {activeTab === "cashflow" && (
          <CashFlowTab
            country={selectedMarket}
            token={token}
            period={period}
          />
        )}
      </ScrollView>
      <PreviewModeOverlay visible={previewMode} />
    </View>
  );
}

const styles = StyleSheet.create({
  container: {
    flex: 1,
    backgroundColor: "#F7F9F8",
    paddingHorizontal: 16,
  },
  content: { width: "100%", flexGrow: 1, paddingBottom: 130 },
  tabContainer: {
    marginTop: 12,
    marginBottom: 14,
  },
  dropdownDismissArea: { position: "absolute", top: 0, right: 0, bottom: 0, left: 0, zIndex: 10 },
  filtersRow: { width: "100%", flexDirection: "row", alignItems: "flex-start", justifyContent: "space-between", gap: 8, zIndex: 20 },
  filtersRowStacked: { flexDirection: "column", alignItems: "stretch" },
  periodFilters: { flexGrow: 1, flexShrink: 1, flexBasis: 0, minWidth: 0, zIndex: 20 },
  periodFiltersStacked: { width: "100%", flexGrow: 0, flexShrink: 0, flexBasis: "auto" },
  periodFiltersFull: { flexBasis: "100%", width: "100%" },
  cardsGrid: { flexDirection: "row", flexWrap: "wrap", justifyContent: "space-between", rowGap: 10 },
  message: { color: "#7B8580", marginTop: 12 },
});
