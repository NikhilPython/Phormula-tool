import React, { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { Image, ScrollView, StyleSheet, TouchableOpacity, View } from "react-native";
import { useSafeAreaInsets } from "react-native-safe-area-context";
import { Ionicons } from "@expo/vector-icons";
import Svg, { Defs, LinearGradient, Rect, Stop } from "react-native-svg";
import OverviewPageHeader from "../../components/navigation/OverviewPageHeader";
import PreviewModeOverlay from "../../components/ui/PreviewModeOverlay";
import Loader from "../../components/ui/Loader";
import { Text, TextInput } from "../../components/typography";
import { COLORS } from "../../constants/colors";
import { API_BASE_URL } from "../../constants/config";
import { useAuth } from "../../services/auth/AuthContext";
import { useSidebarDrawer } from "../../components/navigation/SidebarDrawerContext";
import { useMarketplacePreview } from "../../hooks/useMarketplacePreview";

type Product = { asin: string; sku?: string | null; title?: string | null; product_name?: string | null; main_image_url?: string | null };
type Topic = { topic?: string; asinMetrics?: { numberOfMentions?: number; occurrencePercentage?: number; starRatingImpact?: number }; parentAsinMetrics?: { numberOfMentions?: number; occurrencePercentage?: number; starRatingImpact?: number }; reviewSnippets?: string[]; subtopics?: { subtopic?: string; metrics?: { numberOfMentions?: number; occurrencePercentage?: number }; reviewSnippets?: string[] }[] };
type Feedback = { asin?: string; product?: Product | null; topics?: { itemName?: string; dateRange?: { startDate?: string; endDate?: string }; topics?: { positiveTopics?: Topic[]; negativeTopics?: Topic[] } } | null; rating_impact_topics?: { topics?: { positiveTopics?: Topic[]; negativeTopics?: Topic[] } } | null; browse_node?: { displayName?: string } | null };

const MARKETPLACES: Record<string, string> = { uk: "A1F83G8C2ARO7P", gb: "A1F83G8C2ARO7P", ca: "A2EUQ1WTGCTBG2", us: "ATVPDKIKX0DER", usa: "ATVPDKIKX0DER", "united states": "ATVPDKIKX0DER", global: "ATVPDKIKX0DER" };
function formatReviewDate(value?: string) {
  if (!value) return "";
  const datePart = value.match(/^\d{4}-\d{2}-\d{2}/)?.[0];
  const date = datePart ? (() => { const [year, month, day] = datePart.split("-").map(Number); return new Date(year, month - 1, day); })() : new Date(value);
  if (Number.isNaN(date.getTime())) return value;
  return new Intl.DateTimeFormat("en-US", { month: "short", day: "numeric", year: "numeric" }).format(date);
}
function mergeSubtopics(primary: NonNullable<Topic["subtopics"]>, secondary: NonNullable<Topic["subtopics"]>) {
  const merged = new Map<string, NonNullable<Topic["subtopics"]>[number]>();
  [...primary, ...secondary].forEach((subtopic) => {
    const key = String(subtopic.subtopic ?? "").trim().toLowerCase();
    if (!key) return;
    const current = merged.get(key);
    if (!current) {
      merged.set(key, { ...subtopic, reviewSnippets: [...new Set((subtopic.reviewSnippets ?? []).map((snippet) => snippet.trim()).filter(Boolean))] });
      return;
    }
    current.metrics = {
      ...subtopic.metrics,
      ...current.metrics,
      numberOfMentions: Math.max(current.metrics?.numberOfMentions ?? 0, subtopic.metrics?.numberOfMentions ?? 0),
      occurrencePercentage: Math.max(current.metrics?.occurrencePercentage ?? 0, subtopic.metrics?.occurrencePercentage ?? 0),
    };
    current.reviewSnippets = [...new Set([...(current.reviewSnippets ?? []), ...(subtopic.reviewSnippets ?? [])].map((snippet) => snippet.trim()).filter(Boolean))];
  });
  return [...merged.values()];
}
const sampleProducts: Product[] = [{ asin: "B0SAMPLE01", sku: "SAMPLE-01", title: "Sample product review insights" }];
const sampleFeedback: Feedback = { asin: "B0SAMPLE01", product: sampleProducts[0], topics: { itemName: "Sample product review insights", dateRange: { startDate: "2025-01-01", endDate: "2025-12-31" }, topics: { positiveTopics: [{ topic: "Quality", asinMetrics: { numberOfMentions: 28, occurrencePercentage: 34, starRatingImpact: 0.4 }, reviewSnippets: ["Feels well made and has held up nicely.", "The quality is better than expected."] }], negativeTopics: [{ topic: "Packaging", asinMetrics: { numberOfMentions: 7, occurrencePercentage: 9, starRatingImpact: -0.2 }, reviewSnippets: ["The outer box arrived damaged."] }] } } };

function topicList(feedback: Feedback | null, sentiment: "positive" | "negative") {
  const fromMentions = feedback?.topics?.topics?.[sentiment === "positive" ? "positiveTopics" : "negativeTopics"] ?? [];
  const fromImpact = feedback?.rating_impact_topics?.topics?.[sentiment === "positive" ? "positiveTopics" : "negativeTopics"] ?? [];
  const merged = new Map<string, Topic>();
  [...fromMentions, ...fromImpact].forEach((topic) => {
    const key = String(topic.topic ?? "Other").trim().toLowerCase();
    const current = merged.get(key);
    if (!current) merged.set(key, { ...topic, reviewSnippets: [...(topic.reviewSnippets ?? [])], subtopics: mergeSubtopics([], topic.subtopics ?? []) });
    else {
      current.reviewSnippets = [...new Set([...(current.reviewSnippets ?? []), ...(topic.reviewSnippets ?? [])])];
      current.asinMetrics = {
        ...topic.asinMetrics,
        ...current.asinMetrics,
        numberOfMentions: Math.max(current.asinMetrics?.numberOfMentions ?? 0, topic.asinMetrics?.numberOfMentions ?? 0),
        occurrencePercentage: Math.max(current.asinMetrics?.occurrencePercentage ?? 0, topic.asinMetrics?.occurrencePercentage ?? 0),
        starRatingImpact: current.asinMetrics?.starRatingImpact ?? topic.asinMetrics?.starRatingImpact,
      };
      current.parentAsinMetrics = {
        ...topic.parentAsinMetrics,
        ...current.parentAsinMetrics,
        numberOfMentions: Math.max(current.parentAsinMetrics?.numberOfMentions ?? 0, topic.parentAsinMetrics?.numberOfMentions ?? 0),
        occurrencePercentage: Math.max(current.parentAsinMetrics?.occurrencePercentage ?? 0, topic.parentAsinMetrics?.occurrencePercentage ?? 0),
        starRatingImpact: current.parentAsinMetrics?.starRatingImpact ?? topic.parentAsinMetrics?.starRatingImpact,
      };
      current.subtopics = mergeSubtopics(current.subtopics ?? [], topic.subtopics ?? []);
    }
  });
  return [...merged.values()]
    .filter((topic) => [...(topic.reviewSnippets ?? []), ...(topic.subtopics ?? []).flatMap((subtopic) => subtopic.reviewSnippets ?? [])].some((snippet) => snippet.trim().length > 0))
    .sort((a, b) => (b.asinMetrics?.numberOfMentions ?? 0) - (a.asinMetrics?.numberOfMentions ?? 0));
}

export default function CustomerReviewsScreen() {
  const insets = useSafeAreaInsets();
  const preview = useMarketplacePreview();
  const { token } = useAuth();
  const { selectedCountry, setSelectedCountry } = useSidebarDrawer();
  const marketplaceId = MARKETPLACES[selectedCountry.toLowerCase()] ?? MARKETPLACES.us;
  const [products, setProducts] = useState<Product[]>([]);
  const [productsLoading, setProductsLoading] = useState(true);
  const [searchText, setSearchText] = useState("");
  const [selectedAsin, setSelectedAsin] = useState("");
  const [feedback, setFeedback] = useState<Feedback | null>(null);
  const [feedbackLoading, setFeedbackLoading] = useState(false);
  const [error, setError] = useState("");
  const [expandedTopics, setExpandedTopics] = useState<Record<string, boolean>>({});
  const productsRequestId = useRef(0);
  const feedbackRequestId = useRef(0);
  const searchInitialized = useRef(false);

  const fetchFeedback = useCallback(async (asin: string) => {
    const cleanAsin = asin.trim().toUpperCase();
    if (!/^[A-Z0-9]{10}$/.test(cleanAsin)) { setError("Enter a valid 10-character child ASIN."); return; }
    const requestId = ++feedbackRequestId.current;
    setSelectedAsin(cleanAsin); setFeedback(null); setError(""); setFeedbackLoading(true);
    try {
      const url = new URL(`${API_BASE_URL}/amazon_api/customer-feedback/item-reviews`);
      url.searchParams.set("asin", cleanAsin); url.searchParams.set("marketplace_id", marketplaceId);
      const response = await fetch(url.toString(), { headers: { Accept: "application/json", Authorization: `Bearer ${token}` } });
      const payload = await response.json().catch(() => ({}));
      if (!response.ok || !payload?.success) throw new Error(payload?.error || "Failed to fetch Amazon customer review insights.");
      if (requestId === feedbackRequestId.current) {
        setFeedback(payload);
        const imageUrl = typeof payload.product?.main_image_url === "string" ? payload.product.main_image_url.trim() : "";
        if (imageUrl) {
          setProducts((current) => current.map((product) => product.asin.trim().toUpperCase() === cleanAsin
            ? { ...product, main_image_url: imageUrl }
            : product));
        }
      }
    } catch (reason) { if (requestId === feedbackRequestId.current) setError(reason instanceof Error ? reason.message : "Failed to fetch customer review insights."); }
    finally { if (requestId === feedbackRequestId.current) setFeedbackLoading(false); }
  }, [marketplaceId, token]);

  const fetchProducts = useCallback(async (query = "", selectFirst = false) => {
    if (preview) { setProducts(sampleProducts); setProductsLoading(false); if (selectFirst) { setSelectedAsin(sampleProducts[0].asin); setFeedback(sampleFeedback); } return; }
    if (!token) { setError("Sign in to load customer reviews."); setProductsLoading(false); return; }
    const requestId = ++productsRequestId.current;
    setProductsLoading(true); setError("");
    try {
      const url = new URL(`${API_BASE_URL}/amazon_api/customer-feedback/products`);
      url.searchParams.set("marketplace_id", marketplaceId); url.searchParams.set("limit", "40"); url.searchParams.set("include_images", "true");
      if (query.trim()) url.searchParams.set("search", query.trim());
      const response = await fetch(url.toString(), { headers: { Accept: "application/json", Authorization: `Bearer ${token}` } });
      const payload = await response.json().catch(() => ({}));
      if (!response.ok || !payload?.success) throw new Error(payload?.error || "Failed to load synced ASINs.");
      const loaded: Product[] = Array.isArray(payload.products) ? payload.products : [];
      let salesOrder = new Map<string, number>();
      try {
        const now = new Date(); const prior = new Date(now.getFullYear(), now.getMonth() - 1, 1);
        const selected = selectedCountry.toLowerCase(); const country = ["uk", "gb", "united kingdom"].includes(selected) ? "uk" : ["ca", "canada"].includes(selected) ? "ca" : ["us", "usa", "united states"].includes(selected) ? "us" : selected; const platform = country === "uk" ? "amazon-uk" : country === "ca" ? "amazon-ca" : "amazon-us";
        const orderUrl = new URL(`${API_BASE_URL}/amazon_api/live-dashboard/save`);
        orderUrl.searchParams.set("country", country); orderUrl.searchParams.set("platform", platform); orderUrl.searchParams.set("region", country.toUpperCase()); orderUrl.searchParams.set("month", String(prior.getMonth() + 1)); orderUrl.searchParams.set("year", String(prior.getFullYear()));
        const orderResponse = await fetch(orderUrl.toString(), { headers: { Accept: "application/json", Authorization: `Bearer ${token}` } });
        const orderPayload = await orderResponse.json().catch(() => null);
        if (orderResponse.ok && orderPayload?.success) {
          const source = orderPayload?.data?.payload;
          const rowSets = [source?.data?.skuwise_items, source?.data?.skuwise_items_us, source?.data?.skuwise_items_uk, source?.data?.skuwise_items_ca, source?.liveBiPayload?.skuwise_items, source?.liveBiPayload?.skuwise_items_us, source?.liveBiPayload?.skuwise_items_uk, source?.liveBiPayload?.skuwise_items_ca];
          const rows: any[] = rowSets.find((items) => Array.isArray(items) && items.length) ?? [];
          rows.filter((row) => !row?.isTotal && !["GRAND_TOTAL", "TOTAL"].includes(String(row?.sku ?? "").trim().toUpperCase()) && !["grand total", "total", "others"].includes(String(row?.product_name ?? "").trim().toLowerCase())).sort((a, b) => Number(b?.net_sales ?? 0) - Number(a?.net_sales ?? 0)).forEach((row, index) => {
            const sku = String(row?.sku ?? "").trim().toUpperCase(); const name = String(row?.product_name ?? "").trim().toLowerCase().replace(/\s+/g, " ");
            if (sku && !salesOrder.has(`sku:${sku}`)) salesOrder.set(`sku:${sku}`, index);
            if (name && !salesOrder.has(`name:${name}`)) salesOrder.set(`name:${name}`, index);
          });
        }
        const hasCatalogMatch = loaded.some((product) => {
          const skus = [product.sku, (product as any).sku_us, (product as any).sku_uk, (product as any).sku_canada].map((sku) => String(sku ?? "").trim().toUpperCase());
          const name = String(product.product_name ?? product.title ?? "").trim().toLowerCase().replace(/\s+/g, " ");
          return skus.some((sku) => salesOrder.has(`sku:${sku}`)) || salesOrder.has(`name:${name}`);
        });
        if (!hasCatalogMatch) {
          try {
            const now = new Date(); const prior = new Date(now.getFullYear(), now.getMonth() - 1, 1);
            const fallbackUrl = new URL(`${API_BASE_URL}/skutableprofit`);
            fallbackUrl.searchParams.set("country", country); fallbackUrl.searchParams.set("month", prior.toLocaleString("en-US", { month: "long" }).toLowerCase()); fallbackUrl.searchParams.set("year", String(prior.getFullYear())); fallbackUrl.searchParams.set("benchmarkOnly", "true");
            const fallbackResponse = await fetch(fallbackUrl.toString(), { headers: { Accept: "application/json", Authorization: `Bearer ${token}` } });
            const fallbackPayload = await fallbackResponse.json().catch(() => null);
            const fallbackRows: any[] = Array.isArray(fallbackPayload?.current_data) ? fallbackPayload.current_data : [];
            fallbackRows.filter((row) => ![row?.sku, row?.product_name, row?.product].some((value) => String(value ?? "").toLowerCase().includes("total"))).sort((a, b) => Number(b?.net_sales ?? b?.total_sales ?? b?.sales ?? 0) - Number(a?.net_sales ?? a?.total_sales ?? a?.sales ?? 0)).forEach((row, index) => {
              const sku = String(row?.sku ?? "").trim().toUpperCase(); const name = String(row?.product_name ?? row?.product ?? "").trim().toLowerCase().replace(/\s+/g, " ");
              if (sku && !salesOrder.has(`sku:${sku}`)) salesOrder.set(`sku:${sku}`, index);
              if (name && !salesOrder.has(`name:${name}`)) salesOrder.set(`name:${name}`, index);
            });
          } catch { /* product catalog still loads if the fallback ranking request is unavailable */ }
        }
      } catch { /* keep the API catalog order when sales ranking is unavailable */ }
      const ordered = loaded.map((product, index) => {
        const skuKeys = [product.sku, (product as any).sku_us, (product as any).sku_uk, (product as any).sku_canada].map((sku) => String(sku ?? "").trim().toUpperCase()).filter(Boolean);
        const nameKey = String(product.product_name ?? product.title ?? "").trim().toLowerCase().replace(/\s+/g, " ");
        const skuRank = skuKeys.map((sku) => salesOrder.get(`sku:${sku}`)).filter((rank): rank is number => rank !== undefined).reduce((best, rank) => Math.min(best, rank), Number.MAX_SAFE_INTEGER);
        const rank = Math.min(skuRank, salesOrder.get(`name:${nameKey}`) ?? Number.MAX_SAFE_INTEGER);
        return { product, index, rank };
      }).sort((a, b) => a.rank - b.rank || a.index - b.index).map(({ product }) => product);
      if (requestId !== productsRequestId.current) return;
      setProducts((current) => {
        const knownImages = new Map(current.filter((product) => !!product.main_image_url?.trim()).map((product) => [product.asin.trim().toUpperCase(), product.main_image_url]));
        return ordered.map((product) => product.main_image_url?.trim()
          ? product
          : { ...product, main_image_url: knownImages.get(product.asin.trim().toUpperCase()) ?? product.main_image_url });
      });
      if (selectFirst && ordered[0]) void fetchFeedback(ordered[0].asin);
    } catch (reason) { if (requestId === productsRequestId.current) { setProducts([]); setError(reason instanceof Error ? reason.message : "Failed to load products."); } }
    finally { if (requestId === productsRequestId.current) setProductsLoading(false); }
  }, [fetchFeedback, marketplaceId, preview, selectedCountry, token]);

  useEffect(() => { feedbackRequestId.current += 1; setSelectedAsin(""); setFeedback(null); setFeedbackLoading(false); setProducts([]); setExpandedTopics({}); void fetchProducts("", true); }, [fetchProducts]);

  const searchActions = useRef({ fetchFeedback, fetchProducts });
  searchActions.current = { fetchFeedback, fetchProducts };

  useEffect(() => {
    if (!searchInitialized.current) { searchInitialized.current = true; return; }
    const timer = setTimeout(() => {
      const query = searchText.trim();
      if (/^[A-Z0-9]{10}$/i.test(query)) void searchActions.current.fetchFeedback(query);
      else void searchActions.current.fetchProducts(query);
    }, 450);
    return () => clearTimeout(timer);
  }, [searchText]);

  const positiveTopics = useMemo(() => topicList(feedback, "positive"), [feedback]);
  const negativeTopics = useMemo(() => topicList(feedback, "negative"), [feedback]);
  const selectedProduct = feedback?.product ?? products.find((item) => item.asin === selectedAsin) ?? null;
  const productTitle = selectedProduct?.title || selectedProduct?.product_name || feedback?.topics?.itemName || "Customer Reviews";
  const reviewCount = (topics: Topic[]) => new Set(topics.flatMap((topic) => [...(topic.reviewSnippets ?? []), ...(topic.subtopics ?? []).flatMap((subtopic) => subtopic.reviewSnippets ?? [])]).map((snippet) => snippet.trim()).filter(Boolean)).size;
  const positiveCount = reviewCount(positiveTopics);
  const negativeCount = reviewCount(negativeTopics);
  const dates = feedback?.topics?.dateRange;
  const combinedReviewCount = positiveCount + negativeCount;
  const positivePercent = combinedReviewCount ? positiveCount / combinedReviewCount * 100 : 0;
  const negativePercent = combinedReviewCount ? negativeCount / combinedReviewCount * 100 : 0;
  const ratingImpact = [...positiveTopics, ...negativeTopics].reduce<number | null>((total, topic) => {
    const impact = topic.asinMetrics?.starRatingImpact ?? topic.parentAsinMetrics?.starRatingImpact;
    return typeof impact === "number" && Number.isFinite(impact) ? (total ?? 0) + impact : total;
  }, null);

  const renderTopics = (title: string, topics: Topic[], positive: boolean) => (
    <View style={styles.section}>
      <View style={styles.sectionHeading}><Text style={styles.sectionTitle}>{title}</Text></View>
      {topics.length ? topics.map((topic, index) => {
        const topicKey = `${positive ? "positive" : "negative"}-${topic.topic || index}`;
        const isExpanded = expandedTopics[topicKey] ?? (positive && index === 0);
        const snippets = [...new Set([...(topic.reviewSnippets ?? []), ...(topic.subtopics ?? []).flatMap((subtopic) => subtopic.reviewSnippets ?? [])].map((snippet) => snippet.trim()).filter(Boolean))];
        return <View key={topicKey} style={styles.topicCard}>
          <TouchableOpacity accessibilityRole="button" accessibilityState={{ expanded: isExpanded }} onPress={() => setExpandedTopics((current) => ({ ...current, [topicKey]: !isExpanded }))} style={styles.accordionButton}>
            <Text style={styles.topicTitle}>{topic.topic || "Untitled topic"}</Text><Ionicons name={isExpanded ? "chevron-up" : "chevron-down"} size={16} color={COLORS.mutedText}/>
          </TouchableOpacity>
          {isExpanded ? <View style={styles.accordionBody}>{snippets.length ? snippets.map((snippet, snippetIndex) => <Text key={snippetIndex} style={styles.snippet}>• {snippet}</Text>) : <Text style={styles.muted}>No review snippets returned for this topic.</Text>}</View> : null}
        </View>;
      }) : <View style={styles.emptyCard}><Text style={styles.muted}>No {positive ? "positive" : "negative"} review topics available.</Text></View>}
    </View>
  );

  return <View style={[styles.container, { paddingTop: insets.top + 2 }]}>
    <ScrollView showsVerticalScrollIndicator={false} contentContainerStyle={styles.content}>
      <OverviewPageHeader title="Customer Reviews" subtitle="Customer Feedback, Strengths, and Areas to Improve." activeItem="Customer Reviews" activeSection="CUSTOMER REVIEWS" previewMode={preview} country={selectedCountry} onCountryChange={setSelectedCountry} />
      <View style={styles.catalog}>
        <View style={styles.catalogHeading}><Text style={styles.sectionTitle}>Product Catalog</Text><TouchableOpacity style={styles.refresh} onPress={() => void fetchProducts(searchText)} accessibilityLabel="Refresh products"><Ionicons name="refresh" size={16} color={COLORS.charcoal}/></TouchableOpacity></View>
        <View style={styles.searchRow}><Ionicons name="search" size={16} color={COLORS.mutedText}/><TextInput value={searchText} onChangeText={setSearchText} placeholder="Search Product, SKU or ASIN" placeholderTextColor={COLORS.mutedText} style={styles.searchInput} returnKeyType="search" autoCapitalize="characters"/></View>
        <ScrollView horizontal showsHorizontalScrollIndicator={false} contentContainerStyle={styles.productList}>
          {products.map((product) => <TouchableOpacity key={`${product.asin}-${product.sku ?? ""}`} onPress={() => void fetchFeedback(product.asin)} style={[styles.productChip, selectedAsin === product.asin && styles.productChipSelected]}>
            {product.main_image_url ? <Image source={{ uri: product.main_image_url }} style={styles.productImage} resizeMode="cover"/> : <View style={styles.imageFallback}><Text style={styles.imageFallbackText}>P</Text></View>}
            <View style={styles.productChipText}><Text numberOfLines={2} style={styles.productName}>{product.title || product.product_name || product.asin}</Text><Text style={styles.productSku}>{product.sku || product.asin}</Text></View>
          </TouchableOpacity>)}
          {!productsLoading && !products.length ? <Text style={styles.muted}>No synced ASINs found.</Text> : null}
        </ScrollView>
      </View>
      {error ? <View style={styles.errorBox}><Text style={styles.errorText}>{error}</Text></View> : null}
      {feedbackLoading ? <View style={styles.loading}><Loader size={100} label="Loading customer review insights…"/></View> : feedback ? <>
        <View style={styles.productHero}>
          {selectedProduct?.main_image_url ? <Image source={{ uri: selectedProduct.main_image_url }} style={styles.heroImage} resizeMode="contain"/> : null}
          <View style={styles.heroCopy}><Text style={styles.productHeroTitle}>{productTitle}</Text><View style={styles.badgeRow}><View style={styles.metaBadge}><Text style={styles.metaBadgeText}>ASIN: {feedback.asin || selectedAsin}</Text></View>{selectedProduct?.sku ? <View style={styles.metaBadgeSku}><Text style={styles.metaBadgeSkuText}>SKU: {selectedProduct.sku}</Text></View> : null}</View>{dates?.startDate && dates.endDate ? <Text style={styles.heroMeta} numberOfLines={1} ellipsizeMode="tail">Reviews Available: {formatReviewDate(dates.startDate)} – {formatReviewDate(dates.endDate)}</Text> : null}</View>
        </View>
        <View style={styles.reviewAnalysis}>
          <View style={styles.reviewAnalysisHeader}><Text style={styles.reviewAnalysisTitle}>Review Analysis</Text>{ratingImpact !== null ? <View style={styles.impactBadge}><View style={styles.stars}>{Array.from({ length: 5 }, (_, index) => <Ionicons key={index} name="star" size={11} color="#F5A900"/>)}</View><Text style={styles.impactBadgeText}>Product impact {ratingImpact > 0 ? "+" : ""}{(Math.round(ratingImpact * 100) / 100).toFixed(2)}</Text></View> : null}</View>
          <View style={styles.sentimentSummary}>
            <View style={styles.sentimentLabels}><Text style={styles.positivePercent}>Positive {Math.round(positivePercent * 10) / 10}%</Text><Text style={styles.negativePercent}>Negative {Math.round(negativePercent * 10) / 10}%</Text></View>
            <View style={styles.sentimentTrack}><Svg width="100%" height="6"><Defs><LinearGradient id="reviewSentimentGradient" x1="0%" y1="0%" x2="100%" y2="0%"><Stop offset="0%" stopColor="#10B981"/><Stop offset={`${Math.max(0, positivePercent - 6)}%`} stopColor="#10B981"/><Stop offset={`${positivePercent}%`} stopColor="#F59E8B"/><Stop offset={`${Math.min(100, positivePercent + 6)}%`} stopColor="#FB7185"/><Stop offset="100%" stopColor="#F43F5E"/></LinearGradient></Defs><Rect x="0" y="0" width="100%" height="6" rx="3" fill="url(#reviewSentimentGradient)"/></Svg></View>
          </View>
          <View style={styles.sentimentPanels}>
            <View style={styles.sentimentPanelPositive}><View style={styles.sentimentPanelTitle}><Ionicons name="trending-up" size={13} color="#10A778"/><Text style={styles.sentimentTitleText}>Positive</Text></View>{positiveTopics.length ? <View style={styles.topicChips}>{positiveTopics.map((topic, index) => <View key={`positive-${topic.topic}-${index}`} style={styles.topicChip}><Text style={styles.topicChipText}>{topic.topic || "Topic"}</Text></View>)}</View> : <Text style={styles.sentimentEmpty}>No positive reviews returned for this ASIN.</Text>}</View>
            <View style={styles.sentimentPanelNegative}><View style={styles.sentimentPanelTitle}><Ionicons name="trending-down" size={13} color="#EF3340"/><Text style={styles.sentimentTitleText}>Negative</Text></View>{negativeTopics.length ? <View style={styles.topicChips}>{negativeTopics.map((topic, index) => <View key={`negative-${topic.topic}-${index}`} style={styles.topicChip}><Text style={styles.topicChipText}>{topic.topic || "Topic"}</Text></View>)}</View> : <Text style={styles.sentimentEmpty}>No negative reviews returned for this ASIN.</Text>}</View>
          </View>
        </View>
        {renderTopics("Positive Reviews", positiveTopics, true)}
        {renderTopics("Negative Reviews", negativeTopics, false)}
      </> : <View style={styles.emptyCard}><Text style={styles.muted}>{productsLoading ? "Loading products…" : "Select a product or enter an ASIN to view customer review insights."}</Text></View>}
    </ScrollView>
    <PreviewModeOverlay visible={preview}/>
  </View>;
}

const styles = StyleSheet.create({
  container: { flex: 1, backgroundColor: "#F7F9F8", paddingHorizontal: 16 }, content: { paddingBottom: 125, gap: 12 },
  catalog: { padding: 12, borderWidth: 1, borderColor: COLORS.lightGray, borderRadius: 12, backgroundColor: COLORS.white, gap: 9 },
  catalogHeading: { flexDirection: "row", alignItems: "center", justifyContent: "space-between" }, sectionTitle: { color: COLORS.darkText, fontSize: 16, fontWeight: "700" },
  refresh: { width: 32, height: 32, alignItems: "center", justifyContent: "center", borderWidth: 1, borderColor: COLORS.lightGray, borderRadius: 7, backgroundColor: COLORS.white },
  searchRow: { minHeight: 40, flexDirection: "row", alignItems: "center", gap: 8, borderWidth: 1, borderColor: COLORS.lightGray, borderRadius: 8, paddingHorizontal: 10, backgroundColor: "#F7F9F8" }, searchInput: { flex: 1, minWidth: 0, height: 38, paddingHorizontal: 0, color: COLORS.darkText, fontSize: 12 },
  productList: { gap: 7, paddingVertical: 2 }, productChip: { width: 190, minHeight: 58, flexDirection: "row", alignItems: "center", gap: 8, padding: 7, borderWidth: 1, borderColor: COLORS.lightGray, borderRadius: 9, backgroundColor: COLORS.white }, productChipSelected: { borderColor: COLORS.green, backgroundColor: "#EFF8F5" }, productImage: { width: 42, height: 42, borderRadius: 6, backgroundColor: "#F7F9F8" }, imageFallback: { width: 42, height: 42, alignItems: "center", justifyContent: "center", borderRadius: 6, backgroundColor: "#EFF3F1" }, imageFallbackText: { color: COLORS.green, fontWeight: "700" }, productChipText: { flex: 1, minWidth: 0 }, productName: { color: COLORS.darkText, fontSize: 10, fontWeight: "600" }, productSku: { marginTop: 2, color: COLORS.mutedText, fontSize: 9 },
  productHero: { flexDirection: "row", alignItems: "center", gap: 10, padding: 14, borderWidth: 1, borderColor: COLORS.lightGray, borderRadius: 12, backgroundColor: COLORS.white }, heroImage: { width: 58, height: 58 }, heroCopy: { flex: 1, minWidth: 0, gap: 5 }, productHeroTitle: { color: COLORS.darkText, fontSize: 16, fontWeight: "700" }, heroMeta: { color: COLORS.mutedText, fontSize: 10 }, badgeRow: { flexDirection: "row", flexWrap: "wrap", alignItems: "center", gap: 5 }, metaBadge: { paddingHorizontal: 7, paddingVertical: 4, borderRadius: 5, backgroundColor: "#F0F2F4" }, metaBadgeText: { color: "#465264", fontSize: 9, fontWeight: "700" }, metaBadgeSku: { paddingHorizontal: 7, paddingVertical: 4, borderRadius: 5, backgroundColor: "#EAF5F1" }, metaBadgeSkuText: { color: "#3E806B", fontSize: 9, fontWeight: "700" }, metaBadgeBrowse: { paddingHorizontal: 7, paddingVertical: 4, borderRadius: 5, backgroundColor: "#EFF5FB" }, metaBadgeBrowseText: { color: "#356C9A", fontSize: 9, fontWeight: "700" },
  reviewAnalysis: { overflow: "hidden", borderWidth: 1, borderColor: "#E0E4E7", borderRadius: 12, backgroundColor: COLORS.white, shadowColor: "#172B4D", shadowOpacity: 0.06, shadowRadius: 3, elevation: 1 }, reviewAnalysisHeader: { minHeight: 44, flexDirection: "row", alignItems: "center", justifyContent: "space-between", gap: 8, paddingHorizontal: 12, paddingVertical: 8, borderBottomWidth: 1, borderColor: "#EEF0F2" }, reviewAnalysisTitle: { color: COLORS.darkText, fontSize: 15, fontWeight: "600" }, impactBadge: { flexDirection: "row", alignItems: "center", gap: 4, paddingHorizontal: 7, paddingVertical: 5, borderWidth: 1, borderColor: "#F8D77A", borderRadius: 999, backgroundColor: "#FFFAE8" }, stars: { flexDirection: "row", alignItems: "center", gap: 0 }, impactBadgeText: { color: "#A65B00", fontSize: 8, fontWeight: "600" }, sentimentSummary: { paddingHorizontal: 12, paddingVertical: 11, borderBottomWidth: 1, borderColor: "#EEF0F2" }, sentimentLabels: { flexDirection: "row", justifyContent: "space-between", marginBottom: 6 }, positivePercent: { color: "#008A5B", fontSize: 9, fontWeight: "600" }, negativePercent: { color: "#D91528", fontSize: 9, fontWeight: "600" }, sentimentTrack: { height: 6, overflow: "hidden", borderRadius: 999 }, sentimentPanels: { flexDirection: "column", gap: 8, padding: 10 }, sentimentPanelPositive: { width: "100%", minHeight: 64, padding: 9, borderWidth: 1, borderTopWidth: 3, borderColor: "#50AA8B", borderRadius: 10, backgroundColor: COLORS.white }, sentimentPanelNegative: { width: "100%", minHeight: 64, padding: 9, borderWidth: 1, borderTopWidth: 3, borderColor: "#EF233C", borderRadius: 10, backgroundColor: COLORS.white }, sentimentPanelTitle: { flexDirection: "row", alignItems: "center", gap: 5, marginBottom: 8 }, sentimentTitleText: { color: COLORS.darkText, fontSize: 10, fontWeight: "600" }, topicChips: { flexDirection: "row", flexWrap: "wrap", gap: 5 }, topicChip: { maxWidth: "100%", paddingHorizontal: 8, paddingVertical: 5, borderWidth: 1, borderColor: "#E2E5E8", borderRadius: 999, backgroundColor: COLORS.white }, topicChipText: { color: COLORS.charcoal, fontSize: 9 }, sentimentEmpty: { color: COLORS.mutedText, fontSize: 9, lineHeight: 14 },
  section: { gap: 8 }, sectionHeading: { flexDirection: "row", justifyContent: "space-between", alignItems: "center" }, positiveText: { color: "#43876A" }, negativeText: { color: "#B75A5A" }, topicCard: { overflow: "hidden", borderWidth: 1, borderColor: COLORS.lightGray, borderRadius: 10, backgroundColor: COLORS.white }, accordionButton: { minHeight: 42, flexDirection: "row", alignItems: "center", justifyContent: "space-between", gap: 8, paddingHorizontal: 12, paddingVertical: 10 }, topicTitle: { flex: 1, color: COLORS.darkText, fontSize: 12, fontWeight: "700" }, accordionBody: { gap: 7, paddingHorizontal: 12, paddingVertical: 10, borderTopWidth: 1, borderColor: "#EEF0F2" }, snippet: { color: COLORS.charcoal, fontSize: 11, lineHeight: 16 }, emptyCard: { padding: 14, borderWidth: 1, borderColor: COLORS.lightGray, borderRadius: 10, backgroundColor: COLORS.white }, muted: { color: COLORS.mutedText, fontSize: 11, lineHeight: 16 }, errorBox: { padding: 10, borderWidth: 1, borderColor: "#F3D4A3", borderRadius: 9, backgroundColor: "#FFF8EC" }, errorText: { color: "#8A5A17", fontSize: 11 }, loading: { alignItems: "center", paddingVertical: 18 },
});
