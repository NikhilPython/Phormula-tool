"use client";

import React, { useEffect, useMemo, useRef, useState } from "react";
import { useParams, useRouter } from "next/navigation";
import NextImage from "next/image";
import "@/lib/chartSetup";
import {
  Chart as ChartJS,
  CategoryScale,
  LinearScale,
  PointElement,
  LineElement,
  Title as ChartTitle,
  Tooltip,
  Legend,
  Filler,
} from "chart.js";

import Loader from "@/components/loader/Loader";
import {
  APIResponse,
  CountryKey,
  MonthDatum,
  Range,
  formatCountryLabel,
  getCountryColor,
} from "@/components/productwise/productwiseHelpers";
import { useFx, HomeCurrency } from "@/components/dashboard/useFx";
import CountryCard from "@/components/productwise/CountryCard";
import TrendChartSection from "@/components/productwise/TrendChartSection";
import { useGetUserDataQuery } from "@/lib/api/profileApi";
import { useConnectedPlatforms } from "@/lib/utils/useConnectedPlatforms";
import { PlatformId, platformToCountryName } from "@/lib/utils/platforms";
import ProductJourneyInlineGraph from "@/components/businessInsight/ProductJourneyInlineGraph";
import type { ProductSearchProduct } from "@/components/products/ProductSearchDropdown";
import PageBreadcrumb from "@/components/common/PageBreadCrumb";
import SegmentedToggle from "@/components/ui/SegmentedToggle";
import SKUCompare from "@/components/sku-compare/SKUCompare";

type PeriodSkuMetricKey =
  | "units"
  | "net_sales"
  | "asp"
  | "cm1_profit"
  | "cm1_profit_per_unit";

type PeriodSkuRow = {
  product_name?: unknown;
  productName?: unknown;
  "Product Name"?: unknown;
  sku?: unknown;
  SKU?: unknown;
  msku?: unknown;
  asin?: unknown;
  ASIN?: unknown;
  total_quantity?: unknown;
  net_units_sold?: unknown;
  quantity?: unknown;
  net_sales?: unknown;
  net_sales_delta_percentage?: unknown;
  asp?: unknown;
  ASP?: unknown;
  profit?: unknown;
  unit_wise_profitability?: unknown;
  sku_journey_metrics?: Partial<
    Record<PeriodSkuMetricKey, { delta_pct?: number }>
  >;
};

ChartJS.register(
  CategoryScale,
  LinearScale,
  PointElement,
  LineElement,
  ChartTitle,
  Tooltip,
  Legend,
  Filler
);

interface ProductwisePerformanceProps {
  embedded?: boolean;
  countryNameProp?: string;
  rangeProp?: Range;
  selectedMonthProp?: string;
  selectedQuarterProp?: string;
  selectedYearProp?: number | "";
  initialProductName?: string;
  sharedInsightData?: SharedInsightData;
  sharedInsightLoading?: boolean;
  periodSkuRows?: PeriodSkuRow[];
}

const toSlug = (name: string) => encodeURIComponent(name.trim());

const normalizeProductSlug = (slug?: string) => {
  if (!slug) return undefined;
  try {
    const decoded = decodeURIComponent(slug);
    return decoded.trim() || undefined;
  } catch {
    return slug.trim() || undefined;
  }
};

const normalizeCountryKey = (key: string): CountryKey => {
  const lower = key.toLowerCase();

  if (lower === "global" || lower.startsWith("global_")) return "global";
  if (lower === "uk" || lower.startsWith("uk")) return "uk";
  if (lower === "us") return "us";
  if (lower === "ca") return "ca" as CountryKey;

  return lower as CountryKey;
};

const resolveSourceDataKey = (
  sourceData: Record<string, any>,
  country: string
): string | null => {
  if (!sourceData) return null;

  if (sourceData[country]) return country;

  const normalizedTarget = normalizeCountryKey(country);

  const exactNormalizedMatch = Object.keys(sourceData).find(
    (key) => normalizeCountryKey(key) === normalizedTarget
  );

  return exactNormalizedMatch || null;
};

const months = [
  "january",
  "february",
  "march",
  "april",
  "may",
  "june",
  "july",
  "august",
  "september",
  "october",
  "november",
  "december",
];

const cap = (s: string) => (s ? s[0].toUpperCase() + s.slice(1) : "");

const resolveProductKey = (
  productName: string | null | undefined,
  sku: string | null | undefined
): { key: string; isSku: boolean } => {
  if (productName && productName.trim()) {
    return { key: productName.trim(), isSku: false };
  }
  if (sku && sku.trim()) {
    return { key: sku.trim(), isSku: true };
  }
  return { key: "", isSku: false };
};

const buildInsightsCacheKey = (
  identifier: string,
  country: string,
  range: Range,
  year: number | "",
  quarter?: string,
  month?: string,
  currency?: string
) => {
  const safeYear = year || "na";
  const safeQuarter = quarter || "na";
  const safeMonth = month || "na";
  const safeCurrency = currency || "na";

  return `productwise_insights:${country}:${identifier.toLowerCase()}:${range}:${safeYear}:${safeQuarter}:${safeMonth}:${safeCurrency}`;
};

type BestPerfItem = {
  month: string;
  value: number;
  year?: number | string;
};

type BestPerformance = {
  units?: BestPerfItem;
  sales?: BestPerfItem;
  asp?: BestPerfItem;
  profit?: BestPerfItem;
  unitWiseProfitability?: BestPerfItem;
};

type SkuInsightExtended = {
  product_name: string;
  sku?: string;
  insight: string;
  inventory_recommendation?: string;
  objective?: Record<string, any> | null;
  recommendation?: string;
  best_performance?: BestPerformance;
  product_journey?: string[];
  metrics?: ProductInsightMetric[];
  isOtherSkus?: boolean;
  includedSkus?: {
    product_name: string;
    sku: string;
  }[];
};

type ProductInsightMetric = {
  label: string;
  value: string;
  color?: string;
};

type ProductInsightBlockForDrawer = {
  name: string;
  skuKey?: string;
  metrics: ProductInsightMetric[];
  journeyBullets: string[];
  recommendationBullets: string[];
  inventoryBullets: string[];
  isOtherSkus?: boolean;
  includedSkus?: {
    product_name: string;
    sku: string;
  }[];
};

type SharedInsightData = {
  blocks: ProductInsightBlockForDrawer[];
  objective?: Record<string, any> | null;
  recommendationsMap?: Record<string, any>;
  drawerPeriodText?: string;
};

type SkuJourneySectionTab =
  | "overall"
  | "performanceJourney"
  | "productJourney"
  | "periodComparison";

const SKU_JOURNEY_SECTION_OPTIONS: {
  value: SkuJourneySectionTab;
  label: string;
}[] = [
    { value: "overall", label: "Performance Summary" },
    { value: "performanceJourney", label: "Performance Journey" },
    { value: "productJourney", label: "Product Journey" },
    { value: "periodComparison", label: "Period Comparison" },
  ];

type ProductImageMeta = Pick<
  ProductSearchProduct,
  | "product_name"
  | "sku"
  | "sku_us"
  | "sku_uk"
  | "sku_canada"
  | "asin"
  | "title"
  | "main_image_url"
  | "marketplace_id"
>;

const isAggregateProductName = (value?: string | null) => {
  const key = String(value || "")
    .trim()
    .toLowerCase()
    .replace(/\s+/g, " ");

  return ["total", "other", "others", "other sku", "other skus"].includes(key);
};

const isMissingProductLabel = (value: unknown) => {
  if (value === undefined || value === null) return true;
  if (typeof value === "number" && Number.isNaN(value)) return true;

  const key = String(value).trim().toLowerCase();
  return (
    key === "" ||
    key === "0" ||
    key === "-" ||
    key === "nan" ||
    key === "none" ||
    key === "null" ||
    key === "undefined"
  );
};

const cleanProductLabel = (value: unknown) =>
  isMissingProductLabel(value) ? "" : String(value).trim();

function ProductImageThumb({
  productName,
  imageUrl,
  size = "small",
}: {
  productName: string;
  imageUrl?: string | null;
  size?: "small" | "large";
}) {
  const [failed, setFailed] = useState(false);
  const cleanImageUrl = String(imageUrl || "").trim();
  const initial = productName.trim().slice(0, 1).toUpperCase() || "P";
  const sizeClass = size === "large" ? "h-24 w-24" : "h-12 w-12";
  const imageSize = size === "large" ? 96 : 48;
  const textClass = size === "large" ? "text-lg" : "text-sm";

  if (cleanImageUrl && !failed) {
    return (
      <NextImage
        unoptimized
        src={cleanImageUrl}
        alt={productName || "Product image"}
        width={imageSize}
        height={imageSize}
        onError={() => setFailed(true)}
        className={`${sizeClass} shrink-0 rounded-md border border-gray-200 bg-white object-contain`}
      />
    );
  }

  return (
    <div
      className={`${sizeClass} flex shrink-0 items-center justify-center rounded-md border border-gray-200 bg-gray-50 font-bold text-[#5EA68E] ${textClass}`}
    >
      {initial}
    </div>
  );
}

const currencySymbolFromCode = (code: string) => {
  const c = (code || "").toUpperCase();
  if (c === "USD") return "$";
  if (c === "GBP") return "£";
  if (c === "EUR") return "€";
  if (c === "CAD") return "C$";
  if (c === "INR") return "₹";
  return c;
};

const DUMMY_PRODUCTWISE_DATA: APIResponse = {
  success: true,
  data: {
    global: [
      { month: "January", net_sales: 0, quantity: 0, profit: 0 },
      { month: "February", net_sales: 0, quantity: 0, profit: 0 },
      { month: "March", net_sales: 0, quantity: 0, profit: 0 },
    ],
    uk: [
      { month: "January", net_sales: 0, quantity: 0, profit: 0 },
      { month: "February", net_sales: 0, quantity: 0, profit: 0 },
      { month: "March", net_sales: 0, quantity: 0, profit: 0 },
    ],
    us: [
      { month: "January", net_sales: 0, quantity: 0, profit: 0 },
      { month: "February", net_sales: 0, quantity: 0, profit: 0 },
      { month: "March", net_sales: 0, quantity: 0, profit: 0 },
    ],
    global_gbp: [],
    global_inr: [],
    global_cad: [],
    ca: [],
    india: [],
  },
};

const DUMMY_PERFORMANCE_SUMMARY = `
Demo Product A is currently shown in preview mode.

Inventory
No inventory data has been fetched yet.

Key Concerns
Connect Amazon and fetch your data to generate real SKU-level insights.

Conclusion
This is sample data only. Your actual product performance will appear here after the first successful data fetch.
`;

const ProductwisePerformance: React.FC<ProductwisePerformanceProps> = ({
  embedded = false,
  countryNameProp,
  rangeProp,
  selectedMonthProp,
  selectedQuarterProp,
  selectedYearProp,
  initialProductName = "",
  sharedInsightData,
  sharedInsightLoading = false,
  periodSkuRows,
}) => {
  const { homeCurrency, setHomeCurrency, formatHomeAmount } = useFx();
  const { data: userData } = useGetUserDataQuery();
  const connectedPlatforms = useConnectedPlatforms();

  const connectedCountries = useMemo<CountryKey[]>(() => {
    const arr: CountryKey[] = [];
    if (connectedPlatforms.amazonUk) arr.push("uk");
    if (connectedPlatforms.amazonUs) arr.push("us");
    if (connectedPlatforms.amazonCa) arr.push("ca" as CountryKey);
    return arr;
  }, [connectedPlatforms]);

  const params = useParams();
  const router = useRouter();

  const [isDrawerOpen, setIsDrawerOpen] = useState(embedded);
  const [insightsLoading, setInsightsLoading] = useState(false);
  const [insightsError, setInsightsError] = useState<string | null>(null);
  const [selectedSku, setSelectedSku] = useState<string | null>(null);
  const [skuInsights, setSkuInsights] = useState<
    Record<string, SkuInsightExtended>
  >({});
  const [performanceSummary, setPerformanceSummary] = useState<string>("");
  const [summaryLoading, setSummaryLoading] = useState(false);
  const [summaryError, setSummaryError] = useState<string | null>(null);
  const [activePlatform, setActivePlatform] =
    useState<PlatformId>("global");

  const [data, setData] = useState<APIResponse | null>(null);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState<string>("");
  const [selectedCountries, setSelectedCountries] = useState<
    Record<CountryKey, boolean>
  >({} as Record<CountryKey, boolean>);
  const [openSummarySection, setOpenSummarySection] = useState<string | null>("overview");
  const rawSlug = params?.productname as string | undefined;
  const urlProductName = normalizeProductSlug(rawSlug);

  const [selectedProductName, setSelectedProductName] =
    useState(initialProductName);
  const [activeJourneyTab, setActiveJourneyTab] =
    useState<SkuJourneySectionTab>("overall");
  const [catalogSearchQuery, setCatalogSearchQuery] = useState("");
  const [productCatalog, setProductCatalog] = useState<ProductImageMeta[]>([]);
  const [selectedProductMeta, setSelectedProductMeta] =
    useState<ProductImageMeta | null>(null);
  const autoSelectedProductRef = useRef("");

  const routeCountryName = (params?.countryName as string) || undefined;
  const monthParam = (params?.month as string) || undefined;
  const yearParam = (params?.year as string) || undefined;

  const previewMonth = String(
    embedded ? selectedMonthProp : monthParam
  ).toUpperCase();

  const previewYear = String(
    embedded ? selectedYearProp : yearParam
  ).toUpperCase();

  const isPreviewMode =
    String(embedded ? selectedMonthProp : monthParam).toUpperCase() === "NA" &&
    String(embedded ? selectedYearProp : yearParam).toUpperCase() === "NA";

  const productname = isPreviewMode
    ? (embedded ? selectedProductName || initialProductName || "Demo Product" : "Demo Product")
    : embedded
      ? selectedProductName || ""
      : initialProductName || urlProductName || "";

  const countryName = embedded ? countryNameProp : routeCountryName;

  const authToken =
    typeof window !== "undefined" ? localStorage.getItem("jwtToken") : null;

  const viewCurrency: HomeCurrency =
    activePlatform === "amazon-uk"
      ? "GBP"
      : activePlatform === "amazon-ca"
        ? "CAD"
        : activePlatform === "amazon-us"
          ? "USD"
          : ((userData?.homeCurrency?.toUpperCase() as HomeCurrency) || "USD");

  useEffect(() => {
    if (typeof window === "undefined") return;
    const saved = window.localStorage.getItem(
      "selectedPlatform"
    ) as PlatformId | null;
    if (
      saved &&
      ["global", "amazon-uk", "amazon-us", "amazon-ca", "shopify"].includes(
        saved
      )
    ) {
      setActivePlatform(saved);
    }
  }, []);

  const platformCountryName = platformToCountryName(activePlatform);
  const productCatalogCountry = String(
    countryName || platformCountryName || countryNameProp || "us"
  )
    .trim()
    .toLowerCase();



  const profileHomeCurrency = (
    userData?.homeCurrency || "USD"
  ).toUpperCase() as HomeCurrency;

  useEffect(() => {
    if (viewCurrency && viewCurrency !== homeCurrency) {
      setHomeCurrency(viewCurrency);
    }
  }, [viewCurrency, homeCurrency, setHomeCurrency]);

  const globalKey: CountryKey =
    viewCurrency === "GBP"
      ? "global_gbp"
      : viewCurrency === "INR"
        ? "global_inr"
        : viewCurrency === "CAD"
          ? "global_cad"
          : "global";

  const [internalRange, setInternalRange] = useState<Range>("yearly");

  const [internalSelectedMonth, setInternalSelectedMonth] = useState<string>(
    () => {
      if (monthParam) return monthParam.toLowerCase();

      if (typeof window !== "undefined") {
        const raw = localStorage.getItem("latestFetchedPeriod");
        if (raw) {
          try {
            const parsed = JSON.parse(raw) as {
              month?: string;
              year?: string;
            };
            if (parsed.month) return parsed.month.toLowerCase();
          } catch { }
        }
      }

      return "";
    }
  );

  const [internalSelectedQuarter, setInternalSelectedQuarter] =
    useState<string>("Q1");

  const [internalSelectedYear, setInternalSelectedYear] = useState<
    number | ""
  >(() => {
    if (yearParam) return Number(yearParam);

    if (typeof window !== "undefined") {
      const raw = localStorage.getItem("latestFetchedPeriod");
      if (raw) {
        try {
          const parsed = JSON.parse(raw) as {
            month?: string;
            year?: string;
          };
          if (parsed.year) return Number(parsed.year);
        } catch { }
      }
    }

    return "";
  });

  const range = embedded ? rangeProp ?? "yearly" : internalRange;
  const selectedMonth = embedded
    ? selectedMonthProp ?? ""
    : internalSelectedMonth;
  const selectedQuarter = embedded
    ? selectedQuarterProp ?? "Q1"
    : internalSelectedQuarter;
  const selectedYear = embedded
    ? selectedYearProp ?? ""
    : internalSelectedYear;

  const productCatalogHomeCurrency = productCatalogCountry.startsWith("global")
    ? profileHomeCurrency
    : viewCurrency;

  useEffect(() => {
    if (!authToken) return;

    const ac = new AbortController();

    const loadProductCatalog = async () => {
      try {
        const params = new URLSearchParams();
        if (productCatalogCountry) {
          params.set("country", productCatalogCountry);
        }
        if (productCatalogHomeCurrency) {
          params.set("homeCurrency", productCatalogHomeCurrency);
        }
        if (range && selectedYear) {
          params.set("range", range);
          params.set("year", String(selectedYear));

          if (range === "monthly" && selectedMonth) {
            params.set("month", selectedMonth);
          }

          if (range === "quarterly" && selectedQuarter) {
            params.set("quarter", selectedQuarter);
          }
        }

        const response = await fetch(
          `${process.env.NEXT_PUBLIC_API_BASE_URL}/Product_names?${params.toString()}`,
          {
            headers: {
              Authorization: `Bearer ${authToken}`,
              "Content-Type": "application/json",
            },
            signal: ac.signal,
          }
        );

        const json = await response.json().catch(() => null);
        if (!response.ok) return;

        const rawProducts = Array.isArray(json?.products)
          ? json.products
          : Array.isArray(json?.product_names)
            ? json.product_names
            : [];

        const nextCatalog: ProductImageMeta[] = rawProducts
          .map((item: any) => {
            if (typeof item === "string") {
              return { product_name: item };
            }

            return {
              product_name: String(item?.product_name || item?.title || "").trim(),
              sku: item?.sku ?? null,
              sku_us: item?.sku_us ?? null,
              sku_uk: item?.sku_uk ?? null,
              sku_canada: item?.sku_canada ?? null,
              asin: item?.asin ?? null,
              title: item?.title ?? null,
              main_image_url: item?.main_image_url ?? null,
              marketplace_id: item?.marketplace_id ?? null,
            };
          })
          .filter((item: ProductImageMeta) => item.product_name.trim().length > 0);

        setProductCatalog(nextCatalog);
      } catch (error: any) {
        if (error?.name === "AbortError") return;
        setProductCatalog([]);
      }
    };

    void loadProductCatalog();

    return () => ac.abort();
  }, [
    authToken,
    productCatalogCountry,
    productCatalogHomeCurrency,
    range,
    selectedMonth,
    selectedQuarter,
    selectedYear,
  ]);

  useEffect(() => {
    if (embedded) return;
    if (!internalSelectedMonth) return;

    const idx = months.indexOf(internalSelectedMonth.toLowerCase());
    if (idx >= 0) {
      const q = Math.floor(idx / 3) + 1;
      setInternalSelectedQuarter(`Q${q}`);
    }
  }, [embedded, internalSelectedMonth]);

  useEffect(() => {
    if (!isDrawerOpen || !selectedSku) return;

    // ✅ New user / demo preview:
    // Do not hit backend because user tables do not exist yet.
    if (isPreviewMode) {
      return;
    }

    const currentInsight = skuInsights[selectedSku];

    if (currentInsight?.best_performance) return;

    // ✅ already loaded, don't call again
    if (currentInsight?.best_performance) return;

    const productName =
      currentInsight?.product_name ||
      productname ||
      selectedSku;

    if (!productName) return;

    const ac = new AbortController();

    const loadBestPerformance = async () => {
      try {
        const countryForApi = (
          platformCountryName ||
          countryName ||
          "global"
        ).toLowerCase();

        const bestPerformance = await fetchProductBestPerformance({
          productName,
          country: countryForApi,
          homeCurrency: viewCurrency,
          signal: ac.signal,
        });

        setSkuInsights((prev) => {
          const current = prev[selectedSku];

          if (!current) return prev;

          // ✅ protect again inside setter
          if (current.best_performance) return prev;

          return {
            ...prev,
            [selectedSku]: {
              ...current,
              best_performance: bestPerformance,
            },
          };
        });
      } catch (e: any) {
        if (e?.name === "AbortError") return;
        console.error("ProductBestPerformance Error:", e);
      }
    };

    loadBestPerformance();

    return () => ac.abort();
  }, [
    isDrawerOpen,
    selectedSku,
    productname,
    platformCountryName,
    countryName,
    viewCurrency,
    isPreviewMode,
  ]);

  useEffect(() => {
    setSelectedCountries((prev) => {
      if (Object.keys(prev).length > 0) return prev;

      const initial: Record<string, boolean> = {};

      connectedCountries.forEach((c) => {
        initial[c] = true;
      });

      return initial as Record<CountryKey, boolean>;
    });
  }, [connectedCountries]);

  const years = useMemo(
    () => Array.from({ length: 2 }, (_, i) => new Date().getFullYear() - i),
    []
  );

  useEffect(() => {
    if (embedded) return;

    setInternalRange("yearly");

    if (internalSelectedYear === "" && years.length) {
      setInternalSelectedYear(Math.max(...years));
    }

    setInternalSelectedMonth("");
    setInternalSelectedQuarter("Q1");
  }, [embedded, years, internalSelectedYear]);

  const isProductSelected = !!productname;
  const hasYear = selectedYear !== "" && selectedYear !== undefined;

  const isPeriodComplete =
    (range === "yearly" && hasYear) ||
    (range === "quarterly" && hasYear && !!selectedQuarter) ||
    (range === "monthly" && hasYear && !!selectedMonth);

  const canShowResults = isPreviewMode || (isProductSelected && isPeriodComplete);
  const shouldShowTrendSection = embedded || canShowResults;

  const handleCountryChange = (country: CountryKey) => {
    setSelectedCountries((prev) => ({
      ...prev,
      [country]: !(prev[country] ?? true),
    }));
  };

  const handleProductSelect = (nextProductName: string) => {
    if (embedded) {
      setSelectedProductName(nextProductName);
      return;
    }

    const base = "/skuwiseprofit";
    const slug = toSlug(nextProductName);

    let month = selectedMonth;
    let year = selectedYear;

    if ((!month || !year) && typeof window !== "undefined") {
      try {
        const raw = localStorage.getItem("latestFetchedPeriod");
        if (raw) {
          const parsed = JSON.parse(raw) as {
            month?: string;
            year?: string;
          };
          if (!month && parsed.month) month = parsed.month.toLowerCase();
          if (!year && parsed.year) year = Number(parsed.year);
        }
      } catch { }
    }

    const to = `${base}/${slug}/${countryName ?? ""}/${month || ""}/${year || ""}`;
    router.push(to);
  };

  const normalizeTextKey = (value: string) =>
    String(value || "")
      .toLowerCase()
      .trim()
      .replace(/\s+/g, " ")
      .replace(/[^\w\s-]/g, "");

  const productCatalogMetaMap = useMemo(() => {
    const map = new Map<string, ProductImageMeta>();

    const addKey = (value: unknown, product: ProductImageMeta) => {
      const key = normalizeTextKey(String(value || ""));
      if (key && !map.has(key)) {
        map.set(key, product);
      }
    };

    productCatalog.forEach((product) => {
      addKey(product.product_name, product);
      addKey(product.title, product);
      addKey(product.sku, product);
      addKey(product.sku_us, product);
      addKey(product.sku_uk, product);
      addKey(product.sku_canada, product);
      addKey(product.asin, product);
    });

    return map;
  }, [productCatalog]);

  const findProductImageMeta = (
    ...values: (string | null | undefined)[]
  ): ProductImageMeta | null => {
    for (const value of values) {
      const key = normalizeTextKey(String(value || ""));
      const match = key ? productCatalogMetaMap.get(key) : null;
      if (match) return match;
    }

    return null;
  };

  const toProductImageMeta = (
    product?: ProductSearchProduct | ProductImageMeta | null
  ): ProductImageMeta | null => {
    if (!product?.product_name) return null;

    return {
      product_name: product.product_name,
      sku: product.sku ?? null,
      sku_us: product.sku_us ?? null,
      sku_uk: product.sku_uk ?? null,
      sku_canada: product.sku_canada ?? null,
      asin: product.asin ?? null,
      title: product.title ?? null,
      main_image_url: product.main_image_url ?? null,
      marketplace_id: product.marketplace_id ?? null,
    };
  };

  const blockToSkuInsight = (
    block: ProductInsightBlockForDrawer,
    recObj: any,
    fallbackObjective?: Record<string, any> | null,
    bestPerformance?: BestPerformance
  ): SkuInsightExtended => {
    const recommendationText =
      recObj?.recommendation ||
      block.recommendationBullets?.join(" ") ||
      "";

    const inventoryText =
      recObj?.inventory_recommendation ||
      block.inventoryBullets?.join(" ") ||
      "";

    return {
      product_name: block.name,
      sku: block.skuKey || "",
      insight: block.journeyBullets?.join("\n") || "",
      recommendation: recommendationText,
      inventory_recommendation: inventoryText,
      objective: recObj?.objective ?? fallbackObjective ?? null,
      product_journey: block.journeyBullets || [],
      best_performance: bestPerformance,
      metrics: block.metrics || [],
      isOtherSkus: block.isOtherSkus,
      includedSkus: block.includedSkus || [],
    };
  };

  const findSharedInsightBlock = (
    identifier: string,
    shared?: SharedInsightData
  ) => {
    if (!identifier || !shared?.blocks?.length) return null;

    const normalizedIdentifier = normalizeTextKey(identifier);

    return (
      shared.blocks.find(
        (b) =>
          String(b.skuKey || "").trim().toLowerCase() ===
          identifier.trim().toLowerCase()
      ) ||
      shared.blocks.find(
        (b) => normalizeTextKey(b.name) === normalizedIdentifier
      ) ||
      null
    );
  };

  const periodSkuCatalogItems = useMemo<
    Array<ProductInsightBlockForDrawer & { imageMeta: ProductImageMeta | null }>
  >(() => {
    if (!Array.isArray(periodSkuRows)) return [];

    const items = new Map<
      string,
      ProductInsightBlockForDrawer & { imageMeta: ProductImageMeta | null }
    >();

    const currencySymbol = currencySymbolFromCode(homeCurrency);

    const formatMetric = (
      current: number,
      deltaPct: number | undefined,
      type: "units" | "money" | "money-per-unit"
    ) => {
      const main =
        type === "units"
          ? Math.round(current).toLocaleString()
          : `${currencySymbol}${current.toLocaleString(undefined, {
            minimumFractionDigits: type === "money-per-unit" ? 2 : 0,
            maximumFractionDigits: type === "money-per-unit" ? 2 : 0,
          })}`;

      const delta = Number.isFinite(deltaPct)
        ? ` (${Number(deltaPct) >= 0 ? "+" : ""}${Number(deltaPct).toFixed(2)}%)`
        : "";

      return `${main}${delta}`;
    };

    const buildPeriodMetrics = (row: PeriodSkuRow): ProductInsightMetric[] => {
      const comparisons = row?.sku_journey_metrics;
      const netUnits = Number(
        row?.total_quantity ?? row?.net_units_sold ?? row?.quantity ?? 0
      );
      const netSales = Number(row?.net_sales ?? 0);
      const cm1Profit = Number(row?.profit ?? 0);
      const asp = netUnits > 0
        ? netSales / netUnits
        : Number(row?.asp ?? row?.ASP ?? 0);
      const cm1ProfitPerUnit = netUnits > 0
        ? cm1Profit / netUnits
        : Number(row?.unit_wise_profitability ?? 0);
      const rowNetSalesDelta = Number(row?.net_sales_delta_percentage);

      return [
        {
          label: "Units",
          value: formatMetric(
            netUnits,
            comparisons?.units?.delta_pct,
            "units"
          ),
        },
        {
          label: "Net sales",
          value: formatMetric(
            netSales,
            comparisons?.net_sales?.delta_pct ??
            (Number.isFinite(rowNetSalesDelta) ? rowNetSalesDelta : undefined),
            "money"
          ),
        },
        {
          label: "ASP",
          value: formatMetric(asp, comparisons?.asp?.delta_pct, "money-per-unit"),
        },
        {
          label: "CM1 profit",
          value: formatMetric(
            cm1Profit,
            comparisons?.cm1_profit?.delta_pct,
            "money"
          ),
        },
        {
          label: "CM1 profit per unit",
          value: formatMetric(
            cm1ProfitPerUnit,
            comparisons?.cm1_profit_per_unit?.delta_pct,
            "money-per-unit"
          ),
        },
      ];
    };

    periodSkuRows.forEach((row) => {
      const productName = cleanProductLabel(
        row?.product_name ?? row?.productName ?? row?.["Product Name"]
      );
      const sku = cleanProductLabel(row?.sku ?? row?.SKU ?? row?.msku);
      const asin = cleanProductLabel(row?.asin ?? row?.ASIN);
      const name = productName || sku;

      if (!name) return;
      if (isAggregateProductName(name) || isAggregateProductName(sku)) return;

      const identity = sku && sku !== "-" ? sku : name;
      const key = normalizeTextKey(identity);
      if (!key || items.has(key)) return;

      const sharedBlock =
        findSharedInsightBlock(productName, sharedInsightData) ||
        findSharedInsightBlock(sku, sharedInsightData);

      items.set(key, {
        name,
        skuKey: sku,
        // Keep metric cards aligned with the exact rows rendered by the P&L tab.
        metrics: buildPeriodMetrics(row),
        journeyBullets: sharedBlock?.journeyBullets || [],
        recommendationBullets: sharedBlock?.recommendationBullets || [],
        inventoryBullets: sharedBlock?.inventoryBullets || [],
        includedSkus: sharedBlock?.includedSkus || [],
        imageMeta: findProductImageMeta(sku, productName, asin),
      });
    });

    return Array.from(items.values());
  }, [periodSkuRows, productCatalogMetaMap, sharedInsightData, homeCurrency]);



  const getSharedRecObj = (
    block: ProductInsightBlockForDrawer,
    shared?: SharedInsightData
  ) => {
    const map = shared?.recommendationsMap as any;

    if (!map) return null;

    const skuActions =
      map?.sku_actions ??
      map?.recommendations ??
      map ??
      {};

    return (
      (block.skuKey && skuActions[block.skuKey]) ||
      skuActions[block.name] ||
      skuActions[block.name?.trim?.()] ||
      null
    );
  };

  const handleInlineProductSelect = async (
    nextProductName: string,
    product?: ProductSearchProduct | ProductImageMeta | null
  ) => {
    const cleanProductName = String(nextProductName || "").trim();
    if (!cleanProductName) return;
    if (isAggregateProductName(cleanProductName)) return;

    const selectedMeta =
      toProductImageMeta(product) ||
      findProductImageMeta(cleanProductName, product?.sku, product?.asin);

    setSelectedProductName(cleanProductName);
    setSelectedProductMeta(selectedMeta);
    setInsightsError(null);
    setIsDrawerOpen(true);

    const sharedBlock = findSharedInsightBlock(cleanProductName, sharedInsightData);
    const periodBlock = periodSkuCatalogItems.find((item) => {
      const requestedKeys = [cleanProductName, selectedMeta?.sku]
        .map((value) => normalizeTextKey(String(value || "")))
        .filter(Boolean);
      const itemKeys = [item.name, item.skuKey]
        .map((value) => normalizeTextKey(String(value || "")))
        .filter(Boolean);

      return itemKeys.some((key) => requestedKeys.includes(key));
    });
    const resolvedBlock = sharedBlock
      ? {
        ...sharedBlock,
        metrics: periodBlock?.metrics?.length
          ? periodBlock.metrics
          : sharedBlock.metrics,
      }
      : periodBlock;

    if (resolvedBlock) {
      const key =
        resolvedBlock.skuKey ||
        resolvedBlock.name ||
        cleanProductName;

      const recObj = getSharedRecObj(resolvedBlock, sharedInsightData);

      setSelectedSku(key);

      setSkuInsights((prev) => ({
        ...prev,
        [key]: blockToSkuInsight(
          resolvedBlock,
          recObj,
          sharedInsightData?.objective,
          prev[key]?.best_performance
        ),
      }));

      setInsightsLoading(false);
      return;
    }

    setInsightsLoading(true);

    try {
      const countryForApi = (
        platformCountryName ||
        countryName ||
        countryNameProp ||
        "global"
      ).toLowerCase();

      const res = await fetch(
        `${process.env.NEXT_PUBLIC_API_BASE_URL}/ProductwiseGrowthAI`,
        {
          method: "POST",
          headers: {
            "Content-Type": "application/json",
            Authorization: `Bearer ${authToken ?? ""}`,
          },
          body: JSON.stringify({
            country: countryForApi,
            product_name: cleanProductName,
          }),
        }
      );

      const json = await res.json().catch(() => null);

      if (!res.ok || !json?.success) {
        throw new Error(json?.error || `HTTP ${res.status}`);
      }

      const key = cleanProductName;
      const returnedName = json.product_name || cleanProductName;

      setSelectedSku(key);

      setSkuInsights((prev) => ({
        ...prev,
        [key]: {
          product_name: returnedName,
          sku: "",
          insight: json.ai_insights || "",
          inventory_recommendation: json.inventory_recommendation || "",
          objective: json.objective ?? null,
          recommendation: json.recommendation || "",
          best_performance: prev[key]?.best_performance,
          product_journey: Array.isArray(json.product_journey)
            ? json.product_journey
            : [],
          metrics: [],
        },
      }));
    } catch (e: any) {
      console.error("Inline product search insight error:", e);
      setInsightsError(e?.message || "Failed to load selected product insight");
    } finally {
      setInsightsLoading(false);
    }
  };

  useEffect(() => {
    if (!embedded) return;
    if (!periodSkuCatalogItems.length) return;

    const initialKey = normalizeTextKey(initialProductName || "");
    const target =
      (initialKey
        ? periodSkuCatalogItems.find((item) => {
          const itemKeys = [item.name, item.skuKey]
            .map((value) => normalizeTextKey(String(value || "")))
            .filter(Boolean);

          return itemKeys.includes(initialKey);
        })
        : null) || periodSkuCatalogItems[0];

    if (!target?.name) return;

    const metricSignature = (target.metrics || [])
      .map((metric) => `${metric.label}:${metric.value}`)
      .join("|");
    const targetSignature = `${normalizeTextKey(target.skuKey || "")}:${normalizeTextKey(target.name)}:${metricSignature}`;
    if (autoSelectedProductRef.current === targetSignature) return;

    autoSelectedProductRef.current = targetSignature;

    void handleInlineProductSelect(
      target.name,
      target.imageMeta || {
        product_name: target.name,
        sku: target.skuKey || null,
      }
    );
  }, [embedded, initialProductName, periodSkuCatalogItems]);

  useEffect(() => {
    if (!embedded) return;
    if (periodSkuCatalogItems.length > 0) return;
    if (!sharedInsightData?.blocks?.length) return;

    const selectedBlock =
      sharedInsightData.blocks.find(
        (b) =>
          !b.isOtherSkus &&
          !isAggregateProductName(b.name) &&
          normalizeTextKey(b.name) === normalizeTextKey(initialProductName || "")
      ) ||
      sharedInsightData.blocks.find(
        (b) => !b.isOtherSkus && !isAggregateProductName(b.name)
      ) ||
      sharedInsightData.blocks.find((b) => !isAggregateProductName(b.name));

    if (!selectedBlock) return;

    const key =
      selectedBlock.skuKey ||
      selectedBlock.name ||
      initialProductName ||
      "selected-product";

    // ✅ same product hai to state dobara set nahi hogi
    if (
      selectedSku &&
      skuInsights[selectedSku] &&
      !isAggregateProductName(skuInsights[selectedSku]?.product_name || selectedSku)
    ) return;

    const recObj = getSharedRecObj(selectedBlock, sharedInsightData);

    setSelectedSku(key);

    setSelectedProductName((prev) =>
      prev === selectedBlock.name ? prev : selectedBlock.name
    );

    setSkuInsights((prev) => {
      if (prev[key]) return prev;

      return {
        ...prev,
        [key]: blockToSkuInsight(
          selectedBlock,
          recObj,
          sharedInsightData.objective,
          undefined
        ),
      };
    });

    setInsightsError(null);
    setInsightsLoading(false);
    setIsDrawerOpen(true);
  }, [
    embedded,
    sharedInsightData?.blocks?.length,
    initialProductName,
    selectedSku,
  ]);

  useEffect(() => {
    setActiveJourneyTab("overall");
  }, [selectedSku]);

  const mapApiBestPerformanceToDrawerShape = (
    apiBestPerformance: any
  ): BestPerformance | undefined => {
    if (!apiBestPerformance) return undefined;

    return {
      units: apiBestPerformance?.units
        ? {
          month: String(apiBestPerformance.units.month || ""),
          year: apiBestPerformance.units.year,
          value: Number(apiBestPerformance.units.units ?? 0),
        }
        : undefined,

      sales: apiBestPerformance?.net_sales
        ? {
          month: String(apiBestPerformance.net_sales.month || ""),
          year: apiBestPerformance.net_sales.year,
          value: Number(apiBestPerformance.net_sales.net_sales ?? 0),
        }
        : undefined,

      asp: apiBestPerformance?.asp
        ? {
          month: String(apiBestPerformance.asp.month || ""),
          year: apiBestPerformance.asp.year,
          value: Number(apiBestPerformance.asp.asp ?? 0),
        }
        : undefined,

      profit: apiBestPerformance?.cm1_profit
        ? {
          month: String(apiBestPerformance.cm1_profit.month || ""),
          year: apiBestPerformance.cm1_profit.year,
          value: Number(apiBestPerformance.cm1_profit.cm1_profit ?? 0),
        }
        : undefined,

      unitWiseProfitability: apiBestPerformance?.unit_wise_profitability
        ? {
          month: String(apiBestPerformance.unit_wise_profitability.month || ""),
          year: apiBestPerformance.unit_wise_profitability.year,
          value: Number(
            apiBestPerformance.unit_wise_profitability.unit_wise_profitability ?? 0
          ),
        }
        : undefined,
    };
  };

  const fetchProductBestPerformance = async ({
    productName,
    country,
    homeCurrency,
    signal,
  }: {
    productName: string;
    country: string;
    homeCurrency?: string;
    signal?: AbortSignal;
  }): Promise<BestPerformance | undefined> => {
    const token =
      typeof window !== "undefined"
        ? localStorage.getItem("jwtToken")
        : null;

    if (!token) throw new Error("Missing token");

    const res = await fetch(
      `${process.env.NEXT_PUBLIC_API_BASE_URL}/ProductBestPerformance`,
      {
        method: "POST",
        headers: {
          "Content-Type": "application/json",
          Authorization: `Bearer ${token}`,
        },
        body: JSON.stringify({
          product_name: productName,
          country,
          home_currency: homeCurrency,
        }),
        cache: "no-store",
        signal,
      }
    );

    const json = await res.json().catch(() => ({}));

    if (!res.ok) {
      throw new Error(json?.error || "Failed to fetch best performance");
    }

    return mapApiBestPerformanceToDrawerShape(json?.best_performance);
  };

  const fetchProductPerformanceSummary = async ({
    productName,
    country,
    homeCurrency,
    signal,
  }: {
    productName: string;
    country: string;
    homeCurrency?: string;
    signal?: AbortSignal;
  }) => {
    const token =
      typeof window !== "undefined"
        ? localStorage.getItem("jwtToken")
        : null;

    if (!token) throw new Error("Missing token");

    const res = await fetch(
      `${process.env.NEXT_PUBLIC_API_BASE_URL}/ProductSummaryAI`,
      {
        method: "POST",
        headers: {
          "Content-Type": "application/json",
          Authorization: `Bearer ${token}`,
        },
        body: JSON.stringify({
          product_name: productName,
          country,
          home_currency: homeCurrency,
        }),
        cache: "no-store",
        signal,
      }
    );

    const json = await res.json().catch(() => ({}));

    if (!res.ok || !json?.success) {
      throw new Error(json?.error || "Failed to fetch performance summary");
    }

    return String(json?.summary || "");
  };

  const splitMetricValue = (value: string) => {
    const v = (value || "").trim();
    const m = v.match(/^(.+?)\s*(\(([-+])[^)]+\))\s*$/);

    if (!m) return { main: v, delta: "", deltaColor: "" };

    const main = m[1].trim();
    const delta = m[2].trim();
    const sign = m[3];

    return {
      main,
      delta,
      deltaColor: sign === "+" ? "#5EA68E" : "#FF5C5C",
    };
  };

  const formatRecommendationCardMainValue = (label: string, main: string) => {
    const normalizedLabel = label.trim().toLowerCase();

    if (normalizedLabel !== "net sales" && normalizedLabel !== "cm1 profit") {
      return main;
    }

    const currencyMatch = main.match(/^([^0-9-]*)/);
    const currency = currencyMatch?.[1] ?? "";

    const numberPart = main.replace(/[^0-9.-]/g, "");
    const numberValue = Number(numberPart);

    if (!Number.isFinite(numberValue)) return main;

    return `${currency}${Math.round(numberValue).toLocaleString()}`;
  };

  const metricColors = [
    "border border-[#FDD36F] border-t-[#FDD36F]",
    "border border-[#75BBDA] border-t-[#75BBDA]",
    "border border-[#B75A5A] border-t-[#B75A5A]",
    "border border-[#7B9A6D] border-t-[#7B9A6D]",
    "border border-[#C49466] border-t-[#C49466]",
  ];

  const metricOrder = [
    "units",
    "net sales",
    "asp",
    "cm1 profit",
    "cm1 profit per unit",
  ];

  const getMetricBorderColorByLabel = (label: string, fallbackIndex = 0) => {
    const normalizedLabel = label.trim().toLowerCase();
    const metricIndex = metricOrder.indexOf(normalizedLabel);

    return metricColors[
      metricIndex !== -1 ? metricIndex : fallbackIndex % metricColors.length
    ];
  };

  const formatPerfMonth = (month?: string, year?: number | string) => {
    if (!month) return "-";

    const fullNames = [
      "january",
      "february",
      "march",
      "april",
      "may",
      "june",
      "july",
      "august",
      "september",
      "october",
      "november",
      "december",
    ];

    const abbrs = [
      "Jan",
      "Feb",
      "Mar",
      "Apr",
      "May",
      "Jun",
      "Jul",
      "Aug",
      "Sep",
      "Oct",
      "Nov",
      "Dec",
    ];

    const lower = month.toLowerCase();
    let idx = fullNames.indexOf(lower);

    if (idx === -1) {
      idx = fullNames.findIndex((m) => lower.startsWith(m.slice(0, 3)));
    }

    const shortMonth = idx >= 0 ? abbrs[idx] : month;
    const yearToShow =
      year !== undefined && year !== null && year !== ""
        ? year
        : selectedYear;

    const shortYear =
      yearToShow !== undefined && yearToShow !== ""
        ? String(yearToShow).slice(-2)
        : "";

    return shortYear ? `${shortMonth}'${shortYear}` : shortMonth;
  };

  const formatPerfValue = (label: string, value?: number) => {
    if (typeof value !== "number") return "-";

    const lower = label.toLowerCase();

    if (lower === "units") {
      return Math.round(value).toLocaleString();
    }

    if (lower.includes("asp") || lower.includes("per unit")) {
      return `${currencySymbolFromCode(homeCurrency)}${Number(value).toLocaleString(undefined, {
        minimumFractionDigits: 2,
        maximumFractionDigits: 2,
      })}`;
    }

    return `${currencySymbolFromCode(homeCurrency)}${Math.round(value).toLocaleString()}`;
  };

  const renderInlineAiInsightSection = () => {

    if (!selectedSku) return null;

    const insightData = skuInsights[selectedSku];
    if (!insightData) return null;

    const sortedMetrics = [...(insightData.metrics || [])].sort((a, b) => {
      const aIndex = metricOrder.indexOf(a.label.trim().toLowerCase());
      const bIndex = metricOrder.indexOf(b.label.trim().toLowerCase());

      const safeAIndex = aIndex === -1 ? Number.MAX_SAFE_INTEGER : aIndex;
      const safeBIndex = bIndex === -1 ? Number.MAX_SAFE_INTEGER : bIndex;

      return safeAIndex - safeBIndex;
    });

    const parsePerformanceSummarySections = (summary: string) => {
      const text = String(summary || "").trim();

      if (!text) {
        return {
          overview: [] as string[],
          sections: [] as {
            id: string;
            title: string;
            bullets: string[];
          }[],
        };
      }

      const cleanLine = (line: string) =>
        String(line || "")
          .trim()
          .replace(/^[-•]\s*/, "")
          .replace(/^\d+\.\s*/, "")
          .replace(/^[-–—]\s*/, "")
          .trim();

      const lines = text
        .split(/\r?\n/)
        .map(cleanLine)
        .filter(Boolean);

      const overview: string[] = [];

      const sections: {
        id: string;
        title: string;
        bullets: string[];
      }[] = [];

      let currentSection: {
        id: string;
        title: string;
        bullets: string[];
      } | null = null;

      const getHeadingTitle = (line: string) => {
        const clean = line.replace(/:$/, "").trim();
        const lower = clean.toLowerCase();

        if (
          lower === "inventory" ||
          lower === "inventory movement" ||
          lower === "inventory summary" ||
          lower.includes("inventory movement")
        ) {
          return "Inventory";
        }

        if (
          lower === "conclusion" ||
          lower === "overall conclusion" ||
          lower.includes("conclusion")
        ) {
          return "Conclusion";
        }

        if (
          lower === "key concern" ||
          lower === "key concerns" ||
          lower.includes("concern")
        ) {
          return "Key Concerns";
        }

        return "";
      };

      const makeId = (title: string) =>
        title
          .toLowerCase()
          .replace(/[^a-z0-9]+/g, "-")
          .replace(/^-|-$/g, "");

      lines.forEach((line) => {
        const headingTitle = getHeadingTitle(line);

        if (headingTitle) {
          currentSection = {
            id: makeId(headingTitle),
            title: headingTitle,
            bullets: [],
          };

          sections.push(currentSection);
          return;
        }

        if (!currentSection) {
          overview.push(line);
          return;
        }

        currentSection.bullets.push(line);
      });

      return {
        overview,
        sections: sections.filter((section) => section.bullets.length > 0),
      };
    };

    const bestPerformanceCards = [
      {
        label: "Units",
        data: insightData.best_performance?.units,
      },
      {
        label: "Net Sales",
        data: insightData.best_performance?.sales,
      },
      {
        label: "ASP",
        data: insightData.best_performance?.asp,
      },
      {
        label: "CM1 Profit",
        data: insightData.best_performance?.profit,
      },
      {
        label: "CM1 Profit Per Unit",
        data: insightData.best_performance?.unitWiseProfitability,
      },
    ];

    const journeyBullets = Array.isArray(insightData.product_journey)
      ? insightData.product_journey
      : [];

    const filteredJourneyBullets = journeyBullets;

    const graphProductName = insightData.isOtherSkus
      ? insightData.includedSkus?.[0]?.product_name ||
      insightData.product_name ||
      selectedSku
      : insightData.product_name || selectedSku;

    const graphCountryName = String(
      countryName ||
      platformCountryName ||
      countryNameProp ||
      "global"
    )
      .trim()
      .toLowerCase();

    const renderPerformanceSummaryCard = () => {
      if (summaryLoading) {
        return (
          <div className="rounded-lg border border-slate-200 bg-white p-4 shadow-sm">
            <div className="mb-3 flex items-center gap-3">
              <div className="h-9 w-9 animate-pulse rounded-full bg-slate-200" />
              <div className="space-y-2">
                <div className="h-4 w-44 animate-pulse rounded bg-slate-200" />
                <div className="h-3 w-56 animate-pulse rounded bg-slate-100" />
              </div>
            </div>

            <div className="space-y-2">
              <div className="h-10 w-full animate-pulse rounded-xl bg-slate-100" />
              <div className="h-10 w-full animate-pulse rounded-xl bg-slate-100" />
              <div className="h-10 w-full animate-pulse rounded-xl bg-slate-100" />
            </div>
          </div>
        );
      }

      if (summaryError) {
        return (
          <div className="rounded-lg border border-red-100 bg-red-50 p-4 text-xs text-red-700 sm:text-sm">
            {summaryError}
          </div>
        );
      }

      if (!performanceSummary) return null;

      const parsedSummary = parsePerformanceSummarySections(performanceSummary);

      const overviewText = parsedSummary.overview.join(" ");

      if (!overviewText && !parsedSummary.sections.length) return null;

      return (
        <div className="overflow-hidden rounded-lg border border-slate-200 bg-white shadow-sm">
          <div className="border-b border-slate-100 px-4 py-3">
            <div className="flex items-center gap-3">

              <div>
                <PageBreadcrumb
                  pageTitle="Performance Summary"
                  variant="page"
                  align="left"
                  textSize="xl"
                />

                <p className="text-xs 2xl:text-sm text-charcoal-500 mt-1">
                  AI generated overview based on product performance
                </p>
              </div>
            </div>
          </div>

          <div className="p-4">
            <div className="space-y-4 text-xs leading-6 text-charcoal-500 2xl:text-sm">
              {overviewText ? (
                <div className="rounded-lg border border-slate-100 bg-slate-50/70 px-4 py-3">
                  <p className="leading-6">
                    {overviewText}
                  </p>
                </div>
              ) : null}

              {parsedSummary.sections.map((section) => (
                <div key={section.id} className="space-y-2">
                  <div className="2xl:text-sm text-xs font-semibold text-charcoal-500 ">
                    {section.title}
                  </div>

                  <ul className="space-y-1 pl-4">
                    {section.bullets.map((item, index) => (
                      <li
                        key={`${section.id}-${index}`}
                        className="list-disc marker:font-semibold marker:text-charcoal-400"
                      >
                        {item}
                      </li>
                    ))}
                  </ul>
                </div>
              ))}
            </div>
          </div>
        </div>
      );
    };

    const getMetricCardAccentClass = (label: string, index: number) => {
      const key = label.trim().toLowerCase();

      if (key === "units") {
        return "border border-[#FDD36F] border-t-4";
      }

      if (key === "net sales") {
        return "border border-[#75BBDA] border-t-4";
      }

      if (key === "asp") {
        return "border border-[#B75A5A] border-t-4";
      }

      if (key === "cm1 profit") {
        return "border border-[#7B9A6D] border-t-4";
      }

      if (key === "cm1 profit per unit") {
        return "border border-[#C49466] border-t-4";
      }

      const fallbackColors = [
        "border border-[#FDD36F] border-t-4",
        "border border-[#75BBDA] border-t-4",
        "border border-[#B75A5A] border-t-4",
        "border border-[#7B9A6D] border-t-4",
        "border border-[#C49466] border-t-4",
      ];

      return fallbackColors[index % fallbackColors.length];
    };

    const formatMetricDelta = (delta: string) => {
      const cleanDelta = String(delta || "")
        .replace(/[()]/g, "")
        .trim();

      if (!cleanDelta) return "";

      const isNegative = cleanDelta.startsWith("-");
      const valueWithoutSign = cleanDelta.replace(/^[-+]/, "");

      return `${isNegative ? "▼" : "▲"} ${valueWithoutSign}`;
    };

    const selectedPeriodLabel =
      range === "quarterly"
        ? getQuarterComparisonPeriod()
        : sharedInsightData?.drawerPeriodText || getHeadingPeriod();

    const sharedCatalogItems = (sharedInsightData?.blocks || []).reduce<
      Array<ProductInsightBlockForDrawer & { imageMeta: ProductImageMeta | null }>
    >((items, block) => {
      const name = String(block?.name || "").trim();
      if (!name) return items;
      if (block.isOtherSkus || isAggregateProductName(name)) return items;

      const key = normalizeTextKey(name);
      const exists = items.some(
        (item) => normalizeTextKey(item.name) === key
      );

      if (!exists) {
        items.push({
          ...block,
          imageMeta: findProductImageMeta(block.skuKey, block.name),
        });
      }
      return items;
    }, []);

    const catalogItems = Array.isArray(periodSkuRows)
      ? periodSkuCatalogItems
      : sharedCatalogItems;

    const normalizedCatalogSearch = normalizeTextKey(catalogSearchQuery);
    const filteredCatalogItems = normalizedCatalogSearch
      ? catalogItems.filter((item) =>
        [
          item.name,
          item.skuKey,
          item.imageMeta?.sku,
          item.imageMeta?.sku_us,
          item.imageMeta?.sku_uk,
          item.imageMeta?.sku_canada,
          item.imageMeta?.asin,
        ]
          .map((value) => normalizeTextKey(String(value || "")))
          .some((value) => value.includes(normalizedCatalogSearch))
      )
      : catalogItems;

    const selectedCatalogItem = catalogItems.find((item) =>
      [item.name, item.skuKey]
        .map((value) => normalizeTextKey(String(value || "")))
        .filter(Boolean)
        .some((key) =>
          [
            selectedProductName,
            insightData.product_name,
            selectedSku,
          ]
            .map((value) => normalizeTextKey(String(value || "")))
            .filter(Boolean)
            .includes(key)
        )
    );

    const displaySku =
      cleanProductLabel(insightData.sku) ||
      cleanProductLabel(selectedProductMeta?.sku) ||
      cleanProductLabel(selectedProductMeta?.sku_us) ||
      cleanProductLabel(selectedProductMeta?.sku_uk) ||
      cleanProductLabel(selectedProductMeta?.sku_canada) ||
      cleanProductLabel(selectedCatalogItem?.skuKey) ||
      cleanProductLabel(selectedCatalogItem?.imageMeta?.sku) ||
      "-";
    const comparisonSkuIdentity =
      countryNameProp?.toLowerCase() === "global"
        ? insightData.product_name
          ? `product:${insightData.product_name}`
          : ""
        : displaySku !== "-"
          ? `sku:${displaySku}`
          : "";

    const activeCatalogKeys = [
      displaySku,
      insightData.product_name,
      selectedSku,
    ]
      .map((value) => normalizeTextKey(String(value || "")))
      .filter(Boolean);

    const isCatalogItemActive = (block: ProductInsightBlockForDrawer) => {
      const blockKeys = [block.skuKey, block.name]
        .map((value) => normalizeTextKey(String(value || "")))
        .filter(Boolean);

      return blockKeys.some((key) => activeCatalogKeys.includes(key));
    };

    const hasBestPerformance = bestPerformanceCards.some((card) => card.data);
    const catalogSelectedImageMeta = findProductImageMeta(
      selectedProductMeta?.sku,
      selectedProductMeta?.sku_us,
      selectedProductMeta?.sku_uk,
      selectedProductMeta?.sku_canada,
      selectedProductMeta?.asin,
      selectedProductMeta?.product_name,
      selectedProductName,
      displaySku,
      insightData.sku,
      insightData.product_name,
      selectedSku
    );
    const selectedImageMeta =
      selectedProductMeta?.main_image_url
        ? selectedProductMeta
        : catalogSelectedImageMeta ||
        selectedProductMeta ||
        findProductImageMeta(
          displaySku,
          insightData.sku,
          insightData.product_name,
          selectedSku
        );

    return (
      <div className="grid w-full min-w-0 max-w-full items-start gap-4 lg:grid-cols-[minmax(0,1fr)_320px]">
        <aside className="rounded-lg border border-gray-200 bg-white p-4 shadow-sm lg:sticky lg:top-[140px] lg:order-2 lg:flex lg:h-[calc(100dvh-250px)] lg:flex-col">
          <div className="shrink-0">
            <div className="mb-3 flex items-center justify-between gap-3">
              <PageBreadcrumb
                pageTitle="Product Search"
                variant="page"
                align="left"
                textSize="xl"
              />

              {catalogItems.length > 0 ? (
                <span className="rounded-md bg-[#5EA68E]/10 px-2 py-1 text-[11px] font-semibold text-[#3e806b]">
                  {catalogItems.length} products
                </span>
              ) : null}
            </div>

            <div className="relative">
              <input
                type="search"
                value={catalogSearchQuery}
                onChange={(event) => setCatalogSearchQuery(event.target.value)}
                placeholder="Search products"
                aria-label="Search product catalog"
                className="w-full rounded-lg border border-[#C4C4C4] bg-[#FBFBFB] py-1.5 pl-8 pr-3 text-xs text-charcoal-500 shadow-sm outline-none focus:border-[#C4C4C4] focus:ring-0 sm:py-2 sm:pl-9 sm:pr-4 sm:text-sm"
              />

              <svg
                className="pointer-events-none absolute left-3 top-1/2 h-4 w-4 -translate-y-1/2 text-[#C2C2C2]"
                viewBox="0 0 24 24"
                fill="none"
                stroke="currentColor"
                strokeWidth="2"
                aria-hidden="true"
              >
                <circle cx="11" cy="11" r="8" />
                <line x1="21" y1="21" x2="16.65" y2="16.65" />
              </svg>
            </div>
          </div>

          <div className="mt-3 min-h-0 flex-1 space-y-2 overflow-y-auto pr-1">
            {filteredCatalogItems.length > 0 ? (
              filteredCatalogItems.map((block) => {
                const active = isCatalogItemActive(block);
                const skuText = String(block.skuKey || block.imageMeta?.sku || "").trim();

                return (
                  <button
                    key={`${block.name}-${skuText || "product"}`}
                    type="button"
                    onClick={() => void handleInlineProductSelect(block.name, block.imageMeta)}
                    className={[
                      "w-full rounded-md border p-3 text-left transition",
                      active
                        ? "border-[#5EA68E] bg-[#5EA68E]/10"
                        : "border-gray-200 bg-white hover:bg-gray-50",
                    ].join(" ")}
                  >
                    {/* <div className="flex items-center gap-3">
                      <ProductImageThumb
                        productName={block.name}
                        imageUrl={block.imageMeta?.main_image_url}
                      />

                      <div className="min-w-0 flex-1">
                        <div className="line-clamp-2 text-sm font-semibold text-charcoal-500">
                          {block.name}
                        </div>

                        {skuText ? (
                          <div className="mt-1 truncate text-[11px] font-medium text-gray-500">
                            SKU: {skuText}
                          </div>
                        ) : null}
                      </div>
                    </div> */}

                    <div className="flex items-center justify-between gap-3">
                      <div className="min-w-0">
                        <div className="line-clamp-2 text-sm font-semibold text-charcoal-500">
                          {block.name}
                        </div>
                      </div>

                      <ProductImageThumb
                        productName={block.name}
                        imageUrl={block.imageMeta?.main_image_url}
                      />
                    </div>

                  </button>
                );
              })
            ) : (
              <div className="rounded-md bg-gray-50 p-3 text-sm text-gray-500">
                {normalizedCatalogSearch
                  ? `No products found for "${catalogSearchQuery.trim()}".`
                  : "Search for a product to load SKU journey insights."}
              </div>
            )}
          </div>
        </aside>

        <main className="flex min-w-0 flex-col gap-4 lg:order-1">
          <section className="rounded-lg border border-gray-200 bg-white p-4 shadow-sm">
            <div className="flex flex-col gap-4 sm:flex-row sm:items-center">
              <ProductImageThumb
                productName={insightData.product_name || selectedSku || "Product"}
                imageUrl={selectedImageMeta?.main_image_url}
                size="large"
              />

              <div className="flex min-w-0 flex-1 flex-col justify-center">
                <div className="flex w-full flex-col gap-2 sm:flex-row sm:items-center sm:justify-between">
                  <div className="flex min-w-0 flex-wrap items-center gap-2">
                    <PageBreadcrumb
                      pageTitle={insightData.product_name || selectedSku || "Product"}
                      variant="page"
                      align="left"
                      textSize="2xl"
                    />
                  </div>

                  <div className="flex shrink-0 flex-wrap items-center gap-2 sm:justify-end">
                    {displaySku && displaySku !== "-" ? (
                      <span className="rounded-md bg-gray-100 px-2 py-1 text-xs font-semibold text-gray-700">
                        SKU: {displaySku}
                      </span>
                    ) : null}

                    {insightData.isOtherSkus ? (
                      <span className="rounded-md bg-blue-50 px-2 py-1 text-xs font-semibold text-blue-700">
                        Other SKUs
                      </span>
                    ) : null}
                  </div>
                </div>
              </div>
            </div>

            {sortedMetrics.length > 0 ? (
              <div className="mt-4 border-t border-gray-100 pt-4">
                <div className="mb-2 flex flex-wrap items-center gap-2">
                  <PageBreadcrumb
                    pageTitle="Metrics"
                    variant="page"
                    align="left"
                    textSize="xl"
                  />

                  {selectedPeriodLabel ? (
                    <span className="rounded-md bg-[#5EA68E]/10 px-2 py-1 text-xs font-semibold text-[#3e806b]">
                      {selectedPeriodLabel}
                    </span>
                  ) : null}
                </div>

                <div className="grid grid-cols-2 gap-3 sm:grid-cols-3 xl:grid-cols-5">
                  {sortedMetrics.map((m, i) => {
                    const { main, delta } = splitMetricValue(m.value);
                    const displayMain = isPreviewMode
                      ? "0"
                      : formatRecommendationCardMainValue(
                        m.label,
                        main
                      );

                    const formattedTitle = m.label
                      .replace(/\b\w/g, (char) => char.toUpperCase())
                      .replace("Cm1", "CM1");

                    const isNegativeDelta = delta?.includes("-");

                    return (
                      <div
                        key={`${m.label}-${i}`}
                        className={[
                          "w-full rounded-lg bg-white p-3 shadow-sm",
                          "h-[82px] flex flex-col justify-between",
                          getMetricCardAccentClass(m.label, i),
                        ].join(" ")}
                      >
                        <div>
                          <span className="text-[10px] font-medium text-charcoal-500 2xl:text-xs">
                            {formattedTitle}
                          </span>
                        </div>

                        <div className="flex items-baseline leading-tight tabular-nums">
                          <span className="text-sm font-semibold text-charcoal-500 2xl:text-lg">
                            {displayMain}
                          </span>

                          {!isPreviewMode && delta && (
                            <span
                              className={[
                                "ml-auto whitespace-nowrap text-[10px] font-semibold 2xl:text-xs",
                                isNegativeDelta
                                  ? "text-red-600"
                                  : "text-emerald-600",
                              ].join(" ")}
                            >
                              {formatMetricDelta(delta)}
                            </span>
                          )}
                        </div>
                      </div>
                    );
                  })}
                </div>
              </div>
            ) : (
              <div className="mt-4 rounded-lg border border-dashed border-gray-200 bg-gray-50 p-4 text-sm text-gray-500">
                Metrics are unavailable for this product.
              </div>
            )}
          </section>

          <div className="overflow-x-auto pb-1">
            <SegmentedToggle<SkuJourneySectionTab>
              value={activeJourneyTab}
              options={SKU_JOURNEY_SECTION_OPTIONS}
              onChange={setActiveJourneyTab}
              className="max-w-full"
              textSizeClass="text-[10px] sm:text-xs 2xl:text-sm"
              compact
            />
          </div>

          {activeJourneyTab === "overall" && (
            <div className="space-y-4">
              <section className="rounded-lg border border-slate-200 bg-white p-4 shadow-sm">
                <PageBreadcrumb
                  pageTitle="Overall Best Performance"
                  variant="page"
                  align="left"
                  textSize="xl"
                />

                <p className="mb-3 mt-1 text-xs text-charcoal-500 2xl:text-sm">
                  Best performance is calculated from overall historical data.
                </p>

                {hasBestPerformance ? (
                  <div className="grid grid-cols-2 gap-3 sm:grid-cols-3 xl:grid-cols-5">
                    {bestPerformanceCards.map((card, index) => (
                      <div
                        key={card.label}
                        className={[
                          "w-full rounded-lg bg-white p-3 shadow-sm 2xl:p-3",
                          "flex min-h-[78px] flex-col justify-between",
                          getMetricCardAccentClass(card.label, index),
                        ].join(" ")}
                      >
                        <div className="flex items-center justify-between">
                          <span className="text-[10px] font-medium text-charcoal-500 2xl:text-xs">
                            {card.label}
                          </span>
                        </div>

                        <div className="mt-1 flex items-end justify-between gap-3 leading-tight tabular-nums">
                          <div className="min-w-0">
                            <div className="whitespace-nowrap text-[10px] font-medium text-charcoal-500 2xl:text-xs">
                              {formatPerfMonth(card.data?.month, card.data?.year)}
                            </div>

                            <div className="mt-1 whitespace-nowrap text-sm font-semibold text-charcoal-500 2xl:text-lg">
                              {formatPerfValue(card.label, card.data?.value)}
                            </div>
                          </div>
                        </div>
                      </div>
                    ))}
                  </div>
                ) : (
                  <div className="rounded-lg border border-dashed border-gray-200 bg-gray-50 p-4 text-sm text-gray-500">
                    Overall best performance data is unavailable for this product.
                  </div>
                )}
              </section>

              {renderPerformanceSummaryCard()}
            </div>
          )}

          {activeJourneyTab === "performanceJourney" && (
            <ProductJourneyInlineGraph
              productname={graphProductName || ""}
              countryName={graphCountryName}
              displayCurrency={homeCurrency as any}
              isOtherSkus={!!insightData.isOtherSkus}
              otherSkuProductNames={
                insightData.isOtherSkus
                  ? (insightData.includedSkus || []).map(
                    (item) => item.product_name
                  )
                  : []
              }
              isPreviewMode={isPreviewMode}
            />
          )}

          {activeJourneyTab === "productJourney" && (
            <section className="w-full rounded-lg border border-slate-200 bg-white p-4 pb-2 shadow-sm">
              <PageBreadcrumb
                pageTitle="Product Journey"
                variant="page"
                align="left"
                textSize="xl"
                className="mb-2"
              />

              {filteredJourneyBullets.length > 0 ? (
                <ol className="list-decimal space-y-1 pl-4 text-xs leading-6 text-charcoal-500 marker:font-semibold marker:text-charcoal-400 2xl:text-sm">
                  {filteredJourneyBullets.map((item, index) => (
                    <li key={index}>{item}</li>
                  ))}
                </ol>
              ) : (
                <div className="text-xs text-charcoal-500 2xl:text-sm">-</div>
              )}
            </section>
          )}

          {activeJourneyTab === "periodComparison" && (
            <SKUCompare
              embedded
              selectedSkuIdentity={comparisonSkuIdentity}
              countryName={String(countryName || platformCountryName || "global")}
              month={
                selectedMonth ||
                (selectedQuarter === "Q1" ? "Mar" : selectedQuarter === "Q2" ? "Jun" : selectedQuarter === "Q3" ? "Sep" : "Dec")
              }
              year={String(selectedYear || "NA")}
            />
          )}
        </main>
      </div>
    );
  };

  const handleViewBusinessInsights = async () => {
    const { key: identifier, isSku } = resolveProductKey(
      productname,
      selectedSku
    );

    if (!identifier) return;

    const countryForApi = (platformCountryName || "global").toLowerCase();
    const cacheKey = buildInsightsCacheKey(
      identifier,
      countryForApi,
      range,
      selectedYear,
      selectedQuarter,
      selectedMonth,
      homeCurrency
    );

    setIsDrawerOpen(true);
    setInsightsError(null);

    const sharedBlock = findSharedInsightBlock(identifier, sharedInsightData);

    if (sharedBlock) {

      const sharedRecObj = getSharedRecObj(sharedBlock, sharedInsightData);

      setSkuInsights({
        [identifier]: blockToSkuInsight(
          sharedBlock,
          sharedRecObj,
          sharedInsightData?.objective,
          undefined
        ),
      });

      setSelectedSku(identifier);
      setInsightsLoading(false);
      return;
    }

    if (typeof window !== "undefined") {
      const cached = localStorage.getItem(cacheKey);
      if (cached) {
        try {
          const parsed = JSON.parse(cached) as SkuInsightExtended & {
            cachedAt: number;
          };

          setSkuInsights({
            [identifier]: {
              product_name: parsed.product_name,
              sku: parsed.sku || identifier,
              insight: parsed.insight,
              inventory_recommendation: parsed.inventory_recommendation,
              objective: parsed.objective ?? null,
              recommendation: parsed.recommendation,
              best_performance: undefined,
              product_journey: parsed.product_journey ?? [],
              metrics: parsed.metrics ?? [],
              isOtherSkus: parsed.isOtherSkus,
              includedSkus: parsed.includedSkus ?? [],
            },
          });

          setSelectedSku(identifier);
          setInsightsLoading(false);
          return;
        } catch {
          localStorage.removeItem(cacheKey);
        }
      }
    }

    setInsightsLoading(true);

    try {
      const payload: any = {
        country: countryForApi,
      };

      if (isSku) {
        payload.sku = identifier;
      } else {
        payload.product_name = identifier;
      }

      const res = await fetch(
        `${process.env.NEXT_PUBLIC_API_BASE_URL}/ProductwiseGrowthAI`,
        {
          method: "POST",
          headers: {
            "Content-Type": "application/json",
            Authorization: `Bearer ${authToken ?? ""}`,
          },
          body: JSON.stringify(payload),
        }
      );

      const json = await res.json().catch(() => null);

      if (!res.ok || !json?.success) {
        throw new Error(json?.error || `HTTP ${res.status}`);
      }

      const returnedName = json.product_name || identifier;
      const insightText = json.ai_insights || "";
      const inventoryRec = json.inventory_recommendation || "";
      const objective = json.objective ?? null;
      const recommendation = json.recommendation || "";
      const productJourney: string[] = Array.isArray(json.product_journey)
        ? json.product_journey
        : [];

      const sourceData = isPreviewMode ? DUMMY_PRODUCTWISE_DATA.data : data?.data;

      setSkuInsights({
        [identifier]: {
          product_name: returnedName,
          sku: isSku ? identifier : "",
          insight: insightText,
          inventory_recommendation: inventoryRec,
          objective,
          recommendation,
          best_performance: undefined,
          product_journey: productJourney,
          metrics: [],
        },
      });

      setSelectedSku(identifier);

      localStorage.setItem(
        cacheKey,
        JSON.stringify({
          product_name: returnedName,
          insight: insightText,
          inventory_recommendation: inventoryRec,
          objective,
          recommendation,
          best_performance: undefined,
          product_journey: productJourney,
          cachedAt: Date.now(),
          sku: isSku ? identifier : "",
          metrics: [],

        })
      );
    } catch (e: any) {
      console.error("Growth AI Error:", e);
      setInsightsError(e?.message || "Failed to load insights");
    } finally {
      setInsightsLoading(false);
    }
  };

  const fetchProductData = async () => {
    if (!canShowResults || isPreviewMode) return;

    setLoading(true);
    setError("");

    try {
      const countries: string[] = [globalKey, ...connectedCountries];

      const backendTimeRange =
        range === "yearly"
          ? "Yearly"
          : range === "quarterly"
            ? "Quarterly"
            : "Monthly";

      const payload: any = {
        product_name: productname,
        time_range: backendTimeRange,
        year: selectedYear,
        countries,
        home_currency: viewCurrency,
      };

      if (range === "quarterly") {
        const q = (selectedQuarter || "").match(/Q([1-4])/i)?.[1];
        if (q) payload.quarter = q;
      }

      if (range === "monthly") {
        payload.month = selectedMonth;
      }

      const res = await fetch(
        `${process.env.NEXT_PUBLIC_API_BASE_URL}/ProductwisePerformance`,
        {
          method: "POST",
          headers: {
            "Content-Type": "application/json",
            Authorization: `Bearer ${authToken ?? ""}`,
          },
          body: JSON.stringify(payload),
        }
      );

      const json: APIResponse | any = await res.json().catch(() => null);

      if (!res.ok || !json?.success) {
        const errMsg =
          (json && (json.error || json.message)) ||
          `HTTP error! status: ${res.status}`;
        throw new Error(errMsg);
      }

      setData(json as APIResponse);
    } catch (e: any) {
      console.error("API Error:", e);
      setError(e?.message || "Failed to fetch data from server");
    } finally {
      setLoading(false);
    }
  };

  useEffect(() => {
    if (embedded) return;
    if (!canShowResults) return;

    fetchProductData();
  }, [
    embedded,
    productname,
    selectedYear,
    range,
    selectedQuarter,
    selectedMonth,
    canShowResults,
    globalKey,
    profileHomeCurrency,
  ]);

  const nonEmptyCountriesFromApi = useMemo(() => {
    if (!data?.data) return [] as CountryKey[];

    const connectedSet = new Set(
      connectedCountries.map((c) => c.toLowerCase())
    );

    return (Object.entries(data.data) as [string, any][])
      .filter(([country, countryArray]) => {
        const lower = country.toLowerCase();
        const norm = normalizeCountryKey(lower);

        if (norm === "global") return false;
        if (!connectedSet.has(norm)) return false;

        const rows: MonthDatum[] = Array.isArray(countryArray)
          ? (countryArray as MonthDatum[])
          : [];

        return rows.some(
          (m) => m.net_sales !== 0 || m.quantity !== 0 || m.profit !== 0
        );
      })
      .map(([country]) => country as CountryKey);
  }, [data, connectedCountries]);

  const sortByCalendarMonth = (a: string, b: string) => {
    const idxA = months.indexOf(a.toLowerCase());
    const idxB = months.indexOf(b.toLowerCase());

    if (idxA === -1 && idxB === -1) return a.localeCompare(b);
    if (idxA === -1) return 1;
    if (idxB === -1) return -1;

    return idxA - idxB;
  };

  const activeCountryKey = useMemo(() => {
    return normalizeCountryKey((countryName || "global").toLowerCase());
  }, [countryName]);

  const isGlobalPage = activeCountryKey === "global";

  const chartDataList = useMemo(() => {
    const sourceData = isPreviewMode ? DUMMY_PRODUCTWISE_DATA.data : data?.data;

    if (!sourceData) return [null, null, null];

    const allMonthsSet = new Set<string>();
    Object.values(sourceData).forEach((countryArray: any) => {
      const monthly = Array.isArray(countryArray)
        ? (countryArray as MonthDatum[])
        : [];
      monthly.forEach((m) => allMonthsSet.add(m.month));
    });

    let labels = Array.from(allMonthsSet).sort(sortByCalendarMonth);

    // ✅ In yearly view, show only months that are actually fetched from API.
    // This will include May if May exists in API data.
    if (range === "yearly") {
      const fetchedMonthIndexes: number[] = [];

      Object.values(sourceData).forEach((countryArray: any) => {
        const monthly = Array.isArray(countryArray)
          ? (countryArray as MonthDatum[])
          : [];

        monthly.forEach((m) => {
          const idx = months.indexOf(String(m.month || "").toLowerCase());

          const hasFetchedData =
            Number(m.net_sales || 0) !== 0 ||
            Number(m.quantity || 0) !== 0 ||
            Number(m.profit || 0) !== 0;

          if (idx >= 0 && hasFetchedData) {
            fetchedMonthIndexes.push(idx);
          }
        });
      });

      let latestIdx =
        fetchedMonthIndexes.length > 0
          ? Math.max(...fetchedMonthIndexes)
          : -1;

      // fallback only if API data has no non-zero months
      if (latestIdx < 0) {
        const selectedIdx = months.indexOf(
          String(selectedMonth || "").toLowerCase()
        );

        if (selectedIdx >= 0) {
          latestIdx = selectedIdx;
        }
      }

      if (latestIdx >= 0) {
        labels = labels.filter((month) => {
          const monthIdx = months.indexOf(String(month || "").toLowerCase());
          return monthIdx >= 0 && monthIdx <= latestIdx;
        });
      }
    }

    const getMetric = (
      country: string,
      month: string,
      metric: keyof MonthDatum
    ) => {
      const resolvedKey = resolveSourceDataKey(sourceData, country);

      if (!resolvedKey) return 0;

      const monthly: MonthDatum[] = Array.isArray(sourceData[resolvedKey as CountryKey])
        ? sourceData[resolvedKey as CountryKey]
        : [];

      const found = monthly.find((m) => m.month === month);

      if (!found) return 0;
      return found[metric] ?? 0;
    };

    const makeDataset = (
      country: CountryKey,
      metric: keyof MonthDatum,
      labelSuffix: string
    ) => {
      const dataSeries = labels.map((month) =>
        getMetric(country, month, metric)
      );

      const normalized = normalizeCountryKey(country);
      const isGlobalSeries = normalized === "global";

      return {
        label: `${formatCountryLabel(normalized)} ${labelSuffix}`,
        data: dataSeries,
        borderColor: getCountryColor(normalized),
        backgroundColor: getCountryColor(normalized),
        tension: 0.1,
        pointRadius: 3,
        fill: false,
        borderDash: isGlobalSeries ? [6, 4] : [],
        borderWidth: 2,
        order: isGlobalSeries ? 99 : 0,
      };
    };

    const metrics: { metric: keyof MonthDatum; suffix: string }[] = [
      { metric: "net_sales", suffix: "Net Sales" },
      { metric: "quantity", suffix: "Quantity" },
      { metric: "profit", suffix: "Profit" },
    ];

    return metrics.map(({ metric, suffix }) => {
      let availableCountries: CountryKey[] = [];

      if (isPreviewMode) {
        availableCountries = connectedCountries;
      } else {
        availableCountries = nonEmptyCountriesFromApi;
      }

      const visibleCountries: CountryKey[] = isGlobalPage
        ? availableCountries.filter((c) => selectedCountries[c] ?? true)
        : availableCountries.filter(
          (c) => normalizeCountryKey(c) === activeCountryKey
        );
      const datasets = visibleCountries.map((country) =>
        makeDataset(country, metric, suffix)
      );

      return { labels, datasets };
    });
  }, [
    data,
    nonEmptyCountriesFromApi,
    selectedCountries,
    isPreviewMode,
    connectedCountries,
    activeCountryKey,
    isGlobalPage,
    range,
    selectedMonth,
    selectedYear,
  ]);

  const formatAxisMonth = (monthName: string) => {
    if (!monthName) return "";

    const fullNames = [
      "january",
      "february",
      "march",
      "april",
      "may",
      "june",
      "july",
      "august",
      "september",
      "october",
      "november",
      "december",
    ];

    const abbrs = [
      "Jan",
      "Feb",
      "Mar",
      "Apr",
      "May",
      "Jun",
      "Jul",
      "Aug",
      "Sep",
      "Oct",
      "Nov",
      "Dec",
    ];

    const lower = monthName.toLowerCase();
    let idx = fullNames.indexOf(lower);

    if (idx === -1) {
      idx = fullNames.findIndex((full) =>
        lower.startsWith(full.slice(0, 3))
      );
    }

    return idx >= 0 ? abbrs[idx] : monthName.slice(0, 3);
  };

  const yAxisLabel = "Units (in nos.)";

  const chartOptions = useMemo(
    () => ({
      responsive: true,
      maintainAspectRatio: false,
      plugins: {
        legend: { display: false },
        tooltip: {
          callbacks: {
            label: (context: any) => {
              const value = context.parsed.y as number;
              const datasetLabel = context.dataset.label as string;
              const metricPart = (
                datasetLabel
                  .split(" ")
                  .slice(1)
                  .join(" ") || ""
              ).toLowerCase();

              if (
                metricPart.includes("quantity") ||
                metricPart.includes("units")
              ) {
                return `${datasetLabel}: ${value.toLocaleString()}`;
              }

              if (isPreviewMode) {
                return `${datasetLabel}: ${value.toLocaleString()}`;
              }
              return `${datasetLabel}: ${formatHomeAmount(value)}`;
            },
          },
        },
      },
      scales: {
        x: {
          title: { display: false, text: "Month" },
          ticks: {
            callback: function (val: any) {
              // @ts-expect-error Chart.js typing
              const rawLabel = this.getLabelForValue(val) as string;
              return formatAxisMonth(rawLabel);
            },
          },
          grid: {
            display: false,
            drawBorder: false,
          },
        },
        y: {
          title: { display: true, text: yAxisLabel },
          suggestedMin: 0,
          grace: "10%",
          ticks: { padding: 0 },
        },
      },
    }),
    [formatHomeAmount, yAxisLabel, selectedYear, isPreviewMode]
  );

  const yearShort =
    selectedYear === "" ? "" : selectedYear.toString().slice(-2);

  const getTitle = () => {
    if (range === "yearly") return `${selectedYear}`;
    if (range === "quarterly") return `${selectedQuarter}'${yearShort}`;
    return selectedMonth ? `${cap(selectedMonth)}'${yearShort}` : `Year'${yearShort}`;
  };

  const getHeadingPeriod = () => {
    if (range === "yearly") return `${selectedYear}`;
    if (range === "quarterly") return `${selectedQuarter}'${yearShort}`;
    if (range === "monthly" && selectedMonth) {
      return `${cap(selectedMonth)}'${yearShort}`;
    }
    return "";
  };

  const getQuarterComparisonPeriod = () => {
    const quarterMatch = String(selectedQuarter || "").match(/Q([1-4])/i);
    const currentYear = Number(selectedYear);

    if (!quarterMatch || selectedYear === "" || !Number.isInteger(currentYear)) {
      return getHeadingPeriod();
    }

    const currentQuarter = Number(quarterMatch[1]);
    const previousQuarter = currentQuarter === 1 ? 4 : currentQuarter - 1;
    const previousYear = currentQuarter === 1 ? currentYear - 1 : currentYear;
    const formatQuarter = (quarter: number, year: number) =>
      `Q${quarter}'${String(year).slice(-2)}`;

    return `${formatQuarter(currentQuarter, currentYear)} vs ${formatQuarter(previousQuarter, previousYear)}`;
  };

  useEffect(() => {
    if (!isPreviewMode) return;
    setData(DUMMY_PRODUCTWISE_DATA);
    setError("");
    setLoading(false);
  }, [isPreviewMode]);

  const cards = useMemo(() => {
    const sourceData = isPreviewMode ? DUMMY_PRODUCTWISE_DATA.data : data?.data;

    if (!sourceData) return [];

    const connectedSet = new Set(
      connectedCountries.map((c) => c.toLowerCase())
    );

    return Object.entries(sourceData)
      .filter(([country, rawArray]) => {
        const norm = normalizeCountryKey(country);
        const rows = Array.isArray(rawArray) ? rawArray : [];

        const hasData = rows.some(
          (m: MonthDatum) =>
            m.net_sales !== 0 || m.quantity !== 0 || m.profit !== 0
        );

        // ✅ Show GLOBAL card only on global page
        if (norm === "global") {
          return isGlobalPage && hasData;
        }

        // ✅ Preview: only show connected countries with data
        if (isPreviewMode) {
          return connectedSet.has(norm) && hasData;
        }

        // ✅ Normal: show connected country cards like UK / US / CA
        return connectedSet.has(norm);
      })
      .map(([country, rawArray]) => {
        const backendKey = country.toLowerCase();
        const normKey = normalizeCountryKey(backendKey);

        const monthly: MonthDatum[] = Array.isArray(rawArray)
          ? (rawArray as MonthDatum[])
          : [];

        const totalSales = monthly.reduce((s, m) => s + m.net_sales, 0);
        const totalProfit = monthly.reduce((s, m) => s + m.profit, 0);
        const totalUnits = monthly.reduce((s, m) => s + m.quantity, 0);

        const gross_margin_avg =
          totalSales > 0 ? (totalProfit / totalSales) * 100 : 0;

        const monthsWithSales = monthly.filter((m) => m.net_sales > 0);
        const avgSales =
          monthsWithSales.length > 0 ? totalSales / monthsWithSales.length : 0;

        const avgSellingPrice = totalUnits > 0 ? totalSales / totalUnits : 0;

        const maxSalesMonth =
          monthly.length > 0
            ? monthly.reduce((max, m) =>
              m.net_sales > max.net_sales ? m : max
            )
            : { month: "", net_sales: 0, quantity: 0, profit: 0 };

        const maxUnitsMonth =
          monthly.length > 0
            ? monthly.reduce((max, m) =>
              m.quantity > max.quantity ? m : max
            )
            : { month: "", net_sales: 0, quantity: 0, profit: 0 };

        const maxProfitMonth =
          monthly.length > 0
            ? monthly.reduce((max, m) =>
              m.profit > max.profit ? m : max
            )
            : { month: "", net_sales: 0, quantity: 0, profit: 0 };

        const isConnected =
          normKey === "global" || connectedSet.has(normKey);

        return {
          country: backendKey,
          stats: {
            totalSales,
            totalProfit,
            totalUnits,
            gross_margin_avg,
            avgSales,
            avgSellingPrice,
            maxSalesMonth,
            maxUnitsMonth,
            maxProfitMonth,
          },
          isConnected,
        };
      });
  }, [
    data,
    connectedCountries,
    isPreviewMode,
    isGlobalPage,
  ]);

  useEffect(() => {
    if (!selectedSku) return;

    // Never call ProductSummaryAI before user data has been fetched.
    if (isPreviewMode) {
      setSummaryLoading(false);
      setSummaryError(null);
      setPerformanceSummary(DUMMY_PERFORMANCE_SUMMARY);
      return;
    }

    const insightData = skuInsights[selectedSku];

    const productName =
      insightData?.product_name ||
      productname ||
      selectedSku;

    if (!productName) return;

    const ac = new AbortController();

    const loadSummary = async () => {
      try {
        setSummaryLoading(true);
        setSummaryError(null);
        setPerformanceSummary("");

        const countryForApi = (
          platformCountryName ||
          countryName ||
          countryNameProp ||
          "global"
        )
          .trim()
          .toLowerCase();

        const summary = await fetchProductPerformanceSummary({
          productName,
          country: countryForApi,
          homeCurrency: viewCurrency,
          signal: ac.signal,
        });

        setPerformanceSummary(summary);
      } catch (e: any) {
        if (e?.name === "AbortError") return;

        console.error("ProductPerformanceSummary Error:", e);

        setSummaryError(
          e?.message || "Failed to load performance summary"
        );
      } finally {
        setSummaryLoading(false);
      }
    };

    loadSummary();

    return () => ac.abort();
  }, [
    selectedSku,
    skuInsights[selectedSku || ""],
    productname,
    platformCountryName,
    countryName,
    countryNameProp,
    viewCurrency,
    isPreviewMode,
  ]);

  const orderedCards = useMemo(() => {
    if (!cards.length) return [];
    const globals = cards.filter((c) => c.country.startsWith("global"));
    const others = cards.filter((c) => !c.country.startsWith("global"));
    return [...globals, ...others];
  }, [cards]);

  const visibleCountryCards = useMemo(() => {
    if (isGlobalPage) return orderedCards;

    return orderedCards.filter(
      (card) => normalizeCountryKey(card.country) === activeCountryKey
    );
  }, [orderedCards, activeCountryKey, isGlobalPage]);

  const exportCurrencySymbol = useMemo(
    () => currencySymbolFromCode(homeCurrency),
    [homeCurrency]
  );

  const exportTitleCountry = useMemo(() => {
    const c = (platformCountryName || "global").toLowerCase();
    if (c === "uk") return "UK";
    if (c === "us") return "US";
    if (c === "ca") return "CA";
    return "Global";
  }, [platformCountryName]);

  const exportCountryCards = useMemo(() => {
    return visibleCountryCards.map((card) => {
      const norm = normalizeCountryKey(card.country);
      return {
        countryKey: card.country,
        countryLabel: formatCountryLabel(norm).toUpperCase(),
        totalSales: card.stats.totalSales,
        totalUnits: card.stats.totalUnits,
        totalProfit: card.stats.totalProfit,
        avgMonthlySales: card.stats.avgSales,
        avgSellingPrice: card.stats.avgSellingPrice,
        cm1ProfitPct: card.stats.gross_margin_avg,
        bestSalesMonth: card.stats.maxSalesMonth?.month || "",
        bestSalesValue: card.stats.maxSalesMonth?.net_sales ?? 0,
        bestUnitsMonth: card.stats.maxUnitsMonth?.month || "",
        bestUnitsValue: card.stats.maxUnitsMonth?.quantity ?? 0,
        bestProfitMonth: card.stats.maxProfitMonth?.month || "",
        bestProfitValue: card.stats.maxProfitMonth?.profit ?? 0,
      };
    });
  }, [visibleCountryCards]);

  const isMultiCountry = visibleCountryCards.length > 1;
  const isInsightContentLoading = insightsLoading || sharedInsightLoading;

  return (
    <div className="w-full space-y-4">
      {insightsError && (
        <div className="rounded-lg border border-red-100 bg-red-50 px-3 py-2 text-sm text-red-700">
          {insightsError}
        </div>
      )}

      {isInsightContentLoading && (
        <div className="flex min-h-[260px] items-center justify-center rounded-xl border border-slate-200 bg-white p-6">
          <Loader fullscreen={false} transparent />
        </div>
      )}

      {!isInsightContentLoading && renderInlineAiInsightSection()}

      {!isInsightContentLoading && !selectedSku && !sharedInsightData?.blocks?.length && (
        <div className="rounded-xl border border-slate-200 bg-white p-6 text-sm text-charcoal-500">
          No SKU-wise insight data available for this period.
        </div>
      )}
    </div>
  );
};

export default ProductwisePerformance;
