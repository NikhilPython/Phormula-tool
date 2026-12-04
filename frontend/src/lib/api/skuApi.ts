// src/lib/api/skuApi.ts
import { baseApi } from "./baseApi";

export type UploadSkuMultiCountryReq = {
  file: File;
};

export type UploadSkuMultiCountryRes = {
  success?: boolean;
  message?: string;
  sync_result?: unknown;
  sku_updated_at?: string | null;
};

export type SkuSheetRow = {
  id?: number | string;
  s_no?: number | null;
  last_upload_sku_file?: string | null;
  product_name?: string | null;
  product_barcode_uk?: string | null;
  product_barcode_us?: string | null;
  asin_uk?: string | null;
  asin_us?: string | null;
  asin_canada?: string | null;
  sku_uk?: string | null;
  sku_us?: string | null;
  sku_canada?: string | null;
  landing_cost?: number | null;
  currency?: string | null;
  local_stock_uk?: number | null;
  local_stock_us?: number | null;
  product_status_uk?: "Active" | "Discontinued" | null;
  product_status_us?: "Active" | "Discontinued" | null;
  product_status_canada?: "Active" | "Discontinued" | null;
  needs_details?: boolean;
};

export type CurrentSkuSheetRes = {
  success: boolean;
  rows: SkuSheetRow[];
};

export const skuApi = baseApi.injectEndpoints({
  endpoints: (build) => ({
    uploadSkuMultiCountry: build.mutation<
      UploadSkuMultiCountryRes,
      UploadSkuMultiCountryReq
    >({
      query: ({ file }) => {
        const fd = new FormData();
        fd.append("file", file);

        return {
          url: "/multiCountry",
          method: "POST",
          body: fd,
          // DO NOT set Content-Type for FormData; the browser adds the boundary.
        };
      },
      invalidatesTags: ["Uploads"],
    }),

    getCurrentSkuSheet: build.query<CurrentSkuSheetRes, boolean | void>({
      query: (includeDetected) => ({
        url: "/multiCountry/current",
        method: "GET",
        params: includeDetected ? { include_detected: "true" } : undefined,
      }),
      providesTags: ["Uploads"],
    }),
    downloadCurrentSkuSheet: build.mutation<Blob, void>({
      query: () => ({
        url: "/multiCountry/current/download",
        method: "GET",
        responseHandler: (response) => response.blob(),
      }),
    }),
  }),
});

export const {
  useUploadSkuMultiCountryMutation,
  useLazyGetCurrentSkuSheetQuery,
  useDownloadCurrentSkuSheetMutation,
} = skuApi;
