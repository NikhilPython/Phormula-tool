'use client';

import { useCallback, useEffect, useState } from 'react';

type SkuStatusRow = {
  product_name?: string;
  product_status?: string;
  product_status_uk?: string;
  product_status_us?: string;
  product_status_canada?: string;
  country?: string;
  sku?: string;
};

const normalize = (value: unknown) => String(value ?? '').trim().toLowerCase();
const isDiscontinuedStatus = (value: unknown) => {
  const status = normalize(value);
  return status === 'discontinued' || status === 'discontinuous';
};

export default function useSkuProductStatus(countryName: string, enabled = true) {
  const [rows, setRows] = useState<SkuStatusRow[]>([]);

  useEffect(() => {
    if (!enabled || typeof window === 'undefined') return;

    const token = localStorage.getItem('jwtToken');
    if (!token) return;

    let ignore = false;

    const fetchStatusRows = async () => {
      try {
        const response = await fetch(`${process.env.NEXT_PUBLIC_API_BASE_URL}/skuprice`, {
          headers: { Authorization: `Bearer ${token}` },
          cache: 'no-store',
        });
        if (!response.ok) return;

        const data = await response.json();
        if (!ignore && Array.isArray(data)) setRows(data);
      } catch {
        // Status lookup is cosmetic; keep the page usable if it is unavailable.
      }
    };

    void fetchStatusRows();
    return () => {
      ignore = true;
    };
  }, [enabled]);

  return useCallback((row: Record<string, unknown>) => {
    const rowName = normalize(row?.['Product Name'] ?? row?.product_name ?? row?.product);
    const rowSku = normalize(row?.SKU ?? row?.sku);
    const rowCountry = normalize(row?.country ?? countryName);
    const match = rows.find((statusRow) => {
      const nameMatches = rowName && normalize(statusRow.product_name) === rowName;
      const skuMatches = rowSku && normalize(statusRow.sku) === rowSku;
      if (!nameMatches && !skuMatches) return false;

      const statusCountry = normalize(statusRow.country);
      const marketStatus = rowCountry === 'uk'
        ? statusRow.product_status_uk
        : rowCountry === 'us'
          ? statusRow.product_status_us
          : rowCountry === 'canada'
            ? statusRow.product_status_canada
            : undefined;
      return !statusCountry || rowCountry === 'global' || statusCountry === rowCountry || Boolean(marketStatus);
    });

    if (isDiscontinuedStatus(row?.product_status) || isDiscontinuedStatus(row?.['Product Status'])) {
      return true;
    }
    if (!match) return false;

    if (rowCountry === 'global') {
      return [
        match.product_status,
        match.product_status_uk,
        match.product_status_us,
        match.product_status_canada,
      ].some(isDiscontinuedStatus);
    }

    const countryStatus = rowCountry === 'uk'
      ? match.product_status_uk
      : rowCountry === 'us'
        ? match.product_status_us
        : rowCountry === 'canada'
          ? match.product_status_canada
          : undefined;

    return isDiscontinuedStatus(countryStatus ?? match.product_status);
  }, [rows, countryName]);
}
