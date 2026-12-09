import * as XLSX from "xlsx-js-style";

export type PnlExcelSummaryRow = { label: string; value: number | string; indent?: number; bold?: boolean };

export type PnlProductwiseExportParams = {
  filename: string;
  titleLine: string;
  countryName: string;
  titleCountry: string;
  platformLabel?: string;
  periodLabel: string;
  companyName: string;
  brandName: string;
  homeCurrencyCode?: string;
  isUsLayout?: boolean;
  columnOrder?: string[];
  headerGroups?: Record<string, string | null>;
  dataRows: Record<string, unknown>[];
  summaryRows?: PnlExcelSummaryRow[];
};

type ColumnMeta = { group?: string; subHeader?: string; sign?: "(+)" | "(-)" };

const columnMeta: Record<string, ColumnMeta> = {
  "S.No": { subHeader: "S.No" },
  "Sno.": { subHeader: "Sno." },
  "Product Name": { subHeader: "Product Name" },
  SKU: { group: "Units", subHeader: "SKU" },
  "Units Sold": { group: "Units", subHeader: "Units Sold", sign: "(+)" },
  Return: { group: "Units", subHeader: "Return", sign: "(-)" },
  "Total Units": { group: "Net Units Sold", subHeader: "Total", sign: "(+)" },
  "Net Units Sold": { group: "Units", subHeader: "Net Units Sold", sign: "(+)" },
  ASP: { subHeader: "ASP" },
  "Gross Sales": { group: "Sales", subHeader: "Gross Sales", sign: "(+)" },
  "Sales - Refund": { group: "Sales", subHeader: "Sales - Refund", sign: "(-)" },
  "Taxes and Credits": { group: "Net Sales", subHeader: "Taxes and Credits", sign: "(-)" },
  "Net Sales": { group: "Sales", subHeader: "Net Sales", sign: "(+)" },
  Promotions: { group: "Sales", subHeader: "Promotions", sign: "(-)" },
  "Promotions %": { subHeader: "Promotions %" },
  COGS: { subHeader: "COGS", sign: "(-)" },
  "Selling Fees": { group: "Amazon Fees", subHeader: "Selling Fees", sign: "(-)" },
  "FBA Fees": { group: "Amazon Fees", subHeader: "FBA Fees", sign: "(-)" },
  "Total Fees": { group: "Amazon Fees", subHeader: "Total Fees", sign: "(-)" },
  "Marketplace Fees": { group: "Marketplace Fees", subHeader: "Total", sign: "(-)" },
  "Net Taxes": { group: "Other Transactions", subHeader: "Net Taxes", sign: "(-)" },
  "Net Credits": { group: "Other Transactions", subHeader: "Net Credits", sign: "(+)" },
  "Misc. Transactions": { group: "Other Transactions", subHeader: "Misc. Transactions", sign: "(+)" },
  "Other Transactions": { group: "Other Transactions", subHeader: "Total", sign: "(+)" },
  "CM1 Profit Per Unit": { group: "CM1 Profit", subHeader: "Per Unit" },
  "CM1 Profit %": { group: "CM1 Profit", subHeader: "%" },
  "CM1 Profit": { group: "CM1 Profit", subHeader: "Total" },
  "Sponsored Product": { group: "Ads Spend", subHeader: "Sponsored Product", sign: "(-)" },
  "Sponsored Display": { group: "Ads Spend", subHeader: "Sponsored Display", sign: "(-)" },
  "Ads Spend": { group: "Ads Spend", subHeader: "Total", sign: "(-)" },
  "ACOS %": { subHeader: "ACoS %" },
  "CM2 Profit Per Unit": { group: "CM2 Profit", subHeader: "Per Unit" },
  "CM2 Profit %": { group: "CM2 Profit", subHeader: "%" },
  "CM2 Profit": { group: "CM2 Profit", subHeader: "Total" },
};

const safeSheetName = (name: string) => name.replace(/[:\\/?*\[\]]/g, " ").replace(/\s+/g, " ").slice(0, 31).trim() || "Sheet1";
const isNumber = (value: unknown): value is number => typeof value === "number" && Number.isFinite(value);
const looseNumber = (value: unknown): number | null => {
  if (value === null || value === undefined || value === "") return null;
  if (typeof value === "number") return Number.isFinite(value) ? value : null;
  const parsed = Number(String(value).trim().replace(/,/g, "").replace(/%/g, ""));
  return Number.isFinite(parsed) ? parsed : null;
};

function currencySymbol(countryName: string, currencyCode?: string) {
  const country = countryName.toLowerCase();
  const code = country === "uk" ? "GBP" : country === "us" ? "USD" : country === "ca" ? "CAD" : currencyCode ?? "";
  return ({ USD: "$", GBP: "£", EUR: "€", CAD: "C$", AUD: "A$", INR: "₹", AED: "د.إ", SAR: "﷼" } as Record<string, string>)[code.toUpperCase()] ?? code;
}

/** Builds the same grouped-header workbook and data rows as DashboardClient's web exporter. */
export function buildPnlProductwiseMtdWorkbook(params: PnlProductwiseExportParams) {
  const {
    filename, titleLine, countryName, titleCountry, platformLabel = "Phormula", periodLabel,
    companyName, brandName, homeCurrencyCode, isUsLayout = true, columnOrder, headerGroups, dataRows, summaryRows,
  } = params;
  if (!dataRows.length) throw new Error("No P&L product data is available to export.");

  const availableHeaders = Object.keys(dataRows[0] ?? {});
  const headers = columnOrder?.length ? columnOrder.filter((header) => availableHeaders.includes(header)) : availableHeaders;
  const headerCount = Math.max(headers.length, 1);
  const groupFor = (header: string) => headerGroups && Object.prototype.hasOwnProperty.call(headerGroups, header)
    ? headerGroups[header] || undefined
    : (header === "SKU" && !isUsLayout ? undefined : columnMeta[header]?.group);
  const groupHeader = headers.map((header) => groupFor(header) || columnMeta[header]?.subHeader || header);
  const subHeader = headers.map((header) => groupFor(header) ? columnMeta[header]?.subHeader || header : "");
  const signRow = headers.map((header) => columnMeta[header]?.sign || "");
  const topRows = [
    [titleLine],
    [`Company Name : ${companyName || ""}`],
    [`Brand Name : ${brandName || ""}`],
    [`Country : ${titleCountry}`],
    [`Platform : ${platformLabel}`],
    [`Currency : ${currencySymbol(countryName, homeCurrencyCode)}`],
    [`Period : ${periodLabel}`],
    [],
  ].map((row) => [...row, ...new Array(Math.max(headerCount - row.length, 0)).fill("")]);
  const groupIndex = topRows.length;
  const subIndex = groupIndex + 1;
  const signIndex = groupIndex + 2;
  const firstDataIndex = groupIndex + 3;
  const bodyRows = dataRows.map((row) => headers.map((header) => row[header] ?? ""));
  const productNameColumn = Math.max(headers.indexOf("Product Name"), 0);
  const cm2Column = headers.indexOf("CM2 Profit");
  const cm1Column = headers.indexOf("CM1 Profit");
  const summaryValueColumn = cm2Column >= 0 ? cm2Column : cm1Column >= 0 ? cm1Column : Math.min(1, headerCount - 1);
  const percentageLabels = new Set(["CM2 Margins", "CM2 Profit %", "TACoS (Total Advertising Cost of Sale)", "Reimbursement vs CM2 Margins", "Reimbursement vs Sales"]);
  const percentSummaryRows: number[] = [];
  const boldSummaryRows: number[] = [];
  const summaryAoa: unknown[][] = [];
  if (summaryRows?.length) {
    summaryAoa.push(new Array(headerCount).fill(""));
    summaryRows.forEach((item) => {
      const row = new Array(headerCount).fill("");
      const label = String(item.label ?? "").trim();
      const baseLabel = label.replace(/\s*\(\+\)\s*$/i, "").replace(/\s*\(-\)\s*$/i, "").trim();
      const value = looseNumber(item.value);
      const isPercent = percentageLabels.has(baseLabel) || /%/.test(baseLabel);
      row[productNameColumn] = `${"  ".repeat(Math.max(0, item.indent ?? 0))}${label}`;
      row[summaryValueColumn] = value === null ? (String(item.value ?? "") === "-" ? "-" : "") : isPercent ? (value > 1 ? value / 100 : value) : value;
      summaryAoa.push(row);
      const sheetRow = firstDataIndex + bodyRows.length + summaryAoa.length - 1;
      if (isPercent) percentSummaryRows.push(sheetRow);
      if (item.bold) boldSummaryRows.push(sheetRow);
    });
  }
  const sheetRows = [...topRows, groupHeader, subHeader, signRow, ...bodyRows, ...summaryAoa];
  const ws = XLSX.utils.aoa_to_sheet(sheetRows);
  const merges: XLSX.Range[] = [];
  for (let col = 0; col < headers.length;) {
    const group = groupFor(headers[col]);
    if (!group) {
      merges.push({ s: { r: groupIndex, c: col }, e: { r: subIndex, c: col } });
      col += 1;
      continue;
    }
    let end = col;
    while (end + 1 < headers.length && groupFor(headers[end + 1]) === group) end += 1;
    if (end > col) merges.push({ s: { r: groupIndex, c: col }, e: { r: groupIndex, c: end } });
    col = end + 1;
  }
  ws["!merges"] = [...(ws["!merges"] || []), ...merges];
  ws["!freeze"] = { xSplit: 0, ySplit: firstDataIndex };
  ws["!cols"] = headers.map((header) => ({ wch: Math.min(Math.max(header.length + 2, 12), 48) }));
  for (const [rowIndex, fontSize, rowHeight] of [[groupIndex, 11, 28], [subIndex, 10, 34], [signIndex, 10, 22]] as const) {
    ws["!rows"] = ws["!rows"] || [];
    ws["!rows"][rowIndex] = { hpt: rowHeight };
    for (let col = 0; col < headerCount; col += 1) {
      const address = XLSX.utils.encode_cell({ r: rowIndex, c: col });
      if (!ws[address]) continue;
      ws[address].s = {
        ...(ws[address].s || {}),
        font: { bold: true, sz: fontSize, color: { rgb: "000000" } },
        fill: { fgColor: { rgb: "FFFFFF" } },
        alignment: { horizontal: "center", vertical: "center", wrapText: true },
      };
    }
  }
  for (const rowIndex of [0, 1, 2]) {
    const address = XLSX.utils.encode_cell({ r: rowIndex, c: 0 });
    if (ws[address]) ws[address].s = { font: { bold: false, sz: 11 }, alignment: { horizontal: "left", vertical: "center" } };
  }
  const lastBodyRow = firstDataIndex + bodyRows.length - 1;
  for (let col = 0; col < headerCount; col += 1) {
    const address = XLSX.utils.encode_cell({ r: lastBodyRow, c: col });
    if (ws[address]) ws[address].s = { ...(ws[address].s || {}), font: { bold: true, sz: 11 } };
  }
  const unitColumns = new Set(["Units Sold", "Return", "Total Units", "Net Units Sold", "Sno.", "S.No"].map((header) => headers.indexOf(header)).filter((index) => index >= 0));
  const percentColumns = new Set(["ACOS %", "Promotions %", "CM1 Profit %", "CM2 Profit %"].map((header) => headers.indexOf(header)).filter((index) => index >= 0));
  const range = XLSX.utils.decode_range(ws["!ref"] || "A1:A1");
  for (let row = firstDataIndex; row <= range.e.r; row += 1) {
    for (let col = 0; col < headerCount; col += 1) {
      const address = XLSX.utils.encode_cell({ r: row, c: col });
      const cell = ws[address];
      if (!cell || !isNumber(cell.v)) continue;
      cell.z = unitColumns.has(col) ? "#,##0" : percentColumns.has(col) && row <= lastBodyRow ? '0.00"%"' : "#,##0.00";
    }
  }
  const border = {
    top: { style: "thin", color: { rgb: "000000" } }, bottom: { style: "thin", color: { rgb: "000000" } },
    left: { style: "thin", color: { rgb: "000000" } }, right: { style: "thin", color: { rgb: "000000" } },
  };
  for (let row = groupIndex; row <= lastBodyRow; row += 1) {
    for (let col = 0; col < headerCount; col += 1) {
      const address = XLSX.utils.encode_cell({ r: row, c: col });
      if (!ws[address]) ws[address] = { t: "s", v: "" };
      ws[address].s = { ...(ws[address].s || {}), border };
    }
  }
  for (const row of boldSummaryRows) for (let col = 0; col < headerCount; col += 1) {
    const address = XLSX.utils.encode_cell({ r: row, c: col });
    if (ws[address]) ws[address].s = { ...(ws[address].s || {}), font: { ...(ws[address].s?.font || {}), bold: true, sz: 11 } };
  }
  for (const row of percentSummaryRows) {
    const address = XLSX.utils.encode_cell({ r: row, c: summaryValueColumn });
    if (ws[address] && isNumber(ws[address].v)) ws[address].z = "0.00%";
  }
  const workbook = XLSX.utils.book_new();
  XLSX.utils.book_append_sheet(workbook, ws, safeSheetName("P&L Productwise MTD"));
  const base64 = XLSX.write(workbook, { bookType: "xlsx", type: "base64", compression: true });
  return { filename, base64 };
}
