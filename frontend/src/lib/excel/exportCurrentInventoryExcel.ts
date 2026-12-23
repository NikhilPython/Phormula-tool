import * as XLSX from "xlsx-js-style";
import ExcelJS from "exceljs";
import { saveAs } from "file-saver";
import { reconcileFbaAmounts } from "../fbaReconciliation";

/* =========================
   Currency helpers
========================= */
const countryToCurrencyCode = (country: string) => {
  const c = (country || "").toLowerCase();
  if (c === "uk") return "GBP";
  if (c === "us") return "USD";
  if (c === "ca") return "CAD";
  if (c === "eu") return "EUR";
  return "";
};

const currencyCodeToSymbol = (code: string) => {
  const c = (code || "").toUpperCase();
  if (c === "USD") return "$";
  if (c === "GBP") return "£";
  if (c === "EUR") return "€";
  if (c === "CAD") return "C$";
  if (c === "AUD") return "A$";
  if (c === "INR") return "₹";
  if (c === "AED") return "د.إ";
  if (c === "SAR") return "﷼";
  return c || "";
};

const getCurrencySymbol = ({
  countryName,
  homeCurrencyCode,
}: {
  countryName: string;
  homeCurrencyCode?: string;
}) => {
  const isGlobal = (countryName || "").toLowerCase() === "global";
  const countryCode = countryToCurrencyCode(countryName);
  const codeToUse = isGlobal ? homeCurrencyCode : countryCode || homeCurrencyCode;
  return currencyCodeToSymbol(codeToUse || "");
};

/* =========================
   Top header block helpers
========================= */
const buildTopAoA = ({
  headerCount,
  title,
  companyName,
  brandName,
  anchorCol1Based,
  extraLines = [],
}: {
  headerCount: number;
  title: string;
  companyName: string;
  brandName: string;
  anchorCol1Based: number;
  extraLines?: string[];
}) => {
  const aoa: any[][] = [];

  // Row 1: Title in A1 only (no merge, no bold)
  const titleRow = new Array(headerCount).fill("");
  titleRow[0] = title || "";
  aoa.push(titleRow);

  // Keep the company and brand with the rest of the left-side metadata.
  const companyRow = new Array(headerCount).fill("");
  companyRow[0] = `Company Name : ${companyName || ""}`;
  aoa.push(companyRow);

  const brandRow = new Array(headerCount).fill("");
  brandRow[0] = `Brand Name : ${brandName || ""}`;
  aoa.push(brandRow);

  for (const line of extraLines) {
    const r = new Array(headerCount).fill("");
    r[0] = line;
    aoa.push(r);
  }

  // blank row
  aoa.push(new Array(headerCount).fill(""));
  return aoa;
};

const applyTopStyles = (
  ws: XLSX.WorkSheet,
  headerCount: number,
  _anchorCol1Based: number
) => {
  // Title same look as other header text (not bold)
  const a1 = XLSX.utils.encode_cell({ r: 0, c: 0 });
  if (ws[a1]) {
    ws[a1].s = {
      font: { bold: false, sz: 11 },
      alignment: { horizontal: "left", vertical: "center" },
    };
  }

  // Rows 2-3: company and brand, matching the other left-side details.
  for (const rowIndex of [1, 2]) {
    const addr = XLSX.utils.encode_cell({ r: rowIndex, c: 0 });
    if (!ws[addr]) continue;
    ws[addr].s = {
      font: { bold: false, sz: 11 },
      alignment: { horizontal: "left", vertical: "center" },
    };
  }

  ws["!rows"] = ws["!rows"] || [];
  ws["!rows"][0] = { hpt: 18 };
  ws["!rows"][1] = { hpt: 18 };
  ws["!rows"][2] = { hpt: 18 };
};

/* =========================
   Shared helpers
========================= */
const safeSheetName = (name: string) => {
  const n = (name || "Sheet1").trim();
  // Excel limits: 31 chars, cannot contain : \ / ? * [ ]
  return (
    n
      .replace(/[:\\/?*\[\]]/g, " ")
      .replace(/\s+/g, " ")
      .slice(0, 31)
      .trim() || "Sheet1"
  );
};

// -------------------------
// Number / percent helpers
// -------------------------
const isNumber = (v: any) => typeof v === "number" && isFinite(v);

const toNumberLoose = (v: any): number | null => {
  if (v === null || v === undefined || v === "") return null;
  if (typeof v === "number" && isFinite(v)) return v;

  const s = String(v).trim().replace(/,/g, "").replace(/%/g, "");
  const n = Number(s);
  return isFinite(n) ? n : null;
};

const INVENTORY_AGEING_HEADERS = [
  "Inventory 0-90 Days",
  "Inventory 91-180 Days",
  "Inventory 181-270 Days",
  "Inventory 271-365 Days",
  "Inventory 365+ Days",
];

const isZeroOnlyAgeingColumn = (
  rows: Record<string, any>[],
  header: string
) => {
  if (!INVENTORY_AGEING_HEADERS.includes(header)) return false;

  return (rows || []).every((row) => {
    const n = toNumberLoose(row?.[header]);
    return !n;
  });
};

// Decide if a summary label should be treated as a percentage
const isPercentLabel = (label: string) => {
  const s = (label || "").toLowerCase();
  return (
    s.includes("%") ||
    s.includes("margin") ||
    s.includes("tacos") ||
    s.includes("rate") ||
    s.includes("ratio") ||
    s.includes(" vs ")
  );
};

/* =========================
   Main export
========================= */
export function exportCurrentInventoryExcel(params: {
  filename: string;
  titleLine: string;

  countryName: string;
  titleCountry: string;
  platformLabel?: string;

  periodLabel: string;
  companyName: string;
  brandName: string;

  pieImageBase64?: string | null;
  homeCurrencyCode?: string;
  dataRows: Record<string, any>[];
}) {
  const {
    filename,
    titleLine = "",
    countryName = "",
    titleCountry = "",
    platformLabel = "Phormula",
    periodLabel = "",
    companyName = "",
    brandName = "",
    homeCurrencyCode,
    dataRows,
  } = params;

  if (!dataRows?.length) return;

const preferredHeaders = [
  "S.No.",
  "Product Name",
  "SKU",
  "MTD Sales",
  "Sales Last 30 Days",
  "Sales Rank",
  "Current Inventory",
  "Inventory 0-90 Days",
  "Inventory 91-180 Days",
  "Inventory 181-270 Days",
  "Inventory 271-365 Days",
  "Inventory 365+ Days",
  "Estimated Storage Cost",
  "Inventory Coverage Ratio",
  "Inventory Alerts",
];
const sourceHeaders = Object.keys(dataRows[0] || {});
const headers = preferredHeaders.filter((h) => sourceHeaders.includes(h));
const headerCount = headers.length || 1;

const hiddenAgeingHeaders = new Set(
  headers.filter((h) => isZeroOnlyAgeingColumn(dataRows, h))
);

  if (!headers.length) return;

  const ANCHOR_COL_1_BASED = headerCount;

  const tableBorder = {
  top: { style: "thin", color: { rgb: "000000" } },
  bottom: { style: "thin", color: { rgb: "000000" } },
  left: { style: "thin", color: { rgb: "000000" } },
  right: { style: "thin", color: { rgb: "000000" } },
};

  const currencySymbol = getCurrencySymbol({ countryName, homeCurrencyCode });

  const topExtraLines = [
    `Country : ${titleCountry}`,
    `Platform : ${platformLabel}`,
    `Currency : ${currencySymbol}`,
    `Period : ${periodLabel}`,
  ];

  const topAoA = buildTopAoA({
    headerCount,
    title: titleLine,
    companyName,
    brandName,
    anchorCol1Based: ANCHOR_COL_1_BASED,
    extraLines: topExtraLines,
  });

  const headerRowIndex = topAoA.length;

  const bodyAoA = dataRows.map((row, index) =>
    headers.map((h) => {
      if (h === "S.No.") {
        return row[h] ?? index + 1;
      }
      return row[h] ?? "";
    })
  );

  const sheetAoA = [...topAoA, headers, ...bodyAoA];
  const ws = XLSX.utils.aoa_to_sheet(sheetAoA);

  ws["!freeze"] = { xSplit: 0, ySplit: headerRowIndex + 1 };

ws["!cols"] = headers.map((h) => {
  const hidden = hiddenAgeingHeaders.has(h);

  if (h === "S.No.") return { wch: 8, hidden };
  if (h === "Product Name") return { wch: 24, hidden };
  if (h === "SKU") return { wch: 18, hidden };
  if (h === "MTD Sales") return { wch: 14, hidden };
  if (h === "Sales Last 30 Days") return { wch: 18, hidden };
  if (h === "Sales Rank") return { wch: 14, hidden };
  if (h === "Current Inventory") return { wch: 18, hidden };

  if (INVENTORY_AGEING_HEADERS.includes(h)) {
    return { wch: 20, hidden };
  }

  if (h === "Estimated Storage Cost") return { wch: 26, hidden };
  if (h === "Inventory Coverage Ratio") return { wch: 24, hidden };
  if (h === "Inventory Alerts") return { wch: 24, hidden };

  return {
    wch: Math.min(Math.max(String(h).length + 2, 12), 28),
    hidden,
  };
});

  applyTopStyles(ws, headerCount, ANCHOR_COL_1_BASED);

  for (let c = 0; c < headerCount; c++) {
    const addr = XLSX.utils.encode_cell({ r: headerRowIndex, c });
    if (!ws[addr]) continue;

  ws[addr].s = {
  ...(ws[addr].s || {}),
  font: { bold: true, sz: 11 },
  alignment: {
    horizontal: "center",
    vertical: "center",
    wrapText: true,
  },
  border: tableBorder,
};
  }

const INTEGER_COLUMNS = new Set([
  "S.No.",
  "MTD Sales",
  "Sales Last 30 Days",
  "Sales Rank",
  "Current Inventory",
  "Inventory 0-90 Days",
  "Inventory 91-180 Days",
  "Inventory 181-270 Days",
  "Inventory 271-365 Days",
  "Inventory 365+ Days",
]);

const DECIMAL_COLUMNS = new Set([
  "Estimated Storage Cost",
  "Inventory Coverage Ratio",
]);

const toExcelNumber = (value: any) => {
  if (value === null || value === undefined || value === "") return null;

  if (typeof value === "number") {
    return Number.isFinite(value) ? value : null;
  }

  const cleaned = String(value)
    .replace(/,/g, "")
    .trim();

  if (cleaned === "" || cleaned === "-") return null;

  const n = Number(cleaned);
  return Number.isFinite(n) ? n : null;
};

const range = XLSX.utils.decode_range(ws["!ref"] || "A1:A1");

for (let r = headerRowIndex + 1; r <= range.e.r; r++) {
  for (let c = 0; c < headerCount; c++) {
    const addr = XLSX.utils.encode_cell({ r, c });
    const cell = ws[addr];

    if (!cell) continue;

    const header = headers[c];
    const n = toExcelNumber(cell.v);

    if (n === null) continue;

    if (INTEGER_COLUMNS.has(header)) {
      cell.v = Math.trunc(n);
      cell.t = "n";
      cell.z = "#,##0";
    } else if (DECIMAL_COLUMNS.has(header)) {
      cell.v = n;
      cell.t = "n";
      cell.z = "#,##0.00";
    }
  }
}

// Add borders + center alignment to full table: header + body rows
const tableStartRow = headerRowIndex;
const tableEndRow = range.e.r;

for (let r = tableStartRow; r <= tableEndRow; r++) {
  for (let c = 0; c < headerCount; c++) {
    const addr = XLSX.utils.encode_cell({ r, c });

    if (!ws[addr]) {
      ws[addr] = { t: "s", v: "" };
    }

    ws[addr].s = {
      ...(ws[addr].s || {}),
      alignment: {
        horizontal: "center",
        vertical: "center",
        wrapText: true,
      },
      border: tableBorder,
    };
  }
}

const wb = XLSX.utils.book_new();
XLSX.utils.book_append_sheet(wb, ws, "Current Inventory");
XLSX.writeFile(wb, filename);
}

export async function exportGlobalCurrentInventoryExcel(params: {
  filename: string;

  titleLine?: string;
  platformLabel?: string;
  periodLabel: string;

  companyName: string;
  brandName: string;
  homeCurrencyCode?: string;

  ukRows: Record<string, any>[];
  usRows: Record<string, any>[];
}) {
  const {
    filename,
    titleLine = "Amazon Global - Current Inventory",
    platformLabel = "Phormula",
    periodLabel,
    companyName,
    brandName,
    homeCurrencyCode,
    ukRows,
    usRows,
  } = params;

  if (!ukRows?.length && !usRows?.length) return;

  const workbook = new ExcelJS.Workbook();
  workbook.creator = companyName || "Skinelements";
  workbook.created = new Date();

const headers = [
  "S.No.",
  "Product Name",
  "SKU",
  "MTD Sales",
  "Sales Last 30 Days",
  "Sales Rank",
  "Current Inventory",
  "Inventory 0-90 Days",
  "Inventory 91-180 Days",
  "Inventory 181-270 Days",
  "Inventory 271-365 Days",
  "Inventory 365+ Days",
  "Estimated Storage Cost",
  "Inventory Coverage Ratio",
  "Inventory Alerts",
];

const tableBorder = {
  top: { style: "thin" as const, color: { argb: "FF000000" } },
  bottom: { style: "thin" as const, color: { argb: "FF000000" } },
  left: { style: "thin" as const, color: { argb: "FF000000" } },
  right: { style: "thin" as const, color: { argb: "FF000000" } },
};

  const whiteFill = {
    type: "pattern" as const,
    pattern: "solid" as const,
    fgColor: { argb: "FFFFFFFF" },
  };

  const lightGrayFill = {
    type: "pattern" as const,
    pattern: "solid" as const,
    fgColor: { argb: "FFEFEFEF" },
  };

  const addInventorySheet = (
    sheetName: string,
    rows: Record<string, any>[],
    countryLabel: "UK" | "US"
  ) => {
    if (!rows?.length) return;

    const ws = workbook.addWorksheet(safeSheetName(sheetName), {
      views: [{ state: "frozen", xSplit: 0, ySplit: 9 }],
    });

    const headerCount = headers.length;

    const hiddenAgeingHeaders = new Set(
  headers.filter((h) => isZeroOnlyAgeingColumn(rows, h))
);

    const currencySymbol = getCurrencySymbol({
  countryName: "global",
  homeCurrencyCode: homeCurrencyCode || "USD",
});

    ws.mergeCells(1, 1, 1, headerCount);
    ws.getCell(1, 1).value = `${titleLine} - ${countryLabel}`;
    ws.getCell(1, 1).font = { bold: false, size: 11 };
    ws.getCell(1, 1).alignment = { horizontal: "left", vertical: "middle" };

    ws.getCell(2, 1).value = `Company Name : ${companyName || ""}`;
    ws.getCell(2, 1).alignment = { horizontal: "left" };

    ws.getCell(3, 1).value = `Brand Name : ${brandName || ""}`;
    ws.getCell(3, 1).alignment = { horizontal: "left" };

    ws.getCell(4, 1).value = `Country : ${countryLabel}`;
    ws.getCell(5, 1).value = `Platform : ${platformLabel}`;
    ws.getCell(6, 1).value = `Currency : ${currencySymbol}`;
    ws.getCell(7, 1).value = `Period : ${periodLabel}`;

    const headerRowNumber = 9;
    const headerRow = ws.getRow(headerRowNumber);

    headers.forEach((header, index) => {
      const cell = headerRow.getCell(index + 1);
      cell.value = header;
      cell.font = { bold: true, size: 11, color: { argb: "FF000000" } };
      cell.fill = whiteFill;
      cell.alignment = {
        horizontal: "center",
        vertical: "middle",
        wrapText: true,
      };
      cell.border = tableBorder;
    });

    headerRow.height = 32;

    const startDataRow = headerRowNumber + 1;

    rows.forEach((row, rowIndex) => {
      const excelRow = ws.getRow(startDataRow + rowIndex);
      const isTotal =
        String(row["Product Name"] ?? "").trim().toLowerCase() === "total";

      headers.forEach((header, colIndex) => {
        const cell = excelRow.getCell(colIndex + 1);
        const value = row[header];

        const n = toNumberLoose(value);

        if (n !== null && header !== "SKU" && header !== "Inventory Alerts") {
          cell.value = n;

         if (
  [
    "S.No.",
    "MTD Sales",
    "Sales Last 30 Days",
    "Sales Rank",
    "Current Inventory",
    "Inventory 0-90 Days",
    "Inventory 91-180 Days",
    "Inventory 181-270 Days",
    "Inventory 271-365 Days",
    "Inventory 365+ Days",
  ].includes(header)
) {
  cell.numFmt = "#,##0";
} else {
  cell.numFmt = "#,##0.00";
}
        } else {
          cell.value = value ?? "";
        }

       cell.alignment = {
  horizontal: "center",
  vertical: "middle",
  wrapText: true,
  shrinkToFit: false,
};

        cell.fill = whiteFill;
        cell.font = {
          bold: isTotal,
          size: 11,
          color: { argb: "FF000000" },
        };
       cell.border = tableBorder;
      });
    });

ws.columns = headers.map((h) => {
  const hidden = hiddenAgeingHeaders.has(h);

  if (h === "S.No.") return { width: 8, hidden };
  if (h === "Product Name") return { width: 28, hidden };
  if (h === "SKU") return { width: 18, hidden };
  if (h === "MTD Sales") return { width: 14, hidden };
  if (h === "Sales Last 30 Days") return { width: 18, hidden };
  if (h === "Sales Rank") return { width: 14, hidden };
  if (h === "Current Inventory") return { width: 18, hidden };

  if (INVENTORY_AGEING_HEADERS.includes(h)) {
    return { width: 20, hidden };
  }

  if (h === "Estimated Storage Cost") return { width: 26, hidden };
  if (h === "Inventory Coverage Ratio") return { width: 24, hidden };
  if (h === "Inventory Alerts") return { width: 30, hidden };

  return { width: 16, hidden };
});
  };

  addInventorySheet("UK Current Inventory", ukRows, "UK");
  addInventorySheet("US Current Inventory", usRows, "US");

  const buffer = await workbook.xlsx.writeBuffer();

  saveAs(
    new Blob([buffer], {
      type: "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
    }),
    filename
  );
}

/* =========================
   P&L Productwise Breakdown MTD export
========================= */
export function exportPnLProductwiseBreakdownMtdExcel(params: {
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
  dataRows: Record<string, any>[];

  // ✅ now supports nested-like rows via indent + bold
  summaryRows?: { label: string; value: any; indent?: number; bold?: boolean }[];
}) {
  const {
    filename,
    titleLine,
    countryName,
    titleCountry,
    platformLabel = "Phormula",
    periodLabel,
    companyName,
    brandName,
    homeCurrencyCode,
    isUsLayout = false,
    columnOrder,
    headerGroups,
    dataRows,
    summaryRows,
  } = params;

  if (!dataRows?.length) return;

  const availableHeaders = Object.keys(dataRows[0] || {});
  const headers = columnOrder?.length
    ? columnOrder.filter((header) => availableHeaders.includes(header))
    : availableHeaders;
  const headerCount = headers.length || 1;
  const isUsPnlLayout = Boolean(isUsLayout);

  const COLUMN_META: Record<
  string,
  { group?: string; subHeader?: string; sign?: "(+)" | "(-)" }
> = {
"S.No": { subHeader: "S.No" },
"Sno.": { subHeader: "Sno." },
"Product Name": { subHeader: "Product Name" },
"SKU": isUsPnlLayout
  ? { group: "Units", subHeader: "SKU" }
  : { subHeader: "SKU" },

"Units Sold": {
  group: isUsPnlLayout ? "Units" : "Net Units Sold",
  subHeader: "Units Sold",
  sign: "(+)",
},
"Return": {
  group: isUsPnlLayout ? "Units" : "Net Units Sold",
  subHeader: "Return",
  sign: "(-)",
},
"Total Units": {
  group: "Net Units Sold",
  subHeader: "Total",
  sign: "(+)",
},
"Net Units Sold": {
  group: "Units",
  subHeader: "Net Units Sold",
  sign: "(+)",
},

"ASP": { subHeader: "ASP" },

"Gross Sales": {
  group: isUsPnlLayout ? "Sales" : "Net Sales",
  subHeader: "Gross Sales",
  sign: "(+)",
},
"Sales - Refund": {
  group: isUsPnlLayout ? "Sales" : "Net Sales",
  subHeader: "Sales - Refund",
  sign: "(-)",
},
"Taxes and Credits": {
  group: "Net Sales",
  subHeader: "Taxes and Credits",
  sign: "(-)",
},
"Net Sales": {
  group: isUsPnlLayout ? "Sales" : "Net Sales",
  subHeader: isUsPnlLayout ? "Net Sales" : "Total",
  sign: "(+)",
},
"Promotions": {
  group: isUsPnlLayout ? "Sales" : "Promotions",
  subHeader: "Promotions",
  sign: "(-)",
},
"Promotions %": {
  group: isUsPnlLayout ? undefined : "Promotions",
  subHeader: "Promotions %",
},

"COGS": { subHeader: "COGS", sign: "(-)" },

  "Selling Fees": {
    group: isUsPnlLayout ? "Amazon Fees" : "Marketplace Fees",
    subHeader: "Selling Fees",
    sign: "(-)",
  },
  "FBA Fees": {
    group: isUsPnlLayout ? "Amazon Fees" : "Marketplace Fees",
    subHeader: "FBA Fees",
    sign: "(-)",
  },
  "Marketplace Fees": {
    group: "Marketplace Fees",
    subHeader: "Total",
    sign: "(-)",
  },
  "Total Fees": {
    group: "Amazon Fees",
    subHeader: "Total Fees",
    sign: "(-)",
  },
  "Amazon Fees %": {
    group: isUsPnlLayout ? "Amazon Fees" : "Marketplace Fees",
    subHeader: "%",
  },

  "Tax": {
    group: "Other Transactions",
    subHeader: "Net Taxes",
    sign: "(-)",
  },
  "Credits": {
    group: "Other Transactions",
    subHeader: "Net Credits",
    sign: "(+)",
  },
  "Tax & Credits": {
    group: "Other Transactions",
    subHeader: "Total",
    sign: "(+)",
  },
  "Net Taxes": {
    group: "Other Transactions",
    subHeader: "Net Taxes",
    sign: "(-)",
  },
  "Net Credits": {
    group: "Other Transactions",
    subHeader: "Net Credits",
    sign: "(+)",
  },
  "Misc. Transactions": {
    group: "Other Transactions",
    subHeader: "Misc. Transactions",
    sign: "(+)",
  },
  "Other Transactions": {
    group: "Other Transactions",
    subHeader: "Total",
    sign: "(+)",
  },

  "CM1 Profit Per Unit": {
    group: "CM1 Profit",
    subHeader: "Per Unit",
  },
  "CM1 Profit %": {
    group: "CM1 Profit",
    subHeader: "%",
  },
  "CM1 Profit": {
    group: "CM1 Profit",
    subHeader: "Total",
  },

"Sponsored Product": {
  group: "Ads Spend",
  subHeader: "Sponsored Product",
  sign: "(-)",
},
"Sponsored Display": {
  group: "Ads Spend",
  subHeader: "Sponsored Display",
  sign: "(-)",
},
"Ads Spend": {
  group: "Ads Spend",
  subHeader: "Total",
  sign: "(-)",
},

"ACOS %": {
  subHeader: "ACoS %",
},

  "CM2 Profit Per Unit": {
    group: "CM2 Profit",
    subHeader: "Per Unit",
  },
  "CM2 Profit %": {
    group: "CM2 Profit",
    subHeader: "%",
  },
  "CM2 Profit": {
    group: "CM2 Profit",
    subHeader: "Total",
  },
};

const getGroupForHeader = (header: string) =>
  headerGroups && Object.prototype.hasOwnProperty.call(headerGroups, header)
    ? headerGroups[header] || undefined
    : COLUMN_META[header]?.group;

const groupHeaderRow = headers.map(
  (h) => getGroupForHeader(h) || COLUMN_META[h]?.subHeader || h
);

const subHeaderRow = headers.map((h) =>
  getGroupForHeader(h) ? COLUMN_META[h]?.subHeader || h : ""
);

const signRow = headers.map((h) => COLUMN_META[h]?.sign || "");

  // Anchor brand above "CM1 Profit" (fallback: last column)
  const cm1ProfitCol0 = headers.indexOf("CM1 Profit");
  const ANCHOR_COL_1_BASED = cm1ProfitCol0 >= 0 ? cm1ProfitCol0 + 1 : headerCount;

  const currencySymbol = getCurrencySymbol({ countryName, homeCurrencyCode });

  const topExtraLines = [
    `Country : ${titleCountry}`,
    `Platform : ${platformLabel}`,
    `Currency : ${currencySymbol}`,
    `Period : ${periodLabel}`,
  ];

  const topAoA = buildTopAoA({
    headerCount,
    title: titleLine,
    companyName,
    brandName,
    anchorCol1Based: ANCHOR_COL_1_BASED,
    extraLines: topExtraLines,
  });

  const groupHeaderRowIndex = topAoA.length;
const subHeaderRowIndex = topAoA.length + 1;
const signRowIndex = topAoA.length + 2;
const firstDataRowIndex = topAoA.length + 3;

  const bodyAoA = dataRows.map((r) => headers.map((h) => (r as any)[h] ?? ""));

  // Summary: label under "Product Name", value under "CM1 Profit"
  const productNameCol = headers.indexOf("Product Name");
 const cm1ProfitCol = headers.indexOf("CM1 Profit");
const cm2ProfitCol = headers.indexOf("CM2 Profit");

const labelCol = productNameCol >= 0 ? productNameCol : 0;

// ✅ Summary value should appear under CM2 Profit Total.
// ✅ If CM2 Profit column does not exist, fallback to CM1 Profit Total.
const valueCol =
  cm2ProfitCol >= 0
    ? cm2ProfitCol
    : cm1ProfitCol >= 0
      ? cm1ProfitCol
      : Math.min(1, Math.max(0, headerCount - 1));

  // ✅ mimic SKU behavior
  const PERCENT_SUMMARY_LABELS = new Set([
    "CM2 Margins",
    "CM2 Profit %",
    "TACoS (Total Advertising Cost of Sale)",
    "Reimbursement vs CM2 Margins",
    "Reimbursement vs Sales",
  ]);

  // ✅ parent rows must keep label but blank value
  const SUMMARY_NO_VALUE_LABELS = new Set([
    "Cost of Advertisement",
    "Other Transactions",
  ]);

  const summaryAoA: any[][] = [];
const percentSummaryRowIndices: number[] = [];
const boldSummaryRowIndices: number[] = [];

// Find a summary row value by label.
// Existing (+) / (-) suffix does not matter.
const getSummaryValueByLabel = (targetLabel: string) => {
  const found = (summaryRows || []).find((item) => {
    const raw = String(item?.label ?? "").trim();

    const base = raw
      .replace(/\s*\(\+\)\s*$/i, "")
      .replace(/\s*\(-\)\s*$/i, "")
      .trim();

    return base === targetLabel;
  });

  return found ? toNumberLoose(found.value) : null;
};

// Needed for:
// Inventory Charges and Reimbursement sign
const inventoryChargesSummaryValue =
  getSummaryValueByLabel("Inventory Charges");

const reimbursementLostInventorySummaryValue =
  getSummaryValueByLabel("Reimbursement for lost Inventory");

if (summaryRows?.length) {
  // spacer
  summaryAoA.push(new Array(headerCount).fill(""));

  summaryRows.forEach((s) => {
    const row = new Array(headerCount).fill("");

    const rawLabel = String(s?.label ?? "").trim();

    // Remove existing hardcoded suffix first
    const baseLabel = rawLabel
      .replace(/\s*\(\+\)\s*$/i, "")
      .replace(/\s*\(-\)\s*$/i, "")
      .trim();

    const indent = Math.max(0, Number(s?.indent ?? 0));

    let label = baseLabel;
    let v: any = s?.value;

    const n = toNumberLoose(v);

    /*
     * Inventory Charges and Reimbursement
     *
     * Reimbursement > Inventory Charges => (+)
     * Inventory Charges > Reimbursement => (-)
     * Equal => no sign
     */
    if (baseLabel === "Inventory Charges and Reimbursement") {
      const inventoryValue = Math.abs(
        Number(inventoryChargesSummaryValue ?? 0)
      );

      const reimbursementValue = Math.abs(
        Number(reimbursementLostInventorySummaryValue ?? 0)
      );

      if (reimbursementValue > inventoryValue) {
        label = "Inventory Charges and Reimbursement (+)";
      } else if (inventoryValue > reimbursementValue) {
        label = "Inventory Charges and Reimbursement (-)";
      } else {
        label = "Inventory Charges and Reimbursement";
      }

      if (n !== null) {
        v = Math.abs(n);
      }
    }

    /*
     * Inventory Charges
     * Always (-)
     */
    else if (baseLabel === "Inventory Charges") {
      label = "Inventory Charges (-)";

      if (n !== null) {
        v = Math.abs(n);
      }
    }

    /*
     * Reimbursement for lost Inventory
     * Always (+)
     */
    else if (baseLabel.startsWith("Reimbursement for lost Inventory")) {
      label = `${baseLabel} (+)`;

      if (n !== null) {
        v = Math.abs(n);
      }
    }

    /*
     * Other Fees
     * Sign depends on calculated value.
     * Numeric cell always shows absolute value.
     */
    else if (baseLabel === "Other Fees") {
      if (n !== null && n > 0) {
        label = "Other Fees (+)";
      } else if (n !== null && n < 0) {
        label = "Other Fees (-)";
      } else {
        label = "Other Fees";
      }

      if (n !== null) {
        v = Math.abs(n);
      }
    }

    /*
     * Platform Management Fees
     * Always (-)
     */
    else if (baseLabel === "Platform Management Fees") {
      label = "Platform Management Fees (-)";

      if (n !== null) {
        v = Math.abs(n);
      }
    }

    /*
     * Others
     * Dynamic sign.
     * Numeric cell must NOT show its own minus.
     */
    else if (baseLabel === "Others") {
      if (n !== null && n > 0) {
        label = "Others (+)";
      } else if (n !== null && n < 0) {
        label = "Others (-)";
      } else {
        label = "Others";
      }

      if (n !== null) {
        v = Math.abs(n);
      }
    }

    const cleanLabel = baseLabel;

    const isPercentRow =
      PERCENT_SUMMARY_LABELS.has(cleanLabel) ||
      isPercentLabel(cleanLabel);

    // Existing parent rows
    if (SUMMARY_NO_VALUE_LABELS.has(cleanLabel)) {
      v = "";
    } else if (String(v).trim() === "-") {
      v = "-";
    } else if (toNumberLoose(v) === null) {
      v = "";
    } else if (isPercentRow) {
      const percentValue = Number(v);
      v = percentValue > 1 ? percentValue / 100 : percentValue;
    }

    const excelLabel = `${"  ".repeat(indent)}${label}`;

    row[labelCol] = excelLabel;
    row[valueCol] = v;

    summaryAoA.push(row);

    // we'll style these later
    const aoaRowIndexInSheet =
      firstDataRowIndex +
      bodyAoA.length +
      (summaryAoA.length - 1);

    if (isPercentRow) {
      percentSummaryRowIndices.push(aoaRowIndexInSheet);
    }

    if (s?.bold) {
      boldSummaryRowIndices.push(aoaRowIndexInSheet);
    }
  });
}

const sheetAoA = [
  ...topAoA,
  groupHeaderRow,
  subHeaderRow,
  signRow,
  ...bodyAoA,
  ...summaryAoA,
];
  const ws = XLSX.utils.aoa_to_sheet(sheetAoA);

  const merges: XLSX.Range[] = [];

let c = 0;
while (c < headers.length) {
  const header = headers[c];
  const group = getGroupForHeader(header);

  if (!group) {
    merges.push({
      s: { r: groupHeaderRowIndex, c },
      e: { r: subHeaderRowIndex, c },
    });
    c++;
    continue;
  }

  let end = c;

  while (
    end + 1 < headers.length &&
    getGroupForHeader(headers[end + 1]) === group
  ) {
    end++;
  }

  if (end > c) {
    merges.push({
      s: { r: groupHeaderRowIndex, c },
      e: { r: groupHeaderRowIndex, c: end },
    });
  }

  c = end + 1;
}

ws["!merges"] = [...(ws["!merges"] || []), ...merges];

  // Freeze under table header
 ws["!freeze"] = { xSplit: 0, ySplit: firstDataRowIndex };

  // Auto widths
  ws["!cols"] = headers.map((h) => ({
    wch: Math.min(Math.max(String(h).length + 2, 12), 48),
  }));

  applyTopStyles(ws, headerCount, ANCHOR_COL_1_BASED);

const headerFill = { fgColor: { rgb: "FFFFFF" } };

for (const r of [groupHeaderRowIndex, subHeaderRowIndex, signRowIndex]) {
  for (let c = 0; c < headerCount; c++) {
    const addr = XLSX.utils.encode_cell({ r, c });
    if (!ws[addr]) continue;

    ws[addr].s = {
      ...(ws[addr].s || {}),
      font: {
        bold: true,
        sz: r === groupHeaderRowIndex ? 11 : 10,
        color: { rgb: "000000" },
      },
      fill: headerFill,
      alignment: {
        horizontal: "center",
        vertical: "center",
        wrapText: true,
      },
      border: {
        top: { style: "thin", color: { rgb: "000000" } },
        bottom: { style: "thin", color: { rgb: "000000" } },
        left: { style: "thin", color: { rgb: "000000" } },
        right: { style: "thin", color: { rgb: "000000" } },
      },
    };
  }
}

ws["!rows"] = ws["!rows"] || [];
ws["!rows"][groupHeaderRowIndex] = { hpt: 28 };
ws["!rows"][subHeaderRowIndex] = { hpt: 34 };
ws["!rows"][signRowIndex] = { hpt: 22 };

  // Bold total row (last data row)
const totalRowIndex = firstDataRowIndex + bodyAoA.length - 1;
  for (let c = 0; c < headerCount; c++) {
    const addr = XLSX.utils.encode_cell({ r: totalRowIndex, c });
    if (ws[addr]) {
      ws[addr].s = { ...(ws[addr].s || {}), font: { bold: true, sz: 11 } };
    }
  }

// Force numeric cells formatting
const range = XLSX.utils.decode_range(ws["!ref"] || "A1:A1");
const unitCols = new Set([
  headers.indexOf("Units Sold"),
  headers.indexOf("Return"),
  headers.indexOf("Total Units"),
  headers.indexOf("Net Units Sold"),
].filter((idx) => idx >= 0));

const serialNoCol = headers.indexOf("S.No");
const usSerialNoCol = headers.indexOf("Sno.");

for (let r = range.s.r; r <= range.e.r; r++) {
  for (let c = range.s.c; c <= range.e.c; c++) {
    const addr = XLSX.utils.encode_cell({ r, c });
    const cell = ws[addr];

    if (!cell) continue;
    if (!isNumber(cell.v)) continue;

if (unitCols.has(c) || c === serialNoCol || c === usSerialNoCol) {
  cell.v = Math.round(Number(cell.v || 0));
  cell.z = "#,##0";
} else {
  cell.z = "#,##0.00";
}
  }
}

// ✅ Add % symbol for percentage columns in main product table
const PERCENT_TABLE_HEADERS = new Set([
  "Amazon Fees %",
  "ACOS %",
  "Promotions %",
  "CM1 Profit %",
  "CM2 Profit %",
]);

for (let c = 0; c < headerCount; c++) {
  const header = String(headers[c] || "").trim();

  if (!PERCENT_TABLE_HEADERS.has(header)) continue;

for (let r = firstDataRowIndex; r <= totalRowIndex; r++) {
    const addr = XLSX.utils.encode_cell({ r, c });
    const cell = ws[addr];

    if (!cell || !isNumber(cell.v)) continue;

    if (header === "Amazon Fees %") {
      cell.v = Number(cell.v) / 100;
      cell.z = "0.00%";
    } else {
      cell.z = '0.00"%"';
    }
  }
}


const tableBorder = {
  top: { style: "thin", color: { rgb: "000000" } },
  bottom: { style: "thin", color: { rgb: "000000" } },
  left: { style: "thin", color: { rgb: "000000" } },
  right: { style: "thin", color: { rgb: "000000" } },
};

// Border only the main product table: headers + body rows
for (let r = groupHeaderRowIndex; r <= totalRowIndex; r++) {
  for (let c = 0; c < headerCount; c++) {
    const addr = XLSX.utils.encode_cell({ r, c });

    if (!ws[addr]) {
      ws[addr] = { t: "s", v: "" };
    }

    ws[addr].s = {
      ...(ws[addr].s || {}),
      border: tableBorder,
    };
  }
}

  // ✅ Bold only selected summary rows (parents / key rows)
  for (const r of boldSummaryRowIndices) {
    for (let c = 0; c < headerCount; c++) {
      const addr = XLSX.utils.encode_cell({ r, c });
      if (ws[addr]) {
        ws[addr].s = {
          ...(ws[addr].s || {}),
          font: { ...(ws[addr].s?.font || {}), bold: true, sz: 11 },
        };
      }
    }
  }

  // ✅ Percent format override on summary value cells
  for (const r of percentSummaryRowIndices) {
    const valueAddr = XLSX.utils.encode_cell({ r, c: valueCol });
    const cell = ws[valueAddr];
    if (!cell) continue;
    if (isNumber(cell.v)) cell.z = "0.00%";
  }

  const wb = XLSX.utils.book_new();
  XLSX.utils.book_append_sheet(wb, ws, safeSheetName("P&L Productwise MTD"));
  XLSX.writeFile(wb, filename);
}

/* =========================
   Referral fees export
========================= */
type ReferralFeeSummaryExportRow = {
  label?: string;
  units?: number | string;
  sales?: number | string;
  refFeesApplicable?: number | string;
  refFeesCharged?: number | string;
  overcharged?: number | string;
};

type ReferralFeeCardExportData = {
  sales?: number | string;
  units?: number | string;
  productSales?: number | string;
  refFeesApplied?: number | string;
  refFeesApplicable?: number | string;
  fbaFees?: number | string;
  fbaFeesApplicable?: number | string;
  platformFees?: number | string;
  platformFeesApplicable?: number | string;
  otherFees?: number | string;
  otherFeesApplicable?: number | string;
  totalFees?: number | string;
  totalFeesApplicable?: number | string;
};

type ReferralFeesExcelParams = {
  filename: string;
  countryName: string;
  periodLabel: string;
  currencyCode?: string;
  titleCountry?: string;
  platformLabel?: string;
  companyName?: string;
  brandName?: string;
  feeSummaryRows: ReferralFeeSummaryExportRow[];
  productRows: Record<string, any>[];
  ordersByStatus: Record<string, any>[];
  fbaOrders?: Record<string, any>[];
  netFeeRows?: Record<string, any>[];
  cardSummary: ReferralFeeCardExportData;
  totalFeeRow?: ReferralFeeSummaryExportRow | null;
};

const REFERRAL_TABLE_BORDER = {
  top: { style: "thin", color: { rgb: "000000" } },
  bottom: { style: "thin", color: { rgb: "000000" } },
  left: { style: "thin", color: { rgb: "000000" } },
  right: { style: "thin", color: { rgb: "000000" } },
};

const referralNumber = (value: any) => toNumberLoose(value) ?? 0;

const expectedFulfillmentNumber = (value: any) => toNumberLoose(value) ?? Number.NaN;
const expectedFulfillmentCell = (...values: any[]): number => {
  const number = expectedFulfillmentNumber(values.find((value) => value !== undefined));
  return Number.isFinite(number) ? number : 0;
};

const isReferralTotalLabel = (value: any) => {
  const label = String(value ?? "").trim().toLowerCase();
  return label === "total" || label === "grand total";
};

const hasReferralNumericValue = (value: any) => {
  if (value === null || value === undefined || value === "") return false;
  return toNumberLoose(value) !== null;
};

const firstReferralNumber = (...values: any[]) => {
  const value = values.find((item) => hasReferralNumericValue(item));
  return referralNumber(value);
};

const getReferralDisplayUnits = (row: Record<string, any>) => {
  if (hasReferralNumericValue(row?.total_quantity)) {
    return referralNumber(row.total_quantity);
  }

  const quantity = referralNumber(row?.quantity);
  if (hasReferralNumericValue(row?.return_quantity)) {
    return Math.max(quantity - referralNumber(row.return_quantity), 0);
  }

  return quantity;
};

const getReferralNetSales = (row: Record<string, any>) => {
  const netSalesTotal = referralNumber(row?.net_sales_total_value);
  if (netSalesTotal) return netSalesTotal;

  const netSales = referralNumber(row?.net_sales);
  if (netSales) return netSales;

  return referralNumber(row?.product_sales ?? row?.sales);
};

const getReferralChargedFees = (row: Record<string, any>) =>
  Math.abs(referralNumber(row?.selling_fees));

type ReferralOrderStatus = "Overcharged" | "Undercharged" | "Accurate";

const normalizeReferralOrderStatus = (
  value: unknown
): ReferralOrderStatus | "" => {
  const normalized = String(value ?? "").trim().toLowerCase();

  if (normalized === "overcharged") return "Overcharged";
  if (normalized === "undercharged") return "Undercharged";
  if (
    normalized === "ok" ||
    normalized === "accurate" ||
    normalized === "accurately charged"
  ) {
    return "Accurate";
  }

  return "";
};

const getReferralOrderStatus = (
  row: Record<string, unknown>
): ReferralOrderStatus | "" =>
  normalizeReferralOrderStatus(row?.errorstatus) ||
  normalizeReferralOrderStatus(row?.status) ||
  normalizeReferralOrderStatus(row?.Category);

const scaleReferralIntegerBreakdown = (values: number[], target: number) => {
  const roundedTarget = Math.round(referralNumber(target));
  const sourceTotal = values.reduce(
    (sum, value) => sum + referralNumber(value),
    0
  );

  if (!roundedTarget || !sourceTotal || Math.round(sourceTotal) === roundedTarget) {
    return values.map((value) => Math.round(referralNumber(value)));
  }

  const scaled = values.map(
    (value) => (referralNumber(value) * roundedTarget) / sourceTotal
  );
  const floors = scaled.map((value) => Math.floor(value));
  let remainder = roundedTarget - floors.reduce((sum, value) => sum + value, 0);

  const allocationOrder = scaled
    .map((value, index) => ({ index, fraction: value - Math.floor(value) }))
    .sort((a, b) => b.fraction - a.fraction);

  for (const item of allocationOrder) {
    if (remainder <= 0) break;
    floors[item.index] += 1;
    remainder -= 1;
  }

  return floors;
};

const allocateReferralAmountByUnits = (value: number, units: number) => {
  const count = Math.max(Math.round(referralNumber(units)), 0);
  if (!count) return [];

  const totalCents = Math.round(referralNumber(value) * 100);
  const sign = totalCents < 0 ? -1 : 1;
  const absoluteCents = Math.abs(totalCents);
  const baseCents = Math.floor(absoluteCents / count);
  const remainder = absoluteCents % count;

  return Array.from({ length: count }, (_, index) =>
    (sign * (baseCents + (index < remainder ? 1 : 0))) / 100
  );
};

const ensureReferralCell = (ws: XLSX.WorkSheet, row: number, column: number) => {
  const address = XLSX.utils.encode_cell({ r: row, c: column });
  if (!ws[address]) ws[address] = { t: "s", v: "" };
  return ws[address];
};

const applyReferralSheetTitle = ({
  ws,
  columnCount,
  anchorCol1Based = columnCount,
}: {
  ws: XLSX.WorkSheet;
  columnCount: number;
  anchorCol1Based?: number;
}) => {
  applyTopStyles(ws, columnCount, anchorCol1Based);
};

const applyReferralTableStyles = ({
  ws,
  headerStartRow,
  headerRowCount,
  dataRowCount,
  columnCount,
  leftAlignedColumns,
  numericColumns,
  integerColumns = new Set<number>(),
  zeroAmountColumns = new Set<number>(),
  totalDataRows = [],
  sectionDataRows = [],
}: {
  ws: XLSX.WorkSheet;
  headerStartRow: number;
  headerRowCount: number;
  dataRowCount: number;
  columnCount: number;
  leftAlignedColumns: Set<number>;
  numericColumns: Set<number>;
  integerColumns?: Set<number>;
  zeroAmountColumns?: Set<number>;
  totalDataRows?: number[];
  sectionDataRows?: number[];
}) => {
  const firstDataRow = headerStartRow + headerRowCount;
  const lastDataRow = firstDataRow + dataRowCount - 1;
  const totalRows = new Set(totalDataRows);
  const sectionRows = new Set(sectionDataRows);

  for (let row = headerStartRow; row < firstDataRow; row++) {
    for (let column = 0; column < columnCount; column++) {
      const cell = ensureReferralCell(ws, row, column);
      cell.s = {
        font: {
          name: "Calibri",
          bold: true,
          sz: row === headerStartRow ? 11 : 10,
          color: { rgb: "000000" },
        },
        fill: { fgColor: { rgb: "FFFFFF" } },
        alignment: { horizontal: "center", vertical: "center", wrapText: true },
        border: REFERRAL_TABLE_BORDER,
      };
    }
  }

  for (let row = firstDataRow; row <= lastDataRow; row++) {
    const dataIndex = row - firstDataRow;
    const isTotal = totalRows.has(dataIndex);
    const isSection = sectionRows.has(dataIndex);

    for (let column = 0; column < columnCount; column++) {
      const cell = ensureReferralCell(ws, row, column);
      const isNumeric = numericColumns.has(column) && cell.v !== "";

      if (isNumeric) {
        const numericValue = toNumberLoose(cell.v);
        if (numericValue !== null) {
          cell.v = numericValue;
          cell.t = "n";
          cell.z = integerColumns.has(column)
            ? "#,##0;-#,##0;-"
            : zeroAmountColumns.has(column) ? "#,##0.00;-#,##0.00;0" : "#,##0.00;-#,##0.00;-";
        }
      }

      cell.s = {
        ...(cell.s || {}),
        font: {
          name: "Calibri",
          bold: isTotal || isSection,
          sz: 11,
          color: { rgb: "000000" },
        },
        fill: { fgColor: { rgb: "FFFFFF" } },
        alignment: {
          horizontal: leftAlignedColumns.has(column)
            ? "left"
            : isNumeric
              ? "right"
              : "center",
          vertical: "center",
          wrapText: true,
        },
        border: REFERRAL_TABLE_BORDER,
      };
    }
  }

  ws["!rows"] = ws["!rows"] || [];
  if (headerRowCount >= 1) ws["!rows"][headerStartRow] = { hpt: 28 };
  if (headerRowCount >= 2) ws["!rows"][headerStartRow + 1] = { hpt: 34 };
  if (headerRowCount >= 3) ws["!rows"][headerStartRow + 2] = { hpt: 22 };

  ws["!freeze"] = { xSplit: 0, ySplit: firstDataRow };
};

const buildReferralTopRows = ({
  title,
  countryName,
  titleCountry,
  periodLabel,
  currencyCode,
  platformLabel,
  companyName,
  brandName,
  columnCount,
  anchorCol1Based = columnCount,
}: {
  title: string;
  countryName: string;
  titleCountry?: string;
  periodLabel: string;
  currencyCode: string;
  platformLabel: string;
  companyName: string;
  brandName: string;
  columnCount: number;
  anchorCol1Based?: number;
}) => {
  const displayCountry = titleCountry || String(countryName || "").toUpperCase();
  const currencyLabel = currencyCodeToSymbol(currencyCode) || currencyCode;

  return buildTopAoA({
    headerCount: columnCount,
    title,
    companyName,
    brandName,
    anchorCol1Based,
    extraLines: [
      `Country : ${displayCountry}`,
      `Platform : ${platformLabel}`,
      `Currency : ${currencyLabel}`,
      `Period : ${periodLabel}`,
    ],
  });
};

const sumReferralFbaAmounts = (values: Array<number | null>): number | null =>
  values.some((value) => value === null || !Number.isFinite(value)) ? null
    : values.reduce<number>((sum, value) => sum + Math.round(value! * 100), 0) / 100;

const summarizeReferralFbaRows = (rows: any[][]) => ({
  units: rows.length,
  // Missing amounts display as zero and totals sum the available amounts.
  // Unit detail keeps its unavailable markers for Needs data classification.
  applicable: sumReferralFbaAmounts(rows.map((row) => toNumberLoose(row[15]) ?? 0))!,
  charged: sumReferralFbaAmounts(rows.map((row) => toNumberLoose(row[16]) ?? 0))!,
  difference: sumReferralFbaAmounts(rows.map((row) => toNumberLoose(row[17]) ?? 0))!,
});

const aggregateReferralProductRows = (
  productRows: Record<string, any>[],
  cardSummary: ReferralFeeCardExportData,
  correctedRefChargedBySku: Map<string, number> = new Map(),
  correctedFbaBySku?: Map<string, ReturnType<typeof summarizeReferralFbaRows>>,
  correctedRefApplicableBySku: Map<string, number> = new Map(),
) => {
  const nonTotalRows = (productRows || []).filter(
    (row) => !row?._isTotal && !isReferralTotalLabel(row?.productName)
  );
  const providedTotal = (productRows || []).find(
    (row) => row?._isTotal || isReferralTotalLabel(row?.productName)
  );
  const grouped = new Map<string, Record<string, any>>();

  for (const row of nonTotalRows) {
    const productName = String(row?.productName ?? row?.product_name ?? "").trim();
    if (!productName) continue;

    const key = productName.toLowerCase();
    if (!grouped.has(key)) {
      grouped.set(key, {
        productName,
        skus: new Set<string>(),
        units: 0,
        sales: 0,
        refApplicable: 0,
        refCharged: 0,
        fbaApplicable: 0,
        fbaCharged: 0,
        otherApplicable: 0,
        otherCharged: 0,
        totalApplicable: 0,
        totalCharged: 0,
      });
    }

    const aggregate = grouped.get(key)!;
    const sku = String(row?.sku ?? "").trim();
    if (sku || correctedFbaBySku?.has("")) aggregate.skus.add(sku);

    aggregate.units += referralNumber(row?.units);
    aggregate.sales += referralNumber(row?.sales);
    aggregate.refApplicable += referralNumber(
      row?.ref_applicable ?? row?.applicable
    );
    aggregate.refCharged += referralNumber(row?.ref_charged ?? row?.charged);
    aggregate.fbaApplicable += expectedFulfillmentNumber(row?.fba_applicable);
    aggregate.fbaCharged += referralNumber(row?.fba_charged);
    aggregate.otherApplicable += referralNumber(row?.other_applicable);
    aggregate.otherCharged += referralNumber(row?.other_charged);
    aggregate.totalApplicable += expectedFulfillmentNumber(row?.total_applicable);
    aggregate.totalCharged += referralNumber(row?.total_charged);
  }

  const assignedFbaSkus = new Set<string>();
  for (const aggregate of grouped.values()) {
    if (correctedFbaBySku) {
      const fba = Array.from(aggregate.skus as Set<string>)
        .map((sku) => sku.trim().toLowerCase())
        .filter((sku) => !assignedFbaSkus.has(sku))
        .map((sku) => {
          assignedFbaSkus.add(sku);
          return correctedFbaBySku.get(sku);
        }).filter((value) => value !== undefined);
      const applicable = sumReferralFbaAmounts(fba.map((value) => value.applicable));
      const charged = sumReferralFbaAmounts(fba.map((value) => value.charged));
      aggregate.units = fba.reduce((sum, value) => sum + value.units, 0);
      // Preserve non-FBA components, including any platform fees in the totals.
      const nonFbaApplicable = Number.isFinite(aggregate.totalApplicable) && Number.isFinite(aggregate.fbaApplicable)
        ? aggregate.totalApplicable - aggregate.fbaApplicable
        : aggregate.refApplicable + aggregate.otherApplicable;
      const nonFbaCharged = aggregate.totalCharged - aggregate.fbaCharged;
      aggregate.fbaApplicable = applicable ?? Number.NaN;
      aggregate.fbaCharged = charged ?? Number.NaN;
      aggregate.totalApplicable = sumReferralFbaAmounts([nonFbaApplicable, applicable]) ?? Number.NaN;
      aggregate.totalCharged = sumReferralFbaAmounts([nonFbaCharged, charged]) ?? Number.NaN;
    }
    const correctedValues = Array.from(aggregate.skus as Set<string>)
      .map((sku) => correctedRefChargedBySku.get(sku.trim().toLowerCase()))
      .filter((value): value is number => value !== undefined);
    if (!correctedValues.length) continue;

    const applicableValues = Array.from(aggregate.skus as Set<string>)
      .map((sku) => correctedRefApplicableBySku.get(sku.trim().toLowerCase()))
      .filter((value): value is number => value !== undefined);
    if (applicableValues.length) {
      const netApplicable = sumReferralFbaAmounts(applicableValues)!;
      aggregate.totalApplicable += netApplicable - aggregate.refApplicable;
      aggregate.refApplicable = netApplicable;
    }

    const originalRefCharged = referralNumber(aggregate.refCharged);
    const correctedRefCharged = correctedValues.reduce(
      (total, value) => total + value,
      0
    );
    aggregate.refCharged = correctedRefCharged;
    aggregate.totalCharged += correctedRefCharged - originalRefCharged;
  }

  const dataRows = Array.from(grouped.values())
    // Hide zero-unit products, but retain their fees in computed/card totals.
    .filter((row) => Math.round(referralNumber(row.units)) !== 0 || (correctedFbaBySku &&
      (!Number.isFinite(row.fbaApplicable) || !Number.isFinite(row.fbaCharged) ||
        row.fbaApplicable !== 0 || row.fbaCharged !== 0)))
    .sort((a, b) => referralNumber(b.sales) - referralNumber(a.sales))
    .map((row, index) => {
      const skus = Array.from(row.skus as Set<string>);
      return [
        index + 1,
        row.productName,
        skus.length === 1 ? skus[0] : skus.length > 1 ? "Multiple" : "",
        Math.round(referralNumber(row.units)),
        referralNumber(row.sales),
        referralNumber(row.refApplicable),
        referralNumber(row.refCharged),
        expectedFulfillmentCell(row.fbaApplicable),
        expectedFulfillmentCell(row.fbaCharged),
        referralNumber(row.otherApplicable),
        referralNumber(row.otherCharged),
        expectedFulfillmentCell(row.totalApplicable),
        expectedFulfillmentCell(row.totalCharged),
      ];
    });

  const totalSource = providedTotal || {};
  const computedTotals = Array.from(grouped.values()).reduce(
    (totals, row) => ({
      units: totals.units + referralNumber(row.units),
      sales: totals.sales + referralNumber(row.sales),
      refApplicable: totals.refApplicable + referralNumber(row.refApplicable),
      refCharged: totals.refCharged + referralNumber(row.refCharged),
      fbaApplicable: totals.fbaApplicable + expectedFulfillmentNumber(row.fbaApplicable),
      fbaCharged: totals.fbaCharged + expectedFulfillmentNumber(row.fbaCharged),
      otherApplicable: totals.otherApplicable + referralNumber(row.otherApplicable),
      otherCharged: totals.otherCharged + referralNumber(row.otherCharged),
      totalApplicable: totals.totalApplicable + expectedFulfillmentNumber(row.totalApplicable),
      totalCharged: totals.totalCharged + expectedFulfillmentNumber(row.totalCharged),
    }),
    {
      units: 0,
      sales: 0,
      refApplicable: 0,
      refCharged: 0,
      fbaApplicable: 0,
      fbaCharged: 0,
      otherApplicable: 0,
      otherCharged: 0,
      totalApplicable: 0,
      totalCharged: 0,
    }
  );
  if (correctedFbaBySku) {
    for (const key of ["refApplicable", "refCharged", "fbaApplicable", "fbaCharged", "totalApplicable", "totalCharged"] as const) {
      computedTotals[key] = sumReferralFbaAmounts([computedTotals[key]]) ?? Number.NaN;
    }
  }
  dataRows.push([
    "",
    "Total",
    "",
    dataRows.reduce((sum, row) => sum + referralNumber(row[3]), 0),
    firstReferralNumber(cardSummary.sales, totalSource.sales, computedTotals.sales),
    correctedRefApplicableBySku.size ? computedTotals.refApplicable : firstReferralNumber(
      cardSummary.refFeesApplicable,
      totalSource.ref_applicable,
      totalSource.applicable,
      computedTotals.refApplicable
    ),
    correctedRefChargedBySku.size
      ? computedTotals.refCharged
      : firstReferralNumber(
          cardSummary.refFeesApplied,
          totalSource.ref_charged,
          totalSource.charged,
          computedTotals.refCharged
        ),
    correctedFbaBySku ? expectedFulfillmentCell(computedTotals.fbaApplicable) : expectedFulfillmentCell(
      cardSummary.fbaFeesApplicable,
      totalSource.fba_applicable,
      computedTotals.fbaApplicable
    ),
    correctedFbaBySku ? expectedFulfillmentCell(computedTotals.fbaCharged) : firstReferralNumber(
      cardSummary.fbaFees,
      totalSource.fba_charged,
      computedTotals.fbaCharged
    ),
    firstReferralNumber(
      cardSummary.otherFeesApplicable,
      totalSource.other_applicable,
      computedTotals.otherApplicable
    ),
    firstReferralNumber(
      cardSummary.otherFees,
      totalSource.other_charged,
      computedTotals.otherCharged
    ),
    correctedFbaBySku ? expectedFulfillmentCell(computedTotals.totalApplicable) : expectedFulfillmentCell(
      cardSummary.totalFeesApplicable,
      totalSource.total_applicable,
      computedTotals.totalApplicable
    ),
    correctedFbaBySku ? expectedFulfillmentCell(computedTotals.totalCharged) : correctedRefChargedBySku.size
      ? computedTotals.totalCharged
      : firstReferralNumber(
          cardSummary.totalFees,
          totalSource.total_charged,
          computedTotals.totalCharged
        ),
  ]);

  return dataRows;
};

export function buildReferralFeeDetails({
  feeSummaryRows, ordersByStatus, fbaOrders = [], netFeeRows = [],
}: Pick<ReferralFeesExcelParams, "feeSummaryRows" | "ordersByStatus" | "fbaOrders" | "netFeeRows">) {
  const orderKey = (row: Record<string, any>) => JSON.stringify([
    String(row.order_id ?? "").trim(), String(row.sku ?? "").trim(),
  ]);
  const fbaByOrder = new Map(
    fbaOrders.filter((row) => row.order_id && row.sku && row.transaction_type !== "Refund")
      .map((row) => [orderKey(row), row])
  );
  const getFbaValues = (row: Record<string, any>) => {
    const source = fbaByOrder.get(orderKey(row)) ?? row;
    const applicable = expectedFulfillmentNumber(source.fbaanswer);
    const charged = toNumberLoose(source.fba_fees);
    if (applicable === 0) return { applicable: 0, charged: 0, difference: 0 };
    const difference = Number.isFinite(applicable) && charged !== null
      ? Math.round((charged - applicable) * 100) / 100 : null;
    return { applicable, charged, difference };
  };
  const getFbaStatus = (difference: number | null) => difference === null
    ? "Unavailable" : Math.round(difference * 100) <= 1
      ? "Ok" : "Overcharged";
  const hasFbaVariance = (row: Record<string, any>) => {
    const { applicable, charged, difference } = getFbaValues(row);
    if (difference === null || charged === null) return true;
    // Match the per-unit rounding and accepted-discount policy below.
    const units = Math.max(Math.round(getReferralDisplayUnits(row)), 1);
    const expectedUnits = allocateReferralAmountByUnits(applicable, units);
    const chargedUnits = allocateReferralAmountByUnits(charged, units);
    return expectedUnits.some((value, index) =>
      getFbaStatus(Math.round((chargedUnits[index] - value) * 100) / 100) !== "Ok"
    );
  };

  // Build detail once so every tab sums the same corrected unit amounts.
  const orderRowsBySheet = new Map<string, any[][]>();
  const baseFbaApplicableBySku = new Map<string, number>();
  const orderStatuses: ReferralOrderStatus[] = [
    "Overcharged",
    "Undercharged",
    "Accurate",
  ];
  const orderSheetConfigs = [
    {
      includeVarianceOrders: true,
      sheetName: "Fee Variances",
      titleLabel: "Variance",
    },
    {
      includeVarianceOrders: false,
      sheetName: "Accurately Charged",
      titleLabel: "Accurately Charged",
    },
  ] as const;
  const referralOrderRows = (ordersByStatus || []).filter(
    (row) => getReferralOrderStatus(row) && Object.keys(row).length > 1
  );
  const varianceOrderIds = new Set(
    referralOrderRows
      .filter((row) => getReferralOrderStatus(row) !== "Accurate" || hasFbaVariance(row))
      .map((row) => String(row?.order_id ?? "").trim())
      .filter(Boolean)
  );
  const targetUnitsByStatus = new Map<string, number>(
    orderStatuses.map((status) => {
      const summaryRow = feeSummaryRows.find(
        (row) => row.label === `Charge - ${status}`
      );
      return [status, Math.round(referralNumber(summaryRow?.units))] as const;
    })
  );
  const scaledUnitsByRow = new Map<Record<string, unknown>, number>();
  orderStatuses.forEach((status) => {
    const matchingRows = referralOrderRows.filter(
      (row) => getReferralOrderStatus(row) === status
    );
    const scaledUnits = scaleReferralIntegerBreakdown(
      matchingRows.map((row) => getReferralDisplayUnits(row)),
      targetUnitsByStatus.get(status) ?? 0
    );
    matchingRows.forEach((row, index) => {
      scaledUnitsByRow.set(
        row,
        scaledUnits[index] ?? getReferralDisplayUnits(row)
      );
    });
  });

  for (const {
    includeVarianceOrders,
    sheetName,
    titleLabel,
  } of orderSheetConfigs) {
    const matchingRows = referralOrderRows.filter((row) => {
      const rowStatus = getReferralOrderStatus(row);
      const orderId = String(row?.order_id ?? "").trim();
      const belongsToVarianceOrder =
        rowStatus !== "Accurate" ||
        hasFbaVariance(row) ||
        (Boolean(orderId) && varianceOrderIds.has(orderId));

      return includeVarianceOrders
        ? belongsToVarianceOrder
        : rowStatus === "Accurate" && !belongsToVarianceOrder;
    });
    const rowsByOrderId = new Map<string, typeof matchingRows>();
    const orderedRowGroups: Array<typeof matchingRows> = [];

    if (includeVarianceOrders) {
      matchingRows.forEach((row) => {
        const orderId = String(row?.order_id ?? "").trim();
        if (!orderId) {
          orderedRowGroups.push([row]);
          return;
        }

        let orderRows = rowsByOrderId.get(orderId);
        if (!orderRows) {
          orderRows = [];
          rowsByOrderId.set(orderId, orderRows);
          orderedRowGroups.push(orderRows);
        }
        orderRows.push(row);
      });
    }

    const orderedMatchingRows = includeVarianceOrders
      ? orderedRowGroups.flat()
      : matchingRows;
    const orderRows: any[][] = [];

    orderedMatchingRows.forEach((row) => {
      const rowStatus = getReferralOrderStatus(row);
      if (!rowStatus) return;
      const quantity =
        scaledUnitsByRow.get(row) ?? getReferralDisplayUnits(row);
      const displayQuantity = Math.round(quantity);
      const total = referralNumber(row.total_amount);
      const applicable = referralNumber(row.answer);
      const charged = getReferralChargedFees(row);

      if (displayQuantity <= 0) return;

      const productSalesByUnit = allocateReferralAmountByUnits(
        referralNumber(row.product_sales),
        displayQuantity
      );
      const shippingCreditsByUnit = allocateReferralAmountByUnits(
        referralNumber(row.shipping_credits),
        displayQuantity
      );
      const promotionalRebatesByUnit = allocateReferralAmountByUnits(
        Math.abs(referralNumber(row.promotional_rebates)),
        displayQuantity
      );
      const giftWrapCreditsByUnit = allocateReferralAmountByUnits(
        referralNumber(row.gift_wrap_credits),
        displayQuantity
      );
      const applicableByUnit = allocateReferralAmountByUnits(
        applicable,
        displayQuantity
      );
      const chargedByUnit = allocateReferralAmountByUnits(
        charged,
        displayQuantity
      );
      const fba = getFbaValues(row);
      if (Number.isFinite(fba.applicable) && fba.applicable > 0) {
        const sku = String(row.sku ?? "").trim().toLowerCase();
        baseFbaApplicableBySku.set(sku, (baseFbaApplicableBySku.get(sku) ?? 0) + fba.applicable);
      }
      const fbaApplicableByUnit = Number.isFinite(fba.applicable)
        ? allocateReferralAmountByUnits(fba.applicable, displayQuantity) : [];
      const fbaChargedByUnit = fba.charged !== null
        ? allocateReferralAmountByUnits(fba.charged, displayQuantity) : [];

      for (let unitIndex = 0; unitIndex < displayQuantity; unitIndex++) {
        const unitApplicable = applicableByUnit[unitIndex] ?? 0;
        const unitCharged = chargedByUnit[unitIndex] ?? 0;
        const unitDifference =
          Math.round((unitCharged - unitApplicable) * 100) / 100;
        // Classification belongs to the source order/SKU comparison. Splitting
        // its amounts into unit pennies must not change its affected-unit count.
        const unitStatus = rowStatus === "Accurate" ? "Ok" : rowStatus;
        const { applicable: unitFbaApplicable, charged: unitFbaCharged, difference: unitFbaDifference } = reconcileFbaAmounts(
          fbaApplicableByUnit[unitIndex] ?? null, fbaChargedByUnit[unitIndex] ?? null
        );
        const unitFbaStatus = getFbaStatus(unitFbaDifference);

        orderRows.push([
          orderRows.length + 1,
          row.order_id ?? "",
          row.sku ?? "",
          row.product_name ?? "",
          1,
          productSalesByUnit[unitIndex] ?? 0,
          shippingCreditsByUnit[unitIndex] ?? 0,
          promotionalRebatesByUnit[unitIndex] ?? 0,
          giftWrapCreditsByUnit[unitIndex] ?? 0,
          total,
          referralNumber(row.referral_fee_per),
          unitApplicable,
          unitCharged,
          unitDifference,
          unitStatus,
          unitFbaApplicable ?? "Unavailable",
          unitFbaCharged ?? "Unavailable",
          unitFbaDifference ?? "Unavailable",
          unitFbaStatus,
        ]);
      }
    });

    orderRowsBySheet.set(sheetName, orderRows);
  }
  const exportedOrderRows = Array.from(orderRowsBySheet.values()).flat();
  const detailBySku = new Map<string, any[][]>();
  for (const row of exportedOrderRows) {
    const sku = String(row[2] ?? "").trim().toLowerCase();
    const rows = detailBySku.get(sku) ?? [];
    rows.push(row);
    detailBySku.set(sku, rows);
  }
  // The P&L owns net FBA period charges (including posted credits). Allocate
  // those SKU totals over FBA unit detail; preserve referral diagnostics.
  // Keep zero-applicable FBA rows excluded, even when they carry ledger amounts.
  const netTargets = new Map(netFeeRows.filter((row) => row.has_pnl_fba_fees &&
    !String(row.sku ?? "").startsWith("Charge -") && !isReferralTotalLabel(row.sku))
    .map((row) => [String(row.sku ?? "").trim().toLowerCase(), row]));
  const allocateNetAmount = (rows: any[][], column: number, target: number, weightsColumn = column) => {
    const cents = Math.round(target * 100);
    const weights = rows.map((row) => Math.abs(referralNumber(row[weightsColumn])));
    const weightTotal = weights.reduce((sum, value) => sum + value, 0);
    const shares = weights.map((weight) => Math.abs(cents) *
      (weightTotal ? weight / weightTotal : 1 / rows.length));
    const allocated = shares.map(Math.floor);
    let remainder = Math.abs(cents) - allocated.reduce((sum, value) => sum + value, 0);
    const order = shares.map((share, index) => ({ index, fraction: share - allocated[index] }))
      .sort((a, b) => b.fraction - a.fraction || a.index - b.index);
    for (const { index } of order) {
      if (remainder <= 0) break;
      allocated[index]++;
      remainder--;
    }
    rows.forEach((row, index) => { row[column] = Math.sign(cents) * allocated[index] / 100; });
  };
  for (const [sku, rows] of detailBySku) {
    const target = netTargets.get(sku);
    if (!target) continue;
    const accurateRows = rows.filter((row) => row[14] === "Ok");
    if (accurateRows.length) {
      // Preserve every diagnostic variance and its source classification. Net
      // period credits reduce the accurate portion equally in both columns.
      // Independent allocation of applicable/charged would invent variances.
      const varianceCharged = sumReferralFbaAmounts(
        rows.filter((row) => row[14] !== "Ok").map((row) => row[12])
      )!;
      const netAccurate = (Math.round(referralNumber(target.selling_fees) * 100)
        - Math.round(varianceCharged * 100)) / 100;
      allocateNetAmount(accurateRows, 12, netAccurate);
      accurateRows.forEach((row) => { row[11] = row[12]; row[13] = 0; });
    }
    const fbaRows = rows.filter((row) => typeof row[15] === "number" && row[15] > 0);
    const missingFbaRows = rows.filter((row) => typeof row[15] !== "number" && typeof row[16] === "number");
    const chargeRows = [...fbaRows, ...missingFbaRows];
    if (chargeRows.length) {
      // Include unpriced shipments in the net charge allocation. Moving their
      // charges onto priced units would compare a full period with partial rates.
      allocateNetAmount(chargeRows, 16, referralNumber(target.fba_fees));
    }
    if (fbaRows.length) {
      const netCharged = sumReferralFbaAmounts(fbaRows.map((row) => row[16]))!;
      const applicable = baseFbaApplicableBySku.get(sku) ??
        sumReferralFbaAmounts(fbaRows.map((row) => row[15]))!;
      const netApplicable = Math.min(applicable, netCharged);
      const netDifference = (Math.round(netCharged * 100) - Math.round(netApplicable * 100)) / 100;
      const originalVarianceRows = fbaRows.filter((row) => typeof row[17] === "number" && row[17] > 0);
      const varianceRows = originalVarianceRows.length ? originalVarianceRows : fbaRows;
      // Allocate the comparable difference once, preserving existing affected
      // units where possible. Separately scaling expected and charged fees
      // creates artificial over/undercharges that cancel only at the total.
      allocateNetAmount(varianceRows, 17, netDifference, originalVarianceRows.length ? 17 : 16);
      const affected = new Set(varianceRows);
      fbaRows.forEach((row) => { if (!affected.has(row)) row[17] = 0; });
      if (netDifference > 0 && varianceRows.some((row) => row[17] > row[16])) {
        // A net credit can reduce a unit's charge below its allocated variance.
        // Charged-cent weights keep the allocation within each unit's charge.
        allocateNetAmount(fbaRows, 17, netDifference, 16);
      }
      fbaRows.forEach((row) => {
        row[15] = (Math.round(row[16] * 100) - Math.round(row[17] * 100)) / 100;
      });
    }
    rows.forEach((row) => {
      if (typeof row[15] === "number" && typeof row[16] === "number") {
        row[17] = (Math.round(row[16] * 100) - Math.round(row[15] * 100)) / 100;
        row[18] = row[17] === 0 ? "Ok" : row[17] > 0 ? "Overcharged" : "Undercharged";
      }
    });
  }
  if (netTargets.size) {
    for (const config of orderSheetConfigs) {
      const rows = exportedOrderRows.filter((row) => {
        // Classify each unit on its own fees. Accurate units from the same
        // order belong in Accurately Charged, not as variance-sheet context.
        const variance = row[14] !== "Ok" || row[18] !== "Ok";
        return config.includeVarianceOrders === variance;
      });
      rows.forEach((row, index) => { row[0] = index + 1; });
      orderRowsBySheet.set(config.sheetName, rows);
    }
  }
  const correctedFbaBySku = new Map(Array.from(detailBySku, ([sku, rows]) =>
    [sku, summarizeReferralFbaRows(rows)]));
  const correctedRefChargedBySku = new Map(Array.from(detailBySku, ([sku, rows]) =>
    [sku, sumReferralFbaAmounts(rows.map((row) => row[12]))!]));
  const correctedRefApplicableBySku = new Map(Array.from(detailBySku, ([sku, rows]) =>
    [sku, sumReferralFbaAmounts(rows.map((row) => row[11]))!]));
  const referralTotal = {
    applicable: sumReferralFbaAmounts(exportedOrderRows.map((row) => row[11]))!,
    charged: sumReferralFbaAmounts(exportedOrderRows.map((row) => row[12]))!,
    difference: sumReferralFbaAmounts(exportedOrderRows.map((row) => row[13]))!,
  };

  return { orderRowsBySheet, exportedOrderRows, detailBySku, correctedFbaBySku, orderSheetConfigs,
    hasNetFees: netTargets.size > 0,
    correctedRefChargedBySku, correctedRefApplicableBySku, referralTotal,
    total: summarizeReferralFbaRows(exportedOrderRows) };
}

export function exportReferralFeesExcel({
  filename,
  countryName,
  periodLabel,
  currencyCode = "",
  titleCountry,
  platformLabel = "Phormula",
  companyName = "",
  brandName = "",
  feeSummaryRows,
  productRows,
  ordersByStatus,
  fbaOrders = [],
  netFeeRows = [],
  cardSummary,
}: ReferralFeesExcelParams) {
  if (!feeSummaryRows.length && !productRows.length && !ordersByStatus.length) {
    return;
  }

  const workbook = XLSX.utils.book_new();
  const reportCountry = titleCountry || String(countryName || "").toUpperCase();
  const { orderRowsBySheet, exportedOrderRows, detailBySku, correctedFbaBySku, orderSheetConfigs,
    hasNetFees, correctedRefChargedBySku, correctedRefApplicableBySku } =
    buildReferralFeeDetails({ feeSummaryRows, ordersByStatus, fbaOrders, netFeeRows });

  /* ---------------- Sheet 1: Summary ---------------- */
  const summaryColumnCount = 10;
  const summaryHeaderTop = [
    "Referral Fee Status",
    "Net Sales",
    "Referral Fees",
    "",
    "",
    "",
    "FBA Fees",
    "",
    "",
    "",
  ];
  const summaryHeaderSub = [
    "",
    "",
    "Orders",
    "Applicable",
    "Charged",
    "Difference",
    "Orders",
    "Applicable",
    "Charged",
    "Difference",
  ];
  const summaryHeaderSigns = [
    "",
    "(+)",
    "",
    "(-)",
    "(-)",
    "(+/-)",
    "",
    "(-)",
    "(-)",
    "(+/-)",
  ];
  const getSummaryCharged = (row: ReferralFeeSummaryExportRow) =>
    referralNumber(row.refFeesCharged);
  const correctedSummaryChargedTotal = feeSummaryRows
    .filter((row) => !isReferralTotalLabel(row.label))
    .reduce((total, row) => total + getSummaryCharged(row), 0);
  // Product-wise reports net period fees; status rows describe shipment fees.
  // Keep the net grand total rather than replacing it with gross shipment fees.
  const productReferralTotal = productRows.length
    ? aggregateReferralProductRows(productRows, cardSummary).slice(-1)[0] : undefined;
  const summaryTotalSource = feeSummaryRows.find((row) => isReferralTotalLabel(row.label));
  const summaryReferralApplicable = productReferralTotal
    ? referralNumber(productReferralTotal[5])
    : firstReferralNumber(cardSummary.refFeesApplicable, summaryTotalSource?.refFeesApplicable,
        feeSummaryRows.filter((row) => !isReferralTotalLabel(row.label))
          .reduce((sum, row) => sum + referralNumber(row.refFeesApplicable), 0));
  const summaryReferralCharged = productReferralTotal
    ? referralNumber(productReferralTotal[6])
    : firstReferralNumber(cardSummary.refFeesApplied, summaryTotalSource?.refFeesCharged,
        correctedSummaryChargedTotal);
  const getSummaryDifference = (row: ReferralFeeSummaryExportRow) => {
    const label = String(row.label ?? "").trim().toLowerCase();
    const applicable = referralNumber(row.refFeesApplicable);
    const charged = getSummaryCharged(row);
    const absoluteDifference =
      Math.round(Math.abs(applicable - charged) * 100) / 100;

    if (label === "charge - undercharged") return -absoluteDifference;
    if (label === "charge - overcharged") return absoluteDifference;
    return 0;
  };
  const visibleSummaryRows = feeSummaryRows.filter((row) => {
    const label = String(row.label ?? "").toLowerCase().replace(/[^a-z]/g, "");
    return !["chargenoreferallfee", "chargenoreferralfee", "chargenoreferralfees", "netfeeadjustments"].includes(label);
  });
  const fbaStatusLabels: Record<string, string> = {
    Accurate: "Ok", Undercharged: "Undercharged", Overcharged: "Overcharged",
    "Needs data": "Unavailable",
  };
  const summaryFbaStatus = (label: string) => {
    const status = label.replace(/^Charge\s*-\s*/i, "").trim();
    return normalizeReferralOrderStatus(status) || status;
  };
  // A missing-data or FBA-only status must remain visible in the rollup.
  for (const [label, fbaStatus] of Object.entries(fbaStatusLabels)) {
    if (exportedOrderRows.some((row) => row[18] === fbaStatus) &&
        !visibleSummaryRows.some((row) => summaryFbaStatus(String(row.label ?? "")) === label)) {
      const totalIndex = visibleSummaryRows.findIndex((row) => isReferralTotalLabel(row.label));
      visibleSummaryRows.splice(totalIndex < 0 ? visibleSummaryRows.length : totalIndex, 0,
        { label: `Charge - ${label}`, units: 0 });
    }
  }
  const includedSummaryUnits = visibleSummaryRows.reduce((sum, row) =>
    isReferralTotalLabel(row.label) ? sum : sum + Math.round(referralNumber(row.units)), 0);
  const summaryRows = visibleSummaryRows.map((row) => {
    const isTotal = isReferralTotalLabel(row.label);
    const status = summaryFbaStatus(String(row.label ?? ""));
    const referralRows = isTotal ? exportedOrderRows
      : exportedOrderRows.filter((order) => order[14] === fbaStatusLabels[status]);
    const applicable = hasNetFees ? sumReferralFbaAmounts(referralRows.map((order) => order[11]))!
      : referralNumber(isTotal ? summaryReferralApplicable : row.refFeesApplicable);
    const charged = hasNetFees ? sumReferralFbaAmounts(referralRows.map((order) => order[12]))!
      : referralNumber(
      isTotal ? summaryReferralCharged : getSummaryCharged(row)
    );
    const difference = hasNetFees ? sumReferralFbaAmounts(referralRows.map((order) => order[13]))! : isTotal
      ? sumReferralFbaAmounts(visibleSummaryRows.filter((detail) => !isReferralTotalLabel(detail.label))
        .map(getSummaryDifference))!
      : getSummaryDifference(row);
    const fba = summarizeReferralFbaRows(isTotal ? exportedOrderRows
      : exportedOrderRows.filter((order) => order[18] === fbaStatusLabels[status]));
    return [
      row.label ?? "",
      referralNumber(isTotal ? cardSummary.sales ?? row.sales : row.sales),
      Math.round(
        referralNumber(isTotal ? includedSummaryUnits : row.units)
      ),
      applicable,
      charged,
      difference,
      fba.units,
      fba.applicable,
      fba.charged,
      fba.difference,
    ];
  });
  const summaryTopRows = buildReferralTopRows({
    title: `Amazon ${reportCountry} - Referral Fees Reconciliation Summary - ${periodLabel}`,
    countryName,
    titleCountry: reportCountry,
    periodLabel,
    currencyCode,
    platformLabel,
    companyName,
    brandName,
    columnCount: summaryColumnCount,
  });
  const summaryHeaderRow = summaryTopRows.length;
  summaryTopRows[summaryHeaderRow - 1][0] = hasNetFees
    ? "Net P&L fees applied to accurate units by SKU; original referral classifications and variances are preserved."
    : "Difference totals sum the referral status variances; charged totals use net P&L fees.";
  const summaryWorksheet = XLSX.utils.aoa_to_sheet([
    ...summaryTopRows,
    summaryHeaderTop,
    summaryHeaderSub,
    summaryHeaderSigns,
    ...summaryRows,
  ]);
  summaryWorksheet["!merges"] = [
    {
      s: { r: summaryHeaderRow - 1, c: 0 },
      e: { r: summaryHeaderRow - 1, c: summaryColumnCount - 1 },
    },
    ...Array.from({ length: 2 }, (_, column) => ({
      s: { r: summaryHeaderRow, c: column },
      e: { r: summaryHeaderRow + 1, c: column },
    })),
    {
      s: { r: summaryHeaderRow, c: 2 },
      e: { r: summaryHeaderRow, c: 5 },
    },
    {
      s: { r: summaryHeaderRow, c: 6 },
      e: { r: summaryHeaderRow, c: 9 },
    },
    {
      s: { r: summaryHeaderRow + 1, c: 6 },
      e: { r: summaryHeaderRow + 2, c: 6 },
    },
    {
      s: { r: summaryHeaderRow + 1, c: 2 },
      e: { r: summaryHeaderRow + 2, c: 2 },
    },
  ];
  summaryWorksheet["!cols"] = [
    { wch: 28 },
    { wch: 16 },
    { wch: 12 },
    { wch: 24 },
    { wch: 21 },
    { wch: 16 },
    { wch: 12 },
    { wch: 24 },
    { wch: 21 },
    { wch: 16 },
  ];
  applyReferralSheetTitle({
    ws: summaryWorksheet,
    columnCount: summaryColumnCount,
  });
  applyReferralTableStyles({
    ws: summaryWorksheet,
    headerStartRow: summaryHeaderRow,
    headerRowCount: 3,
    dataRowCount: summaryRows.length,
    columnCount: summaryColumnCount,
    leftAlignedColumns: new Set([0]),
    numericColumns: new Set([1, 2, 3, 4, 5, 6, 7, 8, 9]),
    integerColumns: new Set([2, 6]),
    zeroAmountColumns: new Set([7, 8, 9]),
    totalDataRows: summaryRows
      .map((_, index) => (isReferralTotalLabel(visibleSummaryRows[index]?.label) ? index : -1))
      .filter((index) => index >= 0),
  });
  XLSX.utils.book_append_sheet(
    workbook,
    summaryWorksheet,
    safeSheetName("Summary")
  );

  /* ---------------- Sheet 2: Product-wise breakdown ---------------- */
  const productColumnCount = 13;
  const productHeaderTop = [
    "S.No.",
    "Product Name",
    "SKU",
    "Units",
    "Net Sales",
    "Referral Fees",
    "",
    "FBA Fees",
    "",
    "Other Fees",
    "",
    "Total Fees",
    "",
  ];
  const productHeaderSub = [
    "",
    "",
    "",
    "",
    "",
    "Applicable",
    "Charged",
    "Applicable",
    "Charged",
    "Applicable",
    "Charged",
    "Applicable",
    "Charged",
  ];
  const productHeaderSigns = [
    "",
    "",
    "",
    "(+)",
    "(+)",
    "(-)",
    "(-)",
    "(-)",
    "(-)",
    "(-)",
    "(-)",
    "(-)",
    "(-)",
  ];
  const reconciledProductRows = [...productRows];
  // Keep products present in detail even if the monthly product response omitted them.
  for (const [sku, rows] of detailBySku) {
    if (!productRows.some((row) => !row._isTotal && !isReferralTotalLabel(row.productName) &&
        String(row.sku ?? "").trim().toLowerCase() === sku &&
        String(row.productName ?? row.product_name ?? "").trim())) {
      reconciledProductRows.push({ sku: rows[0][2], productName: rows[0][3] || rows[0][2] || "Unspecified product",
        units: rows.length, fba_applicable: 0, fba_charged: 0, total_applicable: 0, total_charged: 0 });
    }
  }
  const productDataRows = aggregateReferralProductRows(
    reconciledProductRows, cardSummary, hasNetFees ? correctedRefChargedBySku : new Map(), correctedFbaBySku,
    hasNetFees ? correctedRefApplicableBySku : new Map(),
  );
  const productTopRows = buildReferralTopRows({
    title: `Amazon ${reportCountry} - Referral Fees Productwise Breakdown - ${periodLabel}`,
    countryName,
    titleCountry: reportCountry,
    periodLabel,
    currencyCode,
    platformLabel,
    companyName,
    brandName,
    columnCount: productColumnCount,
    anchorCol1Based: 12,
  });
  const productHeaderRow = productTopRows.length;
  const productWorksheet = XLSX.utils.aoa_to_sheet([
    ...productTopRows,
    productHeaderTop,
    productHeaderSub,
    productHeaderSigns,
    ...productDataRows,
  ]);
  productWorksheet["!merges"] = [
    ...Array.from({ length: 5 }, (_, column) => ({
      s: { r: productHeaderRow, c: column },
      e: { r: productHeaderRow + 1, c: column },
    })),
    ...[
      [5, 6],
      [7, 8],
      [9, 10],
      [11, 12],
    ].map(([start, end]) => ({
      s: { r: productHeaderRow, c: start },
      e: { r: productHeaderRow, c: end },
    })),
  ];
  productWorksheet["!cols"] = [
    { wch: 8 },
    { wch: 28 },
    { wch: 18 },
    { wch: 12 },
    { wch: 16 },
    ...Array.from({ length: 8 }, () => ({ wch: 17 })),
  ];
  applyReferralSheetTitle({
    ws: productWorksheet,
    columnCount: productColumnCount,
    anchorCol1Based: 12,
  });
  applyReferralTableStyles({
    ws: productWorksheet,
    headerStartRow: productHeaderRow,
    headerRowCount: 3,
    dataRowCount: productDataRows.length,
    columnCount: productColumnCount,
    leftAlignedColumns: new Set([1, 2]),
    numericColumns: new Set([0, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12]),
    integerColumns: new Set([0, 3]),
    zeroAmountColumns: new Set([7, 8, 11, 12]),
    totalDataRows: productDataRows.length ? [productDataRows.length - 1] : [],
  });
  XLSX.utils.book_append_sheet(
    workbook,
    productWorksheet,
    safeSheetName("Product-wise Breakdown")
  );

  /* ---------------- Sheets 3-4: Variance orders + accurately charged ---------------- */
  const orderHeaderTop = [
    "S. No",
    "Order ID",
    "SKU",
    "Product Name",
    "Quantity",
    "Net Sales",
    "",
    "",
    "",
    "",
    "Referral Fee %",
    "Referral Fees",
    "",
    "",
    "Referral Status",
    "FBA Fees",
    "",
    "",
    "FBA Status",
  ];
  const orderHeaderSub = [
    "",
    "",
    "",
    "",
    "",
    "Product Sales",
    "Shipping Credits",
    "Promotional Rebates",
    "Gift Wrap Credits",
    "Total",
    "",
    "Applicable",
    "Charged",
    "Difference",
    "",
    "Applicable",
    "Charged",
    "Difference",
    "",
  ];
  const orderHeaderSigns = [
    "",
    "",
    "",
    "",
    "(+)",
    "(+)",
    "(+)",
    "(-)",
    "(+)",
    "(+)",
    "(%)",
    "(-)",
    "(-)",
    "(+/-)",
    "",
    "(-)",
    "(-)",
    "(+/-)",
    "",
  ];
  const orderColumnCount = orderHeaderTop.length;
  for (const { sheetName, titleLabel } of orderSheetConfigs) {
    const orderRows = orderRowsBySheet.get(sheetName) ?? [];

    const orderTopRows = buildReferralTopRows({
      title: `Amazon ${reportCountry} - Referral and FBA Fee ${titleLabel} Orders - ${periodLabel}`,
      countryName,
      titleCountry: reportCountry,
      periodLabel,
      currencyCode,
      platformLabel,
      companyName,
      brandName,
      columnCount: orderColumnCount,
      anchorCol1Based: 12,
    });
    const orderHeaderRow = orderTopRows.length;
    if (hasNetFees) orderTopRows[orderHeaderRow - 1][0] =
      "Net fees applied to accurate units by SKU; original referral classifications and variance rows are preserved.";
    const ordersWorksheet = XLSX.utils.aoa_to_sheet([
      ...orderTopRows,
      orderHeaderTop,
      orderHeaderSub,
      orderHeaderSigns,
      ...orderRows.map((row) => row.map((value, column) =>
        [15, 16, 17].includes(column) ? toNumberLoose(value) ?? 0
          : column === 18 && value === "Unavailable" ? "Needs data" : value)),
    ]);
    ordersWorksheet["!merges"] = [
      ...(hasNetFees ? [{
        s: { r: orderHeaderRow - 1, c: 0 },
        e: { r: orderHeaderRow - 1, c: orderColumnCount - 1 },
      }] : []),
      ...Array.from({ length: 5 }, (_, column) => ({
        s: { r: orderHeaderRow, c: column },
        e: { r: orderHeaderRow + 1, c: column },
      })),
      {
        s: { r: orderHeaderRow, c: 5 },
        e: { r: orderHeaderRow, c: 9 },
      },
      {
        s: { r: orderHeaderRow, c: 10 },
        e: { r: orderHeaderRow + 1, c: 10 },
      },
      {
        s: { r: orderHeaderRow, c: 11 },
        e: { r: orderHeaderRow, c: 13 },
      },
      {
        s: { r: orderHeaderRow, c: 14 },
        e: { r: orderHeaderRow + 1, c: 14 },
      },
      {
        s: { r: orderHeaderRow, c: 15 },
        e: { r: orderHeaderRow, c: 17 },
      },
      {
        s: { r: orderHeaderRow, c: 18 },
        e: { r: orderHeaderRow + 1, c: 18 },
      },
    ];
    ordersWorksheet["!cols"] = [
      { wch: 8 },
      { wch: 22 },
      { wch: 18 },
      { wch: 28 },
      { wch: 12 },
      { wch: 16 },
      { wch: 16 },
      { wch: 18 },
      { wch: 18 },
      { wch: 22 },
      { wch: 16 },
      { wch: 24 },
      { wch: 21 },
      { wch: 16 },
      { wch: 16 },
      { wch: 24 },
      { wch: 21 },
      { wch: 16 },
      { wch: 18 },
    ];
    applyReferralSheetTitle({
      ws: ordersWorksheet,
      columnCount: orderColumnCount,
      anchorCol1Based: 12,
    });
    applyReferralTableStyles({
      ws: ordersWorksheet,
      headerStartRow: orderHeaderRow,
      headerRowCount: 3,
      dataRowCount: orderRows.length,
      columnCount: orderColumnCount,
      leftAlignedColumns: new Set([1, 2, 3]),
      numericColumns: new Set([0, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 15, 16, 17]),
      integerColumns: new Set([0, 4]),
      zeroAmountColumns: new Set([15, 16, 17]),
    });
    for (
      let row = orderHeaderRow + 3;
      row < orderHeaderRow + 3 + orderRows.length;
      row++
    ) {
      ensureReferralCell(ordersWorksheet, row, 10).z = '0.00"%"';
    }
    XLSX.utils.book_append_sheet(
      workbook,
      ordersWorksheet,
      safeSheetName(sheetName)
    );
  }

  XLSX.writeFile(workbook, filename);
}



/** Accepts "data:image/png;base64,...." or raw base64 */
const parseBase64 = (b64?: string | null) => {
  if (!b64) return null;
  const m = b64.match(/^data:(image\/\w+);base64,(.*)$/i);
  if (m) return { mime: m[1], base64: m[2] };
  // assume already base64 png
  return { mime: "image/png", base64: b64 };
};


export async function exportInventoryReconExcel(params: {
  filename: string;
  titleLine: string;

  countryName: string;
  titleCountry: string;
  platformLabel?: string;

  periodLabel: string;

  companyName: string;
  brandName: string;

  dataRows?: Record<string, any>[];
  lostCompRows?: Record<string, any>[];

  breakupChartBase64?: string | null;
  ageingChartBase64?: string | null;
  includeReconSheet?: boolean;
  includeLostCompSheet?: boolean;
  includeChartsSheet?: boolean;
}) {
  const {
    filename,
    titleLine,
    titleCountry,
    platformLabel = "Phormula",
    periodLabel,
    companyName,
    brandName,
    dataRows = [],
    lostCompRows = [],
    breakupChartBase64 = null,
    ageingChartBase64 = null,
    includeReconSheet = true,
    includeLostCompSheet = true,
    includeChartsSheet = true,
  } = params;

  const shouldExportReconSheet = includeReconSheet && dataRows.length > 0;
  const shouldExportLostCompSheet =
    includeLostCompSheet && lostCompRows.length > 0;

  if (!shouldExportReconSheet && !shouldExportLostCompSheet) return;

  const headers = Object.keys(dataRows[0] || {});
  const headerCount = headers.length || 1;

  const snoCol0 = headers.findIndex((h) =>
    String(h).toLowerCase().includes("s. no")
  );

  const productNameCol0 = headers.findIndex((h) =>
    String(h).toLowerCase().includes("product name")
  );

  const wb = new ExcelJS.Workbook();
  wb.creator = "Skinelements";
  wb.created = new Date();

  const tableBorder = {
    top: { style: "thin" as const, color: { argb: "FF000000" } },
    bottom: { style: "thin" as const, color: { argb: "FF000000" } },
    left: { style: "thin" as const, color: { argb: "FF000000" } },
    right: { style: "thin" as const, color: { argb: "FF000000" } },
  };

const whiteFill = {
  type: "pattern" as const,
  pattern: "solid" as const,
  fgColor: { argb: "FFFFFFFF" },
};

const totalFill = whiteFill;

  type HeaderMeta = {
    raw: string;
    group: string;
    subHeader: string;
    isGrouped: boolean;
  };

  const parseHeaderMeta = (header: string): HeaderMeta => {
    const value = String(header || "");
    const separator = " - ";
    const index = value.indexOf(separator);

    if (index > -1) {
      return {
        raw: value,
        group: value.slice(0, index).trim(),
        subHeader: value.slice(index + separator.length).trim(),
        isGrouped: true,
      };
    }

    return {
      raw: value,
      group: value,
      subHeader: "",
      isGrouped: false,
    };
  };

  const headerMeta = headers.map(parseHeaderMeta);

  const getSignForExportHeader = (header: string) => {
    const h = String(header || "").toLowerCase();

    if (!h.startsWith("other items - ")) return "";

    if (h.includes(" - total")) return "";
    if (h.includes(" - found")) return "(-)";

    return "(+)";
  };

const getSignFontColor = (sign: string) => {
  if (sign === "(+)") return "FF008000";
  if (sign === "(-)") return "FFFF0000";
  return "FF000000";
};

 const styleHeaderCell = (cell: any) => {
  cell.font = {
    bold: true,
    size: 11,
    color: { argb: "FF000000" },
  };
  cell.fill = whiteFill;
  cell.alignment = {
    horizontal: "center",
    vertical: "middle",
    wrapText: true,
  };
  cell.border = tableBorder;
};

 const styleSignCell = (cell: any, sign: string) => {
  cell.font = {
    bold: true,
    size: 11,
    color: { argb: "FF000000" },
  };
  cell.fill = whiteFill;
  cell.alignment = {
    horizontal: "center",
    vertical: "middle",
    wrapText: false,
  };
  cell.border = tableBorder;
};

  /* =========================
     Sheet 1: Inventory Recon
  ========================= */
  if (shouldExportReconSheet) {
    const ws1 = wb.addWorksheet(safeSheetName("Inventory Recon"), {
      views: [{ state: "frozen", xSplit: 0, ySplit: 10 }],
    });

    ws1.mergeCells(1, 1, 1, headerCount);
    ws1.getCell(1, 1).value = titleLine || "";
    ws1.getCell(1, 1).font = { bold: false };
    ws1.getCell(1, 1).alignment = {
      horizontal: "left",
      vertical: "middle",
    };

    ws1.getCell(2, 1).value = `Company Name : ${companyName || ""}`;
    ws1.getCell(2, 1).alignment = { horizontal: "left" };

    ws1.getCell(3, 1).value = `Brand Name : ${brandName || ""}`;
    ws1.getCell(3, 1).alignment = { horizontal: "left" };

    ws1.getCell(4, 1).value = `Country : ${titleCountry}`;
    ws1.getCell(5, 1).value = `Platform : ${platformLabel}`;
    ws1.getCell(6, 1).value = `Period : ${periodLabel}`;

    const groupHeaderRowNumber = 8;
    const subHeaderRowNumber = 9;
    const signRowNumber = 10;

    const groupHeaderRow = ws1.getRow(groupHeaderRowNumber);
    const subHeaderRow = ws1.getRow(subHeaderRowNumber);
    const signRow = ws1.getRow(signRowNumber);

    groupHeaderRow.height = 30;
    subHeaderRow.height = 42;
    signRow.height = 22;

    for (let c = 1; c <= headerCount; c++) {
      const meta = headerMeta[c - 1];
      const sign = getSignForExportHeader(meta.raw);

      const groupCell = groupHeaderRow.getCell(c);
      const subCell = subHeaderRow.getCell(c);
      const signCell = signRow.getCell(c);

      groupCell.value = meta.group;
      subCell.value = meta.isGrouped ? meta.subHeader : "";
      signCell.value = sign;

      styleHeaderCell(groupCell);
      styleHeaderCell(subCell);
      styleSignCell(signCell, sign);
    }

    // Merge headers to match UI grouped header/sub-header layout
    let c = 1;

    while (c <= headerCount) {
      const meta = headerMeta[c - 1];

      if (!meta.isGrouped) {
        ws1.mergeCells(groupHeaderRowNumber, c, subHeaderRowNumber, c);
        c++;
        continue;
      }

      let end = c;

      while (
        end + 1 <= headerCount &&
        headerMeta[end]?.isGrouped &&
        headerMeta[end]?.group === meta.group
      ) {
        end++;
      }

      if (end > c) {
        ws1.mergeCells(groupHeaderRowNumber, c, groupHeaderRowNumber, end);
      }

      c = end + 1;
    }

    const startDataRow = signRowNumber + 1;

    dataRows.forEach((r, idx) => {
      const row = ws1.getRow(startDataRow + idx);

      headers.forEach((h, c0) => {
        const cell = row.getCell(c0 + 1);
        const v = r?.[h] ?? "";

        if (c0 === snoCol0) {
          cell.value = v === null || v === undefined ? "" : String(v);
          cell.numFmt = "@";
          cell.alignment = {
            horizontal: "center",
            vertical: "middle",
          };
        } else {
          const n = toNumberLoose(v);

          if (n !== null) {
            const isCoverageRatioColumn = String(h)
              .toLowerCase()
              .includes("inventory coverage ratio");

            cell.value = isCoverageRatioColumn ? Number(n.toFixed(2)) : Math.trunc(n);
            cell.numFmt = isCoverageRatioColumn ? "0.00" : "#,##0";
            cell.alignment = {
              horizontal: "center",
              vertical: "middle",
            };
          } else {
            cell.value = v;
            cell.alignment = {
              horizontal: c0 === productNameCol0 ? "left" : "center",
              vertical: "middle",
            };
          }
        }

        cell.font = {
          size: 11,
          color: { argb: "FF000000" },
        };
        cell.fill = whiteFill;
        cell.border = tableBorder;
      });
    });

    ws1.views = [{ state: "frozen", xSplit: 0, ySplit: signRowNumber }];

    ws1.columns = headers.map((h) => {
      const meta = parseHeaderMeta(h);
      const label = meta.subHeader || meta.group || String(h);

      if (label.toLowerCase().includes("product name")) return { width: 18 };
      if (label.toLowerCase() === "sku") return { width: 16 };
      if (label.toLowerCase().includes("inventory coverage")) return { width: 18 };
      if (label.toLowerCase().includes("transit")) return { width: 16 };

      return {
        width: Math.min(Math.max(String(label).length + 3, 11), 22),
      };
    });

    if (productNameCol0 >= 0) {
      const totalCandidates = new Set(["total", "grand total"]);

      for (let i = 0; i < dataRows.length; i++) {
        const rowNum = startDataRow + i;
        const cellVal = String(
          ws1.getCell(rowNum, productNameCol0 + 1).value ?? ""
        )
          .trim()
          .toLowerCase();

        if (totalCandidates.has(cellVal)) {
          const row = ws1.getRow(rowNum);

          for (let col = 1; col <= headerCount; col++) {
            const cell = row.getCell(col);

            cell.font = {
              ...(cell.font || {}),
              bold: true,
              size: 11,
              color: { argb: "FF000000" },
            };
            cell.fill = totalFill;
            cell.border = tableBorder;
          }
        }
      }
    }
  }

  /* =========================
     Sheet 2: Lost vs Compensation
  ========================= */
  if (shouldExportLostCompSheet) {
    const lostHeaders = Object.keys(lostCompRows[0] || {}).filter(
      (h) => h !== "__isTotal"
    );

    const lostHeaderCount = lostHeaders.length || 1;

    const productNameCol0Lost = lostHeaders.findIndex((h) =>
      String(h).toLowerCase().includes("product name")
    );

    const snoCol0Lost = lostHeaders.findIndex((h) =>
      String(h).toLowerCase().includes("s. no")
    );

    const wsLost = wb.addWorksheet(safeSheetName("Lost vs Compensation"), {
      views: [{ state: "frozen", xSplit: 0, ySplit: 8 }],
    });

    wsLost.mergeCells(1, 1, 1, lostHeaderCount);
    wsLost.getCell(1, 1).value = `${titleLine} - Lost vs Compensation`;
    wsLost.getCell(1, 1).font = { bold: false };
    wsLost.getCell(1, 1).alignment = {
      horizontal: "left",
      vertical: "middle",
    };

    wsLost.getCell(2, 1).value = `Company Name : ${companyName || ""}`;
    wsLost.getCell(2, 1).alignment = { horizontal: "left" };

    wsLost.getCell(3, 1).value = `Brand Name : ${brandName || ""}`;
    wsLost.getCell(3, 1).alignment = { horizontal: "left" };

    wsLost.getCell(4, 1).value = `Country : ${titleCountry}`;
    wsLost.getCell(5, 1).value = `Platform : ${platformLabel}`;
    wsLost.getCell(6, 1).value = `Period : ${periodLabel}`;

    const lostHeaderRowNumber = 8;
    const lostHeaderRow = wsLost.getRow(lostHeaderRowNumber);

    lostHeaders.forEach((h, i) => {
      const cell = lostHeaderRow.getCell(i + 1);

      cell.value = h;
      cell.font = {
        bold: true,
        size: 11,
        color: { argb: "FF000000" },
      };
      cell.fill = whiteFill;
      cell.alignment = {
        horizontal: "center",
        vertical: "middle",
        wrapText: false,
      };
      cell.border = tableBorder;
    });

    lostHeaderRow.height = 18;

    const lostStartDataRow = lostHeaderRowNumber + 1;

    lostCompRows.forEach((r, idx) => {
      const row = wsLost.getRow(lostStartDataRow + idx);

      lostHeaders.forEach((h, c0) => {
        const cell = row.getCell(c0 + 1);
        const v = r?.[h] ?? "";

        if (c0 === snoCol0Lost) {
          cell.value = v === null || v === undefined ? "" : String(v);
          cell.numFmt = "@";
          cell.alignment = {
            horizontal: "center",
            vertical: "middle",
          };
        } else {
          const n = toNumberLoose(v);

          if (n !== null) {
            cell.value = Math.trunc(n);
            cell.numFmt = "#,##0";
            cell.alignment = {
              horizontal: "center",
              vertical: "middle",
            };
          } else {
            cell.value = v;
            cell.alignment = {
              horizontal: c0 === productNameCol0Lost ? "left" : "center",
              vertical: "middle",
            };
          }
        }

        cell.font = {
          size: 11,
          color: { argb: "FF000000" },
        };
        cell.fill = whiteFill;
        cell.border = tableBorder;
      });
    });

    wsLost.columns = lostHeaders.map((h) => ({
      width: Math.min(Math.max(String(h).length + 2, 12), 40),
    }));

    if (productNameCol0Lost >= 0) {
      const totalCandidates = new Set(["total", "grand total"]);

      for (let i = 0; i < lostCompRows.length; i++) {
        const rowNum = lostStartDataRow + i;
        const cellVal = String(
          wsLost.getCell(rowNum, productNameCol0Lost + 1).value ?? ""
        )
          .trim()
          .toLowerCase();

        if (totalCandidates.has(cellVal)) {
          const row = wsLost.getRow(rowNum);

          for (let col = 1; col <= lostHeaderCount; col++) {
            const cell = row.getCell(col);

            cell.font = {
              ...(cell.font || {}),
              bold: true,
              size: 11,
              color: { argb: "FF000000" },
            };
            cell.fill = totalFill;
            cell.border = tableBorder;
          }
        }
      }
    }
  }

  /* =========================
     Sheet 3: Inventory Charts
  ========================= */
  if (includeChartsSheet) {
    const ws2 = wb.addWorksheet(safeSheetName("Inventory Charts"));

    ws2.getCell("A1").value = titleLine || "";
    ws2.getCell("A1").font = { bold: false };

    ws2.getCell("A2").value = `Company Name : ${companyName || ""}`;
    ws2.getCell("A3").value = `Brand Name : ${brandName || ""}`;
    ws2.getCell("A4").value = `Country : ${titleCountry}`;
    ws2.getCell("A5").value = `Platform : ${platformLabel}`;
    ws2.getCell("A6").value = `Period : ${periodLabel}`;

    const breakupImg = parseBase64(breakupChartBase64);
    const ageingImg = parseBase64(ageingChartBase64);

    let rowCursor = 8;

    const addImageBlock = (
      label: string,
      img: { mime: string; base64: string } | null
    ) => {
      ws2.getCell(`A${rowCursor}`).value = label;
      ws2.getCell(`A${rowCursor}`).font = { bold: true, size: 12 };

      rowCursor += 1;

      if (!img) {
        ws2.getCell(`A${rowCursor}`).value = `No chart image available: ${label}`;
        rowCursor += 3;
        return;
      }

      const ext = img.mime.toLowerCase().includes("jpeg") ? "jpeg" : "png";

      const imageId = wb.addImage({
        base64: `data:${img.mime};base64,${img.base64}`,
        extension: ext as "png" | "jpeg",
      });

      ws2.addImage(imageId, {
        tl: { col: 0, row: rowCursor - 1 },
        ext: { width: 1400, height: 520 },
      });

      rowCursor += 26;
    };

    addImageBlock("Inventory Breakup", breakupImg);

    rowCursor += 2;

    addImageBlock("Inventory Ageing", ageingImg);
  }

  const buf = await wb.xlsx.writeBuffer();

  saveAs(
    new Blob([buf], {
      type: "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
    }),
    filename
  );
}

export async function exportProductwiseTrendsExcel(params: {
  filename: string;

  // Header content (same structure as exportInventoryReconExcel)
  titleLine: string;          // e.g. "Phormula UK - Productwise Trends - Jan'26"
  titleCountry: string;       // "UK" | "US" | "Global"
  platformLabel?: string;     // "Phormula"
  periodLabel: string;        // "Jan'26"

  companyName: string;
  brandName: string;

  currencyLabel?: string;     // e.g. "$" / "£" / "₹" (symbol)

  // ✅ NEW: CountryCard-like tiles (Sheet 1)
  countryCards?: Array<{
    countryKey: string;
    countryLabel: string;

    totalSales: number;
    totalUnits: number;
    totalProfit: number;

    avgMonthlySales: number;
    avgSellingPrice: number;
    cm1ProfitPct: number;

    bestSalesMonth: string;
    bestSalesValue: number;

    bestUnitsMonth: string;
    bestUnitsValue: number;

    bestProfitMonth: string;
    bestProfitValue: number;
  }>;

  // Optional: table data (Sheet 1)
  table?: {
    headers: string[];        // e.g. ["Month", "UK Net Sales", "Global Net Sales", ...]
    rows: (string | number | null)[][]; // each row matches headers length
  };

  // Sheet 2 images (base64)
  salesCm1ChartBase64?: string | null; // "data:image/png;base64,...." OR raw base64
  unitsChartBase64?: string | null;    // "data:image/png;base64,...." OR raw base64

  // Optional: image sizing
  chartWidth?: number;        // default 1400
  chartHeight?: number;       // default 520
}) {
  const {
    filename,
    titleLine,
    titleCountry,
    platformLabel = "Phormula",
    periodLabel,
    companyName,
    brandName,
    currencyLabel = "",
    countryCards = [],
    table,
    salesCm1ChartBase64 = null,
    unitsChartBase64 = null,
    chartWidth = 900,
    chartHeight = 360,
  } = params;

  const wb = new ExcelJS.Workbook();
  wb.creator = "Skinelements";
  wb.created = new Date();

  // -------------------------
  // Sheet 1: Performance (Header + Optional Table)
  // -------------------------
  const ws1 = wb.addWorksheet(safeSheetName("Performance"));

  const headerCount = Math.max(13, table?.headers?.length || 0);

  const moneyFmt0 = `${currencyLabel || ""}#,##0`;
  const moneyFmt2 = `${currencyLabel || ""}#,##0.00`;
  const unitsFmt0 = `#,##0`;
  const pctFmt = `0.00"%"`;

  const setBoxBorder = (ws: ExcelJS.Worksheet, r1: number, c1: number, r2: number, c2: number) => {
    for (let r = r1; r <= r2; r++) {
      for (let c = c1; c <= c2; c++) {
        ws.getCell(r, c).border = {
          top: { style: "thin" },
          left: { style: "thin" },
          bottom: { style: "thin" },
          right: { style: "thin" },
        };
      }
    }
  };

  const writeTile = (
    ws: ExcelJS.Worksheet,
    topRow: number,
    leftCol: number,
    title: string,
    value: string | number,
    numFmt?: string
  ) => {
    // each tile spans 2 columns x 2 rows
    ws.mergeCells(topRow, leftCol, topRow, leftCol + 1);
    ws.mergeCells(topRow + 1, leftCol, topRow + 1, leftCol + 1);

    const t = ws.getCell(topRow, leftCol);
    t.value = title;
    t.font = { size: 10 };
    t.alignment = { horizontal: "left", vertical: "middle" };

    const v = ws.getCell(topRow + 1, leftCol);
    v.value = value as any;
    v.font = { bold: true, size: 12 };
    v.alignment = { horizontal: "left", vertical: "middle" };
    if (numFmt) v.numFmt = numFmt;

    setBoxBorder(ws, topRow, leftCol, topRow + 1, leftCol + 1);
  };

  const SECTION_WIDTH = 6; // each section uses 6 columns (A-F or H-M)

  // Writes one Country block starting at startCol
  const writeCountrySection = (
    cc: any,
    topRow: number,
    startCol: number
  ) => {
    // Country heading
    ws1.mergeCells(topRow, startCol, topRow, startCol + SECTION_WIDTH - 1);
    const h = ws1.getCell(topRow, startCol);
    h.value = cc.countryLabel;
    h.font = { bold: true, size: 12 };
    h.alignment = { horizontal: "left", vertical: "middle" };

    let r = topRow + 1;

    // Row 1 tiles
    writeTile(ws1, r, startCol + 0, "Net Sales", cc.totalSales, moneyFmt0);
    writeTile(ws1, r, startCol + 2, "Units", cc.totalUnits, unitsFmt0);
    writeTile(ws1, r, startCol + 4, "CM1 Profit", cc.totalProfit, moneyFmt0);
    r += 3;

    // Row 2 tiles
    writeTile(ws1, r, startCol + 0, "Avg. Monthly Sales", cc.avgMonthlySales, moneyFmt0);
    writeTile(ws1, r, startCol + 2, "Avg. Selling Price", cc.avgSellingPrice, moneyFmt2);

    // cc.cm1ProfitPct is 0-100 → Excel needs 0-1
    writeTile(ws1, r, startCol + 4, "CM1 Profit %", cc.cm1ProfitPct / 100, pctFmt);
    r += 3;

// Best performance header
const bestMonth =
  cc.bestSalesMonth ||
  cc.bestUnitsMonth ||
  cc.bestProfitMonth ||
  "";

ws1.mergeCells(r, startCol, r, startCol + SECTION_WIDTH - 1);

const bp = ws1.getCell(r, startCol);
bp.value = bestMonth
  ? `Best Performance (${bestMonth})`
  : "Best Performance";

bp.font = { bold: true, size: 11 };
bp.alignment = { horizontal: "left", vertical: "middle" };

r += 1;

// Best performance metric titles
writeTile(
  ws1,
  r,
  startCol + 0,
  "Sales",
  cc.bestSalesValue,
  moneyFmt2
);

writeTile(
  ws1,
  r,
  startCol + 2,
  "Units",
  cc.bestUnitsValue,
  unitsFmt0
);

writeTile(
  ws1,
  r,
  startCol + 4,
  "Profit",
  cc.bestProfitValue,
  moneyFmt2
);

    // return next row cursor after this section
    return topRow + 11;
  };

  // Header block (same layout as exportInventoryReconExcel)
  ws1.mergeCells(1, 1, 1, headerCount);
  ws1.getCell(1, 1).value = titleLine || "";
  ws1.getCell(1, 1).font = { bold: false };
  ws1.getCell(1, 1).alignment = { horizontal: "left", vertical: "middle" };

  ws1.getCell(2, 1).value = `Company Name : ${companyName || ""}`;
  ws1.getCell(2, 1).alignment = { horizontal: "left" };

  ws1.getCell(3, 1).value = `Brand Name : ${brandName || ""}`;
  ws1.getCell(3, 1).alignment = { horizontal: "left" };

  ws1.getCell(4, 1).value = `Country : ${titleCountry || ""}`;
  ws1.getCell(5, 1).value = `Platform : ${platformLabel || ""}`;
  ws1.getCell(6, 1).value = `Currency : ${currencyLabel || ""}`;
  ws1.getCell(7, 1).value = `Period : ${periodLabel || ""}`;

  const tableHeaderRowNumber = 8;

  // ---------- Sheet 1 content: Country tiles OR table ----------
  // ws1.columns = [
  //   { width: 18 }, { width: 18 }, // tile 1 (A,B)
  //   { width: 18 }, { width: 18 }, // tile 2 (C,D)
  //   { width: 18 }, { width: 18 }, // tile 3 (E,F)
  // ];

  ws1.columns = Array.from({ length: headerCount }, () => ({ width: 18 }));
  ws1.getColumn(7).width = 4; // column G spacer

  const startRow = 8; // first row below header block
  let rowCursorCards = startRow;

  // 1) If countryCards exists -> render tiles like CountryCard UI
  if (countryCards?.length) {
    ws1.views = [{ state: "frozen", xSplit: 0, ySplit: tableHeaderRowNumber }];

   const isGlobalExport =
  String(titleCountry || "").trim().toLowerCase() === "global";

if (isGlobalExport) {
  const globalCards = countryCards.filter((cc: any) =>
    String(cc.countryLabel || cc.countryKey || "")
      .trim()
      .toLowerCase()
      .startsWith("global")
  );

  const countryWiseCards = countryCards.filter((cc: any) => {
    const label = String(cc.countryLabel || cc.countryKey || "")
      .trim()
      .toLowerCase();

    return !label.startsWith("global");
  });

  // 1. GLOBAL block first
  globalCards.forEach((cc: any) => {
    rowCursorCards = writeCountrySection(cc, rowCursorCards, 1) + 2;
  });

  // 2. Country-wise blocks below GLOBAL
  countryWiseCards.forEach((cc: any) => {
    rowCursorCards = writeCountrySection(cc, rowCursorCards, 1) + 2;
  });
} else {
  // Existing layout for non-global export
  for (let i = 0; i < countryCards.length; i += 2) {
    const left = countryCards[i];
    const right = countryCards[i + 1];

    const nextLeft = writeCountrySection(left, rowCursorCards, 1);

    let nextRight = rowCursorCards;
    if (right) {
      nextRight = writeCountrySection(right, rowCursorCards, 8);
    }

    rowCursorCards = Math.max(nextLeft, nextRight) + 2;
  }
}
  }
  // 2) else fallback to table export (your existing logic)
  else if (table?.headers?.length && table?.rows?.length) {
    const hdrRow = ws1.getRow(tableHeaderRowNumber);

    table.headers.forEach((h, i) => {
      const cell = hdrRow.getCell(i + 1);
      cell.value = h;
      cell.font = { bold: true, size: 11 };
      cell.alignment = {
        horizontal: "center",
        vertical: "middle",
        wrapText: false,
      };
    });
    hdrRow.height = 18;

    const startDataRow = tableHeaderRowNumber + 1;

    table.rows.forEach((rowArr, ridx) => {
      const row = ws1.getRow(startDataRow + ridx);
      table.headers.forEach((_, c0) => {
        const cell = row.getCell(c0 + 1);
        const v = rowArr?.[c0] ?? "";

        const n = toNumberLoose(v);
        if (n !== null) {
          cell.value = n;
          cell.numFmt = "#,##0.00";
          cell.alignment = { horizontal: "center" };
        } else {
          cell.value = v as any;
          cell.alignment = { horizontal: "center" };
        }
      });
    });

    ws1.views = [{ state: "frozen", xSplit: 0, ySplit: tableHeaderRowNumber }];

    ws1.columns = table.headers.map((h) => ({
      width: Math.min(Math.max(String(h).length + 2, 12), 55),
    }));
  }
  // 3) else no data
  else {
    ws1.views = [{ state: "frozen", xSplit: 0, ySplit: tableHeaderRowNumber }];
    ws1.getCell("A8").value = "No data provided.";
  }

  // -------------------------
  // Sheet 2: Trend Charts (Header + Labels + IMAGES)
  // -------------------------
  const ws2 = wb.addWorksheet(safeSheetName("Trend Charts"));

  const headerCount2 = 13; // keep consistent like Sheet 1 (or use headerCount)
  ws2.columns = Array.from({ length: headerCount2 }, () => ({ width: 18 }));

  // ---- Header block (same as Sheet 1) ----
  ws2.mergeCells(1, 1, 1, headerCount2);
  ws2.getCell(1, 1).value = titleLine || "";
  ws2.getCell(1, 1).font = { bold: false };
  ws2.getCell(1, 1).alignment = { horizontal: "left", vertical: "middle" };

  ws2.getCell(2, 1).value = `Company Name : ${companyName || ""}`;
  ws2.getCell(2, 1).alignment = { horizontal: "left" };

  ws2.getCell(3, 1).value = `Brand Name : ${brandName || ""}`;
  ws2.getCell(3, 1).alignment = { horizontal: "left" };

  ws2.getCell(4, 1).value = `Country : ${titleCountry || ""}`;
  ws2.getCell(5, 1).value = `Platform : ${platformLabel || ""}`;
  ws2.getCell(6, 1).value = `Currency : ${currencyLabel || ""}`;
  ws2.getCell(7, 1).value = `Period : ${periodLabel || ""}`;

  // Freeze header rows
  const CHARTS_HEADER_ROW = 8;
  ws2.views = [{ state: "frozen", xSplit: 0, ySplit: CHARTS_HEADER_ROW }];

  // Parse images
  const img1 = parseBase64(salesCm1ChartBase64);
  const img2 = parseBase64(unitsChartBase64);

  // Start AFTER header block
  let rowCursor = CHARTS_HEADER_ROW + 1; // row 8

  const addChartImage = (
    img: { mime: string; base64: string } | null,
    label: string
  ) => {
    // 1) label row above image
    ws2.mergeCells(rowCursor, 1, rowCursor, headerCount2);
    const labelCell = ws2.getCell(rowCursor, 1);
    labelCell.value = label;
    labelCell.font = { bold: true, size: 12 };
    labelCell.alignment = { horizontal: "left", vertical: "middle" };
    ws2.getRow(rowCursor).height = 18;

    rowCursor += 1;

    // 2) image OR fallback text
    if (!img) {
      ws2.mergeCells(rowCursor, 1, rowCursor, headerCount2);
      ws2.getCell(rowCursor, 1).value = `No chart image available: ${label}`;
      rowCursor += 3;
      return;
    }

    const ext = img.mime.toLowerCase().includes("jpeg") ? "jpeg" : "png";

    const imageId = wb.addImage({
      base64: `data:${img.mime};base64,${img.base64}`,
      extension: ext as "png" | "jpeg",
    });

    ws2.addImage(imageId, {
      tl: { col: 0, row: rowCursor - 1 }, // exceljs uses 0-based row/col for anchors
      ext: { width: chartWidth, height: chartHeight },
    });

    // 3) advance cursor below image (+ some spacing)
    // This is a rough row estimate; tweak if needed
    rowCursor += 24; // image height spacing
    rowCursor += 2;  // extra gap between charts
  };

  addChartImage(img1, "Net Sales & CM1 Profit");
  addChartImage(img2, "Units");

  // -------------------------
  // Save
  // -------------------------
  const buf = await wb.xlsx.writeBuffer();
  saveAs(
    new Blob([buf], {
      type: "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
    }),
    filename
  );
}

export async function exportInventoryForecastViewExcel(params: {
  filename: string;
  countryName: string;
  month: string;
  year: string;

  soldLabels: string[];
  forecastLabels: string[];

  tableRows: Array<{
    sNo: number;
    product: string;
    sku: string;
    sold1: any;
    sold2: any;
    sold3: any;
    f1: any;
    f2: any;
    f3: any;
  }>;

  totalsRow: {
    sold1: any;
    sold2: any;
    sold3: any;
    f1: any;
    f2: any;
    f3: any;
  };

  chartImageBase64?: string | null;

  titleLine?: string;
  titleCountry?: string;
  platformLabel?: string;
  periodLabel?: string;
  companyName?: string;
  brandName?: string;
}) {
  const {
    filename,
    soldLabels,
    forecastLabels,
    tableRows,
    totalsRow,
    chartImageBase64,
    titleLine = "Inventory Forecast View",
    titleCountry = "",
    platformLabel = "Phormula",
    periodLabel = "",
    companyName = "",
    brandName = "",
  } = params;

  const workbook = new ExcelJS.Workbook();
  workbook.creator = companyName || "Skinelements";
  workbook.created = new Date();

  const base64DataUrlToArrayBuffer = (dataUrl: string): ArrayBuffer => {
    const base64 = dataUrl.split(",")[1];
    const binary = atob(base64);
    const len = binary.length;
    const bytes = new Uint8Array(len);
    for (let i = 0; i < len; i++) {
      bytes[i] = binary.charCodeAt(i);
    }
    return bytes.buffer;
  };

const tableBorder = {
  top: { style: "thin" as const, color: { argb: "FF000000" } },
  bottom: { style: "thin" as const, color: { argb: "FF000000" } },
  left: { style: "thin" as const, color: { argb: "FF000000" } },
  right: { style: "thin" as const, color: { argb: "FF000000" } },
};

  const lightGrayFill = {
    type: "pattern" as const,
    pattern: "solid" as const,
    fgColor: { argb: "FFE6E6E6" },
  };

  const whiteFill = {
    type: "pattern" as const,
    pattern: "solid" as const,
    fgColor: { argb: "FFFFFFFF" },
  };

  const header1 = [
    "S.No",
    "Product Name",
    "SKU",
    "Last 3 Months",
    "",
    "",
    "Forecasted Months",
    "",
    "",
  ];

  const header2 = [
    "",
    "",
    "",
    soldLabels[0] || "",
    soldLabels[1] || "",
    soldLabels[2] || "",
    forecastLabels[0] || "",
    forecastLabels[1] || "",
    forecastLabels[2] || "",
  ];

  const rows = tableRows.map((r) => [
    r.sNo,
    r.product,
    r.sku,
    r.sold1,
    r.sold2,
    r.sold3,
    r.f1,
    r.f2,
    r.f3,
  ]);

  const totalsExcelRow = [
    "",
    "Total",
    "",
    totalsRow.sold1,
    totalsRow.sold2,
    totalsRow.sold3,
    totalsRow.f1,
    totalsRow.f2,
    totalsRow.f3,
  ];

  const tableData = [header1, header2, ...rows, totalsExcelRow];
  const sheetHeaderCount = 9;

  const applyExcelHeader = (sheet: ExcelJS.Worksheet, headerCount: number) => {
    sheet.mergeCells(1, 1, 1, headerCount);
    sheet.getCell(1, 1).value = titleLine;
    sheet.getCell(1, 1).font = { bold: false, size: 11 };
    sheet.getCell(1, 1).alignment = { horizontal: "left", vertical: "middle" };

    sheet.getCell(2, 1).value = `Company Name : ${companyName}`;
    sheet.getCell(2, 1).alignment = { horizontal: "left" };

    sheet.getCell(3, 1).value = `Brand Name : ${brandName}`;
    sheet.getCell(3, 1).alignment = { horizontal: "left" };

    sheet.getCell(4, 1).value = `Country : ${titleCountry}`;
    sheet.getCell(5, 1).value = `Platform : ${platformLabel}`;
    sheet.getCell(6, 1).value = `Period : ${periodLabel}`;
  };

  /* =========================
     Sheet 1: Forecast Table
  ========================= */
  const ws1 = workbook.addWorksheet("Forecast Table", {
    views: [{ state: "frozen", xSplit: 0, ySplit: 9 }],
  });

  applyExcelHeader(ws1, sheetHeaderCount);

  const tableStartRow = 8;

  tableData.forEach((row, idx) => {
    ws1.getRow(tableStartRow + idx).values = row;
  });

  ws1.mergeCells(tableStartRow, 4, tableStartRow, 6);
  ws1.mergeCells(tableStartRow, 7, tableStartRow, 9);
  ws1.mergeCells(tableStartRow, 1, tableStartRow + 1, 1);
  ws1.mergeCells(tableStartRow, 2, tableStartRow + 1, 2);
  ws1.mergeCells(tableStartRow, 3, tableStartRow + 1, 3);

  const headerRow1 = ws1.getRow(tableStartRow);
  const headerRow2 = ws1.getRow(tableStartRow + 1);

  // Row 1: white header like screenshot
  headerRow1.eachCell((cell) => {
    cell.alignment = { vertical: "middle", horizontal: "center" };
    cell.fill = whiteFill;
    cell.font = { bold: true, size: 11, color: { argb: "FF000000" } };
cell.border = tableBorder;
  });

  // Row 2: light gray month row
  headerRow2.eachCell((cell) => {
    cell.alignment = { vertical: "middle", horizontal: "center" };
    cell.fill = whiteFill;
    cell.font = { bold: true, size: 11, color: { argb: "FF000000" } };
cell.border = tableBorder;
  });

  // Body rows
  // Body rows (WHITE background)
  for (let r = tableStartRow + 2; r < tableStartRow + tableData.length; r++) {
    const row = ws1.getRow(r);
    row.eachCell((cell, colNumber) => {
      cell.alignment = {
        vertical: "middle",
        horizontal: colNumber === 2 ? "left" : "center",
      };
      cell.fill = whiteFill;
      cell.font = { size: 11, color: { argb: "FF000000" } };
      cell.border = tableBorder;
    });
  }

  // Total row
  const totalRowNumber = tableStartRow + tableData.length - 1;
  ws1.getRow(totalRowNumber).eachCell((cell, colNumber) => {
    cell.alignment = {
      vertical: "middle",
      horizontal: colNumber === 2 ? "left" : "center",
    };
    cell.font = { bold: true, size: 11, color: { argb: "FF000000" } };
    cell.fill = whiteFill;
  cell.border = tableBorder;
  });

  // Column widths
  ws1.columns = [
    { width: 10 },
    { width: 28 },
    { width: 18 },
    { width: 14 },
    { width: 14 },
    { width: 14 },
    { width: 16 },
    { width: 16 },
    { width: 16 },
  ];

  /* =========================
     Sheet 2: Forecast Graph
  ========================= */
  const ws2 = workbook.addWorksheet("Forecast Graph");
  ws2.columns = Array.from({ length: sheetHeaderCount }, () => ({ width: 18 }));

  applyExcelHeader(ws2, sheetHeaderCount);

  if (chartImageBase64) {
    const buffer = base64DataUrlToArrayBuffer(chartImageBase64);
    const imageId = workbook.addImage({
      buffer,
      extension: "png",
    });

    ws2.addImage(imageId, {
      tl: { col: 0, row: 7 },
      ext: { width: 1200, height: 520 },
    });
  } else {
    ws2.getCell("A8").value = "No chart image available.";
  }

  const xlsxBuffer = await workbook.xlsx.writeBuffer();
  const blob = new Blob([xlsxBuffer], {
    type: "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
  });

  saveAs(blob, filename);
}


export async function exportDispatchExcel(params: {
  filename: string;
  titleLine: string;

  titleCountry: string;
  platformLabel?: string;
  periodLabel: string;

  companyName: string;
  brandName: string;

  dataRows: Record<string, any>[];
}) {
  const {
    filename,
    titleLine,
    titleCountry,
    platformLabel = "Amazon",
    periodLabel,
    companyName,
    brandName,
    dataRows,
  } = params;

  if (!dataRows?.length) return;

  const wb = new ExcelJS.Workbook();
  wb.creator = "Skinelements";
  wb.created = new Date();

  const headers = Object.keys(dataRows[0] || {});
  const headerCount = headers.length || 1;

  const snoCol0 = headers.findIndex((h) =>
    String(h).toLowerCase().includes("sno")
  );

  const productNameCol0 = headers.findIndex((h) =>
    String(h).toLowerCase().includes("product name")
  );

  const skuCol0 = headers.findIndex((h) =>
    String(h).toLowerCase() === "sku" || String(h).toLowerCase() === "sku."
  );

  const tableBorder = {
    top: { style: "thin" as const, color: { argb: "FF000000" } },
    bottom: { style: "thin" as const, color: { argb: "FF000000" } },
    left: { style: "thin" as const, color: { argb: "FF000000" } },
    right: { style: "thin" as const, color: { argb: "FF000000" } },
  };

  const whiteFill = {
    type: "pattern" as const,
    pattern: "solid" as const,
    fgColor: { argb: "FFFFFFFF" },
  };

  const totalFill = {
    type: "pattern" as const,
    pattern: "solid" as const,
    fgColor: { argb: "FFEFEFEF" },
  };

  const ws = wb.addWorksheet(safeSheetName("Dispatch"), {
    views: [{ state: "frozen", xSplit: 0, ySplit: 8 }],
  });

  // Header block
  ws.mergeCells(1, 1, 1, headerCount);
  ws.getCell(1, 1).value = titleLine || "";
  ws.getCell(1, 1).font = { bold: false };
  ws.getCell(1, 1).alignment = { horizontal: "left", vertical: "middle" };

  ws.getCell(2, 1).value = `Company Name : ${companyName || ""}`;
  ws.getCell(2, 1).alignment = { horizontal: "left" };

  ws.getCell(3, 1).value = `Brand Name : ${brandName || ""}`;
  ws.getCell(3, 1).alignment = { horizontal: "left" };

  ws.getCell(4, 1).value = `Country : ${titleCountry || ""}`;
  ws.getCell(5, 1).value = `Platform : ${platformLabel || ""}`;
  ws.getCell(6, 1).value = `Period : ${periodLabel || ""}`;

  const hasDispatchGroups =
    headers.includes("FBA") &&
    headers.includes("AWD") &&
    headers.includes("SEA") &&
    headers.includes("AIR");

  if (hasDispatchGroups) {
    const groupRowNumber = 7;
    const groupRow = ws.getRow(groupRowNumber);

    headers.forEach((_, index) => {
      const cell = groupRow.getCell(index + 1);
      cell.value = "";
      cell.font = { bold: true, size: 11, color: { argb: "FF000000" } };
      cell.fill = whiteFill;
      cell.alignment = {
        horizontal: "center",
        vertical: "middle",
        wrapText: false,
      };
      cell.border = tableBorder;
    });

    const fbaIndex = headers.indexOf("FBA") + 1;
    const awdIndex = headers.indexOf("AWD") + 1;
    const transitFbaIndex = headers.indexOf("In Transit FBA") + 1;
    const transitAwdIndex = headers.indexOf("In Transit AWD") + 1;
    const inStockIndex = headers.indexOf("In stock") + 1;
    const inTransitIndex = headers.indexOf("In transit") + 1;
    const seaIndex = headers.indexOf("SEA") + 1;
    const airIndex = headers.indexOf("AIR") + 1;

    if (fbaIndex > 0 && awdIndex === fbaIndex + 1) {
      ws.mergeCells(groupRowNumber, fbaIndex, groupRowNumber, awdIndex);
      ws.getCell(groupRowNumber, fbaIndex).value = "Inventory at Month End";
    }

    if (transitFbaIndex > 0 && transitAwdIndex === transitFbaIndex + 1) {
      ws.mergeCells(groupRowNumber, transitFbaIndex, groupRowNumber, transitAwdIndex);
      ws.getCell(groupRowNumber, transitFbaIndex).value = "In Transit Inventory";
    }

    if (inStockIndex > 0 && inTransitIndex === inStockIndex + 1) {
      ws.mergeCells(groupRowNumber, inStockIndex, groupRowNumber, inTransitIndex);
      ws.getCell(groupRowNumber, inStockIndex).value = "Total Sellable Inventory";
    }

    if (seaIndex > 0 && airIndex === seaIndex + 1) {
      ws.mergeCells(groupRowNumber, seaIndex, groupRowNumber, airIndex);
      ws.getCell(groupRowNumber, seaIndex).value = "Dispatch by Mode";
    }
  }

  const headerRowNumber = 8;
  const headerRow = ws.getRow(headerRowNumber);

  headers.forEach((h, i) => {
    const cell = headerRow.getCell(i + 1);

    const dispatchHeaderLabels: Record<string, string> = {
      "In Transit FBA": "FBA",
      "In Transit AWD": "AWD",
    };

    cell.value = dispatchHeaderLabels[h] || h;
    cell.font = { bold: true, size: 11, color: { argb: "FF000000" } };
    cell.fill = whiteFill;
    cell.alignment = {
      horizontal: "center",
      vertical: "middle",
      wrapText: false,
    };
    cell.border = tableBorder;
  });

  headerRow.height = 18;

  const startDataRow = headerRowNumber + 1;

  dataRows.forEach((r, idx) => {
    const row = ws.getRow(startDataRow + idx);

    headers.forEach((h, c0) => {
      const cell = row.getCell(c0 + 1);
      const v = r?.[h] ?? "";

      if (c0 === snoCol0) {
        cell.value = v === null || v === undefined ? "" : String(v);
        cell.numFmt = "@";
        cell.alignment = {
          horizontal: "center",
          vertical: "middle",
        };
      } else {
        const n = toNumberLoose(v);

        if (n !== null) {
          cell.value = Math.trunc(n);
          cell.numFmt = "#,##0";
          cell.alignment = {
            horizontal: "center",
            vertical: "middle",
          };
        } else {
          cell.value = v;
          cell.alignment = {
            horizontal: c0 === productNameCol0 ? "left" : "center",
            vertical: "middle",
          };
        }
      }

      cell.font = { size: 11, color: { argb: "FF000000" } };
      cell.fill = whiteFill;
      cell.border = tableBorder;
    });
  });

  ws.columns = headers.map((h, idx) => {
    const lower = String(h).toLowerCase();
    let width = Math.min(Math.max(String(h).length + 2, 12), 40);

    if (idx === productNameCol0) width = 28;
    if (idx === skuCol0) width = 18;
    if (lower === "fba" || lower === "awd") width = 12;
    if (lower.includes("coverage")) width = 26;
    if (lower.includes("projected sales")) width = 20;
    if (lower.includes("onhand")) width = 20;
    if (lower.includes("dispatch")) width = 18;
    if (lower.includes("shortfall")) width = 18;
    if (lower === "sea" || lower === "air") width = 12;

    return { width };
  });

  // Bold + fill total row
  if (productNameCol0 >= 0) {
    const totalCandidates = new Set(["total", "grand total"]);

    for (let i = 0; i < dataRows.length; i++) {
      const rowNum = startDataRow + i;
      const cellVal = String(
        ws.getCell(rowNum, productNameCol0 + 1).value ?? ""
      )
        .trim()
        .toLowerCase();

      if (totalCandidates.has(cellVal)) {
        const row = ws.getRow(rowNum);

        for (let c = 1; c <= headerCount; c++) {
          const cell = row.getCell(c);

          cell.font = {
            ...(cell.font || {}),
            bold: true,
            size: 11,
            color: { argb: "FF000000" },
          };
          cell.fill = whiteFill;
          cell.border = tableBorder;
        }
      }
    }
  }

  const buf = await wb.xlsx.writeBuffer();

  saveAs(
    new Blob([buf], {
      type: "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
    }),
    filename
  );
}

export async function exportPurchaseOrderExcel(params: {
  filename: string;
  titleLine: string;

  titleCountry: string;
  platformLabel?: string;
  periodLabel: string;

  companyName: string;
  brandName: string;

  sheetName?: string;
  dataRows: Record<string, any>[];
}) {
  const {
    filename,
    titleLine,
    titleCountry,
    platformLabel = "Amazon",
    periodLabel,
    companyName,
    brandName,
    sheetName = "PO Data",
    dataRows,
  } = params;

  if (!dataRows?.length) return;

  const wb = new ExcelJS.Workbook();
  wb.creator = "Skinelements";
  wb.created = new Date();

  const headers = Object.keys(dataRows[0] || {});
  const headerCount = headers.length || 1;

  const snoCol0 = headers.findIndex((h) =>
    String(h).toLowerCase().includes("sno")
  );

  const productNameCol0 = headers.findIndex((h) =>
    String(h).toLowerCase().includes("product name")
  );

  const tableBorder = {
    top: { style: "thin" as const, color: { argb: "FF000000" } },
    bottom: { style: "thin" as const, color: { argb: "FF000000" } },
    left: { style: "thin" as const, color: { argb: "FF000000" } },
    right: { style: "thin" as const, color: { argb: "FF000000" } },
  };

  const whiteFill = {
    type: "pattern" as const,
    pattern: "solid" as const,
    fgColor: { argb: "FFFFFFFF" },
  };

  const totalFill = {
    type: "pattern" as const,
    pattern: "solid" as const,
    fgColor: { argb: "FFEFEFEF" },
  };

  const ws = wb.addWorksheet(safeSheetName(sheetName), {
    views: [{ state: "frozen", xSplit: 0, ySplit: 8 }],
  });

  ws.mergeCells(1, 1, 1, headerCount);
  ws.getCell(1, 1).value = titleLine || "";
  ws.getCell(1, 1).font = { bold: false };
  ws.getCell(1, 1).alignment = { horizontal: "left", vertical: "middle" };

  ws.getCell(2, 1).value = `Company Name : ${companyName || ""}`;
  ws.getCell(2, 1).alignment = { horizontal: "left" };

  ws.getCell(3, 1).value = `Brand Name : ${brandName || ""}`;
  ws.getCell(3, 1).alignment = { horizontal: "left" };

  ws.getCell(4, 1).value = `Country : ${titleCountry || ""}`;
  ws.getCell(5, 1).value = `Platform : ${platformLabel || ""}`;
  ws.getCell(6, 1).value = `Period : ${periodLabel || ""}`;

  const headerRowNumber = 8;
  const headerRow = ws.getRow(headerRowNumber);

  headers.forEach((h, i) => {
    const cell = headerRow.getCell(i + 1);

    cell.value = h;
    cell.font = { bold: true, size: 11, color: { argb: "FF000000" } };
    cell.fill = whiteFill;
    cell.alignment = {
      horizontal: "center",
      vertical: "middle",
      wrapText: false,
    };
    cell.border = tableBorder;
  });

  headerRow.height = 18;

  const startDataRow = headerRowNumber + 1;

  dataRows.forEach((r, idx) => {
    const row = ws.getRow(startDataRow + idx);

    headers.forEach((h, c0) => {
      const cell = row.getCell(c0 + 1);
      const v = r?.[h] ?? "";

      if (c0 === snoCol0) {
        cell.value = v === null || v === undefined ? "" : String(v);
        cell.numFmt = "@";
        cell.alignment = {
          horizontal: "center",
          vertical: "middle",
        };
      } else {
        const n = toNumberLoose(v);

        if (n !== null) {
          const headerLower = String(h).toLowerCase();

          cell.value = n;

          if (
            headerLower.includes("cost per unit") ||
            headerLower.includes("po cost") ||
            headerLower.includes("price") ||
            headerLower.includes("amount")
          ) {
            cell.numFmt = "#,##0.00";
          } else {
            cell.numFmt = "#,##0";
          }

          cell.alignment = {
            horizontal: "center",
            vertical: "middle",
          };
        } else {
          cell.value = v;
          cell.alignment = {
            horizontal: c0 === productNameCol0 ? "left" : "center",
            vertical: "middle",
          };
        }
      }

      cell.font = { size: 11, color: { argb: "FF000000" } };
      cell.fill = whiteFill;
      cell.border = tableBorder;
    });
  });

  ws.columns = headers.map((h, idx) => {
    const lower = String(h).toLowerCase();

    if (idx === productNameCol0) return { width: 28 };
    if (lower.includes("dispatch")) return { width: 18 };
    if (lower.includes("inventory")) return { width: 24 };
    if (lower.includes("cost per unit")) return { width: 22 };
    if (lower.includes("po cost")) return { width: 18 };
    if (lower.includes("already raised")) return { width: 18 };
    if (lower.includes("to be raised")) return { width: 18 };

    const maxContentLength = Math.max(
      String(h).length,
      ...dataRows.map((row) => String(row[h] ?? "").length)
    );

    return {
      width: Math.min(Math.max(maxContentLength + 4, 14), 40),
    };
  });

  // Bold + fill total row
  if (productNameCol0 >= 0) {
    const totalCandidates = new Set(["total", "grand total"]);

    for (let i = 0; i < dataRows.length; i++) {
      const rowNum = startDataRow + i;
      const cellVal = String(
        ws.getCell(rowNum, productNameCol0 + 1).value ?? ""
      )
        .trim()
        .toLowerCase();

      if (totalCandidates.has(cellVal)) {
        const row = ws.getRow(rowNum);

        for (let c = 1; c <= headerCount; c++) {
          const cell = row.getCell(c);

          cell.font = {
            ...(cell.font || {}),
            bold: true,
            size: 11,
            color: { argb: "FF000000" },
          };
          cell.fill = whiteFill;
          cell.border = tableBorder;
        }
      }
    }
  }

  const buf = await wb.xlsx.writeBuffer();

  saveAs(
    new Blob([buf], {
      type: "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
    }),
    filename
  );
}

export async function exportPnLForecastExcel(params: {
  filename: string;

  titleLine?: string;
  titleCountry?: string;
  platformLabel?: string;
  periodLabel?: string;

  companyName?: string;
  brandName?: string;

  currencyLabel?: string;

  month1Label?: string;
  month2Label?: string;
  month3Label?: string;
  totalLabel?: string;

  productRows: Array<Record<string, any>>;
  summaryRows?: Array<Record<string, any>>;

  chartImageBase64?: string | null;
}) {
  const {
    filename,
    titleLine = "P&L Forecast",
    titleCountry = "",
    platformLabel = "Phormula",
    periodLabel = "",
    companyName = "",
    brandName = "",
    currencyLabel = "",

    month1Label = "P&L Forecast M1",
    month2Label = "P&L Forecast M2",
    month3Label = "P&L Forecast M3",
    totalLabel = "P&L Forecast for 3 months",

    productRows,
    summaryRows = [],
    chartImageBase64 = null,
  } = params;

  const workbook = new ExcelJS.Workbook();
  workbook.creator = companyName || "Skinelements";
  workbook.created = new Date();

  const base64DataUrlToArrayBuffer = (dataUrl: string): ArrayBuffer => {
    const base64 = dataUrl.split(",")[1];
    const binary = atob(base64);
    const len = binary.length;
    const bytes = new Uint8Array(len);

    for (let i = 0; i < len; i++) {
      bytes[i] = binary.charCodeAt(i);
    }

    return bytes.buffer;
  };

const tableBorder = {
  top: { style: "thin" as const, color: { argb: "FF000000" } },
  bottom: { style: "thin" as const, color: { argb: "FF000000" } },
  left: { style: "thin" as const, color: { argb: "FF000000" } },
  right: { style: "thin" as const, color: { argb: "FF000000" } },
};

  const whiteFill = {
    type: "pattern" as const,
    pattern: "solid" as const,
    fgColor: { argb: "FFFFFFFF" },
  };

  const lightGrayFill = {
    type: "pattern" as const,
    pattern: "solid" as const,
    fgColor: { argb: "FFEFEFEF" },
  };

  const applyExcelHeader = (sheet: ExcelJS.Worksheet, headerCount: number) => {
    sheet.mergeCells(1, 1, 1, headerCount);
    sheet.getCell(1, 1).value = titleLine;
    sheet.getCell(1, 1).font = { bold: false, size: 11 };
    sheet.getCell(1, 1).alignment = { horizontal: "left", vertical: "middle" };

    sheet.getCell(2, 1).value = `Company Name : ${companyName}`;
    sheet.getCell(2, 1).alignment = { horizontal: "left" };

    sheet.getCell(3, 1).value = `Brand Name : ${brandName}`;
    sheet.getCell(3, 1).alignment = { horizontal: "left" };

    sheet.getCell(4, 1).value = `Country : ${titleCountry}`;
    sheet.getCell(5, 1).value = `Platform : ${platformLabel}`;
    sheet.getCell(6, 1).value = `Period : ${periodLabel}`;
  };

  const headerRow1 = [
    "S. No.",
    "Product Name",
    "SKU",

    month1Label,
    "",
    "",
    "",

    month2Label,
    "",
    "",
    "",

    month3Label,
    "",
    "",
    "",

    totalLabel,
    "",
    "",
    "",
  ];

  const headerRow2 = [
    "",
    "",
    "",

    "Units",
    `Sales (${currencyLabel})`,
    `CM1 (${currencyLabel})`,
    "CM1 %",

    "Units",
    `Sales (${currencyLabel})`,
    `CM1 (${currencyLabel})`,
    "CM1 %",

    "Units",
    `Sales (${currencyLabel})`,
    `CM1 (${currencyLabel})`,
    "CM1 %",

    "Units",
    `Sales (${currencyLabel})`,
    `CM1 (${currencyLabel})`,
    "CM1 %",
  ];

  const headerCount = headerRow1.length;

  const tableRows = [
    ...(productRows || []),
    ...(summaryRows || []),
  ].map((r, index) => {
    const isSummaryRow = !r.sku && r.product_name !== "Total";

    return [
      isSummaryRow || r.product_name === "Total" ? "" : index + 1,
      r.product_name ?? "",
      r.sku ?? "",

      r.forecast_1st ?? "",
      r.Total_Sales_1st ?? "",
      r.profit_1st ?? "",
      r.profit_percentage_1st ?? "",

      r.forecast_2nd ?? "",
      r.Total_Sales_2nd ?? "",
      r.profit_2nd ?? "",
      r.profit_percentage_2nd ?? "",

      r.forecast_3rd ?? "",
      r.Total_Sales_3rd ?? "",
      r.profit_3rd ?? "",
      r.profit_percentage_3rd ?? "",

      r.forecast_sum ?? "",
      r.Total_Sales_sum ?? "",
      r.profit_sum ?? "",
      r.profit_percentage_sum ?? "",
    ];
  });

  /* =========================
     Sheet 1: P&L Forecast Table
  ========================= */
  const ws1 = workbook.addWorksheet("P&L Forecast", {
    views: [{ state: "frozen", xSplit: 0, ySplit: 10 }],
  });

  applyExcelHeader(ws1, headerCount);

  const tableStartRow = 8;

  ws1.getRow(tableStartRow).values = headerRow1;
  ws1.getRow(tableStartRow + 1).values = headerRow2;

  ws1.mergeCells(tableStartRow, 1, tableStartRow + 1, 1);
  ws1.mergeCells(tableStartRow, 2, tableStartRow + 1, 2);
  ws1.mergeCells(tableStartRow, 3, tableStartRow + 1, 3);

  ws1.mergeCells(tableStartRow, 4, tableStartRow, 7);
  ws1.mergeCells(tableStartRow, 8, tableStartRow, 11);
  ws1.mergeCells(tableStartRow, 12, tableStartRow, 15);
  ws1.mergeCells(tableStartRow, 16, tableStartRow, 19);

  [tableStartRow, tableStartRow + 1].forEach((rowNumber) => {
    const row = ws1.getRow(rowNumber);
    row.height = 20;

    for (let c = 1; c <= headerCount; c++) {
      const cell = row.getCell(c);
      cell.alignment = {
        vertical: "middle",
        horizontal: "center",
        wrapText: true,
      };
      cell.fill = whiteFill;
      cell.font = { bold: true, size: 11, color: { argb: "FF000000" } };
      cell.border = tableBorder;
    }
  });

  tableRows.forEach((row, idx) => {
    const excelRow = ws1.getRow(tableStartRow + 2 + idx);
    excelRow.values = row;

    const isTotalRow = String(row[1] ?? "").trim().toLowerCase() === "total";

    excelRow.eachCell((cell, colNumber) => {
      const isNumberValue = typeof cell.value === "number";
      const numeric =
        typeof cell.value === "string" &&
        cell.value !== "" &&
        !isNaN(Number(cell.value));

      if (isNumberValue || numeric) {
        cell.value = Number(cell.value);

        const isPercentColumn = [7, 11, 15, 19].includes(colNumber);
        const isUnitOrSerialColumn = [1, 4, 8, 12, 16].includes(colNumber);

        if (isPercentColumn) {
          cell.numFmt = "0.00%";
          cell.value = Number(cell.value) / 100;
        } else if (isUnitOrSerialColumn) {
          cell.numFmt = "0";
        } else {
          cell.numFmt = "#,##0.00";
        }
      }

      cell.alignment = {
        vertical: "middle",
        horizontal: colNumber === 2 ? "left" : "center",
      };

      cell.fill = whiteFill;
      cell.font = {
        bold: isTotalRow,
        size: 11,
        color: { argb: "FF000000" },
      };
     cell.border = tableBorder;
    });
  });

  ws1.columns = [
    { width: 8 },
    { width: 28 },
    { width: 18 },

    { width: 12 },
    { width: 14 },
    { width: 14 },
    { width: 12 },

    { width: 12 },
    { width: 14 },
    { width: 14 },
    { width: 12 },

    { width: 12 },
    { width: 14 },
    { width: 14 },
    { width: 12 },

    { width: 12 },
    { width: 16 },
    { width: 16 },
    { width: 12 },
  ];

  /* =========================
     Sheet 2: P&L Chart
  ========================= */
  const ws2 = workbook.addWorksheet("P&L Chart");
  ws2.columns = Array.from({ length: headerCount }, () => ({ width: 18 }));

  applyExcelHeader(ws2, headerCount);

  if (chartImageBase64) {
    const buffer = base64DataUrlToArrayBuffer(chartImageBase64);
    const imageId = workbook.addImage({
      buffer,
      extension: "png",
    });

    ws2.addImage(imageId, {
      tl: { col: 0, row: 7 },
      ext: { width: 1200, height: 520 },
    });
  } else {
    ws2.getCell("A8").value = "No chart image available.";
  }

  const xlsxBuffer = await workbook.xlsx.writeBuffer();
  const blob = new Blob([xlsxBuffer], {
    type: "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
  });

  saveAs(blob, filename);
}


const normalizeCountryLabel = (countryName: string) => {
  const c = (countryName || "").toLowerCase();
  if (c === "uk") return "UK";
  if (c === "us") return "US";
  if (c === "canada" || c === "ca") return "Canada";
  if (c === "eu") return "EU";
  if (c === "europe") return "Europe";
  if (c === "global") return "Global";
  return countryName || "";
};

const formatSkuHeader = (countryName: string, skuKey: string) => {
  const isGlobal = (countryName || "").toLowerCase() === "global";
  if (!isGlobal) return "SKU";

  const suffix = String(skuKey || "")
    .replace(/^sku_/, "")
    .replace(/_/g, " ")
    .toUpperCase();

  return `SKU ${suffix}`;
};

const formatGrossMarginHeader = (countryName: string, grossKey: string) => {
  const isGlobal = (countryName || "").toLowerCase() === "global";
  if (!isGlobal) return "Gross Margin (%)";

  const suffix = String(grossKey || "")
    .replace(/^gross_margin_/, "")
    .replace(/_/g, " ")
    .toUpperCase();

  return `Gross Margin (%) ${suffix}`;
};

export async function exportWarehouseDataExcel(params: {
  filename: string;
  countryName: string;

  titleLine: string;
  titleCountry: string;
  platformLabel?: string;
  periodLabel: string;

  companyName: string;
  brandName: string;

  dataRows: Record<string, any>[];
}) {
  const {
    filename,
    countryName,
    titleLine,
    titleCountry,
    platformLabel = "Amazon",
    periodLabel,
    companyName,
    brandName,
    dataRows,
  } = params;

  if (!dataRows?.length) return;

 const formatPeriodLabel = (label: string) => {
    if (!label) return "";
    
    // Matches formats like "November 2026"
    const match = label.trim().match(/^([a-zA-Z]+)\s+(\d{4})$/);
    if (match) {
      const month = match[1];
      const year = match[2];
      
      // Get first 3 letters (e.g., Nov) and format properly (Nov)
      const monthAbbr = month.slice(0, 3).charAt(0).toUpperCase() + month.slice(1, 3).toLowerCase();
      const shortYear = year.slice(-2);
      
      return `${monthAbbr}'${shortYear}`;
    }
    
    // Fallback: if it doesn't match exactly, return original
    return label;
  };

  const wb = new ExcelJS.Workbook();
  wb.creator = "Skinelements";
  wb.created = new Date();

  const ws = wb.addWorksheet(safeSheetName("Warehouse Data"), {
    views: [{ state: "frozen", xSplit: 0, ySplit: 8 }],
  });

  const firstRow = dataRows[0] || {};
  const inputHeaders = Object.keys(firstRow);

const orderedHeaders = [
  "s_no",
  "product_name",
  // "country",
  "sku",
  "local_stock",
  "last_update",
].filter((h) => inputHeaders.includes(h));

const headers = orderedHeaders.length
  ? orderedHeaders
  : inputHeaders.filter((h) => h !== "month" && h !== "year");

const headerCount = headers.length || 1;

  const tableBorder = {
  top: { style: "thin" as const, color: { argb: "FF000000" } },
  bottom: { style: "thin" as const, color: { argb: "FF000000" } },
  left: { style: "thin" as const, color: { argb: "FF000000" } },
  right: { style: "thin" as const, color: { argb: "FF000000" } },
};

const whiteFill = {
  type: "pattern" as const,
  pattern: "solid" as const,
  fgColor: { argb: "FFFFFFFF" },
};

  ws.mergeCells(1, 1, 1, headerCount);
  ws.getCell(1, 1).value = titleLine || "";
  ws.getCell(1, 1).font = { bold: false };
  ws.getCell(1, 1).alignment = { horizontal: "left", vertical: "middle" };

  ws.getCell(2, 1).value = `Company Name : ${companyName || ""}`;
  ws.getCell(2, 1).alignment = { horizontal: "left" };

  ws.getCell(3, 1).value = `Brand Name : ${brandName || ""}`;
  ws.getCell(3, 1).alignment = { horizontal: "left" };

  ws.getCell(4, 1).value = `Country : ${titleCountry || normalizeCountryLabel(countryName)}`;
  ws.getCell(5, 1).value = `Platform : ${platformLabel || ""}`;
  ws.getCell(6, 1).value = `Period : ${formatPeriodLabel(periodLabel) || ""}`;

  const headerRowNumber = 8;
  const headerRow = ws.getRow(headerRowNumber);

  const displayHeaders = headers.map((h) => {
    switch (h) {
      case "s_no":
        return "S. No.";
      case "product_name":
        return "Product Name";
      case "country":
        return "Country";
      case "sku":
        return "SKU";
      case "local_stock":
        return "Local Stock";
      case "last_update":
        return "Last Updated";
      case "month":
        return "Month";
      case "year":
        return "Year";
      case "sku_uk":
      case "sku_us":
      case "sku_canada":
        return formatSkuHeader(countryName, h);
      default:
        if (h.startsWith("sku_")) return formatSkuHeader(countryName, h);
        return h
          .replace(/_/g, " ")
          .replace(/\b\w/g, (c) => c.toUpperCase());
    }
  });

displayHeaders.forEach((h, i) => {
  const cell = headerRow.getCell(i + 1);

  cell.value = h;
  cell.font = { bold: true, size: 11, color: { argb: "FF000000" } };
  cell.fill = whiteFill;
  cell.alignment = {
    horizontal: "center",
    vertical: "middle",
    wrapText: false,
  };
  cell.border = tableBorder;
});

  headerRow.height = 18;

  const startDataRow = headerRowNumber + 1;

dataRows.forEach((r, idx) => {
  const row = ws.getRow(startDataRow + idx);

  headers.forEach((h, c0) => {
    const cell = row.getCell(c0 + 1);
    const v = r?.[h];

    if (h === "s_no") {
      cell.value = v ?? idx + 1;
      cell.numFmt = "#,##0";
      cell.alignment = {
        horizontal: "center",
        vertical: "middle",
      };
    } else if (h === "product_name") {
      cell.value = v ?? "";
      cell.alignment = {
        horizontal: "left",
        vertical: "middle",
      };
    } else if (h === "last_update") {
      if (v) {
        const date = v instanceof Date ? v : new Date(v);

        if (!isNaN(date.getTime())) {
          cell.value = date;
          cell.numFmt = "dd-mmm-yyyy";
        } else {
          cell.value = String(v).split(/[T ]/)[0];
        }
      } else {
        cell.value = "";
      }

      cell.alignment = {
        horizontal: "center",
        vertical: "middle",
      };
    } else {
      const n = toNumberLoose(v);

      if (n !== null && !String(h).includes("sku")) {
        cell.value = n;
        cell.numFmt = Number.isInteger(n) ? "#,##0" : "#,##0.00";
      } else {
        cell.value = v ?? "";
      }

      cell.alignment = {
        horizontal: "center",
        vertical: "middle",
      };
    }

    cell.font = { size: 11, color: { argb: "FF000000" } };
    cell.fill = whiteFill;
    cell.border = tableBorder;
  });
});

ws.columns = headers.map((h) => {
  if (h === "s_no") return { width: 10 };
  if (h === "product_name") return { width: 28 };
  if (h === "sku") return { width: 18 };
  if (h.startsWith("sku_")) return { width: 18 };
  if (h === "local_stock") return { width: 16 };
  if (h === "last_update") return { width: 18 };
  if (h === "in_transit_units") return { width: 18 };

  return { width: 16 };
});

  const buf = await wb.xlsx.writeBuffer();
  saveAs(
    new Blob([buf], {
      type: "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
    }),
    filename
  );
}



export async function exportSkuInformationExcel(params: {
  filename: string;
  countryName: string;

  titleLine: string;
  titleCountry: string;
  platformLabel?: string;
  periodLabel: string;

  companyName: string;
  brandName: string;

  dataRows: Record<string, any>[];
}) {
  const {
    filename,
    countryName,
    titleLine,
    titleCountry,
    platformLabel = "Amazon",
    periodLabel,
    companyName,
    brandName,
    dataRows,
  } = params;

  if (!dataRows?.length) return;

  const wb = new ExcelJS.Workbook();
  wb.creator = "Skinelements";
  wb.created = new Date();

  const ws = wb.addWorksheet("SKU Information", {
    views: [{ state: "frozen", xSplit: 0, ySplit: 8 }],
  });

  // Normalize headers for consistent matching
  const normalizeHeader = (h: string) =>
    h.toLowerCase().replace(/[\s_-]/g, "");

  // Collect all headers from the response
  const inputHeaders = Array.from(
    new Set(dataRows.flatMap((row) => Object.keys(row || {})))
  );

  // Identify important columns
  const snoHeader =
    inputHeaders.find((h) =>
      ["sno", "serialno", "serialnumber"].includes(normalizeHeader(h))
    ) || "s_no";

  const statusHeader =
    inputHeaders.find(
      (h) => normalizeHeader(h) === "productstatus"
    ) ||
    inputHeaders.find((h) =>
      normalizeHeader(h).startsWith("productstatus")
    ) ||
    "product_status";

  const lastUpdatedHeader =
    inputHeaders.find(
      (h) => normalizeHeader(h) === "lastuploadskufile"
    ) || "last_upload_sku_file";

  // Arrange columns:
  // S. No. first
  // Last Updated before Product Status
  // Product Status always last
  const headers = [
    snoHeader,

    ...inputHeaders.filter(
      (h) =>
        h !== snoHeader &&
        h !== statusHeader &&
        h !== lastUpdatedHeader
    ),

    statusHeader,
    lastUpdatedHeader,
  ];

  const headerCount = headers.length || 1;

  const tableBorder = {
    top: { style: "thin" as const, color: { argb: "FF000000" } },
    bottom: { style: "thin" as const, color: { argb: "FF000000" } },
    left: { style: "thin" as const, color: { argb: "FF000000" } },
    right: { style: "thin" as const, color: { argb: "FF000000" } },
  };

  const whiteFill = {
    type: "pattern" as const,
    pattern: "solid" as const,
    fgColor: { argb: "FFFFFFFF" },
  };

  // ---------------------------------------
  // HEADER SECTION
  // ---------------------------------------

  ws.mergeCells(1, 1, 1, headerCount);

  ws.getCell(1, 1).value = titleLine || "";
  ws.getCell(1, 1).alignment = { horizontal: "left" };

  ws.getCell(2, 1).value = `Company Name : ${companyName || ""}`;
  ws.getCell(3, 1).value = `Brand Name : ${brandName || ""}`;
  ws.getCell(3, 1).alignment = { horizontal: "left" };

  ws.getCell(4, 1).value = `Country : ${titleCountry || ""}`;
  ws.getCell(5, 1).value = `Platform : ${platformLabel || ""}`;
  ws.getCell(6, 1).value = `Period : ${periodLabel || ""}`;

  // ---------------------------------------
  // TABLE HEADER
  // ---------------------------------------

  const headerRowNumber = 8;
  const headerRow = ws.getRow(headerRowNumber);

  headers.forEach((h, i) => {
    const cell = headerRow.getCell(i + 1);
    const normalized = normalizeHeader(h);

    let displayName = h
      .replace(/_/g, " ")
      .replace(/\b\w/g, (c) => c.toUpperCase());

    // Rename Price to Landing Cost
    if (normalized === "price") {
      displayName = "Landing Cost";
    }

    // ✅ SKU UK / SKU US / SKU CANADA -> SKU
    if (/^sku(uk|us|canada)$/.test(normalized)) {
    displayName = "SKU";
    }

    // ✅ Gross Margin UK / US / CANADA -> Gross Margin
    if (/^grossmargin(uk|us|canada|eu|europe|global)?$/.test(normalized)) {
      displayName = "Gross Margin";
    }

    // Rename Last Upload SKU File
    if (normalized === "lastuploadskufile") {
      displayName = "Last Updated";
    }

    // Rename S. No.
    if (normalized === "sno") {
      displayName = "S No";
    }

    cell.value = displayName;

    cell.font = {
      bold: true,
      size: 11,
      color: { argb: "FF000000" },
    };

    cell.fill = whiteFill;

    cell.alignment = {
      horizontal: "center",
      vertical: "middle",
      wrapText: false,
    };

    cell.border = tableBorder;
  });

  headerRow.height = 18;

  // ---------------------------------------
  // DATA POPULATION
  // ---------------------------------------

  const startRow = headerRowNumber + 1;

  dataRows.forEach((row, idx) => {
    const excelRow = ws.getRow(startRow + idx);

    headers.forEach((h, colIdx) => {
      const cell = excelRow.getCell(colIdx + 1);
      const normalized = normalizeHeader(h);

      const value =
        normalized === "lastuploadskufile"
          ? row[h] ?? row.last_upload_sku_file ?? ""
          : row[h] ?? "";

      // 1. Sequential S. No.
      if (normalized === "sno") {
        cell.value = idx + 1;
        cell.numFmt = "0";
      }

      // 2. Last Updated - Date only
      else if (normalized === "lastuploadskufile") {
        if (value) {
          const date =
            value instanceof Date ? value : new Date(value);

          if (!isNaN(date.getTime())) {
            cell.value = date;
            cell.numFmt = "dd-mmm-yyyy";
          } else {
            cell.value = String(value);
          }
        } else {
          cell.value = "";
        }
      }

      // 3. Remaining columns
      else {
        const n = toNumberLoose(value);

        const isTextColumn =
          normalized === "productname" ||
          normalized === "productbarcode" ||
          normalized === "asin" ||
          normalized === "currency" ||
          normalized.includes("sku");

        if (n !== null && !isTextColumn) {
          cell.value = n;

          cell.numFmt = Number.isInteger(n)
            ? "#,##0"
            : "#,##0.00";
        } else {
          cell.value = value;
        }
      }

      // Common cell formatting
      cell.font = {
        size: 11,
        color: { argb: "FF000000" },
      };

      cell.fill = whiteFill;

      cell.alignment = {
        horizontal:
          normalized === "productname" ? "left" : "center",
        vertical: "middle",
      };

      cell.border = tableBorder;
    });
  });

  // ---------------------------------------
  // COLUMN WIDTHS
  // ---------------------------------------

  ws.columns = headers.map((h) => {
    const normalized = normalizeHeader(h);

    if (normalized === "sno") return { width: 10 };
    if (normalized === "productname") return { width: 24 };
    if (normalized === "productbarcode") return { width: 20 };
    if (normalized === "asin") return { width: 18 };
    if (normalized.includes("sku")) return { width: 18 };
    if (normalized === "price") return { width: 16 };
    if (normalized === "currency") return { width: 14 };
    if (normalized === "localstock") return { width: 16 };
    if (normalized === "grossmarginus") return { width: 18 };
    if (normalized === "lastuploadskufile") return { width: 18 };
    if (normalized.startsWith("productstatus")) return { width: 18 };

    return { width: 16 };
  });

  // ---------------------------------------
  // EXPORT EXCEL
  // ---------------------------------------

  const buf = await wb.xlsx.writeBuffer();

  saveAs(
    new Blob([buf], {
      type: "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
    }),
    filename
  );
}


/* =========================
   SKU Analysis MTD export - black & white
========================= */
export function exportSkuAnalysisMtdExcel(params: {
  filename: string;
  titleLine: string;

  countryName: string;
  titleCountry: string;
  platformLabel?: string;

  periodLabel: string;
  companyName: string;
  brandName: string;
  homeCurrencyCode?: string;

  month2Label: string;

  categorizedGrowth: {
    all_skus?: any[];
    top_80_skus?: any[];
    new_skus?: any[];
    reviving_skus?: any[];
    new_or_reviving_skus?: any[];
    other_skus?: any[];
  };
}) {
  const {
    filename,
    titleLine,
    countryName,
    titleCountry,
    platformLabel = "Amazon",
    periodLabel,
    companyName,
    brandName,
    homeCurrencyCode,
    month2Label,
    categorizedGrowth,
  } = params;

  const currencySymbol = getCurrencySymbol({ countryName, homeCurrencyCode });

  const allSkuRows =
    categorizedGrowth.all_skus?.length
      ? categorizedGrowth.all_skus
      : [
          ...(categorizedGrowth.top_80_skus || []),
          ...(categorizedGrowth.new_skus || []),
          ...(categorizedGrowth.reviving_skus || []),
          ...(categorizedGrowth.other_skus || []),
        ];

  const tabs = [
    {
      sheetName: "All SKUs",
      rows: allSkuRows,
    },
    {
      sheetName: "Top 80 SKUs",
      rows: categorizedGrowth.top_80_skus || [],
    },
    {
      sheetName: "New SKUs",
      rows: categorizedGrowth.new_skus || [],
    },
    {
      sheetName: "Reviving SKUs",
      rows: categorizedGrowth.reviving_skus || [],
    },
    {
      sheetName: "Other SKUs",
      rows: categorizedGrowth.other_skus || [],
    },
  ];

  const currentMonth = month2Label || "Current";

  const headers = [
    "S.No.",
    "Product Name",
    `Sales Mix (${currentMonth})`,
    `Profit Mix (${currentMonth})`,
    "Sales Mix Change (%)",
    "Unit Growth (%)",
    "ASP Growth (%)",
    "Net Sales Growth (%)",
    "CM1 Profit Per Unit (%)",
    "CM1 Profit Impact (%)",
  ];

  const headerCount = headers.length;
  const ANCHOR_COL_1_BASED = headerCount;

  const topExtraLines = [
    `Country : ${titleCountry}`,
    `Platform : ${platformLabel}`,
    `Currency : ${currencySymbol}`,
    `Period : ${periodLabel}`,
  ];

  const isTotalLikeRow = (row: any) => {
    const name = String(row?.product_name || row?.["Product Name"] || "")
      .trim()
      .toLowerCase();

    return name === "total" || name === "grand total" || name.includes("total");
  };

  const cleanRows = (rows: any[] = []) =>
    rows.filter((row) => {
      const name = String(row?.product_name || row?.["Product Name"] || "").trim();
      return name && !isTotalLikeRow(row);
    });

  const getNumber = (value: any): number => {
    if (value && typeof value === "object") {
      return toNumberLoose(value.value) ?? 0;
    }

    return toNumberLoose(value) ?? 0;
  };

  const getGrowthValue = (row: any, keys: string[]) => {
    for (const key of keys) {
      const value = row?.[key];

      if (value !== undefined && value !== null && value !== "") {
        return getNumber(value);
      }
    }

    return 0;
  };

  const getSalesMix = (row: any) => {
    return getGrowthValue(row, [
      "Sales Mix (Month2)",
      "sales_mix_month2",
      "sales_mix_curr",
      "sales_mix",
    ]);
  };

  const getProfit = (row: any) => {
    return getGrowthValue(row, [
      "profit_month2",
      "profit_curr",
      "profit",
      "CM1 Profit",
    ]);
  };

  const getQtyPrev = (row: any) =>
    getGrowthValue(row, ["quantity_month1", "quantity_prev"]);

  const getQtyCurr = (row: any) =>
    getGrowthValue(row, ["quantity_month2", "quantity_curr", "quantity"]);

  const getNetSalesPrev = (row: any) =>
    getGrowthValue(row, ["net_sales_month1", "net_sales_prev"]);

  const getNetSalesCurr = (row: any) =>
    getGrowthValue(row, ["net_sales_month2", "net_sales_curr", "net_sales"]);

  const getProfitPrev = (row: any) =>
    getGrowthValue(row, ["profit_month1", "profit_prev"]);

  const getProfitCurr = (row: any) =>
    getGrowthValue(row, ["profit_month2", "profit_curr", "profit"]);

  const pct = (oldVal: number, newVal: number) =>
    oldVal ? ((newVal - oldVal) / Math.abs(oldVal)) * 100 : 0;

  const computeProfitMixDenominator = (rows: any[]) => {
    return cleanRows(rows).reduce((sum, row) => sum + getProfit(row), 0);
  };

  const computeTotalRow = (rows: any[], profitMixDenom: number) => {
    const cleaned = cleanRows(rows);

    const qtyPrev = cleaned.reduce((sum, row) => sum + getQtyPrev(row), 0);
    const qtyCurr = cleaned.reduce((sum, row) => sum + getQtyCurr(row), 0);

    const netSalesPrev = cleaned.reduce((sum, row) => sum + getNetSalesPrev(row), 0);
    const netSalesCurr = cleaned.reduce((sum, row) => sum + getNetSalesCurr(row), 0);

    const profitPrev = cleaned.reduce((sum, row) => sum + getProfitPrev(row), 0);
    const profitCurr = cleaned.reduce((sum, row) => sum + getProfitCurr(row), 0);

    const aspPrev = qtyPrev ? netSalesPrev / qtyPrev : 0;
    const aspCurr = qtyCurr ? netSalesCurr / qtyCurr : 0;

    const unitProfitPrev = qtyPrev ? profitPrev / qtyPrev : 0;
    const unitProfitCurr = qtyCurr ? profitCurr / qtyCurr : 0;

    const sectionProfit = cleaned.reduce((sum, row) => sum + getProfit(row), 0);

    return [
      "",
      "Total",
      100,
      profitMixDenom ? (sectionProfit / profitMixDenom) * 100 : 0,
      0,
      pct(qtyPrev, qtyCurr),
      pct(aspPrev, aspCurr),
      pct(netSalesPrev, netSalesCurr),
      pct(unitProfitPrev, unitProfitCurr),
      pct(profitPrev, profitCurr),
    ];
  };

  const buildSheetRows = (rows: any[], profitMixDenom: number) => {
    const cleaned = cleanRows(rows);

    const body = cleaned.map((row, index) => {
      const profit = getProfit(row);

      return [
        index + 1,
        row?.product_name || row?.["Product Name"] || row?.sku || "",
        getSalesMix(row),
        profitMixDenom ? (profit / profitMixDenom) * 100 : 0,
        getGrowthValue(row, ["Sales Mix Change", "Sales Mix Change (%)"]),
        getGrowthValue(row, ["Unit Growth", "Unit Growth (%)"]),
        getGrowthValue(row, ["ASP Growth", "ASP Growth (%)"]),
        getGrowthValue(row, [
          "Sales Growth",
          "Net Sales Growth",
          "Net Sales Growth (%)",
        ]),
        getGrowthValue(row, [
          "Profit Per Unit",
          "Profit Per Unit (%)",
          "CM1 Profit Per Unit (%)",
        ]),
        getGrowthValue(row, [
          "CM1 Profit Impact",
          "CM1 Profit Impact (%)",
        ]),
      ];
    });

    body.push(computeTotalRow(cleaned, profitMixDenom));

    return body;
  };

  const wb = XLSX.utils.book_new();

  tabs.forEach((tab) => {
    const rows = cleanRows(tab.rows);

    if (!rows.length) return;

    const profitMixDenom =
      tab.sheetName === "All SKUs"
        ? computeProfitMixDenominator(allSkuRows)
        : computeProfitMixDenominator(allSkuRows);

    const topAoA = buildTopAoA({
      headerCount,
      title: `${titleLine} - ${tab.sheetName}`,
      companyName,
      brandName,
      anchorCol1Based: ANCHOR_COL_1_BASED,
      extraLines: topExtraLines,
    });

    const headerRowIndex = topAoA.length;
    const bodyAoA = buildSheetRows(rows, profitMixDenom);
    const sheetAoA = [...topAoA, headers, ...bodyAoA];

    const ws = XLSX.utils.aoa_to_sheet(sheetAoA);

    ws["!freeze"] = { xSplit: 0, ySplit: headerRowIndex + 1 };

    ws["!cols"] = [
      { wch: 8 },
      { wch: 32 },
      { wch: 20 },
      { wch: 20 },
      { wch: 22 },
      { wch: 18 },
      { wch: 18 },
      { wch: 22 },
      { wch: 26 },
      { wch: 24 },
    ];

    applyTopStyles(ws, headerCount, ANCHOR_COL_1_BASED);

const tableBorder = {
  top: { style: "thin" as const, color: { argb: "FF000000" } },
  bottom: { style: "thin" as const, color: { argb: "FF000000" } },
  left: { style: "thin" as const, color: { argb: "FF000000" } },
  right: { style: "thin" as const, color: { argb: "FF000000" } },
};

const whiteFill = {
  type: "pattern" as const,
  pattern: "solid" as const,
  fgColor: { argb: "FFFFFFFF" },
};

const totalFill = {
  type: "pattern" as const,
  pattern: "solid" as const,
  fgColor: { argb: "FFEFEFEF" },
};

    // Header row: black & white only
    for (let c = 0; c < headerCount; c++) {
      const addr = XLSX.utils.encode_cell({ r: headerRowIndex, c });
      if (!ws[addr]) continue;

      ws[addr].s = {
        ...(ws[addr].s || {}),
        font: { bold: true, sz: 11, color: { rgb: "000000" } },
        fill: {
          fgColor: { rgb: "FFFFFF" },
        },
        alignment: {
          horizontal: "center",
          vertical: "center",
          wrapText: true,
        },
border: tableBorder,
      };
    }

    const startBodyRow = headerRowIndex + 1;
    const endBodyRow = startBodyRow + bodyAoA.length - 1;

    for (let r = startBodyRow; r <= endBodyRow; r++) {
      const isTotalRow = r === endBodyRow;

      for (let c = 0; c < headerCount; c++) {
        const addr = XLSX.utils.encode_cell({ r, c });
        const cell = ws[addr];
        if (!cell) continue;

        cell.s = {
          ...(cell.s || {}),
          font: {
            ...(cell.s?.font || {}),
            bold: isTotalRow,
            sz: 11,
            color: { rgb: "000000" },
          },
          fill: {
            fgColor: { rgb: "FFFFFF" },
          },
          alignment: {
            horizontal: c === 1 ? "left" : "center",
            vertical: "center",
            wrapText: true,
          },
        border: tableBorder,
        };

        // Percent formatting for all metric columns from Sales Mix onward
        if (c >= 2 && isNumber(cell.v)) {
          cell.v = Number(cell.v) / 100;
          cell.z = "0.00%";
        }
      }
    }

    XLSX.utils.book_append_sheet(wb, ws, safeSheetName(tab.sheetName));
  });

  XLSX.writeFile(wb, filename);
}


type AgeingRiskSalesDataKey = "salesLast30Days" | "unitsSold";

const getAgeingRiskSalesValue = (
  row: Record<string, any>,
  unitSalesDataKey: AgeingRiskSalesDataKey = "salesLast30Days"
) => {
  const primaryValue =
    unitSalesDataKey === "unitsSold"
      ? row.unitsSold ?? row["Units Sold"]
      : row.salesLast30Days ??
      row["Sales Last 30 Days"] ??
      row["Unit Sales in Last 30 Days"];

  const fallbackValue =
    unitSalesDataKey === "unitsSold"
      ? row.salesLast30Days ??
      row["Sales Last 30 Days"] ??
      row["Unit Sales in Last 30 Days"]
      : row.unitsSold ?? row["Units Sold"];

  const primaryNumber = toNumberLoose(primaryValue);

  if (primaryNumber !== null) return primaryNumber;

  const fallbackNumber = toNumberLoose(fallbackValue);

  return fallbackNumber ?? 0;
};

const appendCurrentInventoryAgeingRiskSheet = (params: {
  wb: XLSX.WorkBook;
  sheetName: string;
  filename?: string;
  titleLine?: string;
  countryName?: string;
  countryLabel?: string;
  titleCountry?: string;
  platformLabel?: string;
  periodLabel?: string;
  companyName?: string;
  brandName?: string;
  homeCurrencyCode?: string;
  buckets: {
    key: string;
    label: string;
    color?: string;
  }[];
  dataRows: Record<string, any>[];
  showInventoryAlerts?: boolean;
  salesLast30DaysLabel?: string;
  unitSalesDataKey?: AgeingRiskSalesDataKey;
  storageCostCurrencySymbol?: string;
  showStorageCostColumn?: boolean;
}) => {
  const {
    wb,
    sheetName,
    titleLine = "Ageing Risk Heatmap",
    countryName = "",
    countryLabel = "",
    titleCountry = "",
    platformLabel = "Phormula",
    periodLabel = "",
    companyName = "",
    brandName = "",
    homeCurrencyCode,
    buckets,
    dataRows,
    showInventoryAlerts = true,
    salesLast30DaysLabel = "Sales Last 30 Days",
    unitSalesDataKey = "salesLast30Days",
    storageCostCurrencySymbol,
    showStorageCostColumn = true,
  } = params;

  const toNum = (value: any) => toNumberLoose(value) ?? 0;
  const displayCountry = titleCountry || countryLabel || countryName || "";
  const currencySymbol = getCurrencySymbol({
    countryName: countryName || displayCountry,
    homeCurrencyCode,
  });
  const storageCostHeaderLabel = `Est. Storage Cost (${storageCostCurrencySymbol || currencySymbol || "$"})`;

  const rowProductName = (row: Record<string, any>) =>
    String(row?.productName || row?.["Product Name"] || "")
      .trim()
      .toLowerCase();
  const rowSku = (row: Record<string, any>) =>
    String(row?.sku || row?.SKU || "")
      .trim()
      .toLowerCase();
  const isOthersLikeRow = (row: Record<string, any>) =>
    row?.isOthersRow === true || rowProductName(row) === "others";
  const isTotalLikeRow = (row: Record<string, any>) =>
    row?.isTotalRow === true ||
    rowProductName(row) === "total" ||
    rowProductName(row) === "grand total" ||
    rowSku(row) === "total" ||
    rowSku(row) === "grand total";
  const isPercentageLikeRow = (row: Record<string, any>) =>
    row?.isPercentageRow === true ||
    row?.is_percentage_row === true ||
    rowProductName(row) === "% of total" ||
    rowProductName(row) === "percentage" ||
    rowSku(row) === "% of total" ||
    rowSku(row) === "percentage";
  const getCurrentFbaValue = (row: Record<string, any>) =>
    row.currentFba ?? row["Sellable Units"] ?? row.available;
  const getCurrentFbaNumberValue = (row: Record<string, any>) =>
    toNum(getCurrentFbaValue(row));

  const productRows = [...dataRows]
    .filter((row) => {
      const productName = rowProductName(row);
      const sku = rowSku(row);

      if (!productName && !sku) return false;

      return (
        !isOthersLikeRow(row) &&
        !isTotalLikeRow(row) &&
        !isPercentageLikeRow(row)
      );
    })
    .sort(
      (a, b) =>
        getAgeingRiskSalesValue(b, unitSalesDataKey) -
        getAgeingRiskSalesValue(a, unitSalesDataKey)
    );

  const buildSummaryRow = (
    productName: string,
    rows: Record<string, any>[],
    extra: Record<string, any> = {}
  ) => {
    const summary: Record<string, any> = {
      productName,
      sku: productName === "Total" ? "" : "-",
      salesRank: "",
      inventoryAlert: "",
      ...extra,
    };

    buckets.forEach((bucket) => {
      summary[bucket.key] = rows.reduce(
        (sum, row) => sum + toNum(row[bucket.key]),
        0
      );
    });

    summary.currentFba = rows.reduce(
      (sum, row) => sum + getCurrentFbaNumberValue(row),
      0
    );
    summary.currentAwd = rows.reduce(
      (sum, row) => sum + toNum(row.currentAwd),
      0
    );
    summary.transitFba = rows.reduce(
      (sum, row) => sum + toNum(row.transitFba ?? row.fcTransfer),
      0
    );
    summary.transitAwd = rows.reduce(
      (sum, row) => sum + toNum(row.transitAwd),
      0
    );
    summary.totalInStock = rows.reduce(
      (sum, row) =>
        sum +
        (toNum(row.totalInStock) ||
          getCurrentFbaNumberValue(row) + toNum(row.currentAwd)),
      0
    );
    summary.totalInTransit = rows.reduce(
      (sum, row) =>
        sum +
        (toNum(row.totalInTransit) ||
          toNum(row.transitFba ?? row.fcTransfer) + toNum(row.transitAwd)),
      0
    );
    summary.unsellableFba = rows.reduce(
      (sum, row) => sum + toNum(row.unsellableFba ?? row.unsellableUnits),
      0
    );
    summary.unsellableAwd = rows.reduce(
      (sum, row) => sum + toNum(row.unsellableAwd),
      0
    );
    summary.storageCostUsd = rows.reduce(
      (sum, row) => sum + toNum(row.storageCostUsd),
      0
    );
    summary.salesLast30Days = rows.reduce(
      (sum, row) => sum + getAgeingRiskSalesValue(row, "salesLast30Days"),
      0
    );
    summary.unitsSold = rows.reduce(
      (sum, row) => sum + getAgeingRiskSalesValue(row, "unitsSold"),
      0
    );

    const summarySales = getAgeingRiskSalesValue(summary, unitSalesDataKey);

    summary.coverageRatio =
      summarySales > 0 ? toNum(summary.totalInStock) / summarySales : "";
    summary.coverageCurrentAndTransit =
      summarySales > 0
        ? (toNum(summary.totalInStock) + toNum(summary.totalInTransit)) /
        summarySales
        : "";

    return summary;
  };

  const mergeDefinedValues = (
    fallback: Record<string, any>,
    source?: Record<string, any>
  ) => {
    if (!source) return fallback;

    const merged = { ...fallback };

    Object.entries(source).forEach(([key, value]) => {
      if (value !== undefined && value !== null && value !== "") {
        merged[key] = value;
      }
    });

    return merged;
  };

  const existingTotalRow = dataRows.find(isTotalLikeRow);
  const existingPercentageRow = dataRows.find(isPercentageLikeRow);
  const computedTotalRow = buildSummaryRow(
    "Total",
    productRows,
    { isTotalRow: true }
  );
  const totalRow: Record<string, any> = {
    ...mergeDefinedValues(computedTotalRow, existingTotalRow),
    productName: "Total",
    sku: "",
    isTotalRow: true,
    salesRank: "",
    inventoryAlert: "",
  };
  const percentageRow: Record<string, any> | null = existingPercentageRow
    ? {
      ...existingPercentageRow,
      productName: "% of Total",
      sku: "",
      isPercentageRow: true,
    }
    : null;

  const exportRows: Record<string, any>[] = [
    ...productRows,
    totalRow,
    ...(percentageRow ? [percentageRow] : []),
  ];

  const leftCols = [
    { key: "sno", label: "Sno." },
    { key: "productName", label: "Product Name" },
    { key: "sku", label: "SKU" },
    { key: "salesRank", label: "Sales Rank" },
  ];

  const groups = [
    {
      label: "Current Inventory",
      cols: [
        { key: "currentFba", label: "FBA" },
        { key: "currentAwd", label: "AWD" },
      ],
    },
    {
      label: "In Transit Inventory",
      cols: [
        { key: "transitFba", label: "FBA" },
        { key: "transitAwd", label: "AWD" },
      ],
    },
    {
      label: "Total Sellable Inventory",
      cols: [
        { key: "totalInStock", label: "In Stock" },
        { key: "totalInTransit", label: "In transit" },
      ],
    },
    {
      label: "Unsellable Inventory",
      cols: [
        { key: "unsellableFba", label: "FBA" },
        { key: "unsellableAwd", label: "AWD" },
      ],
    },
    {
      label: "Breakup - FBA Inventory",
      cols: buckets.map((bucket) => ({
        key: bucket.key,
        label: bucket.label,
      })),
    },
    {
      label: "Sales & Coverage Ratio",
      cols: [
        { key: "salesValue", label: salesLast30DaysLabel },
        {
          key: "coverageRatio",
          label: "Coverage Ratio (Current Inventory)",
        },
        {
          key: "coverageCurrentAndTransit",
          label: "Coverage Ratio (Current + In transit)",
        },
      ],
    },
  ];

  const rightCols = [
    ...(showStorageCostColumn
      ? [{ key: "storageCostUsd", label: storageCostHeaderLabel }]
      : []),
    ...(showInventoryAlerts
      ? [{ key: "inventoryAlert", label: "Alerts" }]
      : []),
  ];

  const headers = [
    ...leftCols.map((col) => col.label),
    ...groups.flatMap((group) => group.cols.map((col) => col.label)),
    ...rightCols.map((col) => col.label),
  ];

  const headerTopRow = [
    ...leftCols.map((col) => col.label),
    ...groups.flatMap((group) =>
      group.cols.map((_, index) => (index === 0 ? group.label : ""))
    ),
    ...rightCols.map((col) => col.label),
  ];

  const headerSubRow = [
    ...leftCols.map(() => ""),
    ...groups.flatMap((group) => group.cols.map((col) => col.label)),
    ...rightCols.map(() => ""),
  ];

  const headerCount = headers.length;
  const ANCHOR_COL_1_BASED = headerCount;
  const tableBorder = {
    top: { style: "thin", color: { rgb: "000000" } },
    bottom: { style: "thin", color: { rgb: "000000" } },
    left: { style: "thin", color: { rgb: "000000" } },
    right: { style: "thin", color: { rgb: "000000" } },
  };

  const topAoA = buildTopAoA({
    headerCount,
    title: titleLine,
    companyName,
    brandName,
    anchorCol1Based: ANCHOR_COL_1_BASED,
    extraLines: [
      `Country : ${displayCountry}`,
      `Platform : ${platformLabel}`,
      `Currency : ${currencySymbol}`,
      `Period : ${periodLabel}`,
    ],
  });

  const formatNumber = (value: any, decimals = 0) => {
    const n = toNum(value);

    if (!Number.isFinite(n) || n === 0) return "";

    return decimals > 0 ? Number(n.toFixed(decimals)) : n;
  };
  const formatPercentValue = (value: any) => {
    if (value === null || value === undefined || value === "") return "";

    const n = toNum(value);
    if (!Number.isFinite(n) || n === 0) return "";

    return `${n.toFixed(2)}%`;
  };

  const bodyRows = exportRows.map((row, index) => {
    const isTotalRow = row.isTotalRow;
    const isPercentageRow = isPercentageLikeRow(row);
    const salesValue = getAgeingRiskSalesValue(row, unitSalesDataKey);
    const totalInStock =
      toNum(row.totalInStock) ||
      getCurrentFbaNumberValue(row) + toNum(row.currentAwd);
    const totalInTransit =
      toNum(row.totalInTransit) ||
      toNum(row.transitFba ?? row.fcTransfer) + toNum(row.transitAwd);
    const coverageCurrentAndTransit =
      toNum(row.coverageCurrentAndTransit) ||
      (salesValue > 0 ? (totalInStock + totalInTransit) / salesValue : 0);

    if (isPercentageRow) {
      return [
        "",
        "% of Total",
        "",
        "",
        formatPercentValue(row.currentFba),
        formatPercentValue(row.currentAwd),
        formatPercentValue(row.transitFba),
        formatPercentValue(row.transitAwd),
        formatPercentValue(row.totalInStock ?? row.totalUnits ?? getCurrentFbaValue(row)),
        formatPercentValue(row.totalInTransit),
        formatPercentValue(row.unsellableFba ?? row.unsellableUnits),
        formatPercentValue(row.unsellableAwd),
        ...buckets.map((bucket) => formatPercentValue(row[bucket.key])),
        "",
        "",
        "",
        ...(showStorageCostColumn ? [""] : []),
        ...(showInventoryAlerts ? [""] : []),
      ];
    }

    return [
      isTotalRow ? "" : index + 1,
      row.productName || row["Product Name"] || "",
      isTotalRow ? "" : row.sku || row.SKU || "-",
      isTotalRow ? "" : row.salesRank || row["Sales Rank"] || "",
      formatNumber(getCurrentFbaValue(row)),
      formatNumber(row.currentAwd),
      formatNumber(row.transitFba ?? row.fcTransfer),
      formatNumber(row.transitAwd),
      formatNumber(totalInStock),
      formatNumber(totalInTransit),
      formatNumber(row.unsellableFba ?? row.unsellableUnits),
      formatNumber(row.unsellableAwd),
      ...buckets.map((bucket) => formatNumber(row[bucket.key])),
      formatNumber(salesValue),
      formatNumber(row.coverageRatio, 2),
      formatNumber(coverageCurrentAndTransit, 2),
      ...(showStorageCostColumn ? [formatNumber(row.storageCostUsd, 2)] : []),
      ...(showInventoryAlerts ? [isTotalRow ? "" : row.inventoryAlert || ""] : []),
    ];
  });

  const sheetAoA = [...topAoA, headerTopRow, headerSubRow, ...bodyRows];
  const ws = XLSX.utils.aoa_to_sheet(sheetAoA);
  const headerTopRowIndex = topAoA.length;
  const headerSubRowIndex = headerTopRowIndex + 1;
  const firstBodyRowIndex = headerSubRowIndex + 1;

  const merges: XLSX.Range[] = [];

  for (let c = 0; c < leftCols.length; c++) {
    merges.push({
      s: { r: headerTopRowIndex, c },
      e: { r: headerSubRowIndex, c },
    });
  }

  let groupStartCol = leftCols.length;

  groups.forEach((group) => {
    const groupEndCol = groupStartCol + group.cols.length - 1;

    merges.push({
      s: { r: headerTopRowIndex, c: groupStartCol },
      e: { r: headerTopRowIndex, c: groupEndCol },
    });

    groupStartCol = groupEndCol + 1;
  });

  for (let c = groupStartCol; c < headerCount; c++) {
    merges.push({
      s: { r: headerTopRowIndex, c },
      e: { r: headerSubRowIndex, c },
    });
  }

  ws["!merges"] = [...(ws["!merges"] || []), ...merges];
  ws["!freeze"] = {
    xSplit: 0,
    ySplit: headerSubRowIndex + 1,
  };
  ws["!cols"] = headers.map((header) => {
    if (header === "Sno.") return { wch: 8 };
    if (header === "Product Name") return { wch: 28 };
    if (header === "SKU") return { wch: 18 };
    if (header === "Sales Rank") return { wch: 14 };
    if (header.includes("Coverage Ratio")) return { wch: 26 };
    if (header === storageCostHeaderLabel) return { wch: 22 };
    if (header === "Alerts") return { wch: 28 };
    if (header === salesLast30DaysLabel) return { wch: 24 };
    return { wch: 14 };
  });

  applyTopStyles(ws, headerCount, ANCHOR_COL_1_BASED);

  const range = XLSX.utils.decode_range(ws["!ref"] || "A1:A1");

  for (let r = headerTopRowIndex; r <= headerSubRowIndex; r++) {
    for (let c = 0; c < headerCount; c++) {
      const addr = XLSX.utils.encode_cell({ r, c });

      if (!ws[addr]) {
        ws[addr] = { t: "s", v: "" };
      }

      ws[addr].s = {
        ...(ws[addr].s || {}),
        font: {
          bold: true,
          sz: 11,
          color: { rgb: "000000" },
        },
        fill: {
          fgColor: { rgb: "FFFFFF" },
        },
        alignment: {
          horizontal: "center",
          vertical: "center",
          wrapText: true,
        },
        border: tableBorder,
      };
    }
  }

  for (let r = firstBodyRowIndex; r <= range.e.r; r++) {
    const productNameAddr = XLSX.utils.encode_cell({ r, c: 1 });
    const productName = String(ws[productNameAddr]?.v || "")
      .trim()
      .toLowerCase();
    const isTotalRow = productName === "total";
    const isPercentageRow = productName === "% of total";

    for (let c = 0; c < headerCount; c++) {
      const addr = XLSX.utils.encode_cell({ r, c });

      if (!ws[addr]) {
        ws[addr] = { t: "s", v: "" };
      }

      const cell = ws[addr];
      const header = headers[c];

      if (
        header !== "Product Name" &&
        header !== "SKU" &&
        header !== "Alerts" &&
        !isPercentageRow &&
        cell.v !== ""
      ) {
        const n = toNumberLoose(cell.v);

        if (n !== null) {
          cell.v = n;
          cell.t = "n";
          cell.z = header.includes("Coverage Ratio") ||
            header === storageCostHeaderLabel
            ? "#,##0.00"
            : "#,##0";
        }
      }

      cell.s = {
        ...(cell.s || {}),
        font: {
          bold: isTotalRow || isPercentageRow,
          sz: 11,
          color: { rgb: "000000" },
        },
        fill: {
          fgColor: { rgb: "FFFFFF" },
        },
        alignment: {
          horizontal: c === 1 ? "left" : "center",
          vertical: "center",
          wrapText: true,
        },
        border: tableBorder,
      };
    }
  }

  XLSX.utils.book_append_sheet(wb, ws, safeSheetName(sheetName));
};

export function exportAgeingRiskHeatmapExcel(params: {
  filename: string;
  titleLine?: string;

  countryName?: string;
  countryLabel?: string;
  titleCountry?: string;

  platformLabel?: string;
  periodLabel?: string;

  companyName?: string;
  brandName?: string;
  homeCurrencyCode?: string;

  buckets: {
    key: string;
    label: string;
    color?: string;
  }[];

  dataRows: Record<string, any>[];
  showInventoryAlerts?: boolean;
  salesLast30DaysLabel?: string;
  useCurrentInventoryTableLayout?: boolean;
  unitSalesDataKey?: AgeingRiskSalesDataKey;
  storageCostCurrencySymbol?: string;
  showStorageCostColumn?: boolean;
}) {
  const {
    filename,
    titleLine = "Ageing Risk Heatmap",

    countryName = "",
    countryLabel = "",
    titleCountry = "",

    platformLabel = "Phormula",
    periodLabel = "",

    companyName = "",
    brandName = "",
    homeCurrencyCode,

    buckets,
    dataRows,
    showInventoryAlerts = true,
    salesLast30DaysLabel = "Unit Sales in Last 30 Days",
    useCurrentInventoryTableLayout = false,
    unitSalesDataKey = "salesLast30Days",
    storageCostCurrencySymbol,
    showStorageCostColumn = true,
  } = params;

  if (!dataRows?.length) return;

  if (useCurrentInventoryTableLayout) {
    const wb = XLSX.utils.book_new();

    appendCurrentInventoryAgeingRiskSheet({
      wb,
      sheetName: "Inventory Insights",
      titleLine,
      countryName,
      countryLabel,
      titleCountry,
      platformLabel,
      periodLabel,
      companyName,
      brandName,
      homeCurrencyCode,
      buckets,
      dataRows,
      showInventoryAlerts,
      salesLast30DaysLabel,
      unitSalesDataKey,
      storageCostCurrencySymbol,
      showStorageCostColumn,
    });

    XLSX.writeFile(wb, filename);
    return;
  }

  const toNum = (value: any) => {
    if (value === null || value === undefined || value === "") return 0;
    if (typeof value === "number") return Number.isFinite(value) ? value : 0;

    const n = Number(String(value).replace(/,/g, "").replace("%", "").trim());
    return Number.isFinite(n) ? n : 0;
  };

  const getUnitSalesSortValue = (row: Record<string, any>) => {
  return toNum(
    row.salesLast30Days ??
      row["Sales Last 30 Days"] ??
      row["Unit Sales in Last 30 Days"] ??
      row.unitsSold ??
      row["Units Sold"]
  );
};

  const displayCountry = titleCountry || countryLabel || countryName || "";

  const currencySymbol = getCurrencySymbol({
    countryName: countryName || displayCountry,
    homeCurrencyCode,
  });

const leftHeaders = [
  "S.No.",
  "Product Name",
  "SKU",
  "Sales Rank",
];

const bucketHeaders = buckets.map((bucket) => bucket.label);

const sellableHeaders = [
  "Available",
  "FC Transfer",
  "Total",
];

const rightHeaders = [
  "Inbound Units",
  "Unfulfillable Units",
  salesLast30DaysLabel,
  "Coverage Ratio (in Months)",
  ...(showInventoryAlerts ? ["Inventory Alerts"] : []),
];

const headers = [
  ...leftHeaders,
  ...bucketHeaders,
  ...sellableHeaders,
  ...rightHeaders,
];

const headerTopRow = [
  ...leftHeaders,
  ...bucketHeaders,
  "Sellable Units",
  "",
  "",
  ...rightHeaders,
];

const headerSubRow = [
  ...leftHeaders.map(() => ""),
  ...bucketHeaders.map(() => ""),
  ...sellableHeaders,
  ...rightHeaders.map(() => ""),
];

const headerCount = headers.length;
const ANCHOR_COL_1_BASED = headerCount;

const SELLABLE_START_INDEX = leftHeaders.length + bucketHeaders.length;
const SELLABLE_END_INDEX = SELLABLE_START_INDEX + sellableHeaders.length - 1;

const tableBorder = {
  top: { style: "thin", color: { rgb: "000000" } },
  bottom: { style: "thin", color: { rgb: "000000" } },
  left: { style: "thin", color: { rgb: "000000" } },
  right: { style: "thin", color: { rgb: "000000" } },
};

const backendPercentageRow = dataRows.find((row) => {
  const productName = String(row?.productName || row?.["Product Name"] || "")
    .trim()
    .toLowerCase();

  const sku = String(row?.sku || row?.SKU || "")
    .trim()
    .toLowerCase();

  return (
    row?.isPercentageRow === true ||
    row?.is_percentage_row === true ||
    productName === "% of total" ||
    productName === "percentage" ||
    sku === "% of total" ||
    sku === "percentage"
  );
});

const realRows = [...dataRows]
  .filter((row) => {
    const productName = String(row?.productName || row?.["Product Name"] || "")
      .trim()
      .toLowerCase();

    const sku = String(row?.sku || row?.SKU || "")
      .trim()
      .toLowerCase();

    if (!productName && !sku) return false;

    return (
      !row.isOthersRow &&
      !row.isTotalRow &&
      !row.isPercentageRow &&
      !row.is_percentage_row &&
      productName !== "total" &&
      productName !== "grand total" &&
      productName !== "% of total" &&
      productName !== "percentage" &&
      sku !== "total" &&
      sku !== "grand total" &&
      sku !== "% of total" &&
      sku !== "percentage"
    );
  })
  .sort((a, b) => getUnitSalesSortValue(b) - getUnitSalesSortValue(a));

const totalRow: Record<string, any> = {
  productName: "Total",
  sku: "",
  isTotalRow: true,
};

buckets.forEach((bucket) => {
  totalRow[bucket.key] = realRows.reduce(
    (sum, row) => sum + toNum(row[bucket.key]),
    0
  );
});

totalRow.available = realRows.reduce(
  (sum, row) => sum + toNum(row.available),
  0
);

totalRow.fcTransfer = realRows.reduce(
  (sum, row) => sum + toNum(row.fcTransfer),
  0
);

totalRow.totalUnits = realRows.reduce((sum, row) => {
  const available = toNum(row.available);
  const fcTransfer = toNum(row.fcTransfer);
  const totalUnits = toNum(row.totalUnits);

  return sum + (totalUnits > 0 ? totalUnits : available + fcTransfer);
}, 0);

totalRow.inboundUnits = realRows.reduce(
  (sum, row) => sum + toNum(row.inboundUnits),
  0
);

totalRow.salesRank = "";

totalRow.unsellableUnits = realRows.reduce(
  (sum, row) => sum + toNum(row.unsellableUnits),
  0
);

totalRow.salesLast30Days = realRows.reduce(
  (sum, row) => sum + toNum(row.salesLast30Days),
  0
);

totalRow.coverageRatio = "";
totalRow.inventoryAlert = "";

// ✅ IMPORTANT: use backend/UI percentage row, do not calculate again
const percentageRow: Record<string, any> | null = backendPercentageRow
  ? {
      ...backendPercentageRow,
      productName: "% of Total",
      sku: "",
      isPercentageRow: true,
    }
  : null;

const exportRows = percentageRow
  ? [...realRows, totalRow, percentageRow]
  : [...realRows, totalRow];

  const topExtraLines = [
    `Country : ${displayCountry}`,
    `Platform : ${platformLabel}`,
    `Currency : ${currencySymbol}`,
    `Period : ${periodLabel}`,
  ];

  const topAoA = buildTopAoA({
    headerCount,
    title: titleLine,
    companyName,
    brandName,
    anchorCol1Based: ANCHOR_COL_1_BASED,
    extraLines: topExtraLines,
  });

const headerTopRowIndex = topAoA.length;
const headerSubRowIndex = headerTopRowIndex + 1;
const firstBodyRowIndex = headerSubRowIndex + 1;

const formatPercentValue = (value: any) => {
  if (value === null || value === undefined || value === "") return "";

  const raw = String(value).trim();

  if (raw.endsWith("%")) return raw;

  const n = toNum(value);
  if (!Number.isFinite(n) || n === 0) return "";

  return `${n.toFixed(2)}%`;
};

const bodyRows = exportRows.map((row, index) => {
  const isTotalRow = row.isTotalRow;
  const isPercentageRow = row.isPercentageRow || row.is_percentage_row;

  return [
    isTotalRow || isPercentageRow ? "" : index + 1,
    row.productName || row["Product Name"] || "",
    isTotalRow || isPercentageRow ? "" : row.sku || row.SKU || "-",

    // ✅ Sales Rank after SKU
    isTotalRow || isPercentageRow
      ? ""
      : row.salesRank || row["Sales Rank"] || "",

    ...buckets.map((bucket) => {
      if (isPercentageRow) {
        return formatPercentValue(row[bucket.key]);
      }

      const n = toNum(row[bucket.key]);
      return n > 0 ? n : "";
    }),

// ✅ Sellable Units > Available
isPercentageRow
  ? ""
  : toNum(row.available) > 0
    ? toNum(row.available)
    : "",

// ✅ Sellable Units > FC Transfer
isPercentageRow
  ? ""
  : toNum(row.fcTransfer) > 0
    ? toNum(row.fcTransfer)
    : "",

// ✅ Sellable Units > Total
isPercentageRow
  ? formatPercentValue(row.totalUnits ?? row.available ?? row["Sellable Units"])
  : (() => {
      const available = toNum(row.available);
      const fcTransfer = toNum(row.fcTransfer);
      const totalUnits = toNum(row.totalUnits);

      const finalTotal = totalUnits > 0 ? totalUnits : available + fcTransfer;

      return finalTotal > 0 ? finalTotal : "";
    })(),

    isPercentageRow
      ? ""
      : toNum(row.inboundUnits) > 0
        ? toNum(row.inboundUnits)
        : "",

    isPercentageRow
      ? formatPercentValue(
          row.unsellableUnits ??
            row["unfulfillable-quantity"] ??
            row["Unfulfillable Units"]
        )
      : toNum(row.unsellableUnits) > 0
        ? toNum(row.unsellableUnits)
        : "",

   isPercentageRow
  ? ""
  : toNum(row.salesLast30Days) > 0
    ? toNum(row.salesLast30Days)
    : "",

    isTotalRow || isPercentageRow
      ? ""
      : toNum(row.coverageRatio) > 0
        ? Number(row.coverageRatio).toFixed(2)
        : "",

    ...(showInventoryAlerts
      ? [isTotalRow || isPercentageRow ? "" : row.inventoryAlert || ""]
      : []),
  ];
});

const sheetAoA = [...topAoA, headerTopRow, headerSubRow, ...bodyRows];
const ws = XLSX.utils.aoa_to_sheet(sheetAoA);

const headerMerges = [];

// ✅ Merge "Sellable Units" over Available / FC Transfer / Total
headerMerges.push({
  s: { r: headerTopRowIndex, c: SELLABLE_START_INDEX },
  e: { r: headerTopRowIndex, c: SELLABLE_END_INDEX },
});

// ✅ Merge all other headers vertically across 2 header rows
for (let c = 0; c < headerCount; c++) {
  if (c >= SELLABLE_START_INDEX && c <= SELLABLE_END_INDEX) continue;

  headerMerges.push({
    s: { r: headerTopRowIndex, c },
    e: { r: headerSubRowIndex, c },
  });
}

ws["!merges"] = [...(ws["!merges"] || []), ...headerMerges];

  ws["!freeze"] = {
    xSplit: 0,
    ySplit: headerSubRowIndex + 1,
  };

  ws["!cols"] = headers.map((header) => {
    if (header === "S.No.") return { wch: 8 };
    if (header === "Product Name") return { wch: 28 };
    if (header === "SKU") return { wch: 18 };

    if (header.includes("Days")) return { wch: 18 };

 if (header === "Available") return { wch: 14 };
if (header === "FC Transfer") return { wch: 14 };
if (header === "Total") return { wch: 14 };
    if (header === "Inbound Units") return { wch: 16 };
    if (header === "Sales Rank") return { wch: 14 };
    if (header === "Unfulfillable Units") return { wch: 20 };
  if (header === salesLast30DaysLabel) return { wch: 22 };
    if (header === "Coverage Ratio (in Months)") return { wch: 24 };
    if (header === "Inventory Alerts") return { wch: 32 };

    return { wch: 16 };
  });

  applyTopStyles(ws, headerCount, ANCHOR_COL_1_BASED);

  const range = XLSX.utils.decode_range(ws["!ref"] || "A1:A1");

for (let r = headerTopRowIndex; r <= headerSubRowIndex; r++) {
  for (let c = 0; c < headerCount; c++) {
    const addr = XLSX.utils.encode_cell({ r, c });

    if (!ws[addr]) {
      ws[addr] = { t: "s", v: "" };
    }

    ws[addr].s = {
      ...(ws[addr].s || {}),
      font: {
        bold: true,
        sz: 11,
        color: { rgb: "000000" },
      },
      fill: {
        fgColor: { rgb: "FFFFFF" },
      },
      alignment: {
        horizontal: "center",
        vertical: "center",
        wrapText: true,
      },
      border: tableBorder,
    };
  }
}

  for (let r = firstBodyRowIndex; r <= range.e.r; r++) {
    const productNameAddr = XLSX.utils.encode_cell({ r, c: 1 });
    const productName = String(ws[productNameAddr]?.v || "")
      .trim()
      .toLowerCase();

    const isTotalRow = productName === "total";
    const isPercentageRow = productName === "% of total";

    for (let c = 0; c < headerCount; c++) {
      const addr = XLSX.utils.encode_cell({ r, c });

      if (!ws[addr]) {
        ws[addr] = { t: "s", v: "" };
      }

      const cell = ws[addr];
      const header = headers[c];

      const shouldStayText =
        header === "Product Name" ||
        header === "SKU" ||
        header === "Inventory Alerts" ||
        header === "Coverage Ratio (in Months)" ||
        isPercentageRow;

      if (!shouldStayText && cell.v !== "") {
        const n = toNumberLoose(cell.v);

        if (n !== null) {
          cell.v = n;
          cell.t = "n";
          cell.z = "#,##0";
        }
      }

      if (header === "Coverage Ratio (in Months)" && cell.v !== "") {
        const n = toNumberLoose(cell.v);

        if (n !== null) {
          cell.v = n;
          cell.t = "n";
          cell.z = "#,##0.00";
        }
      }

      cell.s = {
        ...(cell.s || {}),
        font: {
          bold: isTotalRow || isPercentageRow,
          sz: 11,
          color: { rgb: "000000" },
        },
        fill: {
          fgColor: { rgb: "FFFFFF" },
        },
        alignment: {
          horizontal: c === 1 ? "left" : "center",
          vertical: "center",
          wrapText: true,
        },
        border: tableBorder,
      };
    }
  }

  const wb = XLSX.utils.book_new();
  XLSX.utils.book_append_sheet(wb, ws, safeSheetName("Inventory Insights"));
  XLSX.writeFile(wb, filename);
}

export function exportGlobalAgeingRiskHeatmapExcel(params: {
  filename: string;
  titleLine?: string;
  platformLabel?: string;
  periodLabel?: string;
  companyName?: string;
  brandName?: string;
  homeCurrencyCode?: string;
  buckets: {
    key: string;
    label: string;
    color?: string;
  }[];
  ukRows: Record<string, any>[];
  usRows: Record<string, any>[];
  showInventoryAlerts?: boolean;
  salesLast30DaysLabel?: string;
  unitSalesDataKey?: AgeingRiskSalesDataKey;
  storageCostCurrencySymbol?: string;
}) {
  const {
    filename,
    titleLine = "Amazon Global - Inventory Insights",
    platformLabel = "Phormula",
    periodLabel = "",
    companyName = "",
    brandName = "",
    homeCurrencyCode,
    buckets,
    ukRows,
    usRows,
    showInventoryAlerts = true,
    salesLast30DaysLabel = "Sales Last 30 Days",
    unitSalesDataKey = "salesLast30Days",
    storageCostCurrencySymbol,
  } = params;

  if (!ukRows?.length && !usRows?.length) return;

  const buildSheet = (
    wb: XLSX.WorkBook,
    sheetName: string,
    titleCountry: "UK" | "US",
    dataRows: Record<string, any>[]
  ) => {
    if (!dataRows?.length) return;

    if (titleCountry === "US") {
      appendCurrentInventoryAgeingRiskSheet({
        wb,
        sheetName,
        titleLine: `${titleLine} - ${titleCountry}`,
        countryName: "global",
        titleCountry,
        platformLabel,
        periodLabel,
        companyName,
        brandName,
        homeCurrencyCode,
        buckets,
        dataRows,
        showInventoryAlerts,
        salesLast30DaysLabel,
        unitSalesDataKey,
        storageCostCurrencySymbol,
      });

      return;
    }

    const toNum = (value: any) => {
      if (value === null || value === undefined || value === "") return 0;
      if (typeof value === "number") return Number.isFinite(value) ? value : 0;

      const n = Number(String(value).replace(/,/g, "").replace("%", "").trim());
      return Number.isFinite(n) ? n : 0;
    };

    const getUnitSalesSortValue = (row: Record<string, any>) =>
      getAgeingRiskSalesValue(row, unitSalesDataKey);

    const currencySymbol = getCurrencySymbol({
      countryName: "global",
      homeCurrencyCode,
    });

    const headers = [
      "S.No.",
      "Product Name",
      "SKU",
      ...buckets.map((bucket) => bucket.label),
      "Sellable Units",
      "Inbound Units",
      "Sales Rank",
      "Unfulfillable Units",
      salesLast30DaysLabel,
      "Coverage Ratio (in Months)",
      ...(showInventoryAlerts ? ["Inventory Alerts"] : []),
    ];

    const headerCount = headers.length;
    const ANCHOR_COL_1_BASED = headerCount;

    const tableBorder = {
      top: { style: "thin", color: { rgb: "000000" } },
      bottom: { style: "thin", color: { rgb: "000000" } },
      left: { style: "thin", color: { rgb: "000000" } },
      right: { style: "thin", color: { rgb: "000000" } },
    };

const backendPercentageRow = dataRows.find((row) => {
  const productName = String(row?.productName || row?.["Product Name"] || "")
    .trim()
    .toLowerCase();

  const sku = String(row?.sku || row?.SKU || "")
    .trim()
    .toLowerCase();

  return (
    row?.isPercentageRow === true ||
    row?.is_percentage_row === true ||
    productName === "% of total" ||
    productName === "percentage" ||
    sku === "% of total" ||
    sku === "percentage"
  );
});

    const realRows = [...dataRows]
      .filter((row) => {
        const productName = String(row?.productName || "").trim().toLowerCase();
        const sku = String(row?.sku || "").trim().toLowerCase();

        if (!productName && !sku) return false;

        return (
  !row.isOthersRow &&
  !row.isTotalRow &&
  !row.isPercentageRow &&
  !row.is_percentage_row &&
  productName !== "total" &&
  productName !== "grand total" &&
  productName !== "% of total" &&
  productName !== "percentage" &&
  sku !== "total" &&
  sku !== "grand total" &&
  sku !== "% of total" &&
  sku !== "percentage"
);
      })
      .sort((a, b) => getUnitSalesSortValue(b) - getUnitSalesSortValue(a));

    const totalRow: Record<string, any> = {
      productName: "Total",
      sku: "",
      isTotalRow: true,
    };

    buckets.forEach((bucket) => {
      totalRow[bucket.key] = realRows.reduce(
        (sum, row) => sum + toNum(row[bucket.key]),
        0
      );
    });

    totalRow.available = realRows.reduce(
      (sum, row) => sum + toNum(row.available ?? row.totalUnits),
      0
    );

    totalRow.totalUnits = totalRow.available;

    totalRow.inboundUnits = realRows.reduce(
      (sum, row) => sum + toNum(row.inboundUnits),
      0
    );

    totalRow.salesRank = "";

    totalRow.unsellableUnits = realRows.reduce(
      (sum, row) => sum + toNum(row.unsellableUnits),
      0
    );

    totalRow.salesLast30Days = realRows.reduce(
      (sum, row) => sum + getAgeingRiskSalesValue(row, "salesLast30Days"),
      0
    );

    totalRow.unitsSold = realRows.reduce(
      (sum, row) => sum + getAgeingRiskSalesValue(row, "unitsSold"),
      0
    );

    totalRow.coverageRatio = "";
    totalRow.inventoryAlert = "";

const percentageRow: Record<string, any> | null = backendPercentageRow
  ? {
      ...backendPercentageRow,
      productName: "% of Total",
      sku: "",
      isPercentageRow: true,
    }
  : null;

const exportRows = percentageRow
  ? [...realRows, totalRow, percentageRow]
  : [...realRows, totalRow];

    const topExtraLines = [
      `Country : ${titleCountry}`,
      `Platform : ${platformLabel}`,
      `Currency : ${currencySymbol}`,
      `Period : ${periodLabel}`,
    ];

    const topAoA = buildTopAoA({
      headerCount,
      title: `${titleLine} - ${titleCountry}`,
      companyName,
      brandName,
      anchorCol1Based: ANCHOR_COL_1_BASED,
      extraLines: topExtraLines,
    });

const headerTopRowIndex = topAoA.length;
const headerSubRowIndex = headerTopRowIndex + 1;
const firstBodyRowIndex = headerSubRowIndex + 1;

const formatPercentValue = (value: any) => {
  if (value === null || value === undefined || value === "") return "";

  const raw = String(value).trim();

  if (raw.endsWith("%")) return raw;

  const n = toNum(value);
  if (!Number.isFinite(n) || n === 0) return "";

  return `${n.toFixed(2)}%`;
};

    const bodyRows = exportRows.map((row, index) => {
      const isTotalRow = row.isTotalRow;
      const isPercentageRow = row.isPercentageRow;
      const salesValue = getAgeingRiskSalesValue(row, unitSalesDataKey);

      return [
        isTotalRow || isPercentageRow ? "" : index + 1,
        row.productName || "",
        isTotalRow || isPercentageRow ? "" : row.sku || "-",

       ...buckets.map((bucket) => {
  if (isPercentageRow) {
    return formatPercentValue(row[bucket.key]);
  }

  const n = toNum(row[bucket.key]);
  return n > 0 ? n : "";
}),

       isPercentageRow
  ? formatPercentValue(row.available ?? row.totalUnits ?? row["Sellable Units"])
  : toNum(row.available ?? row.totalUnits),

        isPercentageRow
          ? ""
          : toNum(row.inboundUnits) > 0
            ? toNum(row.inboundUnits)
            : "",

        isTotalRow || isPercentageRow
          ? ""
          : row.salesRank || "",

      isPercentageRow
  ? formatPercentValue(
      row.unsellableUnits ??
        row["unfulfillable-quantity"] ??
        row["Unfulfillable Units"]
    )
  : toNum(row.unsellableUnits) > 0
    ? toNum(row.unsellableUnits)
    : "",

        isPercentageRow
          ? ""
          : salesValue > 0
            ? salesValue
            : "",

        isTotalRow || isPercentageRow
          ? ""
          : toNum(row.coverageRatio) > 0
            ? Number(row.coverageRatio).toFixed(2)
            : "",

        ...(showInventoryAlerts
          ? [isTotalRow || isPercentageRow ? "" : row.inventoryAlert || ""]
          : []),
      ];
    });

    const sheetAoA = [...topAoA, headers, ...bodyRows];
    const ws = XLSX.utils.aoa_to_sheet(sheetAoA);

    ws["!freeze"] = {
      xSplit: 0,
      ySplit: headerSubRowIndex + 1,
    };

    ws["!cols"] = headers.map((header) => {
      if (header === "S.No.") return { wch: 8 };
      if (header === "Product Name") return { wch: 28 };
      if (header === "SKU") return { wch: 18 };
      if (header.includes("Days")) return { wch: 18 };
      if (header === "Sellable Units") return { wch: 16 };
      if (header === "Inbound Units") return { wch: 16 };
      if (header === "Sales Rank") return { wch: 14 };
      if (header === "Unfulfillable Units") return { wch: 20 };
      if (header === salesLast30DaysLabel) return { wch: 22 };
      if (header === "Coverage Ratio (in Months)") return { wch: 24 };
      if (header === "Inventory Alerts") return { wch: 32 };
      return { wch: 16 };
    });

    applyTopStyles(ws, headerCount, ANCHOR_COL_1_BASED);

    const range = XLSX.utils.decode_range(ws["!ref"] || "A1:A1");

 for (let r = headerTopRowIndex; r <= headerSubRowIndex; r++) {
  for (let c = 0; c < headerCount; c++) {
    const addr = XLSX.utils.encode_cell({ r, c });

    if (!ws[addr]) {
      ws[addr] = { t: "s", v: "" };
    }

    ws[addr].s = {
      ...(ws[addr].s || {}),
      font: {
        bold: true,
        sz: 11,
        color: { rgb: "000000" },
      },
      fill: {
        fgColor: { rgb: "FFFFFF" },
      },
      alignment: {
        horizontal: "center",
        vertical: "center",
        wrapText: true,
      },
      border: tableBorder,
    };
  }
}

    for (let r = firstBodyRowIndex; r <= range.e.r; r++) {
      const productNameAddr = XLSX.utils.encode_cell({ r, c: 1 });
      const productName = String(ws[productNameAddr]?.v || "")
        .trim()
        .toLowerCase();

      const isTotalRow = productName === "total";
      const isPercentageRow = productName === "% of total";

      for (let c = 0; c < headerCount; c++) {
        const addr = XLSX.utils.encode_cell({ r, c });

        if (!ws[addr]) {
          ws[addr] = { t: "s", v: "" };
        }

        const cell = ws[addr];
        const header = headers[c];

        const shouldStayText =
          header === "Product Name" ||
          header === "SKU" ||
          header === "Inventory Alerts" ||
          header === "Coverage Ratio (in Months)" ||
          isPercentageRow;

        if (!shouldStayText && cell.v !== "") {
          const n = toNumberLoose(cell.v);

          if (n !== null) {
            cell.v = n;
            cell.t = "n";
            cell.z = "#,##0";
          }
        }

        if (header === "Coverage Ratio (in Months)" && cell.v !== "") {
          const n = toNumberLoose(cell.v);

          if (n !== null) {
            cell.v = n;
            cell.t = "n";
            cell.z = "#,##0.00";
          }
        }

        cell.s = {
          ...(cell.s || {}),
          font: {
            bold: isTotalRow || isPercentageRow,
            sz: 11,
            color: { rgb: "000000" },
          },
          fill: {
            fgColor: { rgb: "FFFFFF" },
          },
          alignment: {
            horizontal: c === 1 ? "left" : "center",
            vertical: "center",
            wrapText: true,
          },
          border: tableBorder,
        };
      }
    }

    XLSX.utils.book_append_sheet(wb, ws, safeSheetName(sheetName));
  };

  const wb = XLSX.utils.book_new();

  buildSheet(wb, "UK Inventory Insights", "UK", ukRows);
  buildSheet(wb, "US Inventory Insights", "US", usRows);

  XLSX.writeFile(wb, filename);
}



/* =========================
   Currency Rates History Export
========================= */
export function exportCurrencyRatesExcel(params: {
  filename: string;
  titleLine?: string;
  titleCountry?: string;
  platformLabel?: string;
  periodLabel: string;
  companyName: string;
  brandName: string;
  homeCurrencyCode?: string;
  dataRows: Record<string, any>[];
}) {
  const {
    filename,
    titleLine = "Currency Rates History",
    titleCountry = "",
    platformLabel = "Phormula",
    periodLabel = "",
    companyName = "",
    brandName = "",
    homeCurrencyCode,
    dataRows,
  } = params;

  if (!dataRows?.length) return;

const headers = [
    "Home Currency",
    "Country",
    "Selected Currency",
    "Conversion Rate",
    "Month",
    "Year",
  ];

  const headerCount = headers.length;
  const ANCHOR_COL_1_BASED = headerCount;
  
  const currencySymbol = getCurrencySymbol({
    countryName: titleCountry,
    homeCurrencyCode,
  });

  const topExtraLines = [
    `Country : ${titleCountry}`,
    `Platform : ${platformLabel}`,
    `Currency : ${currencySymbol}`,
    `Period : ${periodLabel}`,
  ];

  const topAoA = buildTopAoA({
    headerCount,
    title: titleLine,
    companyName,
    brandName,
    anchorCol1Based: ANCHOR_COL_1_BASED,
    extraLines: topExtraLines,
  });

  const headerRowIndex = topAoA.length;

  const bodyAoA = dataRows.map((row) =>
    headers.map((h) => {
      if (h === "Conversion Rate") {
        const n = toNumberLoose(row[h]);
        return n !== null ? n : "-";
      }
      return row[h] ?? "";
    })
  );

  const sheetAoA = [...topAoA, headers, ...bodyAoA];
  const ws = XLSX.utils.aoa_to_sheet(sheetAoA);

  ws["!freeze"] = { xSplit: 0, ySplit: headerRowIndex + 1 };

  ws["!cols"] = [
    { wch: 20 }, // Home Currency
    { wch: 20 }, // Country
    { wch: 22 }, // Selected Currency
    { wch: 25 }, // Conversion Rate
    { wch: 15 }, // Month
    { wch: 10 }, // Year
  ];

  applyTopStyles(ws, headerCount, ANCHOR_COL_1_BASED);

  const tableBorder = {
    top: { style: "thin", color: { rgb: "000000" } },
    bottom: { style: "thin", color: { rgb: "000000" } },
    left: { style: "thin", color: { rgb: "000000" } },
    right: { style: "thin", color: { rgb: "000000" } },
  };

  // Header styling
  for (let c = 0; c < headerCount; c++) {
    const addr = XLSX.utils.encode_cell({ r: headerRowIndex, c });
    if (!ws[addr]) continue;

    ws[addr].s = {
      ...(ws[addr].s || {}),
      font: { bold: true, sz: 11 },
      alignment: {
        horizontal: "center",
        vertical: "center",
        wrapText: true,
      },
      border: tableBorder,
    };
  }

  // Body styling
  const range = XLSX.utils.decode_range(ws["!ref"] || "A1:A1");
  for (let r = headerRowIndex + 1; r <= range.e.r; r++) {
    for (let c = 0; c < headerCount; c++) {
      const addr = XLSX.utils.encode_cell({ r, c });
      let cell = ws[addr];

      if (!cell) {
        ws[addr] = { t: "s", v: "" };
        cell = ws[addr];
      }

      const header = headers[c];
      
      if (header === "Conversion Rate" && isNumber(cell.v)) {
        cell.z = "#,##0.00000000"; // 8 decimals as seen in your UI
      }

      cell.s = {
        ...(cell.s || {}),
        alignment: {
          horizontal: "center",
          vertical: "center",
          wrapText: true,
        },
        border: tableBorder,
      };
    }
  }

  const wb = XLSX.utils.book_new();
  XLSX.utils.book_append_sheet(wb, ws, safeSheetName("Currency Rates"));
  XLSX.writeFile(wb, filename);
}
