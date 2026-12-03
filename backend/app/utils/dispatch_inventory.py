"""Use the Inventory Insights snapshot as Dispatch's inventory source."""

import pandas as pd


def apply_inventory_snapshot(frame, rows, country):
    out = frame.copy()

    def number(row, names, default=0, nonzero=False):
        for name in names:
            value = row.get(name)
            if value is None or value == "":
                continue
            parsed = pd.to_numeric(str(value).replace(",", ""), errors="coerce")
            if pd.notna(parsed) and (not nonzero or parsed != 0):
                return float(parsed)
        return default

    awd_supported = country.strip().lower() in {"us", "usa", "united states"}
    lookup = {}
    names = {}
    for row in rows:
        sku = str(row.get("SKU") or row.get("sku") or "").strip().upper()
        if not sku or sku == "TOTAL" or str(row.get("Product Name", "")).strip().upper() == "TOTAL":
            continue
        fba = number(row, ["Sellable Units", "available"], None)
        if fba is None:
            continue
        awd = number(row, ["total_onhand_quantity"]) if awd_supported else 0
        transit_fba = number(row, ["inbound-shipped\r", "inbound-shipped", "In Transit FBA", "in_transit_fba", "fc-transfer", "inbound-working"])
        transit_awd = number(row, ["total_inbound_quantity", "In Transit AWD", "in_transit_awd", "inbound_quantity", "inbound-quantity", "Inbound Units", "inbound-shipped"], nonzero=True) if awd_supported else 0
        values = [fba, awd, transit_fba, transit_awd,
                  number(row, ["total_stock"], fba + awd),
                  number(row, ["total_transit"], transit_fba + transit_awd)]
        lookup[sku] = [a + b for a, b in zip(lookup.get(sku, [0] * 6), values)]
        names[sku] = str(row.get("Product Name") or row.get("product_name") or sku).strip()

    columns = ["FBA", "AWD", "In Transit FBA", "In Transit AWD", "In stock", "In transit"]
    existing = set(out["sku"].astype(str).str.strip().str.upper())
    missing = []
    for sku, values in lookup.items():
        if sku not in existing and any(values):
            # Include inventory outside the forecast without adding new demand.
            item = {column: 0 for column in out.columns}
            item.update({"sku": sku, "Product Name": names[sku]})
            missing.append(item)
    if missing:
        out = pd.concat([out, pd.DataFrame(missing)], ignore_index=True)
    out["__inventory_snapshot"] = False
    for index, row in out.iterrows():
        values = lookup.get(str(row.get("sku", "")).strip().upper())
        if values is not None:
            for column, value in zip(columns, values):
                out.at[index, column] = value
            out.at[index, "__inventory_snapshot"] = True
    return out
