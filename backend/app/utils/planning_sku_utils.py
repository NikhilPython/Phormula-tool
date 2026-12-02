"""Keep planning rows in sync with the marketplace SKU master."""
from io import BytesIO

import pandas as pd


def sku_key(value):
    return "" if pd.isna(value) else "".join(str(value).split()).upper()


def marketplace_skus(master, country):
    country = str(country).strip().lower()
    country = {"gb": "uk", "usa": "us", "amazon us": "us", "ca": "canada"}.get(country, country)
    sku_column = f"sku_{country}"
    if sku_column not in master.columns:
        return pd.DataFrame(columns=["sku", "Product Name", "discontinued"])
    rows = pd.DataFrame({"sku": master[sku_column].map(sku_key)})
    rows["Product Name"] = master.get("product_name", pd.Series("", index=master.index)).fillna("").astype(str).str.strip()
    status = master.get(f"product_status_{country}", pd.Series("Active", index=master.index))
    rows["discontinued"] = status.fillna("Active").astype(str).str.strip().str.lower().isin({"discontinued", "discontinuous"})
    rows = rows.loc[~rows["sku"].isin({"", "NAN", "NONE", "TOTAL"})]
    return rows.drop_duplicates("sku", keep="first").reset_index(drop=True)


def load_marketplace_skus(engine, user_id, country):
    from sqlalchemy import inspect, text

    table_name = f"sku_{int(user_id)}_data_table"
    if not inspect(engine).has_table(table_name):
        return marketplace_skus(pd.DataFrame(), country)
    with engine.connect() as conn:
        master = pd.read_sql_query(text(f'SELECT * FROM "{table_name}"'), conn)
    return marketplace_skus(master, country)


def include_master_skus(frame, master, numeric_columns=()):
    """Add zero-history products without inventing demand or duplicating sales."""
    out = frame.copy()
    out["sku"] = out["sku"].map(sku_key)
    discontinued = set(master.loc[master["discontinued"], "sku"])
    out = out.loc[~out["sku"].isin(discontinued)].copy()
    active = master.loc[~master["discontinued"]]
    missing = active.loc[~active["sku"].isin(out["sku"]), ["sku"]]
    out = pd.concat([out, missing], ignore_index=True)
    for column in numeric_columns:
        out[column] = pd.to_numeric(out[column], errors="coerce").fillna(0)
    return out


def apply_master_names(frame, master):
    out = frame.copy()
    names = master.set_index("sku")["Product Name"]
    current = out["sku"].map(sku_key).map(names).replace("", pd.NA)
    out["Product Name"] = current.fillna(out.get("Product Name", pd.Series("", index=out.index))).fillna("")
    return out


def cached_forecast_has_master_skus(file_bytes, master):
    """Validate both sheets: Dispatch and PO must see the same new products."""
    active = master.loc[~master["discontinued"]].set_index("sku")["Product Name"]
    discontinued = set(master.loc[master["discontinued"], "sku"])
    try:
        for sheet in ("Inventory", "Dispatch"):
            rows = pd.read_excel(BytesIO(file_bytes), sheet_name=sheet, header=6)
            keys = rows["sku"].map(sku_key)
            if not set(active.index).issubset(keys) or discontinued.intersection(keys):
                return False
            names = rows.assign(sku=keys).drop_duplicates("sku").set_index("sku")["Product Name"].fillna("")
            for sku, name in active.items():
                if name and str(names.get(sku, "")).strip() != name:
                    return False
    except (ValueError, KeyError):
        return False
    return True
