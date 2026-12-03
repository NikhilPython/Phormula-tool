"""Keep planning rows in sync with the marketplace SKU master."""
from io import BytesIO
from datetime import datetime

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


def include_historical_sales(frame, sold, labels, master):
    """Keep all actual sales visible, including products no longer forecast."""
    out = frame.copy()
    totals = out['sku'].map(sku_key).isin({'TOTAL', 'GRANDTOTAL', 'GRAND_TOTAL'})
    total_rows = out.loc[totals].copy()
    out = out.loc[~totals].copy()
    out['sku'] = out['sku'].map(sku_key)
    history = sold.copy()
    history['sku'] = history['sku'].map(sku_key)
    history = history.loc[~history['sku'].isin({'', 'NAN', 'NONE', 'TOTAL', 'GRANDTOTAL', 'GRAND_TOTAL'})]
    history['total_quantity'] = pd.to_numeric(history['total_quantity'], errors='coerce').fillna(0)
    pivot = history.pivot_table(index='sku', columns='Label', values='total_quantity', aggfunc='sum').fillna(0)
    missing = pivot.loc[~pivot.index.isin(out['sku']) & pivot.ne(0).any(axis=1)]
    if not missing.empty:
        added = pd.DataFrame(0, index=range(len(missing)), columns=out.columns)
        added['sku'] = missing.index.to_list()
        names = master.set_index('sku')['Product Name']
        added['Product Name'] = added['sku'].map(names).fillna(added['sku'])
        out = pd.concat([out, added], ignore_index=True)
    for label in labels:
        column = f'{label} Sold'
        values = pivot[label] if label in pivot else pd.Series(dtype=float)
        out[column] = out['sku'].map(values).fillna(0).round().astype(int)
        total_rows[column] = out[column].sum()
    return pd.concat([out, total_rows], ignore_index=True)


def cached_forecast_has_current_sales(file_bytes, engine, user_id, country):
    """Invalidate reports whose historical SKU sales no longer match monthly records."""
    from sqlalchemy import inspect, text

    try:
        rows = pd.read_excel(BytesIO(file_bytes), sheet_name='Inventory', header=6)
        totals = rows['sku'].map(sku_key).isin({'TOTAL', 'GRANDTOTAL', 'GRAND_TOTAL'})
        details = rows.loc[~totals].copy()
        details['sku'] = details['sku'].map(sku_key)
        tables = {name.lower(): name for name in inspect(engine).get_table_names()}
        sold_columns = [column for column in rows if str(column).endswith(' Sold')]
        if len(sold_columns) != 3:
            return False
        for column in sold_columns:
            period = datetime.strptime(column.removesuffix(' Sold'), "%b'%y")
            table = tables.get(f'skuwisemonthly_{int(user_id)}_{country}_{period.strftime("%B").lower()}{period.year}'.lower())
            expected = pd.Series(dtype=float)
            if table:
                with engine.connect() as conn:
                    actual = pd.read_sql_query(text(f'SELECT sku, total_quantity FROM "{table}"'), conn)
                actual['sku'] = actual['sku'].map(sku_key)
                actual = actual.loc[~actual['sku'].isin({'', 'TOTAL', 'GRANDTOTAL', 'GRAND_TOTAL'})]
                actual['total_quantity'] = pd.to_numeric(actual['total_quantity'], errors='coerce').fillna(0)
                expected = actual.groupby('sku')['total_quantity'].sum()
            recorded = details.assign(units=pd.to_numeric(details[column], errors='coerce').fillna(0)).groupby('sku')['units'].sum()
            index = recorded.index.union(expected.index)
            if not recorded.reindex(index, fill_value=0).eq(expected.reindex(index, fill_value=0)).all():
                return False
            if totals.sum() != 1 or pd.to_numeric(rows.loc[totals, column], errors='coerce').iloc[0] != expected.sum():
                return False
    except (ValueError, KeyError):
        return False
    return True


def cached_forecast_has_master_skus(file_bytes, master):
    """Validate both sheets: Dispatch and PO must see the same new products."""
    active = master.loc[~master["discontinued"]].set_index("sku")["Product Name"]
    discontinued = set(master.loc[master["discontinued"], "sku"])
    try:
        for sheet in ("Inventory", "Dispatch"):
            rows = pd.read_excel(BytesIO(file_bytes), sheet_name=sheet, header=6)
            keys = rows["sku"].map(sku_key)
            if not set(active.index).issubset(keys):
                return False
            inactive_rows = rows.loc[keys.isin(discontinued)]
            # Inventory can retain history for inactive SKUs; Dispatch stays active-only.
            if sheet == 'Dispatch' and not inactive_rows.empty:
                return False
            forecast_cols = [c for c in rows if len(str(c)) == 6 and str(c)[3:4] == "'"]
            if forecast_cols and inactive_rows[forecast_cols].apply(pd.to_numeric, errors='coerce').fillna(0).ne(0).any().any():
                return False
            names = rows.assign(sku=keys).drop_duplicates("sku").set_index("sku")["Product Name"].fillna("")
            for sku, name in active.items():
                if name and str(names.get(sku, "")).strip() != name:
                    return False
    except (ValueError, KeyError):
        return False
    return True
