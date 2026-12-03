"""Build purchase orders from the current dispatch plan and warehouse stock."""

import pandas as pd


def build_purchase_order_rows(dispatch, master, country):
    country = country.strip().lower()
    sku_column = f"sku_{country}"
    if sku_column not in master:
        raise ValueError(f"{sku_column} column missing")

    def numeric(frame, column):
        source = frame[column] if column in frame else pd.Series(0, index=frame.index)
        return pd.to_numeric(source.astype(str).str.replace(',', '', regex=False), errors='coerce').fillna(0)

    plan = dispatch.copy()
    plan['sku'] = plan['sku'].fillna('').astype(str).str.strip().str.upper()
    plan = plan[~plan['sku'].isin(['', 'TOTAL', 'NAN'])].copy()
    plan['Dispatch'] = numeric(plan, 'To be Dispatch').clip(lower=0)
    plan = plan.groupby('sku', as_index=False).agg({'Dispatch': 'sum', 'Product Name': 'first'})

    stock = master.copy()
    stock['sku'] = stock[sku_column].fillna('').astype(str).str.strip().str.upper()
    stock = stock[~stock['sku'].isin(['', 'TOTAL', 'NAN'])].copy()
    region_stock = f'local_stock_{country}'
    stock['Current Inventory - Local Warehouse'] = numeric(stock, region_stock if region_stock in stock else 'local_stock')
    stock['In Transit Units'] = numeric(stock, f'in_transit_units_{country}' if f'in_transit_units_{country}' in stock else 'in_transit_units')
    stock['Cost per Unit (in INR)'] = numeric(stock, 'price')
    stock['Product Name DB'] = stock.get('product_name', pd.Series('', index=stock.index))
    stock = stock[['sku', 'Product Name DB', 'Current Inventory - Local Warehouse', 'In Transit Units', 'Cost per Unit (in INR)']]
    stock = stock.drop_duplicates('sku')

    result = plan.merge(stock, on='sku', how='outer', validate='one_to_one')
    result['Product Name'] = result['Product Name'].fillna('').replace('', pd.NA).fillna(result['Product Name DB']).fillna(result['sku'])
    for column in ['Dispatch', 'Current Inventory - Local Warehouse', 'In Transit Units', 'Cost per Unit (in INR)']:
        result[column] = numeric(result, column)
    result = result[result['sku'].isin(plan['sku']) | (result['Current Inventory - Local Warehouse'] > 0) | (result['In Transit Units'] > 0)].copy()
    result['Dispatches UK'] = result['Dispatch'] if country == 'uk' else 0
    result['Dispatches Canada'] = result['Dispatch'] if country == 'canada' else 0
    result['Dispatches Amazon US'] = result['Dispatch'] if country == 'us' else 0
    result['Total Dispatches'] = result['Dispatch']
    result['PO to be raised'] = (result['Dispatch'] - result['Current Inventory - Local Warehouse'] - result['In Transit Units']).clip(lower=0)
    result['PO Cost (in INR)'] = result['PO to be raised'] * result['Cost per Unit (in INR)']
    return result
