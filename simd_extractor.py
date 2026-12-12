#!/usr/bin/env python3
# Download the files https://www.sec.gov/files/company_tickers_exchange.json (about half a megabyte) and
# https://www.sec.gov/Archives/edgar/daily-index/xbrl/companyfacts.zip (at least 1.3 GiB). Put them
# in the working directory of this script and run it. The results will be saved to `snapshots.csv.gz`

import cysimdjson
import json
import os
import time
import datetime
import sys
import warnings
from google.cloud import storage
from zipfile import ZipFile
from concurrent.futures import ProcessPoolExecutor as ParallelExecutor
from itertools import batched
import numpy as np
import pandas as pd

sample_files = 100000 #Set this to a lower number for debugging puproses
max_workers = os.cpu_count()+1
warnings.filterwarnings("error")

known_facts = [
    'dei.EntityCommonStockSharesOutstanding.shares',
    'dei.EntityNumberOfEmployees.person',
    'ifrs-full.NumberOfEmployees.person',
    'ifrs-full.AverageNumberOfEmployees.person',
    'dei.EntityPublicFloat.usd',
    'us-gaap.AssetsCurrent.usd',
    'us-gaap.AssetsNoncurrent.usd',
    'us-gaap.Assets.usd',
    'us-gaap.CostOfGoodsAndServicesSold.usd',
    'us-gaap.CostOfGoodsSold.usd',
    'us-gaap.CostOfRevenue.usd',
    'us-gaap.CostOfServices.usd',
    'us-gaap.GrossProfit.usd',
    'us-gaap.InterestAndDividendIncomeOperating.usd',
    'us-gaap.InterestAndFeeIncomeLoansAndLeases.usd',
    'us-gaap.LiabilitiesAndStockholdersEquity.usd',
    'us-gaap.LiabilitiesCurrent.usd',
    'us-gaap.LiabilitiesNoncurrent.usd',
    'us-gaap.Liabilities.usd',
    'us-gaap.CashAndCashEquivalentsAtCarryingValue.usd',
    'us-gaap.RestrictedCashAndCashEquivalentsAtCarryingValue.usd',
    'us-gaap.CashCashEquivalentsRestrictedCashAndRestrictedCashEquivalents.usd',
    'us-gaap.CashCashEquivalentsRestrictedCashAndRestrictedCashEquivalentsIncludingDisposalGroupAndDiscontinuedOperations.usd',
    'us-gaap.Cash.usd',
    'us-gaap.CashEquivalentsAtCarryingValue.usd',
    'us-gaap.RestrictedCashAndCashEquivalents.usd',
    'us-gaap.RestrictedCash.usd',
    'us-gaap.CashProvidedByUsedInFinancingActivitiesDiscontinuedOperations.usd',
    'us-gaap.NetCashProvidedByUsedInFinancingActivitiesContinuingOperations.usd',
    'us-gaap.NetCashProvidedByUsedInFinancingActivities.usd',
    'us-gaap.CashProvidedByUsedInOperatingActivitiesDiscontinuedOperations.usd',
    'us-gaap.NetCashProvidedByUsedInOperatingActivitiesContinuingOperations.usd',
    'us-gaap.NetCashProvidedByUsedInOperatingActivities.usd',
    'us-gaap.CashProvidedByUsedInInvestingActivitiesDiscontinuedOperations.usd',
    'us-gaap.NetCashProvidedByUsedInInvestingActivitiesContinuingOperations.usd',
    'us-gaap.NetCashProvidedByUsedInInvestingActivities.usd',
    'us-gaap.NetIncomeLossAttributableToNoncontrollingInterest.usd',
    'us-gaap.NetIncomeLossAvailableToCommonStockholdersBasic.usd',
    'us-gaap.NetIncomeLoss.usd',
    'us-gaap.NoninterestIncome.usd',
    'us-gaap.OtherIncome.usd',
    'us-gaap.OtherSalesRevenueNet.usd',
    'us-gaap.ProfitLoss.usd',
    'us-gaap.RetainedEarningsAccumulatedDeficit.usd',
    'us-gaap.OperatingIncomeLoss.usd',
    'us-gaap.RevenueFromContractWithCustomerExcludingAssessedTax.usd',
    'us-gaap.RevenueFromContractWithCustomerIncludingAssessedTax.usd',
    'us-gaap.Revenues.usd',
    'us-gaap.SalesRevenueGoodsNet.usd',
    'us-gaap.SalesRevenueNet.usd',
    'us-gaap.SalesRevenueServicesNet.usd',
    'us-gaap.InterestExpense.usd',
    'us-gaap.StockholdersEquityIncludingPortionAttributableToNoncontrollingInterest.usd',
    'us-gaap.StockholdersEquity.usd',
    'us-gaap.AdditionalPaidInCapital.usd',
    'us-gaap.AdditionalPaidInCapitalCommonStock.usd',
    'us-gaap.CommonStockSharesIssued.shares',
    'us-gaap.CommonStockSharesOutstanding.shares',
    'us-gaap.WeightedAverageNumberOfDilutedSharesOutstanding.shares',
    'us-gaap.WeightedAverageNumberOfShareOutstandingBasicAndDiluted.shares',
    'us-gaap.WeightedAverageNumberOfSharesOutstandingBasic.shares',
    'us-gaap.SharePrice.usd/shares'
]

def merge_facts(pivot):
    """
    The individual XBRL tags are combined into new columns, which carry the final business meaning.
    """
    missing_facts = set(known_facts).difference(pivot.columns.to_list())
    for a_missing_fact in missing_facts:
        pivot[a_missing_fact] = np.nan

    def combine_columns(df):
        return df.sum(min_count=1, axis='columns')

    new_columns = list()

    new_columns.append(
        pivot['us-gaap.Assets.usd'].combine_first(
        pivot['us-gaap.LiabilitiesAndStockholdersEquity.usd']).combine_first(combine_columns(
        pivot[['us-gaap.AssetsCurrent.usd',
               'us-gaap.AssetsNoncurrent.usd',
        ]])
    ).rename('Assets'))

    new_columns.append(
        pivot['us-gaap.Liabilities.usd'].combine_first(combine_columns(
        pivot[['us-gaap.LiabilitiesCurrent.usd',
               'us-gaap.LiabilitiesNoncurrent.usd',
        ]])
    ).rename('Liabilities'))

    new_columns.append(
        pivot['us-gaap.StockholdersEquity.usd'].combine_first(
        pivot['us-gaap.StockholdersEquityIncludingPortionAttributableToNoncontrollingInterest.usd']
    ).rename('Equity'))

    new_columns.append(
        pivot['us-gaap.AdditionalPaidInCapital.usd'].combine_first(
        pivot['us-gaap.AdditionalPaidInCapitalCommonStock.usd']
    ).rename('AdditionalPaidInCapital'))

    new_columns.append(
        pivot['us-gaap.CashCashEquivalentsRestrictedCashAndRestrictedCashEquivalents.usd'].combine_first(combine_columns(
        pivot[['us-gaap.CashAndCashEquivalentsAtCarryingValue.usd',
               'us-gaap.RestrictedCashAndCashEquivalentsAtCarryingValue.usd']])).combine_first(
        pivot['us-gaap.CashCashEquivalentsRestrictedCashAndRestrictedCashEquivalentsIncludingDisposalGroupAndDiscontinuedOperations.usd']).combine_first(
                combine_columns(pivot[['us-gaap.Cash.usd',
                                       'us-gaap.CashEquivalentsAtCarryingValue.usd',
                                       'us-gaap.RestrictedCashAndCashEquivalents.usd',
                                       'us-gaap.RestrictedCash.usd']])
    ).rename('Cash'))

    new_columns.append(
        pivot['us-gaap.Revenues.usd'].combine_first(
        pivot['us-gaap.SalesRevenueNet.usd']).combine_first(combine_columns(
        pivot[['us-gaap.SalesRevenueGoodsNet.usd',
               'us-gaap.SalesRevenueServicesNet.usd',
               'us-gaap.OtherSalesRevenueNet.usd']])).combine_first(
        pivot['us-gaap.RevenueFromContractWithCustomerExcludingAssessedTax.usd']).combine_first(
        pivot['us-gaap.RevenueFromContractWithCustomerIncludingAssessedTax.usd']).combine_first(combine_columns(
        pivot[['us-gaap.InterestAndDividendIncomeOperating.usd',
               'us-gaap.InterestAndFeeIncomeLoansAndLeases.usd',
               'us-gaap.NoninterestIncome.usd',
               'us-gaap.OtherIncome.usd']])
    ).rename('Revenue'))

    new_columns.append(
        pivot['us-gaap.CostOfRevenue.usd'].combine_first(
        pivot['us-gaap.CostOfGoodsAndServicesSold.usd']).combine_first(combine_columns(
        pivot[['us-gaap.CostOfGoodsSold.usd',
               'us-gaap.CostOfServices.usd']])
    ).rename('COGS'))

    new_columns.append(
        pivot['us-gaap.GrossProfit.usd'].rename('GrossProfit'))

    for cash_kind in ['Operating','Investing','Financing']:
        new_columns.append(
            pivot[f'us-gaap.NetCashProvidedByUsedIn{cash_kind}Activities.usd'].combine_first(combine_columns(
            pivot[[f'us-gaap.NetCashProvidedByUsedIn{cash_kind}ActivitiesContinuingOperations.usd',
                f'us-gaap.CashProvidedByUsedIn{cash_kind}ActivitiesDiscontinuedOperations.usd'
            ]])
        ).rename(f'NetCash{cash_kind}'))

    new_columns.append(
        pivot['us-gaap.NetIncomeLoss.usd'].combine_first(
        pivot['us-gaap.ProfitLoss.usd']).combine_first(
        pivot['us-gaap.NetIncomeLossAttributableToNoncontrollingInterest.usd']).combine_first(
        pivot['us-gaap.NetIncomeLossAvailableToCommonStockholdersBasic.usd']
    ).rename('Earnings'))

    new_columns.append(
        pivot['us-gaap.RetainedEarningsAccumulatedDeficit.usd'].rename('RetainedEarnings'))

    new_columns.append(
        pivot['us-gaap.OperatingIncomeLoss.usd'].rename('OperatingIncome'))

    new_columns.append(
        pivot['us-gaap.InterestExpense.usd'].rename('InterestExpense'))

    new_columns.append(
        pivot['us-gaap.CommonStockSharesIssued.shares'].combine_first(
        pivot['us-gaap.CommonStockSharesOutstanding.shares']).combine_first(
        pivot['us-gaap.WeightedAverageNumberOfShareOutstandingBasicAndDiluted.shares']).combine_first(
        pivot['us-gaap.WeightedAverageNumberOfDilutedSharesOutstanding.shares']).combine_first(
        pivot['us-gaap.WeightedAverageNumberOfSharesOutstandingBasic.shares']).combine_first(
        pivot['dei.EntityCommonStockSharesOutstanding.shares']
    ).rename('Shares'))

    new_columns.append(
        pivot['us-gaap.SharePrice.usd/shares'].rename('SharePrice'))

    new_columns.append(
        pivot['dei.EntityPublicFloat.usd'].rename('PublicFloat'))

    new_columns.append(
        pivot['dei.EntityNumberOfEmployees.person'].combine_first(
        pivot['ifrs-full.AverageNumberOfEmployees.person']).combine_first(
        pivot['ifrs-full.NumberOfEmployees.person'],
    ).rename('Employees'))

    new_columns = pd.concat(new_columns, axis='columns')

    return new_columns

not_to_quarterize = ['Employees','Shares','SharePrice','PublicFloat']

tags_to_ttm = ['Revenue', 'GrossProfit', 'NetCashOperating', 'NetCashInvesting', 'NetCashFinancing', 'Earnings', 'OperatingIncome', 'InterestExpense']

def df_to_quarters(df):
    np_index = df.index.to_frame(index=False)
    cik_wanted, start_wanted, end_wanted, quarters_wanted, filed_wanted = [np_index.columns.get_loc(i) for i in ['cik','start','end','quarters','filed']]
    for i in np_index.columns:
        np_index[i] = pd.to_numeric(np_index[i], downcast='integer')
        if i in ['start','end','filed']:
            np_index[i] //= 1e8
    np_index = np_index.to_numpy(dtype='int32')
    np_data = df.to_numpy()

    for k in [2, 3, 4]:
        cik_cache = (None,None,None) #cik, index for cik, data for cik
        for i in range(len(df)):
            cik,start,end,quarters,filed = np_index[i]
            if quarters != k:
                continue
            if cik_cache[0] != cik:
                cik_selection = np_index[:,cik_wanted] == cik
                cik_cache = (cik, np_index[cik_selection], np_data[cik_selection])
            selection = np.all(np.asarray(
                (cik_cache[1][:,cik_wanted]     == cik,
                cik_cache[1][:,start_wanted]    >= start,
                cik_cache[1][:,end_wanted]      <= end,
                cik_cache[1][:,quarters_wanted] > 0,
                cik_cache[1][:,quarters_wanted] <  quarters)
            ),axis=0)
            if np.any(selection):
                np_data[i] -= np.nansum(cik_cache[2][selection],axis=0)
    return pd.DataFrame(data=np_data, index=df.index, columns=df.columns)

unwanted_keys = ['accn','fp','fy','form','frame']

def reduce_a_json_dict(jdict):
    """
    We take the parsed json data and do data reduction/validation here,
    because we do not need most of the content
    """
    j = list() #Always return a list, for simplified downstream logic

    try:
        cik = int(jdict['cik'])  #A valid cik must be present
    except:
        return j

    def prune_enrich_dict(a_dict):
        return { k:v for k,v in a_dict.items() if k not in unwanted_keys} | {'cik': cik, 'fact': fact_path }

    for fact_path in known_facts:
        taxonomy, fact, wanted_units = fact_path.split('.')
        wanted_units = [ wanted_units.lower() ]
        if 'person' in wanted_units:
            wanted_units += ['count','item','number','position']
        # Test if the wanted unit(s) like USD, shares and people, are present in the json data for the current taxonomy fact.
        try:
            wanted_units = [ a_unit for a_unit in jdict['facts'][taxonomy][fact]['units'].keys() if a_unit.lower() in wanted_units ]
        except:
            continue
        # Use the first unit found which contans data
        for a_unit in wanted_units:
            fact_data = jdict['facts'][taxonomy][fact]['units'][a_unit]
            if fact_data:
                j += list(map(prune_enrich_dict, fact_data))
                break
    return j

def return_parsed_df(json_bytes):
    parser = cysimdjson.JSONParser()
    try:
        json_parsed = parser.parse(json_bytes)
    except:
        json_parsed = json.loads(json_bytes)
    return pd.DataFrame(reduce_a_json_dict(json_parsed))

def return_typed_column(df_column):
    if df_column.name == 'val':
        return pd.to_numeric(df_column, downcast='float')
    elif df_column.name in ['filed','start','end']:
        return pd.to_datetime(df_column)
    else:
        return df_column

def concat_batch(list_of_df):
    df = pd.concat(list_of_df)
    if 'start' not in df.columns:
        df['start'] = df['end']
    else:
        df['start'] = df['start'].combine_first(df['end'])
    # Column sanitization and typing
    key_columns = ['cik','fact','start','end','filed']
    df = df[key_columns+['val']].dropna().reset_index(drop=True)
    df = pd.concat(map(return_typed_column, [df[a_column] for a_column in df.columns.to_list()]), axis='columns')
    # Date sanitization
    df = df[(df['start'] <= df['end']) & (df['end'] <= df['filed'])]
    # Print progress
    print('Processing ciks from {} to {}'.format(df['cik'].min(),df['cik'].max()),file=sys.stderr)
    # Get the earliest filing date per key
    new_index = df.groupby(by=key_columns[:-1])['filed'].agg(['min','max']).rename(columns={'min':'filed'}).set_index('filed',append=True).index
    df = df.sort_values(by=df.columns.to_list()).drop_duplicates(subset=key_columns[:-1],keep='last') #Keep the most recently filed values...
    df = df.set_index(key_columns).set_index(new_index) #...but with the first available filing date
    # No reporting periods longer than 4 quarters
    quarter_count = pd.to_timedelta(df.index.get_level_values(level='end') - df.index.get_level_values(level='start'))
    quarter_count = (pd.Series(quarter_count,name='quarters').dt.days / 7 / 13).round(0).astype(int)
    df = df.set_index(quarter_count, append=True)
    df = df[df.index.isin([0,1,2,3,4],level='quarters')]
    # Pivot the facts and compress the rows
    df = df.unstack(level='fact').droplevel(0, axis='columns')
    # Keep only earliest filing date for each key
    key_columns = ['cik','start','end','quarters'] #Grouping by these sorts by these, too
    new_index = df.index.to_frame(index=False).groupby(by=key_columns)['filed'].min().to_frame().set_index('filed',append=True).index
    df = df.groupby(by=key_columns).mean()
    df.index = new_index
    # Merge facts into final columns
    df = merge_facts(df)
    # There are several ciks, that have reported wrong data 1000 times larger than actual.
    # They apparently never submitted a correction. Also, some ciks have assets close to zero.
    # These errors disrupt downstream data usage and thus we remove the whole ciks.
    asset_outliers = df.groupby(by='cik')['Assets'].aggregate(['min','max'])
    zero_asset_ciks = asset_outliers['max'].fillna(0.0).abs()
    zero_asset_ciks = zero_asset_ciks[zero_asset_ciks < 1.0].index.get_level_values('cik').unique().tolist()
    asset_outliers = (asset_outliers['min']/asset_outliers['max']).sort_values().fillna(0.0)
    asset_outliers = asset_outliers[asset_outliers<1e-3].index.get_level_values('cik').unique().tolist()
    ciks_to_exclude = set(zero_asset_ciks).union(asset_outliers)
    df = df[~df.index.isin(ciks_to_exclude, level='cik')]
    # Convert data to per-quarter values
    df_not_to_quarterize = df.filter(items=not_to_quarterize)
    df = df.drop(columns=not_to_quarterize)
    df['quarters_remaining'] = df.index.get_level_values(level='quarters') * 1.0
    df = pd.concat([df_to_quarters(df),df_not_to_quarterize],axis='columns')
    df['quarters_remaining'] = df['quarters_remaining'].round(0).astype(int)
    # Drop rows that could not be converted to per-quarter values (due to missing earlier quarters)
    df = df[~((df['quarters_remaining']>1) & (df['quarters_remaining'] == df.index.get_level_values(level='quarters')))]
    df = df.drop(columns=['quarters_remaining'])
    # Compress the rows for each end date
    df = df.reorder_levels(['cik','end','quarters','start','filed']).sort_index()
    df = df.reset_index(level='filed',drop=False).groupby(by=['cik','end']).first().set_index('filed',append=True)
    df.index.set_names(['cik','date','filed'],inplace=True)
    # Sanitize the financial data according to business logic.
    df['Revenue'] = df['Revenue'].combine_first(df['COGS']+df['GrossProfit'])
    df['COGS'] = df['COGS'].combine_first(df['Revenue']-df['GrossProfit'])
    df['GrossProfit'] = df['GrossProfit'].combine_first(df['Revenue']-df['COGS'])
    df['NetCashFinancing'] = df['NetCashFinancing'].fillna(0.0)
    df['Liabilities'] = (df['Assets']-df['Equity']).combine_first(df['Liabilities'])
    df['Equity'] = df['Assets']-df['Liabilities']
    # Compute trailing twelve months
    def compute_ttm(df):
        """
        Here we compute trailing-twelve-month values out of per-quarter values.
        This can only be done on a cik-per-cik basis.
        """
        ttm_columns = { i:f"{i}_ttm" for i in tags_to_ttm }
        ttm = df[tags_to_ttm].groupby(by='cik')
        ttm = ttm.rolling(window=pd.Timedelta(weeks=52), on=df.index.get_level_values('date'), min_periods=4).sum()
        return ttm.rename(columns=ttm_columns).droplevel(0)  #The grouping prepends a superfluous 'cik' index column
    df = pd.concat([df, compute_ttm(df)], axis='columns')
    return df

def make_a_snapshot(df):
    a_date, df = df
    print(f'Making snapshot for {a_date.date()}',file=sys.stderr)
    # We assume a cik no longer files with the SEC if its last filing date is at least one year earlier than the snapshot date.
    # We ignore these ciks to not clutter the output dataset with identical records for defunct ciks.
    snapshot = df[df.index.get_level_values('filed') < a_date]
    defunct_ciks = snapshot.reset_index('filed',drop=False).groupby('cik')['filed'].max() <= (a_date - pd.DateOffset(months=13))
    defunct_ciks = defunct_ciks[defunct_ciks].index.to_list()
    snapshot = snapshot[~snapshot.index.isin(defunct_ciks,level='cik')]
    latest_dates = snapshot.reset_index(level='date',drop=False).groupby(by=['cik'])['date'].last()
    latest_period_ends = snapshot[['Assets','Revenue','GrossProfit','Equity','NetCashOperating']].dropna(how='all').reset_index(level='date',drop=False)
    latest_period_ends = latest_period_ends.groupby(by=['cik'])['date'].last().combine_first(latest_dates)
    snapshot = snapshot.groupby(by=['cik']).last().set_index(latest_period_ends,append=True)
    # Add the snapshot date as the left-most index column
    snapshot['snapshot'] = a_date
    snapshot = snapshot.set_index('snapshot', append=True)
    snapshot = snapshot.reorder_levels(['snapshot','cik','date'])
    return snapshot

def add_ticker_info(snapshots):
    with open('company_tickers_exchange.json','r') as f:
        tickers = json.load(f)
    tickers = pd.DataFrame(columns=tickers['fields'], data=tickers['data'], dtype=str)
    tickers = tickers[tickers['exchange']!='OTC'].dropna() #leave only tickers traded on an exchange
    tickers['exchange'] = tickers['exchange'].str.upper().str.strip()
    tickers['cik'] = pd.to_numeric(tickers['cik'], downcast='integer')
    tickers['len'] = 4
    tickers.loc[tickers[tickers['ticker'].str.contains('-')].index,'len'] += 1
    tickers['ticker'] = tickers.apply(lambda row: str(row.ticker[:row.len]),axis='columns').str.rstrip().str.rstrip('-').str.upper()
    tickers = tickers.sort_values(by=['cik','exchange','ticker','len']).drop_duplicates(subset=['cik'],keep='first').set_index('cik').drop(columns=['len'])
    return snapshots.merge(tickers[['exchange','ticker','name']],how='left',left_index=True,right_index=True)

def get_next_json():
    """This generator sequentially yields uncompressed binary json files"""
    with ZipFile('companyfacts.zip', mode='r') as z:
        json_file_list = sorted(z.namelist())
        for a_file in json_file_list[:sample_files]:
            with z.open(a_file,'r') as f:
                yield f.read()

def main_processing():
    print(f"Using {max_workers} parallel workers", file=sys.stderr)
    start_time = time.time() #Time the pure processing
    with ParallelExecutor(max_workers=max_workers) as executor:
        batches = batched(executor.map(return_parsed_df,get_next_json(),buffersize=max_workers*10), 200)
        companyfacts = pd.concat(executor.map(concat_batch, batches))

    print(f'Generated {len(companyfacts)} rows in {time.time()-start_time:.1f}s', file=sys.stderr)

    today = datetime.datetime.today().date()
    dates_to_compute = [ datetime.date(year,month,1) for year in list(range(2013,today.year+1)) for month in list(range(1,13)) ]
    dates_to_compute = [ i for i in dates_to_compute if i < today ]
    dates_to_compute.append(today)
    dates_to_compute = pd.to_datetime(dates_to_compute)
    print(f"Total number of dates to create snapshots for: {len(dates_to_compute)}", file=sys.stderr)
    start_time = time.time() #Time the snapshots
    with ParallelExecutor(max_workers=max_workers) as executor:
        snapshots = pd.concat(executor.map(make_a_snapshot,[(i, companyfacts) for i in dates_to_compute],buffersize=max_workers))
    snapshots = add_ticker_info(snapshots)

    print(f'Generated snapshots for {snapshots.index.get_level_values('cik').nunique()} ciks in {time.time()-start_time:.1f}s, writing CSV...', file=sys.stderr)
    snapshots.to_csv('snapshots.csv.gz')
    print('Done', file=sys.stderr)

if __name__ == "__main__":
    main_processing()
