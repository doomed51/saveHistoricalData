## Imported from: https://github.com/doomed51/saveHistoricalData.git

"""
This module simplifies interacting with the local database of historical ohlc data. 

    - connect to db
    - save historical data to local db 
    - retrieve historical data for symbol and interval 
    - automatically clears duplicates if any

"""

import sys
import config
import datetime 
import pandas as pd
import numpy as np

import pandas as pd
sys.path.append('..')
from utils import utils as ut
from rich import print 
from functools import lru_cache
from typing import Optional
from local_db_shared import (
    _addspace,
    _getFirstRecordDate,
    _removeSpaces,
    getLookup_exchange,
    sqlite_connection,
)
from table_identity import (
    classify_symbol,
    futures_table,
    parse_table,
    price_history_table,
)

""" Global vars """
dbname_index = config.dbname_stock

index_list = config._indexList # global reference list of index symbols, this is some janky ass shit .... 

def _removeDuplicates(tablename, conn=None):
    """
    utility - permanently remove duplicate records from ohlc table

    Params
    ==========
    tablename - [str]
    """
    if conn is None:
        conn = _connectToDb() # connect to DB
    
    ## construct SQL qeury that will group on 'date' column and
    ## select the min row ID of each group; then delete all the ROWIDs from 
    ## the table that not in this list
    cursor = conn.cursor()
    # sql_selectMinId = 'DELETE FROM ? WHERE ROWID NOT IN (SELECT MIN(ROWID) FROM ? GROUP BY date)'
    # cursor.execute(sql_selectMinId, (tablename, tablename))
    # sql_selectMinId = 'SELECT FROM %s WHERE ROWID NOT IN (SELECT MIN(ROWID) FROM %s GROUP BY date)'%(tablename, tablename)
    sql_selectMinId = 'DELETE FROM %s WHERE ROWID NOT IN (SELECT MIN(ROWID) FROM %s GROUP BY date)'%(tablename, tablename)

    ## run the query 
    cursor.execute(sql_selectMinId)

def remove_duplicates_from_pxhistory_gaps_metadata(conn, tablename):
    """
    Remove duplicates from the pxhistory gaps metadata table
    """
    sqlStatement = 'DELETE FROM \'%s\' WHERE ROWID NOT IN (SELECT ROWID FROM \'%s\' AS sub WHERE (tablename, update_date) IN (SELECT tablename, MAX(update_date) FROM \'%s\' GROUP BY tablename))'%(tablename, tablename, tablename)
    cursor = conn.cursor()
    cursor.execute(sqlStatement)
    
def _getDaysSinceLastUpdated(row, conn):
    maxtime = pd.read_sql('SELECT MAX(date) FROM '+ row['name'], conn)
    mytime = datetime.datetime.strptime(maxtime['MAX(date)'][0][:10], '%Y-%m-%d')
    ## calculate business days since last update
    numDays = len( pd.bdate_range(mytime, datetime.datetime.now())) - 1

    return numDays

def _getLastUpdateDate(row, conn):
    maxtime = pd.read_sql('SELECT MAX(date) FROM '+ row['name'], conn)
    maxtime = maxtime['MAX(date)'][0]
    
    if 19 >= len(maxtime) > 10:
        maxtime = datetime.datetime.strptime(maxtime, '%Y-%m-%d %H:%M:%S')
    elif len(maxtime) > 19:
        maxtime = datetime.datetime.strptime(maxtime[:19], '%Y-%m-%d %H:%M:%S')

    return maxtime

def _update_symbol_metadata(conn, tableName, type='future', earliestTimestamp=None, numMissingDays=None):
    identity = parse_table(tableName)
    if identity is None:
        raise ValueError(f"Cannot parse table identity from {tableName!r}")
    is_future = (type == 'future')

    # 1) Read earliest record metadata from the symbol history table.
    try:
        if is_future:
            sql_minDate_symbolHistory = "SELECT MIN(date), symbol, interval, lastTradeDate FROM %s" % tableName
        else:
            sql_minDate_symbolHistory = "SELECT MIN(date), symbol, interval FROM %s" % tableName
        minDate_symbolHistory = pd.read_sql(sql_minDate_symbolHistory, conn)
    except Exception:
        # Table does not exist: synthesize a placeholder row so downstream logic still works.
        print(
            f"{datetime.datetime.now().strftime('%H:%M:%S')}: "
            f"No existing records found for {tableName}. Setting earliest record date to current date."
        )
        minDate_symbolHistory = pd.DataFrame(columns=['MIN(date)', 'symbol', 'interval', 'lastTradeDate'])
        minDate_symbolHistory.loc[0] = [
            datetime.datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
            identity.symbol,
            identity.interval,
            (identity.expiry or '') if is_future else ''
        ]

    # 2) Normalize datatypes/formatting once.
    minDate_symbolHistory['MIN(date)'] = pd.to_datetime(minDate_symbolHistory['MIN(date)'], format='ISO8601')
    minDate_symbolHistory['MIN(date)'] = minDate_symbolHistory['MIN(date)'].dt.tz_localize(None)
    minDate_symbolHistory['interval'] = minDate_symbolHistory['interval'].apply(lambda x: _removeSpaces(x))

    # 3) Read existing lookup record (if any).
    if is_future:
        sql_minDate_recordsTable = (
            "SELECT firstRecordDate FROM '%s' "
            "WHERE symbol = '%s' and interval = '%s' and lastTradeDate = '%s'"
        ) % (
            config.lookupTableName,
            minDate_symbolHistory['symbol'][0],
            minDate_symbolHistory['interval'][0],
            minDate_symbolHistory['lastTradeDate'][0]
        )
    else:
        sql_minDate_recordsTable = (
            "SELECT firstRecordDate FROM '%s' "
            "WHERE symbol = '%s' and interval = '%s'"
        ) % (
            config.lookupTableName,
            minDate_symbolHistory['symbol'][0],
            minDate_symbolHistory['interval'][0]
        )
    minDate_recordsTable = pd.read_sql(sql_minDate_recordsTable, conn)

    # Align naming to lookup-table schema for insert/update logic.
    minDate_symbolHistory = minDate_symbolHistory.rename(columns={'MIN(date)': 'firstRecordDate'})

    # 4) Insert path: no existing record.
    if minDate_recordsTable.empty:
        print(" Adding new record to lookup table...")
        minDate_symbolHistory['name'] = tableName

        if earliestTimestamp is not None and not pd.isna(earliestTimestamp):
            minDate_symbolHistory['numMissingBusinessDays'] = numMissingDays

        minDate_symbolHistory.to_sql(f"{config.lookupTableName}", conn, index=False, if_exists='append')
        return

    # 5) Update path: existing record found.
    if minDate_recordsTable['firstRecordDate'][0] == '':
        # Preserve prior intent: use current min date when lookup has blank firstRecordDate.
        minDate_recordsTable.loc[0, 'firstRecordDate'] = minDate_symbolHistory['firstRecordDate'][0]

    if earliestTimestamp is not None and not pd.isna(earliestTimestamp) and numMissingDays is None:
        numMissingDays = len(
            pd.bdate_range(earliestTimestamp, minDate_symbolHistory.iloc[0]['firstRecordDate'])
        )
    elif earliestTimestamp is None and numMissingDays is None: 
        numMissingDays = 0

    print("%s: Updating lookup table..." % datetime.datetime.now().strftime("%H:%M:%S"))
    sql_updateNumMissingDays = ''

    if is_future:
        sql_update = (
            "UPDATE '%s' SET firstRecordDate = '%s' "
            "WHERE symbol = '%s' and interval = '%s' and lastTradeDate = '%s'"
        ) % (
            config.lookupTableName,
            minDate_symbolHistory['firstRecordDate'][0],
            minDate_symbolHistory['symbol'][0],
            minDate_symbolHistory['interval'][0],
            minDate_symbolHistory['lastTradeDate'][0]
        )

        sql_updateNumMissingDays = (
            "UPDATE '%s' SET numMissingBusinessDays = '%s' "
            "WHERE symbol = '%s' and interval = '%s' and lastTradeDate = '%s'"
        ) % (
            config.lookupTableName,
            numMissingDays,
            minDate_symbolHistory['symbol'][0],
            minDate_symbolHistory['interval'][0],
            minDate_symbolHistory['lastTradeDate'][0]
        )
    else:
        sql_update = (
            "UPDATE '%s' SET firstRecordDate = '%s' "
            "WHERE symbol = '%s' and interval = '%s'"
        ) % (
            config.lookupTableName,
            minDate_symbolHistory['firstRecordDate'][0],
            minDate_symbolHistory['symbol'][0],
            minDate_symbolHistory['interval'][0]
        )

        if earliestTimestamp is not None and not pd.isna(earliestTimestamp):
            sql_updateNumMissingDays = (
                "UPDATE '%s' SET numMissingBusinessDays = '%s' "
                "WHERE symbol = '%s' and interval = '%s'"
            ) % (
                config.lookupTableName,
                numMissingDays,
                minDate_symbolHistory['symbol'][0],
                minDate_symbolHistory['interval'][0]
            )

    cursor = conn.cursor()
    cursor.execute(sql_update)
    if sql_updateNumMissingDays:
        cursor.execute(sql_updateNumMissingDays)
    print("%s: [green]Done! [/green]" % datetime.datetime.now().strftime("%H:%M:%S"))


def _update_symbol_metadata_old(conn, tableName, type='future', earliestTimestamp=None, numMissingDays=None):
    identity = parse_table(tableName)
    if identity is None:
        raise ValueError(f"Cannot parse table identity from {tableName!r}")
    # get the earliest record date as per the db 
    try:
        if type == 'future':
            sql_minDate_symbolHistory = 'SELECT MIN(date), symbol, interval, lastTradeDate FROM %s'%(tableName)
        else:
            sql_minDate_symbolHistory = 'SELECT MIN(date), symbol, interval FROM %s'%(tableName)
        minDate_symbolHistory = pd.read_sql(sql_minDate_symbolHistory, conn)
    except Exception as e:
        # table doesn't exist which means there is no history and we can set the earliest record date to the current date
        print(f"{datetime.datetime.now().strftime('%H:%M:%S')}: No existing records found for {tableName}. Setting earliest record date to current date.")
        minDate_symbolHistory = pd.DataFrame(columns=['MIN(date)', 'symbol', 'interval', 'lastTradeDate'])
        minDate_symbolHistory.loc[0] = [datetime.datetime.now().strftime('%Y-%m-%d %H:%M:%S'), identity.symbol, identity.interval, (identity.expiry or '') if type == 'future' else '']
    
    # column formatting
    minDate_symbolHistory['MIN(date)'] = pd.to_datetime(minDate_symbolHistory['MIN(date)'], format='ISO8601')
    # make sure date column is not tzaware
    minDate_symbolHistory['MIN(date)'] = minDate_symbolHistory['MIN(date)'].dt.tz_localize(None)
    minDate_symbolHistory['interval'] = minDate_symbolHistory['interval'].apply(lambda x: _removeSpaces(x))
    
    # get the earliest record date as per the lookup table
    if type == 'future': ## add lastTradeDate to selection query 
        sql_minDate_recordsTable = 'SELECT firstRecordDate FROM \'%s\' WHERE symbol = \'%s\' and interval = \'%s\' and lastTradeDate = \'%s\''%(config.lookupTableName, minDate_symbolHistory['symbol'][0], minDate_symbolHistory['interval'][0], minDate_symbolHistory['lastTradeDate'][0])
    else:
        sql_minDate_recordsTable = 'SELECT firstRecordDate FROM \'%s\' WHERE symbol = \'%s\' and interval = \'%s\''%(config.lookupTableName, minDate_symbolHistory['symbol'][0], minDate_symbolHistory['interval'][0])
    minDate_recordsTable = pd.read_sql(sql_minDate_recordsTable, conn)
    
    # if no entry is found in the lookup table, add one  
    if minDate_recordsTable.empty:
        print(' Adding new record to lookup table...')
        minDate_symbolHistory['name'] = tableName
        ## rename columns to match db table columns 
        minDate_symbolHistory.rename(columns={'MIN(date)':'firstRecordDate'}, inplace=True)
        if earliestTimestamp is not None and not pd.isna(earliestTimestamp):
            ## set missing business days to the difference between the earliest available date in ibkr and the earliest date in the local db
            minDate_symbolHistory['numMissingBusinessDays'] = numMissingDays
            #minDate_symbolHistory = minDate_symbolHistory.iloc[:,[4,1,2,0,5,3]]

        ## save record to db
        minDate_symbolHistory.to_sql(f"{config.lookupTableName}", conn, index=False, if_exists='append')
    
    # otherwise update the existing record in the lookup table 
    else:
        # if this is an empty string '', then we will use the min date from the record table instead of the lookup table 
        if minDate_recordsTable['firstRecordDate'][0] == '':
            minDate_recordsTable['firstRecordDate'][0] = minDate_symbolHistory['firstRecordDate'][0]

        ## rename columns to match db table columns 
        minDate_symbolHistory.rename(columns={'MIN(date)':'firstRecordDate'}, inplace=True)

        # calculate the number of missing business days between the earliest record date in ibkr, and the earliest record date as per the db
        if earliestTimestamp is not None and not pd.isna(earliestTimestamp):
            # print(earliestTimestamp)
            # print(minDate_symbolHistory.iloc[0]['firstRecordDate'])
            # exit() 
            numMissingDays = len(pd.bdate_range(earliestTimestamp, minDate_symbolHistory.iloc[0]['firstRecordDate']))

        ## update lookuptable with the symbolhistory min date
        # if we are saving futures, we have to query on symbol, interval, AND lastTradeDate
        print('%s: Updating lookup table...'%(datetime.datetime.now().strftime("%H:%M:%S")))
        sql_updateNumMissingDays=''
        if type == 'future':
            sql_update = 'UPDATE \'%s\' SET firstRecordDate = \'%s\' WHERE symbol = \'%s\' and interval = \'%s\' and lastTradeDate = \'%s\''%(config.lookupTableName, minDate_symbolHistory['firstRecordDate'][0], minDate_symbolHistory['symbol'][0], minDate_symbolHistory['interval'][0], minDate_symbolHistory['lastTradeDate'][0])

            ## sql statement to update the numMissinbgBusinessDays column
            sql_updateNumMissingDays = 'UPDATE \'%s\' SET numMissingBusinessDays = \'%s\' WHERE symbol = \'%s\' and interval = \'%s\' and lastTradeDate = \'%s\''%(config.lookupTableName, numMissingDays, minDate_symbolHistory['symbol'][0], minDate_symbolHistory['interval'][0], minDate_symbolHistory['lastTradeDate'][0])
        else:
            sql_update = 'UPDATE \'%s\' SET firstRecordDate = \'%s\' WHERE symbol = \'%s\' and interval = \'%s\''%(config.lookupTableName, minDate_symbolHistory['firstRecordDate'][0], minDate_symbolHistory['symbol'][0], minDate_symbolHistory['interval'][0])

            if earliestTimestamp is not None and not pd.isna(earliestTimestamp):
                sql_updateNumMissingDays = 'UPDATE \'%s\' SET numMissingBusinessDays = \'%s\' WHERE symbol = \'%s\' and interval = \'%s\''%(config.lookupTableName, numMissingDays, minDate_symbolHistory['symbol'][0], minDate_symbolHistory['interval'][0])
            
        cursor = conn.cursor()
        cursor.execute(sql_update)
        if sql_updateNumMissingDays:
            cursor.execute(sql_updateNumMissingDays)
        print('%s: [green]Done! [/green]'%(datetime.datetime.now().strftime("%H:%M:%S")))

def insert_new_record_metadata(conn, tableName, type='future', earliestTimestamp=None, numMissingDays=None):
    identity = parse_table(tableName)
    if identity is None:
        raise ValueError(f"Cannot parse table identity from {tableName!r}")
    # since it is a new record we will simply insert the provided metadata into the lookup table without doing any comparisons
    print('%s: Adding new record to lookup table...' % datetime.datetime.now().strftime("%H:%M:%S"))

    # make sure earliestTimestamp is in ISO8601 format 
    if earliestTimestamp is not None and not pd.isna(earliestTimestamp):
        if isinstance(earliestTimestamp, str):
            try:
                earliestTimestamp = datetime.datetime.strptime(earliestTimestamp, '%Y-%m-%d %H:%M:%S')
            except ValueError:
                try:
                    earliestTimestamp = datetime.datetime.strptime(earliestTimestamp, '%Y-%m-%d')
                except ValueError:
                    print(f"Error: earliestTimestamp '{earliestTimestamp}' is not in a recognized format. Please provide a datetime object or a string in ISO8601 format.")
                    return
        elif not isinstance(earliestTimestamp, datetime.datetime):
            print(f"Error: earliestTimestamp must be a datetime object or a string in ISO8601 format. Provided type: {type(earliestTimestamp)}")
            return
    sql = 'INSERT INTO \'%s\' (name, symbol, interval, firstRecordDate, numMissingBusinessDays) VALUES (\'%s\', \'%s\', \'%s\', \'%s\', %s)' % (config.lookupTableName, tableName, identity.symbol, identity.interval, earliestTimestamp, numMissingDays)
    cursor = conn.cursor()
    cursor.execute(sql)
    print('%s: [green]Done! [/green]' % datetime.datetime.now().strftime("%H:%M:%S"))

def _updateLookup_symbolRecords_ORIGINAL(conn, tablename, earliestTimestamp, numMissingDays = 5, type =''):

    """
    sub to update the symbol record lookup table
    This should be called when local db records are updated 
    This should not be run before security history is added to the db 

    Params
    ----------
    tablename: table that needs to be updated 
    numMissingDays: number of days we do not have locally  
    """
    lookupTablename = '00-lookup_symbolRecords'
    
    ## get the earliest record date saved for the target symbol 
    sql_minDate_symbolHistory = 'SELECT MIN(date), symbol, interval FROM %s'%(tablename)
    minDate_symbolHistory = pd.read_sql(sql_minDate_symbolHistory, conn)
    
    ## get the earliest date from the lookup table for the matching symbol 
    sql_minDate_recordsTable = 'SELECT firstRecordDate FROM \'%s\' WHERE symbol = \'%s\' and interval = \'%s\''%(lookupTablename, minDate_symbolHistory['symbol'][0], minDate_symbolHistory['interval'][0])
    minDate_recordsTable = pd.read_sql(sql_minDate_recordsTable, conn)
    
    ## add a new record entry in the lookup table since none are there 
    if minDate_recordsTable.empty:
        ## compute the number of missing business days 
        ## since this is a new record, we expect a timestamp to have been 
        ## passed on the call to write history to the db 
                
        if earliestTimestamp:
            ## set missing business days to the difference between the earliest available date in ibkr and the earliest date in the local db
            numMissingDays = len(pd.bdate_range(earliestTimestamp, minDate_symbolHistory.iloc[0]['MIN(date)']))

        ## add missing columns 
        minDate_symbolHistory['numMissingBusinessDays'] = numMissingDays
        minDate_symbolHistory['name'] = tablename
        
        ## rename columns to match db table columns 
        minDate_symbolHistory.rename(columns={'MIN(date)':'firstRecordDate'}, inplace=True)
        minDate_symbolHistory = minDate_symbolHistory.iloc[:,[4,1,2,0,3]]
      
        ## save record to db
        minDate_symbolHistory.to_sql(f"{lookupTablename}", conn, index=False, if_exists='append')
    
    ## otherwise update the existing record
    elif minDate_symbolHistory['MIN(date)'][0] < minDate_recordsTable['firstRecordDate'][0]:
        ## update lookuptable with the symbolhistory min date
        sql_update = 'UPDATE \'%s\' SET firstRecordDate = \'%s\' WHERE symbol = \'%s\' and interval = \'%s\''%(lookupTablename, minDate_symbolHistory['MIN(date)'][0], minDate_symbolHistory['symbol'][0], minDate_symbolHistory['interval'][0]) 
        cursor = conn.cursor()
        cursor.execute(sql_update)

def _formatpxHistory(pxHistory, type=None):
    """ 
        Handles formatting of px history tables retrieved from db
        type: {ohlc i.e. None, termstructure}
    """
    pxHistory.reset_index(drop=True, inplace=True) # reset index

    # if interval is 1day, make sure sure the date column only has 10chars 
    if pxHistory['interval'][1] == '1day':
        pxHistory['date'] = pxHistory['date'].str[:10]
    
    ##### Remove any errant timezone info:
    # get the rows that have timezone info in the date column
    # remove the timezone info from the date column
    # update pxhistory with the formatted date column
    pxHistory_hasTimezone = pxHistory[pxHistory['date'].str.len() > 19].copy()
    if not pxHistory_hasTimezone.empty:
        # remove the timezone info from the date column, while not triggering a settingwithcopy warning
        pxHistory_hasTimezone.loc[:, 'date'] = pxHistory_hasTimezone['date'].str[:19]
        # update pxhistory with the formatted date column
        pxHistory.update(pxHistory_hasTimezone)

    # final formatting ... 
    if pxHistory['interval'][1] == '1day':
        pxHistory['date'] = pd.to_datetime(pxHistory['date'], format='%Y-%m-%d')
    else:
        pxHistory['date'] = pd.to_datetime(pxHistory['date'], format='%Y-%m-%d %H:%M:%S')
    
    pxHistory.sort_values(by='date', inplace=True) #sort by date
    
    return pxHistory

def getRecords(conn):
    """
    Optimized version of getRecords that reduces database calls and improves performance
    """
    try:
        # Get all table names in a single query, excluding specific patterns
        query = '''
            SELECT name 
            FROM sqlite_master 
            WHERE type='table' 
                AND NOT name LIKE '00_%'
                AND NOT name LIKE '%_corrupt%'
        '''
        table_names = pd.read_sql(query, conn)
        
        if table_names.empty:
            return pd.DataFrame()

        identities = [
            identity
            for identity in (parse_table(name) for name in table_names['name'])
            if identity is not None
        ]
        if not identities:
            return pd.DataFrame()

        records = pd.DataFrame(
            [
                (
                    identity.symbol,
                    identity.expiry if identity.instrument_type == 'future' else identity.instrument_type,
                    identity.interval,
                    identity.name,
                )
                for identity in identities
            ],
            columns=['symbol', 'type/expiry', 'interval', 'name'],
        )

        # Convert list to tuple for caching and fetch metadata
        metadata = _batch_fetch_metadata(conn, tuple(records['name'].tolist()))
        
        # Update records with metadata
        records = pd.concat([records, metadata], axis=1)
        
        # Apply interval formatting
        records['interval'] = records['interval'].str.replace('(\\d+)([a-zA-Z])', r'\1 \2')
        
        return records
        
    except Exception as e:
        print(f'Error fetching records: {e}')
        return pd.DataFrame()

@lru_cache(maxsize=128)
def _batch_fetch_metadata(conn, table_names: list) -> pd.DataFrame:
    """
    Fetch metadata for all tables in a single operation
    Uses LRU cache to avoid repeated queries for the same tables
    """
    # SQLite limits the number of terms in a compound SELECT statement.
    # Build UNION ALL queries in chunks so this keeps working as table count grows.
    max_union_terms = 100

    try:
        results_batches = []
        for i in range(0, len(table_names), max_union_terms):
            print(f'{datetime.datetime.now().strftime("%H:%M:%S")}: Fetching metadata for tables {i} to {min(i + max_union_terms, len(table_names))}...')
            chunk = table_names[i:i + max_union_terms]
            union_queries = []
            for table in chunk:
                table_label = table.replace("'", "''")
                escaped_table = table.replace('"', '""')
                union_queries.append(f"""
                    SELECT 
                        '{table_label}' as table_name,
                        MAX(date) as last_update,
                        MIN(date) as first_record
                    FROM "{escaped_table}"
                """)

            chunk_query = " UNION ALL ".join(union_queries)
            results_batches.append(pd.read_sql(chunk_query, conn))

        if not results_batches:
            return pd.DataFrame()

        results = pd.concat(results_batches, ignore_index=True)

        # Rows where last_update or first_record do not have timestamp, set to retain the date, and set time to 00:00:00 
        results['last_update'] = results['last_update'].apply(lambda x: x if len(str(x)) > 10 else str(x) + ' 00:00:00')
        results['first_record'] = results['first_record'].apply(lambda x: x if len(str(x)) > 10 else str(x) + ' 00:00:00')

        # rows with timezone info in the timestamp, remove the timezone info
        results['last_update'] = results['last_update'].apply(lambda x: x[:19] if len(str(x)) > 19 else x)
        results['first_record'] = results['first_record'].apply(lambda x: x[:19] if len(str(x)) > 19 else x)
        
        metadata_df = pd.DataFrame({
            'table_name': results['table_name'],
            'lastUpdateDate': pd.to_datetime(results['last_update']),
            'firstRecordDate': pd.to_datetime(results['first_record'])
            # 'daysSinceLastUpdate': (current_date - results['last_update'].datetime.date).dt.days
        })
        metadata_df['daysSinceLastUpdate'] = results['last_update'].apply(
            lambda x: len(pd.bdate_range(x, datetime.datetime.now())) - 1
        )

        return metadata_df
        
    except Exception as e:
        print(f'Error fetching metadata: {e}')
        return pd.DataFrame()
    
def _append_history_without_duplicate_dates(history, conn, table_name):
    """Append bars and retain the first row stored for each date."""
    history.to_sql(table_name, conn, index=False, if_exists='append')
    quoted_name = '"%s"' % table_name.replace('"', '""')
    conn.execute(
        'DELETE FROM {0} WHERE ROWID NOT IN '
        '(SELECT MIN(ROWID) FROM {0} GROUP BY date)'.format(quoted_name)
    )


def saveHistoryToDB_legacy(history, conn, earliestTimestamp='', type=''):
    """Save history with the lookup behavior used by the equities collector."""
    print('%s: Saving %s-%s, dates %s to %s' % (
        datetime.datetime.now().strftime('%H:%M:%S'), history['symbol'][0],
        history['interval'][0], history['date'].min(), history['date'].max(),
    ))
    if 'lastTradeDate' in history.columns:
        type = 'future'
        table_name = futures_table(
            history['symbol'][0], history['lastTradeDate'][0],
            history['interval'][0],
        )
    else:
        type = classify_symbol(history['symbol'][0])
        table_name = price_history_table(history['symbol'][0], history['interval'][0])

    _append_history_without_duplicate_dates(history, conn, table_name)
    refresh_lookup_from_history(conn, table_name, type, earliestTimestamp)
    if 'lastTradeDate' in history.columns:
        print(' %s: %s-%s-%s[green]...Updated![/green]' % (
            datetime.datetime.now().strftime('%H:%M:%S'), history['symbol'][0],
            history['lastTradeDate'][0], history['interval'][0],
        ))
    else:
        print(' %s: %s-%s[green]...Updated![/green]\n' % (
            datetime.datetime.now().strftime('%H:%M:%S'), history['symbol'][0],
            history['interval'][0],
        ))


def saveHistoryToDB(history, conn, earliestTimestamp=None, type=''):
    """
    Save history to a sqlite3 database
    ###

    Params
    ------------
    history: [DataFrame]
        pandas dataframe with security timeseries data
    conn: [Sqlite connection object]
        connection to the local db 
    """
    if 'interval' in history.columns:
        history['interval'] = history['interval'].apply(lambda x: x.replace(' ', ''))

    ## set type to the instrument's actual type
    if 'lastTradeDate' in history.columns:
        type = 'future'
        tableName = futures_table(
            history['symbol'][0], history['lastTradeDate'][0],
            history['interval'][0],
        )
    else:
        type = classify_symbol(history['symbol'][0])
        tableName = price_history_table(history['symbol'][0], history['interval'][0])
    print('%s: Saving %s to db, Range: %s - %s...'%(datetime.datetime.now().strftime("%H:%M:%S"), tableName, history['date'].min(), history['date'].max()))
    _append_history_without_duplicate_dates(history, conn, tableName)
    _update_symbol_metadata(conn, tableName, type=type, earliestTimestamp=earliestTimestamp)

def save_table_to_db(conn, tablename, metadata_df, if_exists='append'):
    """
    Save metadata to the db
    """
    metadata_df.to_sql(tablename, conn, index=False, if_exists=if_exists)

def getPriceHistory(conn, symbol, interval, withpctChange=True, lastTradeMonth=''):
    """
    Returns dataframe of px from database 

    Params
    ===========
    symbol - [str]
    interval - [str] 
    lookback - [str] optional 

    """
    if lastTradeMonth:
        tableName = futures_table(symbol, lastTradeMonth, interval)
    else:
        tableName = price_history_table(symbol, interval)
    sqlStatement = 'SELECT * FROM '+tableName
    pxHistory = pd.read_sql(sqlStatement, conn)
    
    if withpctChange:
        pxHistory['pctChange'] = pxHistory['close'].pct_change()

    pxHistory = _formatpxHistory(pxHistory)

    # caclulate log returns
    pxHistory = ut.calcLogReturns(pxHistory, 'close')
    
    return pxHistory

def getPriceHistoryWithTablename(conn, tablename):
    sqlStatement = 'SELECT * FROM '+tablename
    pxHistory = pd.read_sql(sqlStatement, conn)
    pxHistory = _formatpxHistory(pxHistory)
    pxHistory = ut.calcLogReturns(pxHistory, 'close')
    return pxHistory


def getTable(conn, tablename, is_pxhistory=False):
    sqlStatement = 'SELECT * FROM \'%s\''%(tablename)
    table_data = pd.read_sql(sqlStatement, conn)

    # handle termstrcuture case by adding interval and symbol to the df. first splot tablename by _ 
    if is_pxhistory:
        tableNameSplit = tablename.split('_')
        table_data['symbol'] = tableNameSplit[0]
        table_data['interval'] = tableNameSplit[1]
        table_data = _formatpxHistory(table_data)

    return table_data

def update_gap_metadata(conn, tablename, last_polled_date):
    """
    Update the pxhistory gaps metadata table with the latest update date for a given table
    """
    sqlStatement = 'INSERT INTO \'%s\' (tablename, date_of_last_gap_date_polled, update_date) VALUES (\'%s\', \'%s\', \'%s\') ON CONFLICT(tablename) DO UPDATE SET date_of_last_gap_date_polled=excluded.date_of_last_gap_date_polled, update_date=excluded.update_date'%(config.table_name_futures_pxhistory_metadata, tablename, last_polled_date, datetime.datetime.now().strftime('%Y-%m-%d %H:%M:%S'))
    cursor = conn.cursor()
    cursor.execute(sqlStatement)
    conn.commit()


def getLookup_symbolRecords(conn, include_type=False):
    """ 
    Returns the lookup table fo records history as df 
    """
    sqlStatement_selectRecordsTable = 'SELECT * FROM \'00-lookup_symbolRecords\''
    symbolRecords = pd.read_sql(sqlStatement_selectRecordsTable, conn)
    # convert firstRecordDate column to datetime
    if include_type:
        if symbolRecords.empty:
            return symbolRecords
        symbolRecords['firstRecordDate'] = pd.to_datetime(
            symbolRecords['firstRecordDate'], format='ISO8601'
        )
        identities = symbolRecords['name'].map(parse_table)
        symbolRecords['type'] = identities.apply(
            lambda identity: identity.instrument_type if identity is not None else None
        )
    else:
        symbolRecords['firstRecordDate'] = pd.to_datetime(symbolRecords['firstRecordDate'])
    return symbolRecords


def getHistoryFromCSV(filepath, symbol, interval):
    """Read CSV history with the columns expected by the equities collector."""
    history = pd.read_csv(filepath)
    history.columns = history.columns.str.lower()
    history['date'] = pd.to_datetime(
        history['date'], format='mixed', dayfirst=False, yearfirst=True
    )
    history['symbol'] = symbol
    history['interval'] = interval
    if 'adj close' in history.columns:
        history.drop(columns=['close'], inplace=True)
        history.rename(columns={'adj close': 'close'}, inplace=True)
    return history


def refresh_lookup_from_history(conn, tablename, type, earliestTimestamp, numMissingDays=5):
    """Refresh lookup metadata using the collector's existing missing-day rules."""
    quoted_name = '"%s"' % tablename.replace('"', '""')
    is_future = type == 'future'
    columns = 'MIN(date), symbol, interval, lastTradeDate' if is_future else 'MIN(date), symbol, interval'
    row = pd.read_sql('SELECT %s FROM %s' % (columns, quoted_name), conn).iloc[0]
    first_date = pd.to_datetime(row['MIN(date)'], format='ISO8601').tz_localize(None)
    interval = _removeSpaces(row['interval'])
    symbol = row['symbol']
    expiry = row['lastTradeDate'] if is_future else None

    where = 'symbol = ? AND interval = ?'
    keys = [symbol, interval]
    if is_future:
        where += ' AND lastTradeDate = ?'
        keys.append(expiry)
    lookup_name = '"%s"' % config.lookupTableName.replace('"', '""')
    existing = conn.execute(
        'SELECT firstRecordDate FROM %s WHERE %s' % (lookup_name, where), keys
    ).fetchone()

    if existing is None:
        print(' Adding new record to lookup table...')
        record = {
            'firstRecordDate': first_date,
            'symbol': symbol,
            'interval': interval,
            'name': tablename,
        }
        if is_future:
            record['lastTradeDate'] = expiry
        if earliestTimestamp:
            record['numMissingBusinessDays'] = numMissingDays
        pd.DataFrame([record]).to_sql(
            config.lookupTableName, conn, index=False, if_exists='append'
        )
        return

    print(' %s: Updating lookup table...' % datetime.datetime.now().strftime('%H:%M:%S'))
    if earliestTimestamp:
        numMissingDays = len(pd.bdate_range(earliestTimestamp, first_date))
    conn.execute(
        'UPDATE %s SET firstRecordDate = ? WHERE %s' % (lookup_name, where),
        [str(first_date), *keys],
    )
    if earliestTimestamp or is_future:
        conn.execute(
            'UPDATE %s SET numMissingBusinessDays = ? WHERE %s' % (lookup_name, where),
            [numMissingDays, *keys],
        )
    print('[green]  %s: Done! [/green]' % datetime.datetime.now().strftime('%H:%M:%S'))


_PREHISTORY_STATUS_TABLE = '00-lookup_prehistory_status'


def _ensure_prehistory_status_table(conn):
    conn.execute(
        'CREATE TABLE IF NOT EXISTS "%s" ('
        'symbol TEXT NOT NULL, '
        'interval TEXT NOT NULL, '
        'failed_runs INTEGER NOT NULL DEFAULT 0, '
        'exhausted INTEGER NOT NULL DEFAULT 0, '
        'PRIMARY KEY (symbol, interval))' % _PREHISTORY_STATUS_TABLE
    )


def getExhaustedPrehistoryRows(conn):
    """Return the symbol/interval pairs that prehistory has exhausted."""
    _ensure_prehistory_status_table(conn)
    rows = conn.execute(
        'SELECT symbol, interval FROM "%s" WHERE exhausted = 1' % _PREHISTORY_STATUS_TABLE
    ).fetchall()
    return {(symbol, interval) for symbol, interval in rows}


def recordPrehistoryAttempt(conn, symbol, interval, had_backward_progress, max_failures=3):
    """Persist one prehistory pass and report its failure count and exhausted status."""
    _ensure_prehistory_status_table(conn)
    if had_backward_progress:
        failed_runs = 0
    else:
        row = conn.execute(
            'SELECT failed_runs FROM "%s" WHERE symbol = ? AND interval = ?' % _PREHISTORY_STATUS_TABLE,
            (symbol, interval)
        ).fetchone()
        failed_runs = (row[0] if row else 0) + 1

    exhausted = int(failed_runs >= max_failures)
    conn.execute(
        'INSERT INTO "%s" (symbol, interval, failed_runs, exhausted) VALUES (?, ?, ?, ?) '
        'ON CONFLICT(symbol, interval) DO UPDATE SET '
        'failed_runs = excluded.failed_runs, exhausted = excluded.exhausted' % _PREHISTORY_STATUS_TABLE,
        (symbol, interval, failed_runs, exhausted)
    )
    return failed_runs, bool(exhausted)


def construct_record_metadata(conn, table_names):
    """Return the three metadata maps exposed by the original interface."""
    queries = [
        "SELECT '%s' AS name, MAX(date) AS last_update, MIN(date) AS first_record_date "
        'FROM "%s"' % (name.replace("'", "''"), name.replace('"', '""'))
        for name in table_names
    ]
    records = pd.read_sql(
        'SELECT name, last_update, first_record_date FROM (%s) GROUP BY name'
        % ' UNION ALL '.join(queries), conn
    )
    for column in ('first_record_date', 'last_update'):
        records[column] = records[column].apply(
            lambda value: datetime.datetime.strptime(value[:19], '%Y-%m-%d %H:%M:%S')
            if len(value) > 10 else datetime.datetime.strptime(value, '%Y-%m-%d')
        )
    records['numDaysSinceLastUpdate'] = records['last_update'].apply(
        lambda value: len(pd.bdate_range(value, datetime.datetime.now())) - 1
    )
    return (
        dict(zip(records['name'], records['first_record_date'])),
        dict(zip(records['name'], records['last_update'])),
        dict(zip(records['name'], records['numDaysSinceLastUpdate'])),
    )


def getRecords_legacy(conn):
    """Return record columns in the original interface's order and format."""
    table_names = pd.read_sql(
        "SELECT * FROM sqlite_master WHERE type='table' AND NOT name LIKE '00_%'",
        conn,
    )
    table_names = table_names[~table_names['name'].str.contains('_corrupt')]
    identities = [
        identity
        for identity in (parse_table(name) for name in table_names['name'])
        if identity is not None
    ]
    if not identities:
        return pd.DataFrame()
    records = pd.DataFrame(
        [
            (
                identity.symbol,
                identity.expiry if identity.instrument_type == 'future' else identity.instrument_type,
                identity.interval,
                identity.name,
            )
            for identity in identities
        ],
        columns=['symbol', 'type/expiry', 'interval', 'name'],
    )
    first, last, age = construct_record_metadata(conn, records['name'])
    records['firstRecordDate'] = records['name'].map(first)
    records['lastUpdateDate'] = records['name'].map(last)
    records['daysSinceLastUpdate'] = records['name'].map(age)
    records['interval'] = records['interval'].apply(_addspace)
    return records


def format_price_history_legacy(pxHistory):
    """Format prices with the original Date/Time column contract."""
    pxHistory.rename(columns={'date': 'Date'}, inplace=True)
    pxHistory.sort_values(by='Date', inplace=True)
    pxHistory['Date'] = pd.to_datetime(pxHistory['Date'], format='ISO8601', utc=True)
    pxHistory['Date'] = pxHistory['Date'].dt.tz_localize(None)
    if pxHistory['interval'][0] in ['1min', '5mins', '15mins', '30mins', '1hour']:
        pxHistory['Time'] = pxHistory['Date'].dt.time
        pxHistory['Date'] = pxHistory['Date'].dt.date
    return pxHistory


def getPriceHistory_legacy(conn, symbol, interval, withpctchange=False, lastTradeDate=''):
    """Read prices with the original interface's result columns."""
    if lastTradeDate:
        table_name = futures_table(symbol, lastTradeDate, interval)
    else:
        table_name = price_history_table(symbol, interval)
    history = getTable(conn, table_name)
    history = format_price_history_legacy(history)
    if withpctchange:
        history['close_pctChange'] = history['close'].pct_change()
    return history


def listSymbols(conn):
    """
    lists the unique symbols in the lookup table
    """
    sqlStatement_selectRecordsTable = 'SELECT DISTINCT symbol FROM \'00-lookup_symbolRecords\' ORDER BY symbol ASC'
    symbols = pd.read_sql(sqlStatement_selectRecordsTable, conn)
    return symbols


def futures_getCellValue(conn, symbol, interval='1day', lastTradeMonth='202308', targetColumn='close', targetDate='2023-07-21'):
    """
        Returns value of a specified cell for the target futures contract
        inputs:
            symbol: str
            interval: str
            expiryMonth: str as YYYYMM
            targetColumn: str, column we want from the db table 
            targetDate: str as YYYY-MM-DD, date of the column we want
        outputs:
            value of the target cell
    """
    # construct tablename
    tableName = futures_table(symbol, str(lastTradeMonth), interval)
    targetDate = '2023-07-21 00:00:00'
    # run sql query to get cell value 
    sqlStatement = 'SELECT '+targetColumn+' FROM '+tableName+' WHERE date = \''+targetDate+'\''

    value = pd.read_sql(sqlStatement, conn)
    # return val 
    return value[targetColumn][0]


def _normalize_timestamp_scalar(ts):
    if ts is None:
        return None
    if pd.isna(ts):
        return None
    if isinstance(ts, pd.DatetimeIndex):
        if ts.empty:
            return None
        ts = ts.min()
    if isinstance(ts, pd.Series):
        ts = ts.dropna()
        if ts.empty:
            return None
        ts = ts.iloc[0]
    if isinstance(ts, (list, tuple, np.ndarray)):
        if len(ts) == 0:
            return None
        ts = ts[0]

    normalized = pd.to_datetime(ts, errors='coerce')
    if pd.isna(normalized):
        return None

    if getattr(normalized, 'tzinfo', None) is not None:
        normalized = normalized.tz_localize(None)

    return normalized.strftime('%Y-%m-%d %H:%M:%S')


def create_progress_tracker_table(conn, tablename='00-progress_tracker'):
    """
    Ensure the futures progress tracker table exists.
    """
    sql = (
        "CREATE TABLE IF NOT EXISTS '%s' ("
        "tablename TEXT PRIMARY KEY, "
        "symbol TEXT NOT NULL, "
        "interval TEXT NOT NULL, "
        "expiry TEXT NOT NULL, "
        "status TEXT NOT NULL, "
        "earliest_timestamp TEXT, "
        "last_fetched_end_date TEXT, "
        "target_end_date TEXT NOT NULL, "
        "created_at TEXT NOT NULL, "
        "updated_at TEXT NOT NULL"
        ")"
    ) % tablename
    cursor = conn.cursor()
    cursor.execute(sql)


def get_progress_tracker(conn, tablename='00-progress_tracker'):
    """
    Return progress tracker rows as a dataframe.
    """
    try:
        data = pd.read_sql("SELECT * FROM '%s'" % tablename, conn)
    except Exception:
        return pd.DataFrame()

    for col in ['earliest_timestamp', 'last_fetched_end_date', 'target_end_date', 'created_at', 'updated_at']:
        if col in data.columns:
            data[col] = pd.to_datetime(data[col], errors='coerce')
    return data


def upsert_progress_tracker_row(conn, row, tablename='00-progress_tracker'):
    """
    Insert or update a single progress tracker row.
    """
    required = [
        'tablename', 'symbol', 'interval', 'expiry', 'status',
        'earliest_timestamp', 'last_fetched_end_date', 'target_end_date',
        'created_at', 'updated_at'
    ]
    payload = {key: row.get(key) for key in required}
    for key in ['earliest_timestamp', 'last_fetched_end_date', 'target_end_date', 'created_at', 'updated_at']:
        payload[key] = _normalize_timestamp_scalar(payload[key])

    sql = (
        "INSERT INTO '%s' ("
        "tablename, symbol, interval, expiry, status, "
        "earliest_timestamp, last_fetched_end_date, target_end_date, "
        "created_at, updated_at"
        ") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?) "
        "ON CONFLICT(tablename) DO UPDATE SET "
        "symbol=excluded.symbol, "
        "interval=excluded.interval, "
        "expiry=excluded.expiry, "
        "status=excluded.status, "
        "earliest_timestamp=excluded.earliest_timestamp, "
        "last_fetched_end_date=excluded.last_fetched_end_date, "
        "target_end_date=excluded.target_end_date, "
        "updated_at=excluded.updated_at"
    ) % tablename


    cursor = conn.cursor()
    cursor.execute(
        sql,
        (
            payload['tablename'],
            payload['symbol'],
            payload['interval'],
            payload['expiry'],
            payload['status'],
            payload['earliest_timestamp'],
            payload['last_fetched_end_date'],
            payload['target_end_date'],
            payload['created_at'],
            payload['updated_at'],
        ),
    )
    conn.commit()


def update_progress_tracker_fields(conn, tablename_key, updates, tablename='00-progress_tracker'):
    """
    Update selected fields for a progress tracker row.
    """
    if not updates:
        return

    sanitized = {k: v for k, v in updates.items() if k not in ['tablename', 'created_at']}
    if not sanitized:
        return

    for key in ['earliest_timestamp', 'last_fetched_end_date', 'target_end_date', 'updated_at']:
        if key in sanitized:
            sanitized[key] = _normalize_timestamp_scalar(sanitized[key])

    assignments = ', '.join([f"{col} = ?" for col in sanitized.keys()])
    sql = "UPDATE '%s' SET %s WHERE tablename = ?" % (tablename, assignments)
    values = list(sanitized.values()) + [tablename_key]
    cursor = conn.cursor()
    cursor.execute(sql, values)
    conn.commit()


def create_split_tables(conn):
    """Create split-event and sync metadata without modifying price tables."""
    conn.execute('''
        CREATE TABLE IF NOT EXISTS "00-split_events" (
            symbol TEXT NOT NULL,
            split_date TEXT NOT NULL,
            ratio REAL NOT NULL CHECK (ratio > 0),
            source TEXT NOT NULL DEFAULT 'yfinance',
            first_seen_utc TEXT NOT NULL,
            last_seen_utc TEXT NOT NULL,
            source_missing INTEGER NOT NULL DEFAULT 0 CHECK (source_missing IN (0, 1)),
            PRIMARY KEY (symbol, split_date, source)
        )
    ''')
    conn.execute('''
        CREATE TABLE IF NOT EXISTS "00-split_sync" (
            symbol TEXT PRIMARY KEY,
            last_attempt_utc TEXT,
            last_success_utc TEXT,
            next_retry_utc TEXT,
            last_error TEXT
        )
    ''')
    conn.execute('''
        CREATE TABLE IF NOT EXISTS "00-split_provider_state" (
            source TEXT PRIMARY KEY,
            rate_limit_count INTEGER NOT NULL DEFAULT 0,
            last_rate_limit_utc TEXT,
            next_allowed_utc TEXT
        )
    ''')
    conn.execute('''
        INSERT OR IGNORE INTO "00-split_provider_state" (source) VALUES ('yfinance')
    ''')


def _split_row_as_dict(cursor, row):
    if row is None:
        return None
    return dict(zip((column[0] for column in cursor.description), row))


def get_split_events(conn, symbol):
    """Return stored Yahoo split events, including source discrepancy flags."""
    cursor = conn.execute('''
        SELECT symbol, split_date, ratio, source, first_seen_utc,
               last_seen_utc, source_missing
        FROM "00-split_events"
        WHERE symbol = ?
        ORDER BY split_date
    ''', (symbol,))
    return [_split_row_as_dict(cursor, row) for row in cursor.fetchall()]


def get_split_sync_state(conn, symbol):
    cursor = conn.execute('''
        SELECT symbol, last_attempt_utc, last_success_utc, next_retry_utc, last_error
        FROM "00-split_sync" WHERE symbol = ?
    ''', (symbol,))
    return _split_row_as_dict(cursor, cursor.fetchone())


def get_split_provider_state(conn):
    cursor = conn.execute('''
        SELECT source, rate_limit_count, last_rate_limit_utc, next_allowed_utc
        FROM "00-split_provider_state" WHERE source = 'yfinance'
    ''')
    return _split_row_as_dict(cursor, cursor.fetchone())


def record_split_success(conn, symbol, events, checked_at):
    """Replace Yahoo's observed event state atomically, retaining omissions."""
    checked_at = checked_at.isoformat()
    with conn:
        conn.execute('''
            UPDATE "00-split_events" SET source_missing = 1
            WHERE symbol = ? AND source = 'yfinance'
        ''', (symbol,))
        for split_date, ratio in events:
            conn.execute('''
                INSERT INTO "00-split_events"
                    (symbol, split_date, ratio, source, first_seen_utc,
                     last_seen_utc, source_missing)
                VALUES (?, ?, ?, 'yfinance', ?, ?, 0)
                ON CONFLICT(symbol, split_date, source) DO UPDATE SET
                    ratio = excluded.ratio,
                    last_seen_utc = excluded.last_seen_utc,
                    source_missing = 0
            ''', (symbol, split_date, ratio, checked_at, checked_at))
        conn.execute('''
            INSERT INTO "00-split_sync"
                (symbol, last_attempt_utc, last_success_utc, next_retry_utc, last_error)
            VALUES (?, ?, ?, NULL, NULL)
            ON CONFLICT(symbol) DO UPDATE SET
                last_attempt_utc = excluded.last_attempt_utc,
                last_success_utc = excluded.last_success_utc,
                next_retry_utc = NULL,
                last_error = NULL
        ''', (symbol, checked_at, checked_at))


def record_split_error(conn, symbol, attempted_at, error, next_retry_at):
    """Record a failed check without changing stored split events."""
    with conn:
        conn.execute('''
            INSERT INTO "00-split_sync"
                (symbol, last_attempt_utc, next_retry_utc, last_error)
            VALUES (?, ?, ?, ?)
            ON CONFLICT(symbol) DO UPDATE SET
                last_attempt_utc = excluded.last_attempt_utc,
                next_retry_utc = excluded.next_retry_utc,
                last_error = excluded.last_error
        ''', (symbol, attempted_at.isoformat(), next_retry_at.isoformat(), str(error)))


def record_split_rate_limit(conn, symbol, attempted_at):
    """Persist a provider-wide exponential cooldown and return its end time."""
    state = get_split_provider_state(conn)
    prior = state['last_rate_limit_utc']
    recent = prior is not None and (
        attempted_at - datetime.datetime.fromisoformat(prior)
    ) <= datetime.timedelta(hours=24)
    count = state['rate_limit_count'] + 1 if recent else 1
    delay_seconds = min(60 * (2 ** min(count - 1, 5)), 1800)
    retry_at = attempted_at + datetime.timedelta(seconds=delay_seconds)
    with conn:
        conn.execute('''
            UPDATE "00-split_provider_state"
            SET rate_limit_count = ?, last_rate_limit_utc = ?, next_allowed_utc = ?
            WHERE source = 'yfinance'
        ''', (count, attempted_at.isoformat(), retry_at.isoformat()))
        conn.execute('''
            INSERT INTO "00-split_sync"
                (symbol, last_attempt_utc, next_retry_utc, last_error)
            VALUES (?, ?, ?, 'Yahoo rate limited')
            ON CONFLICT(symbol) DO UPDATE SET
                last_attempt_utc = excluded.last_attempt_utc,
                next_retry_utc = excluded.next_retry_utc,
                last_error = excluded.last_error
        ''', (symbol, attempted_at.isoformat(), retry_at.isoformat()))
    return retry_at
