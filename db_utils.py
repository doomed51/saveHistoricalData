import pandas as pd 
import interface_localDB as db 

import config
import sqlite3
from table_identity import futures_table, parse_table, price_history_table

## restores firstRecordDate column in lookoup table 
# get list of tables in db 
# for each table get the min(date) and update lookup table
def restoreFirstRecordDate():
    with sqlite3.connect(config.dbname_stock) as conn:
        # read in all tables 
        tables = db.getRecords(conn)
        # red in lookup table 
        sqlStatement_selectRecordsTable = 'SELECT * FROM \'00-lookup_symbolRecords\''
        lookup = pd.read_sql(sqlStatement_selectRecordsTable, conn)
    
    # merge tables['firstRecordDate'] with lookup on name column
    tables = pd.DataFrame(tables, columns=['name', 'firstRecordDate'])
    lookup = pd.merge(lookup, tables, on='name', how='left')
    lookup = lookup[['name', 'symbol', 'type', 'interval', 'numMissingBusinessDays', 'firstRecordDate']]

    # update lookup table
    with sqlite3.connect(config.dbname_stock) as conn:
        lookup.to_sql('00-lookup_symbolRecords', conn, if_exists='replace', index=False)

# restore name column in lookup table
def restoreName(conn=None):
    close_conn = conn is None
    if close_conn:
        conn = sqlite3.connect(config.dbname_stock)
    try:
        # read in the lookup table 
        sqlStatement_selectRecordsTable = 'SELECT * FROM \'00-lookup_symbolRecords\''
        lookup = pd.read_sql(sqlStatement_selectRecordsTable, conn)

        # add name column from the canonical table identity
        lookup['name'] = lookup.apply(_lookup_row_name, axis=1)
        # make name the first column, preserving the other lookup columns
        lookup = lookup[['name'] + [column for column in lookup.columns if column != 'name']]

        # update lookup table
        lookup.to_sql('00-lookup_symbolRecords', conn, if_exists='replace', index=False)
    finally:
        if close_conn:
            conn.close()


def _lookup_row_name(row):
    """Rebuilds a lookup row's table name from its symbol, interval, and expiry."""
    expiry = ''
    if 'lastTradeDate' in row.index:
        expiry = row['lastTradeDate']
    if expiry is None or pd.isna(expiry) or str(expiry).strip() == '':
        # Legacy lookup tables stored the futures expiry in the type column.
        legacy_type = str(row.get('type', '')).strip()
        if legacy_type.isascii() and legacy_type.isdigit() and len(legacy_type) in (6, 8):
            expiry = legacy_type
    if expiry is None or pd.isna(expiry) or str(expiry).strip() == '':
        return price_history_table(row['symbol'], row['interval'])
    return futures_table(row['symbol'], str(expiry).strip(), row['interval'])

"""
    This function changes changes a column name for all tables in the db other than the lookup tables 
    inputs: 
        fromName - the name of the column to change
        toName - the new name of the column
        conn - the connection object to the db
"""
def changeColumnName(conn, fromName, toName): 
    print('RENAMING COLUMN %s TO %s'%(fromName, toName))
    # read in all tables in db 
    sql_getTables = 'SELECT name FROM sqlite_master WHERE type=\'table\' AND NOT name LIKE \'00-lookup%\''
    tables = pd.read_sql(sql_getTables, conn)
    
    print(tables)
    # for each table, rename the column
    for table in tables['name']:
        sqlStatement = 'ALTER TABLE \'%s\' RENAME COLUMN %s TO %s'%(table, fromName, toName)
        conn.execute(sqlStatement)
    
    print('DONE!')

def drop_tables_with_malformed_expiry(conn):
    """
        This function drops tables whose numeric expiry token is not a valid
        six- or eight-digit futures expiry. Non-numeric middle tokens (spot
        index/stock, ticks, and term-structure names) are left untouched.
    """
    # read in all tables in db 
    sql_getTables = 'SELECT name FROM sqlite_master WHERE type=\'table\' AND NOT name LIKE \'00-lookup%\''
    tables = pd.read_sql(sql_getTables, conn)

    for table in tables['name']:
        parts = str(table).split('_')
        if len(parts) != 3:
            continue
        expiry_token = parts[1]
        if not expiry_token.isdigit():
            continue
        if parse_table(str(table)) is not None:
            # Valid six- and eight-digit expiries (and spot/tick names) survive.
            continue

        quoted_table = str(table).replace('"', '""')
        conn.execute('DROP TABLE "%s"' % quoted_table)

def generate_subset_of_db(conn, subset_db_path:str, table_name_fragment:str, table_name_fragment2:str):
    subset_conn = sqlite3.connect(subset_db_path)

    cursor = conn.cursor()
    # cursor.execute("SELECT name FROM sqlite_master WHERE type='table' AND name LIKE ?", (f'%{table_name_fragment.upper()}%',))

    # convert to pythonic rep for SELECT name FROM sqlite_master WHERE type='table' AND (name LIKE '%_30mins' OR name LIKE '%_1day');
    cursor.execute("SELECT name FROM sqlite_master WHERE type='table' AND (name LIKE ? OR name LIKE ?)", (f'%{table_name_fragment.upper()}%', f'%{table_name_fragment2.upper()}%'))


    # cursor.execute("SELECT name FROM sqlite_master WHERE type='table' AND name LIKE ?", (f'%{table_name_fragment.upper()}%',))
    tables_to_copy = cursor.fetchall()

    if not tables_to_copy:
        print(f"No tables found containing '{table_name_fragment}'.")
        return
    
    # Step 3: For each table, copy schema and data
    for table_name_tuple in tables_to_copy:
        table_name = table_name_tuple[0]
        print(f"Copying table: {table_name}")

        # Step 3a: Get the schema of the table
        cursor.execute(f"SELECT sql FROM sqlite_master WHERE type='table' AND name='{table_name}'")
        create_table_sql = cursor.fetchone()[0]

        # Step 3b: Execute the create table statement in the subset database
        # if table already exists in the db ,skip 
        try:
            subset_cursor = subset_conn.cursor()
            subset_cursor.execute(create_table_sql)
            print(f"Created table schema for: {table_name}")
        except sqlite3.OperationalError as e:
            print(f"Table already exists in subset database: {table_name}")

        # Step 3c: Copy all data from the original table to the new table
        cursor.execute(f"SELECT * FROM {table_name}")
        rows = cursor.fetchall()

        if rows:
            # Get the number of columns in the table to prepare an insert statement
            num_columns = len(rows[0])
            placeholders = ','.join(['?' for _ in range(num_columns)])
            insert_sql = f"INSERT INTO {table_name} VALUES ({placeholders})"

            # Insert data into the new table
            subset_cursor.executemany(insert_sql, rows)
            print(f"Copied {len(rows)} rows into {table_name}")
         # debug

    # Step 4: Commit and close the connection to the subset database
    subset_conn.commit()
    subset_conn.close()
    
    # generate lookup table based on the tables copied (tables_to_copy)
    identities = [
        identity
        for identity in (parse_table(str(row[0])) for row in tables_to_copy)
        if identity is not None
    ]
    lookup = pd.DataFrame(
        [
            (
                identity.name,
                identity.symbol,
                identity.expiry if identity.instrument_type == 'future' else identity.instrument_type,
                identity.interval,
            )
            for identity in identities
        ],
        columns=['name', 'symbol', 'type', 'interval'],
    )
    lookup['numMissingBusinessDays'] = 0
    lookup['firstRecordDate'] = None

    # update lookup table
    lookup_conn = sqlite3.connect(subset_db_path)
    try:
        lookup.to_sql('00-lookup_symbolRecords', lookup_conn, if_exists='replace', index=False)
    finally:
        lookup_conn.close()



if __name__ == '__main__':
    with sqlite3.connect(config.dbname_stock) as conn:
        #changeColumnName(conn, 'lastTradeMonth', 'lastTradeDate')
        # drop_tables_with_malformed_expiry(conn)
        generate_subset_of_db(conn, '/workbench/historicalData/venv/saveHistoricalData/data/db_subset.db', '%_30mins', '%_1day')

