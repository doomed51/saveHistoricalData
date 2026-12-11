
#_____________________________________________________________________________________________________________ Local library paths 
path_lib_analysis = '/workbench/analysis/venv'
path_lib_analysis_backtests = '/workbench/analysis/venv/backtests'
path_lib_analysis_strategies = '../workbench/analysis/venv/strategy_implementation'

#_____________________________________________________________________________________________________________ DATABASE locations
dbname_stock = 'X:/data/ibkr/historicalData_index.db'
dbname_futures = 'X:/data/ibkr/historicalData_futures.db'
# dbname_stock = '/workbench/historicalData/saveHistoricalData/data/historicalData_index.db'
# dbname_futures = '/workbench/historicalData/saveHistoricalData/data/historicalData_futures.db'
dbname_termstructure = '/workbench/historicalData/saveHistoricalData/data/termstructure.db'
dbname_rwtools_futures_vix_csv = '/workbench/historicalData/saveHistoricalData/data/vix_chunks01.csv'

#_____________________________________________________________________________________________________________ Watchlist locations 
watchlist_main = 'tickerList.csv'
watchlist_futures = 'futuresWatchlist.csv'
lookupTableName = '00-lookup_symbolRecords'
table_name_futures_pxhistory_metadata = '00-lookup_pxhistory_metadata'

#_____________________________________________________________________________________________________________ Lookup tables
HIGH_PRIORITY_SYMBOLS = ['SPX', 'VIX', 'VIX3M', 'VVIX', 'AVGO', 'VWO', 'VEA', 'TLT', 'GLD', 'EMB', 'IEF', 'VTI', 'UVXY', 'VXX', 'SVXY', 'UVIX']
intervals = ['1 min', '5 mins', '30 mins', '1 day']
_indexList = ['GVZ', 'INDU', 'NDX', 'VIX', 'VIX3M', 'VVIX', 'SPX', 'VIX1D', 'TSX', 'NDX', 'LONGVOL']
_index = ['GVZ', 'INDU', 'NDX', 'VIX', 'VIX3M', 'VVIX', 'SPX', 'VIX1D', 'TSX', 'NDX', 'LONGVOL']
index_symbols = ['GVZ', 'INDU', 'NDX', 'VIX', 'VIX3M', 'VVIX', 'SPX', 'VIX1D', 'TSX', 'LONGVOL']
delisted_symbols = ['BURU']

## Lookup dicts 
currency_mapping = {
    'CL': 'USD',
    'DXJ': 'USD',
    'ED': 'USD',
    'ES': 'USD',
    'ENB': 'CAD',
    'FV': 'USD',
    'GC': 'USD',
    'GE': 'USD',
    'HG': 'USD',
    'INDU': 'USD',
    'NQ': 'USD',
    'NDX': 'USD',
    'SPX': 'USD',
    'SI': 'USD',
    'TN': 'USD',
    'TSX': 'CAD',
    'TY': 'USD',
    'UB': 'USD',
    'US': 'USD',
    'VIX': 'USD',
    'VIX1D': 'USD',
    'VIX3M': 'USD',
    'VVIX': 'USD',
    'XIU': 'CAD',
    'Z': 'USD',
    'ZB': 'USD',
    'ZF': 'USD',
    'ZN': 'USD',
    'ZT': 'USD'
}

exchange_mapping = {
    'CL': 'NYMEX',
    'CLOI': 'SMART',
    'DXJ': 'ARCA',
    'ED': 'GLOBEX',
    'ES': 'CME',
    'ENB': 'SMART',
    'FV': 'ECBOT',
    'GC': 'COMEX',
    'GE': 'SMART',
    'GVZ': 'CBOE',
    'HG': 'COMEX',
    'IBM': 'NYSE',
    'INDU': 'CME',
    'NDX': 'NASDAQ',
    'NG': 'NYMEX',
    'SPX': 'CBOE',
    'SI': 'COMEX',
    'TN': 'ECBOT',
    'TSX': 'TSE',
    'TY': 'CBOT',
    'UB': 'CBOT',
    'US': 'CBOT',
    'VIX': 'CFE',
    'VIX1D': 'CBOE',
    'VIX3M': 'CBOE',
    'VVIX': 'CBOE',
    'XIU': 'SMART',
    'Z': 'CBOT',
    'ZB': 'CBOT',
    'ZF': 'CBOT',
    'ZN': 'CBOT',
    'ZT': 'CBOT'
}

exchange_mapping_stocks = {
    "AAL": 'NASDAQ',
    "ADI": 'NASDAQ',
    "ADP": 'NASDAQ',
    "AEO": 'NYSE',
    "AG": 'NYSE',
    "ALT": 'NASDAQ',
    'AMD': 'NASDAQ',
    'BBAI': 'NYSE',
    'BTBT': 'NASDAQ',
    'BTG': 'AMEX',
    'BUD': 'NYSE',
    'C': 'NYSE',
    'CAR': 'NASDAQ',
    'CELH': 'NASDAQ',
    'CHTR': 'NASDAQ',
    'CSX': 'NASDAQ',
    'CSX': 'NASDAQ',
    'CL': 'SMART',
    'CLOI': 'SMART',
    'DAL': 'NYSE',
    'DDD': 'NYSE',
    'DNN': 'AMEX',
    'HOOD': 'NASDAQ',
    'IEF': 'NASDAQ',
    'IEF': 'NASDAQ',
    'IEI': 'NASDAQ',
    'MAR': 'NASDAQ',
    'MARA': 'NASDAQ',
    'MU': 'NASDAQ',
    'PEP': 'NASDAQ',
    'QXO': 'NYSE',
    'RGTI': 'NASDAQ',
    'RILY': 'NASDAQ',
    'RIOT': 'NASDAQ',
    'SCHW': 'NYSE',
    'SHY': 'NASDAQ',
    'SOXX': 'NASDAQ',
    'TLT': 'NASDAQ',
    'TSSI': 'NASDAQ',
    'TXN': 'NASDAQ',
    'UAL': 'NASDAQ',
    'UAMY': 'NYSE',
    'UEC': 'AMEX',
    'DXJ': 'ARCA',
    'ED': 'GLOBEX',
    'ES': 'CME',
    'ENB': 'SMART',
    'FV': 'ECBOT',
    'GC': 'COMEX',
    'GE': 'SMART',
    'GVZ': 'CBOE',
    'HG': 'COMEX',
    'IBM': 'NYSE',
    'INDU': 'CME',
    'NDX': 'NASDAQ',
    'NG': 'NYMEX',
    'SPX': 'CBOE',
    'SI': 'COMEX',
    'TN': 'ECBOT',
    'TSX': 'TSE',
    'TY': 'CBOT',
    'UB': 'CBOT',
    'US': 'CBOT',
    'UUUU': 'AMEX',
    'VERU': 'NASDAQ',
    'VIX': 'CBOE',
    'VIX1D': 'CBOE',
    'VIX3M': 'CBOE',
    'VVIX': 'CBOE',
    'XIU': 'SMART',
    'WWW': 'AMEX',
    'Z': 'CBOT',
    'ZB': 'CBOT',
    'ZF': 'CBOT',
    'ZN': 'CBOT',
    'ZT': 'CBOT'
}

# Maps existing IBKR-style exchange identifiers to exchange_calendars codes.
exchange_calendar_mapping = {
    'ARCA': 'XNYS',
    'CBOT': 'CMES',
    'CBOE': 'XCBF',
    # 'CFE': 'XCBF',
    'CFE': 'CME_Equity',
    # 'CFE': 'XNYS',
    'CME': 'CMES',
    'COMEX': 'CMES',
    'ECBOT': 'CMES',
    'GLOBEX': 'CMES',
    'NASDAQ': 'XNYS',
    'NYMEX': 'CMES',
    'NYSE': 'XNYS',
    'SMART': 'XNYS',
    'TSE': 'XTSE',
    'TSX': 'XTSE'
}

# Session-shape heuristics used to classify shortened sessions.
exchange_calendar_short_session_ratio = 0.85
exchange_calendar_evening_open_minute_utc = 15 * 60

futures_symbol_metadata = {
    'CL': {
        'exchange': 'NYMEX',
        'listing_cycle': 'monthly',
        'roll_bdays': 3,
        'lookahead_months': 8,
    },
    'ES': {
        'exchange': 'CME',
        'listing_cycle': 'quarterly',
        'roll_bdays': 5,
        'lookahead_months': 8,
    },
    'GC': {
        'exchange': 'COMEX',
        'listing_cycle': 'monthly',
        'roll_bdays': 3,
        'lookahead_months': 8,
    },
    'NG': {
        'exchange': 'NYMEX',
        'listing_cycle': 'monthly',
        'roll_bdays': 3,
        'lookahead_months': 8,
    },
    'SI': {
        'exchange': 'COMEX',
        'listing_cycle': 'monthly',
        'roll_bdays': 3,
        'lookahead_months': 8,
    },
    'VIX': {
        'exchange': 'CFE',
        'listing_cycle': 'monthly',
        'roll_bdays': 3,
        'lookahead_months': 8,
    },
    'ZB': {
        'exchange': 'CBOT',
        'listing_cycle': 'quarterly',
        'roll_bdays': 5,
        'lookahead_months': 8,
    },
    'ZN': {
        'exchange': 'CBOT',
        'listing_cycle': 'quarterly',
        'roll_bdays': 5,
        'lookahead_months': 8,
    },
}

#_____________________________________________________________________________________________________________ API thresholds and timeouts 
ibkr_max_consecutive_calls = 50

#_____________________________________________________________________________________________________________ SPX tick history
dbname_ticks = 'X:/data/ibkr/historicalData_ticks.db'
tick_symbol = 'SPX'
tick_exchange = 'CBOE'
tick_currency = 'USD'
tick_client_id = 11
tick_backfill_years = 3
tick_request_size = 1000
tick_max_requests_per_session = 40
tick_complete_tolerance_seconds = 60
tick_start_tolerance_seconds = 300
tick_max_attempts = 3
tick_connection_retries = 3
tick_gap_warning_seconds = 600
tick_gap_error_seconds = 1800
tick_density_baseline_sessions = 20
tick_density_min_baseline = 5
tick_density_warning_ratio = 0.5
