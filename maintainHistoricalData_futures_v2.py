"""
Replacement futures historical-data maintainer.

Key behavior:
1) Uses the same local futures DB and IBKR interfaces.
2) Fetches history forward in time (oldest to newest).
3) Processes one contract at a time within each interval pass.
4) Persists progress in 00-progress_tracker so reruns resume without repeating API calls.
5) Verifies/fills contract gaps before moving to the next contract.
"""

import time
from datetime import datetime

import pandas as pd
from ib_insync import Future
from dateutil.relativedelta import relativedelta
from rich import print

import config
import interface_ibkr as ibkr
import interface_localDB as db
from table_identity import futures_table

from maintainHistoricalData_futures import (
    _getWatchlist,
    _get_exchange_for_symbol,
    _setLookback,
    _addspace,
    find_next_gap_date_in_table,
)

DB_NAME_FUTURES = config.dbname_futures
TRACKED_INTERVALS = config.intervals
PROGRESS_TABLE = '00-progress_tracker'
GAP_DATES_TABLE = config.table_name_futures_pxhistory_metadata
LOOKAHEAD_MONTHS = 14
DEFAULT_SLEEP_SECONDS = 1
DEFAULT_DATE_IF_NO_GAPS = pd.to_datetime('1989-12-30')


def _parse_expiry_to_datetime(expiry):
    expiry_str = str(expiry)
    for fmt in ['%Y%m%d', '%Y%m']:
        try:
            return pd.to_datetime(expiry_str, format=fmt)
        except Exception:
            continue
    return pd.to_datetime(expiry_str, errors='coerce')


def _build_contract(symbol, expiry, currency='USD'):
    exchange = _get_exchange_for_symbol(symbol)
    if symbol == 'SI':
        return Future(
            symbol=symbol,
            lastTradeDateOrContractMonth=str(expiry),
            exchange=exchange,
            currency=currency,
            includeExpired=True,
            multiplier='5000',
        )
    return Future(
        symbol=symbol,
        lastTradeDateOrContractMonth=str(expiry),
        exchange=exchange,
        currency=currency,
        includeExpired=True,
    )


def _get_target_end_date(expiry):
    now = pd.Timestamp.now().floor('s')
    expiry_dt = _parse_expiry_to_datetime(expiry)
    if pd.isna(expiry_dt):
        return now
    if expiry_dt <= now:
        return expiry_dt
    return now


def _lookback_days(interval):
    lookback = _setLookback(interval)
    return int(str(lookback).split()[0])


def _list_contracts_for_symbol(ib, symbol, lookahead_months=LOOKAHEAD_MONTHS):
    exchange = _get_exchange_for_symbol(symbol)
    details = ibkr.getContractDetails(ib, symbol, type='future', exchange=exchange)
    details_df = ibkr.util.df(details)

    if details_df.empty:
        return pd.DataFrame(columns=['symbol', 'expiry', 'contract'])

    if symbol == 'VIX' and 'marketName' in details_df.columns:
        details_df = details_df.loc[details_df['marketName'] == 'VX'].reset_index(drop=True)

    details_df['exchange'] = details_df['contract'].apply(lambda c: c.exchange)
    details_df = details_df.loc[details_df['exchange'] == exchange].reset_index(drop=True)

    details_df['realExpirationDate'] = details_df['realExpirationDate'].astype(str)
    max_date = datetime.today() + relativedelta(months=lookahead_months)
    details_df = details_df.loc[
        pd.to_datetime(details_df['realExpirationDate'], format='%Y%m%d', errors='coerce')
        <= pd.to_datetime(max_date)
    ].reset_index(drop=True)

    if details_df.empty:
        return pd.DataFrame(columns=['symbol', 'expiry', 'contract'])

    details_df = details_df.sort_values('realExpirationDate').reset_index(drop=True)
    details_df['expiry'] = details_df['contract'].apply(lambda c: str(c.lastTradeDateOrContractMonth))
    details_df['symbol'] = symbol
    return details_df[['symbol', 'expiry', 'contract']]


def _list_all_target_contracts(ib, should_yield=None):
    watchlist = _getWatchlist(config.watchlist_futures)
    all_contracts = []
    interrupted = False

    for symbol in watchlist['symbol'].tolist():
        if should_yield is not None and should_yield():
            interrupted = True
            break
        one_symbol_contracts = _list_contracts_for_symbol(ib, symbol)
        if not one_symbol_contracts.empty:
            all_contracts.append(one_symbol_contracts)

    if not all_contracts:
        return pd.DataFrame(columns=['symbol', 'expiry', 'contract']), interrupted

    contracts = pd.concat(all_contracts, ignore_index=True)
    contracts['expiry_dt'] = contracts['expiry'].apply(_parse_expiry_to_datetime)
    contracts = contracts.sort_values(['expiry_dt', 'symbol']).reset_index(drop=True)
    return contracts[['symbol', 'expiry', 'contract']], interrupted


def _safe_get_table_bounds(conn, tablename):
    quoted = tablename.replace('"', '""')
    sql = 'SELECT MIN(date) AS min_date, MAX(date) AS max_date FROM "%s"' % quoted
    try:
        row = pd.read_sql(sql, conn).iloc[0]
    except Exception:
        return None, None

    if pd.isna(row['max_date']):
        return None, None
    return pd.to_datetime(row['min_date'], errors='coerce'), pd.to_datetime(row['max_date'], errors='coerce')


def _upsert_progress_row(conn, symbol, expiry, interval, status, earliest_timestamp=None, last_fetched_end_date=None):
    tablename = futures_table(symbol, str(expiry), interval)
    now_ts = pd.Timestamp.now().floor('s')
    target_end_date = _get_target_end_date(expiry)

    existing = db.get_progress_tracker(conn, PROGRESS_TABLE)
    created_at = now_ts
    if not existing.empty and tablename in existing['tablename'].values:
        created_at = existing.loc[existing['tablename'] == tablename, 'created_at'].iloc[0]
        if pd.isna(created_at):
            created_at = now_ts

    payload = {
        'tablename': tablename,
        'symbol': symbol,
        'interval': interval,
        'expiry': str(expiry),
        'status': status,
        'earliest_timestamp': earliest_timestamp,
        'last_fetched_end_date': last_fetched_end_date,
        'target_end_date': target_end_date,
        'created_at': created_at,
        'updated_at': now_ts,
    }

    db.upsert_progress_tracker_row(conn, payload, PROGRESS_TABLE)


def _initialize_progress_tracker(conn, ib, should_yield=None):
    db.create_progress_tracker_table(conn, PROGRESS_TABLE)
    if should_yield is not None and should_yield():
        return True

    contracts, interrupted = _list_all_target_contracts(
        ib, should_yield=should_yield
    )
    existing_tracker = db.get_progress_tracker(conn, PROGRESS_TABLE)


    for interval in TRACKED_INTERVALS:
        for row in contracts.itertuples(index=False):
            symbol = row.symbol
            expiry = str(row.expiry)
            tablename = futures_table(symbol, expiry, interval)



            if not existing_tracker.empty and tablename in existing_tracker['tablename'].values:
                continue

            _, max_date = _safe_get_table_bounds(conn, tablename)
            target_end_date = _get_target_end_date(expiry)

            if max_date is None or pd.isna(max_date):
                _upsert_progress_row(
                    conn,
                    symbol=symbol,
                    expiry=expiry,
                    interval=interval,
                    status='not_started',
                    earliest_timestamp=None,
                    last_fetched_end_date=None,
                )
            elif max_date >= target_end_date:
                _upsert_progress_row(
                    conn,
                    symbol=symbol,
                    expiry=expiry,
                    interval=interval,
                    status='gap_fill_in_progress',
                    earliest_timestamp=None,
                    last_fetched_end_date=max_date,
                )
            else:
                _upsert_progress_row(
                    conn,
                    symbol=symbol,
                    expiry=expiry,
                    interval=interval,
                    status='forward_fetch_in_progress',
                    earliest_timestamp=None,
                    last_fetched_end_date=max_date,
                )
    if not contracts.empty:
        for interval in TRACKED_INTERVALS:
            for row in contracts.itertuples(index=False):
                if should_yield is not None and should_yield():
                    return True
                symbol = row.symbol
                expiry = str(row.expiry)
                tablename = '%s_%s_%s' % (symbol, expiry, interval.replace(' ', ''))

                if not existing_tracker.empty and tablename in existing_tracker['tablename'].values:
                    continue

                _, max_date = _safe_get_table_bounds(conn, tablename)
                target_end_date = _get_target_end_date(expiry)

                if max_date is None or pd.isna(max_date):
                    _upsert_progress_row(
                        conn,
                        symbol=symbol,
                        expiry=expiry,
                        interval=interval,
                        status='not_started',
                        earliest_timestamp=None,
                        last_fetched_end_date=None,
                    )
                elif max_date >= target_end_date:
                    _upsert_progress_row(
                        conn,
                        symbol=symbol,
                        expiry=expiry,
                        interval=interval,
                        status='gap_fill_in_progress',
                        earliest_timestamp=None,
                        last_fetched_end_date=max_date,
                    )
                else:
                    _upsert_progress_row(
                        conn,
                        symbol=symbol,
                        expiry=expiry,
                        interval=interval,
                        status='forward_fetch_in_progress',
                        earliest_timestamp=None,
                        last_fetched_end_date=max_date,
                    )
    return interrupted


def _set_active_contracts_in_progress_tracker(conn, ib): 
    """
        ensures status field is accurate for currently active contracts. 
        
        Sets status to 'active' where expiry is > today and updated_at < target_end_date 
    """
    tracker = db.get_progress_tracker(conn, PROGRESS_TABLE)
    if tracker.empty:
        return 

    now = pd.Timestamp.now().floor('s')
    for row in tracker.itertuples(index=False):
        expiry_dt = _parse_expiry_to_datetime(row.expiry)
        target_end_date = _get_target_end_date(row.expiry)

        if expiry_dt > now and row.updated_at < target_end_date and row.status in ['complete']:
            db.update_progress_tracker_fields(
                conn,
                row.tablename,
                {
                    'status': 'active',
                    'target_end_date': target_end_date,
                    # 'updated_at': now,
                },
                PROGRESS_TABLE,
            )


def prepare(conn, ib, should_yield=None):
    if should_yield is None:
        interrupted = _initialize_progress_tracker(conn, ib)
    else:
        interrupted = _initialize_progress_tracker(
            conn, ib, should_yield=should_yield
        )
    if interrupted is True:
        return True
    _set_active_contracts_in_progress_tracker(conn, ib)
    return False


def prepare_backfill(conn, ib, should_yield=None):
    if should_yield is None:
        return _initialize_progress_tracker(conn, ib)
    return _initialize_progress_tracker(
        conn, ib, should_yield=should_yield
    )


def _get_work_queue(conn, interval, active_only=None):
    tracker = db.get_progress_tracker(conn, PROGRESS_TABLE)
    if tracker.empty:
        return tracker

    tracker = tracker.loc[(tracker['interval'] == interval) & (tracker['status'] != 'complete')].copy()
    
    tracker['expiry_dt'] = tracker['expiry'].apply(_parse_expiry_to_datetime)
    if active_only is not None:
        today = pd.Timestamp.now().normalize()
        if active_only:
            tracker = tracker.loc[tracker['expiry_dt'] >= today]
        else:
            tracker = tracker.loc[tracker['expiry_dt'] < today]
    tracker = tracker.sort_values(['expiry_dt', 'symbol']).reset_index(drop=True)

    return tracker


def is_complete(conn, active_only=None):
    for interval in TRACKED_INTERVALS:
        if not _get_work_queue(conn, interval, active_only=active_only).empty:
            return False
    return True


def _yield_requested(should_yield):
    return should_yield is not None and should_yield()


def _forward_fetch_contract(conn, ib, row, should_yield=None):
    if _yield_requested(should_yield):
        return 0, True

    symbol = row['symbol']
    expiry = str(row['expiry'])
    interval = row['interval']
    tablename = row['tablename']

    contract = _build_contract(symbol, expiry)
    target_end_date = pd.to_datetime(row['target_end_date'], errors='coerce')
    if pd.isna(target_end_date):
        target_end_date = _get_target_end_date(expiry)

    earliest_ts = pd.to_datetime(row['earliest_timestamp'], errors='coerce')
    if pd.isna(earliest_ts):
        earliest_ts = pd.to_datetime(ibkr.getEarliestTimeStamp(ib, contract), errors='coerce')
        db.update_progress_tracker_fields(
            conn,
            tablename,
            {
                'status': 'forward_fetch_in_progress',
                'earliest_timestamp': earliest_ts,
                'updated_at': pd.Timestamp.now().floor('s'),
            },
            PROGRESS_TABLE,
        )

    if pd.isna(earliest_ts):
        print("Unable to determine earliest timestamp for %s. Skipping forward fetch." % tablename)
        return 0, False

    cursor = pd.to_datetime(row['last_fetched_end_date'], errors='coerce')
    if pd.isna(cursor):
        cursor = earliest_ts

    chunk_days = _lookback_days(interval)
    call_count = 0

    while cursor < target_end_date:
        if _yield_requested(should_yield):
            return call_count, True
        next_end = min(cursor + pd.Timedelta(days=chunk_days), target_end_date)
        if next_end <= cursor:
            break

        bars = ibkr.getBars_futures(
            ib,
            contract,
            interval=interval,
            endDate=next_end,
            lookback='%s D' % chunk_days,
            useRTH = True if interval in ['1 day'] else False,
        )
        call_count += 1

        if bars is not None and not bars.empty:
            # Keep rows chronologically ordered before persisting.
            bars = bars.sort_values('date').reset_index(drop=True)
            if len(bars) > 1:
                bars = bars.iloc[:-1, :]

            if not bars.empty:
                bars['symbol'] = symbol
                bars['interval'] = interval.replace(' ', '')
                bars['lastTradeDate'] = expiry
                db.saveHistoryToDB(bars, conn, earliestTimestamp=earliest_ts, type='future')
 
        db.update_progress_tracker_fields(
            conn,
            tablename,
            {
                'status': 'forward_fetch_in_progress',
                'last_fetched_end_date': next_end,
                'updated_at': pd.Timestamp.now().floor('s'),
            },
            PROGRESS_TABLE,
        )

        cursor = next_end
        time.sleep(DEFAULT_SLEEP_SECONDS)

    db.update_progress_tracker_fields(
        conn,
        tablename,
        {
            'status': 'gap_fill_in_progress',
            'updated_at': pd.Timestamp.now().floor('s'),
        },
        PROGRESS_TABLE,
    )
    return call_count, False


def _verify_and_fill_gaps(conn, ib, row, date_of_last_gap_date_polled, should_yield=None):
    symbol = row['symbol']
    expiry = str(row['expiry'])
    interval = row['interval']
    tablename = row['tablename']

    exchange = _get_exchange_for_symbol(symbol)
    contract = _build_contract(symbol, expiry)

    call_count = 0
    while True:
        if _yield_requested(should_yield):
            return call_count, True
        gap_date = find_next_gap_date_in_table(
            conn,
            tablename,
            interval.replace(' ', ''),
            exchange,
            start_after_date=date_of_last_gap_date_polled,
        )

        if (pd.isna(gap_date) or 
            date_of_last_gap_date_polled == DEFAULT_DATE_IF_NO_GAPS or 
            (date_of_last_gap_date_polled is not None and date_of_last_gap_date_polled <= gap_date)
        ):
            db.update_progress_tracker_fields(
                conn,
                tablename,
                {
                    'status': 'complete',
                    'updated_at': pd.Timestamp.now().floor('s'),
                },
                PROGRESS_TABLE,
            )
            return call_count, False

        bars = ibkr.getBars_futures(
            ib,
            contract,
            interval=_addspace(interval.replace(' ', '')),
            endDate=pd.to_datetime(gap_date) + pd.to_timedelta(1, unit='D'),
            lookback='5 D',
            useRTH = True if interval in ['1 day'] else False,
        )
        call_count += 1

        if bars is not None and not bars.empty:
            bars = bars.sort_values('date').reset_index(drop=True)
            if len(bars) > 1:
                bars = bars.iloc[:-1, :]
            if not bars.empty:
                earliest_ts = pd.to_datetime(row['earliest_timestamp'], errors='coerce')
                if pd.isna(earliest_ts):
                    earliest_ts = pd.to_datetime(ibkr.getEarliestTimeStamp(ib, contract), errors='coerce')

                bars['symbol'] = symbol
                bars['interval'] = interval.replace(' ', '')
                bars['lastTradeDate'] = expiry
                db.saveHistoryToDB(bars, conn, earliestTimestamp=earliest_ts, type='future')

                ### update last gap date polled 
                date_of_last_gap_date_polled = bars['date'].min()
                db.update_gap_metadata(conn, tablename, date_of_last_gap_date_polled)
        else:
            # If we fail to retrieve bars, we should still update the last polled gap date to avoid infinite loops on unresolvable gaps.
            date_of_last_gap_date_polled = gap_date - pd.to_timedelta(4, unit='D')
            db.update_gap_metadata(conn, tablename, date_of_last_gap_date_polled)
                

        # time.sleep(DEFAULT_SLEEP_SECONDS)


def _last_gap_date_polled(conn, tablename):
    try:
        gap_metadata = db.getTable(conn, GAP_DATES_TABLE)
    except Exception:
        return None
    if gap_metadata is None or gap_metadata.empty:
        return None
    if 'tablename' not in gap_metadata.columns or 'date_of_last_gap_date_polled' not in gap_metadata.columns:
        return None
    matching = gap_metadata.loc[gap_metadata['tablename'] == tablename]
    if matching.empty:
        return None
    value = matching['date_of_last_gap_date_polled'].iloc[0]
    if pd.isna(value):
        return None
    value = pd.to_datetime(value, errors='coerce')
    if pd.isna(value):
        return None
    return value


def run_work_unit(conn, ib, active_only=None, should_yield=None):
    five_mins_ago = pd.Timestamp.now() - pd.Timedelta(minutes=5)

    for interval in TRACKED_INTERVALS:
        queue = _get_work_queue(conn, interval, active_only=active_only)
        if queue.empty:
            continue

        queue = queue.loc[queue['updated_at'] < five_mins_ago].reset_index(drop=True)
        if queue.empty:
            continue

        row = queue.iloc[0]
        tablename = row['tablename']
        status = row['status']

        if status in ['not_started', 'forward_fetch_in_progress', 'active']:
            phase = 'forward'
            api_calls, interrupted = _forward_fetch_contract(
                conn, ib, row, should_yield=should_yield,
            )
        elif status == 'gap_fill_in_progress':
            phase = 'gap'
            date_of_last_gap_date_polled = _last_gap_date_polled(conn, tablename)
            api_calls, interrupted = _verify_and_fill_gaps(
                conn, ib, row, date_of_last_gap_date_polled,
                should_yield=should_yield,
            )
        else:
            continue

        return {
            'did_work': True,
            'interrupted': interrupted,
            'tablename': tablename,
            'phase': phase,
            'api_calls': api_calls,
        }

    return {
        'did_work': False,
        'interrupted': False,
        'tablename': None,
        'phase': None,
        'api_calls': 0,
    }


def main():
    ib = ibkr.setupConnection()
    if ib is None:
        raise RuntimeError('Unable to connect to IBKR.')

    api_calls_since_refresh = 0

    with db.sqlite_connection(DB_NAME_FUTURES) as conn:
        prepare(conn, ib)

        while True:
            result = run_work_unit(conn, ib, active_only=None)
            if not result['did_work']:
                break

            api_calls_since_refresh += result.get('api_calls', 0)
            max_calls = int(getattr(config, 'ibkr_max_consecutive_calls', 50))
            if api_calls_since_refresh >= max_calls:
                print('%s: [yellow]Refreshing IBKR connection[/yellow]' % datetime.now().strftime('%H:%M:%S'))
                ib = ibkr.refreshConnection(ib)
                api_calls_since_refresh = 0

    print('%s: [green]Completed futures v2 maintenance run.[/green]' % datetime.now().strftime('%H:%M:%S'))


if __name__ == '__main__':
    main()
