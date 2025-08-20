import yfinance as yf
import pandas as pd
import concurrent.futures
import time
from datetime import datetime

# Nifty 50 tickers (update if needed for latest list)
nifty_50_tickers = [
    'RELIANCE.NS', 'HDFCBANK.NS', 'TCS.NS', 'BHARTIARTL.NS', 'ICICIBANK.NS', 'SBIN.NS', 'HINDUNILVR.NS', 'INFY.NS',
    'BAJFINANCE.NS', 'ITC.NS', 'LT.NS', 'MARUTI.NS', 'M&M.NS', 'KOTAKBANK.NS', 'HCLTECH.NS', 'SUNPHARMA.NS',
    'ULTRACEMCO.NS', 'AXISBANK.NS', 'NTPC.NS', 'TITAN.NS', 'BAJAJFINSV.NS', 'EICHERMOT.NS', 'ONGC.NS', 'ADANIPORTS.NS',
    'BHEL.NS', 'ADANIENT.NS', 'POWERGRID.NS', 'JSWSTEEL.NS', 'WIPRO.NS', 'TATAMOTORS.NS', 'ASIANPAINT.NS', 'BAJAJ-AUTO.NS',
    'COALINDIA.NS', 'NESTLEIND.NS', 'JIOFIN.NS', 'TATASTEEL.NS', 'TRENT.NS', 'GRASIM.NS', 'SBILIFE.NS', 'HDFCLIFE.NS',
    'DRREDDY.NS', 'HEROMOTOCO.NS', 'INDUSINDBK.NS', 'TECHM.NS', 'CIPLA.NS', 'SHRIRAMFIN.NS', 'APOLLOHOSP.NS',
    'TATACONSUM.NS', 'BRITANNIA.NS', 'DIVISLAB.NS'
]

def fetch_stock(ticker):
    '''Download daily historical data for ticker from 2000-01-01 to today.'''
    try:
        df = yf.download(ticker, start='2000-01-01', end=datetime.today().strftime('%Y-%m-%d'), progress=False)
        if not df.empty:
            df['Ticker'] = ticker
            return df
    except Exception as e:
        print(f"Error downloading {ticker}: {e}")
    return pd.DataFrame()  # empty if failed

def download_sequential(tickers):
    return [df for ticker in tickers if not (df := fetch_stock(ticker)).empty]

def download_multithread(tickers, max_workers=8):
    with concurrent.futures.ThreadPoolExecutor(max_workers=max_workers) as executor:
        results = executor.map(fetch_stock, tickers)
        return [df for df in results if not df.empty]

def download_multiprocess(tickers, max_workers=8):
    with concurrent.futures.ProcessPoolExecutor(max_workers=max_workers) as executor:
        results = executor.map(fetch_stock, tickers)
        return [df for df in results if not df.empty]

def timing(func, *args, **kwargs):
    start = time.time()
    data = func(*args, **kwargs)
    elapsed = time.time() - start
    return data, elapsed

def save_parquet(data, label):
    if data:
        combined = pd.concat(data).reset_index()
        fname = f"nifty50_daily_2000_{label}_{datetime.today().strftime('%Y%m%d')}.parquet"
        combined.to_parquet(fname, index=False)
        print(f"Saved {label} results ({len(data)} stocks) to {fname}")
    else:
        print(f"No data to save for {label}")

if __name__ == "__main__":
    # Sequential
    print("Running sequential download...")
    seq_data, seq_time = timing(download_sequential, nifty_50_tickers)
    save_parquet(seq_data, "sequential")

    # Multithreading
    print("\nRunning multithreading download...")
    mt_data, mt_time = timing(download_multithread, nifty_50_tickers, max_workers=8)
    save_parquet(mt_data, "multithreading")

    # Multiprocessing
    print("\nRunning multiprocessing download...")
    mp_data, mp_time = timing(download_multiprocess, nifty_50_tickers, max_workers=8)
    save_parquet(mp_data, "multiprocessing")

    # Show summary
    print("\n--- Timing Comparison ---")
    print(f"Sequential     : {seq_time:.2f} seconds")
    print(f"Multithreading : {mt_time:.2f} seconds")
    print(f"Multiprocessing: {mp_time:.2f} seconds")
    print("Fastest method:", min(
        ("Sequential", seq_time),
        ("Multithreading", mt_time),
        ("Multiprocessing", mp_time),
        key=lambda x: x[1]
    ))
