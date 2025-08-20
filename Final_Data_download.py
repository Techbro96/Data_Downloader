import yfinance as yf
import pandas as pd
import concurrent.futures
import time
from datetime import datetime

class Nifty50DataDownloader:
    """
    A class for downloading Nifty 50 stock data using multithreading.
    Saves data in long format: Ticker | Date | Variable | Value
    """
    
    def __init__(self, tickers=None, max_workers=10, start_date='2000-01-01'):
        """
        Initialize the downloader with stock tickers and configuration.
        
        Args:
            tickers (list): List of stock ticker symbols. If None, uses default Nifty 50.
            max_workers (int): Number of threads for parallel downloading.
            start_date (str): Start date for historical data download.
        """
        # Default Nifty 50 tickers (August 2025)
        self.tickers = tickers or [
    'RELIANCE.NS', 'HDFCBANK.NS', 'TCS.NS', 'BHARTIARTL.NS', 'ICICIBANK.NS', 'SBIN.NS', 'HINDUNILVR.NS', 'INFY.NS',
    'BAJFINANCE.NS', 'ITC.NS', 'LT.NS', 'MARUTI.NS', 'M&M.NS', 'KOTAKBANK.NS', 'HCLTECH.NS', 'SUNPHARMA.NS',
    'ULTRACEMCO.NS', 'AXISBANK.NS', 'NTPC.NS', 'TITAN.NS', 'BAJAJFINSV.NS', 'EICHERMOT.NS', 'ONGC.NS', 'ADANIPORTS.NS',
    'BHEL.NS', 'ADANIENT.NS', 'POWERGRID.NS', 'JSWSTEEL.NS', 'WIPRO.NS', 'TATAMOTORS.NS', 'ASIANPAINT.NS', 'BAJAJ-AUTO.NS',
    'COALINDIA.NS', 'NESTLEIND.NS', 'JIOFIN.NS', 'TATASTEEL.NS', 'TRENT.NS', 'GRASIM.NS', 'SBILIFE.NS', 'HDFCLIFE.NS',
    'DRREDDY.NS', 'HEROMOTOCO.NS', 'INDUSINDBK.NS', 'TECHM.NS', 'CIPLA.NS', 'SHRIRAMFIN.NS', 'APOLLOHOSP.NS',
    'TATACONSUM.NS', 'BRITANNIA.NS', 'DIVISLAB.NS'
        ]
        self.max_workers = max_workers
        self.start_date = start_date
        self.end_date = datetime.today().strftime('%Y-%m-%d')
        self.data = None
        
    def fetch_single_stock(self, ticker):
        """
        Download daily OHLCV data for a single ticker and convert to long format.
        
        Args:
            ticker (str): Stock ticker symbol (e.g., 'RELIANCE.NS')
            
        Returns:
            pd.DataFrame: Long format DataFrame with columns [Ticker, Date, Variable, Value]
        """
        try:
            # Download stock data from yfinance
            df = yf.download(
                ticker, 
                start=self.start_date, 
                end=self.end_date, 
                progress=False
            )
            
            if not df.empty:
                # Reset index to make Date a regular column
                df = df.reset_index()
                
                # Convert to long format using melt
                # This transforms OHLCV columns into Variable-Value pairs
                long_df = df.melt(
                    id_vars=['Date'], 
                    value_vars=['Open', 'High', 'Low', 'Close', 'Volume'],
                    var_name='Variable', 
                    value_name='Value'
                )
                
                # Add ticker column for identification
                long_df['Ticker'] = ticker
                
                # Reorder columns: Ticker | Date | Variable | Value
                long_df = long_df[['Ticker', 'Date', 'Variable', 'Value']]
                
                print(f"✓ Downloaded {ticker}: {len(long_df)} records")
                return long_df
            else:
                print(f"✗ No data found for {ticker}")
                return pd.DataFrame()
                
        except Exception as e:
            print(f"✗ Error downloading {ticker}: {e}")
            return pd.DataFrame()
    
    def download_all_multithread(self):
        """
        Download data for all tickers using multithreading.
        
        Returns:
            pd.DataFrame: Combined long format DataFrame for all stocks
        """
        print(f"🚀 Starting multithreaded download for {len(self.tickers)} stocks...")
        print(f"📅 Date range: {self.start_date} to {self.end_date}")
        print(f"🧵 Using {self.max_workers} threads")
        
        start_time = time.time()
        successful_downloads = []
        
        # Use ThreadPoolExecutor for parallel downloads
        with concurrent.futures.ThreadPoolExecutor(max_workers=self.max_workers) as executor:
            # Submit all download tasks
            future_to_ticker = {
                executor.submit(self.fetch_single_stock, ticker): ticker 
                for ticker in self.tickers
            }
            
            # Collect results as they complete
            for future in concurrent.futures.as_completed(future_to_ticker):
                ticker = future_to_ticker[future]
                try:
                    result = future.result()
                    if not result.empty:
                        successful_downloads.append(result)
                except Exception as exc:
                    print(f"✗ {ticker} generated an exception: {exc}")
        
        # Combine all DataFrames
        if successful_downloads:
            combined_df = pd.concat(successful_downloads, ignore_index=True)
            # Sort for better organization: by Ticker, then Date, then Variable
            combined_df = combined_df.sort_values(['Ticker', 'Date', 'Variable']).reset_index(drop=True)
            
            elapsed_time = time.time() - start_time
            print(f"⏱️  Download completed in {elapsed_time:.2f} seconds")
            print(f"📊 Successfully downloaded {len(successful_downloads)} out of {len(self.tickers)} stocks")
            print(f"📈 Total records: {len(combined_df):,}")
            
            self.data = combined_df
            return combined_df
        else:
            print("❌ No data was successfully downloaded")
            return pd.DataFrame()
    
    def save_to_csv(self, filename=None):
        """
        Save the downloaded data to CSV file (uncompressed).
        
        Args:
            filename (str): Optional custom filename. If None, uses timestamp.
        """
        if self.data is None or self.data.empty:
            print("❌ No data to save. Please download data first.")
            return
        
        # Generate filename with timestamp if not provided
        if filename is None:
            timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
            filename = f"nifty50_long_format_{timestamp}.csv"
        
        # Save to CSV without compression
        self.data.to_csv(filename, index=False)
        
        # Calculate file size
        import os
        file_size_mb = os.path.getsize(filename) / (1024 * 1024)
        
        print(f"💾 CSV saved: {filename} ({file_size_mb:.1f} MB)")
        return filename
    
    def save_to_parquet(self, filename=None):
        """
        Save the downloaded data to Parquet file with compression.
        
        Args:
            filename (str): Optional custom filename. If None, uses timestamp.
        """
        if self.data is None or self.data.empty:
            print("❌ No data to save. Please download data first.")
            return
        
        # Generate filename with timestamp if not provided
        if filename is None:
            timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
            filename = f"nifty50_long_format_{timestamp}.parquet"
        
        # Save to Parquet with Snappy compression
        self.data.to_parquet(filename, index=False, compression='snappy')
        
        # Calculate file size
        import os
        file_size_mb = os.path.getsize(filename) / (1024 * 1024)
        
        print(f"💾 Parquet saved: {filename} ({file_size_mb:.1f} MB)")
        return filename
    
    def get_data_summary(self):
        """
        Print a summary of the downloaded data.
        """
        if self.data is None or self.data.empty:
            print("❌ No data available. Please download data first.")
            return
        
        print("\n" + "="*60)
        print("📊 DATA SUMMARY")
        print("="*60)
        print(f"Total Records: {len(self.data):,}")
        print(f"Number of Stocks: {self.data['Ticker'].nunique()}")
        print(f"Date Range: {self.data['Date'].min()} to {self.data['Date'].max()}")
        print(f"Variables: {', '.join(self.data['Variable'].unique())}")
        print(f"Average Records per Stock: {len(self.data) // self.data['Ticker'].nunique():,}")
        
        # Show sample data
        print("\n📋 SAMPLE DATA (First 10 rows):")
        print(self.data.head(10).to_string(index=False))
        print("="*60)
    
    def filter_data(self, tickers=None, variables=None, start_date=None, end_date=None):
        """
        Filter the downloaded data based on criteria.
        
        Args:
            tickers (list): List of tickers to filter
            variables (list): List of variables to filter (Open, High, Low, Close, Volume)
            start_date (str): Start date filter
            end_date (str): End date filter
            
        Returns:
            pd.DataFrame: Filtered DataFrame
        """
        if self.data is None or self.data.empty:
            print("❌ No data available. Please download data first.")
            return pd.DataFrame()
        
        filtered_data = self.data.copy()
        
        if tickers:
            filtered_data = filtered_data[filtered_data['Ticker'].isin(tickers)]
        
        if variables:
            filtered_data = filtered_data[filtered_data['Variable'].isin(variables)]
        
        if start_date:
            filtered_data = filtered_data[filtered_data['Date'] >= start_date]
        
        if end_date:
            filtered_data = filtered_data[filtered_data['Date'] <= end_date]
        
        return filtered_data


# Example usage and main execution
def main():
    """
    Main function demonstrating how to use the Nifty50DataDownloader class.
    """
    print("🇮🇳 NIFTY 50 DATA DOWNLOADER - CLASS VERSION")
    print("="*60)
    
    # Initialize the downloader
    downloader = Nifty50DataDownloader(max_workers=10)
    
    # Download all data using multithreading
    data = downloader.download_all_multithread()
    
    if not data.empty:
        # Show data summary
        downloader.get_data_summary()
        
        # Save to both formats
        csv_file = downloader.save_to_csv()
        parquet_file = downloader.save_to_parquet()
        
        # Example: Filter data for specific stocks and variables
        print("\n🔍 FILTERING EXAMPLE:")
        filtered = downloader.filter_data(
            tickers=['RELIANCE.NS', 'TCS.NS'], 
            variables=['Close', 'Volume']
        )
        print(f"Filtered data: {len(filtered):,} records")
        
        print("\n✅ All operations completed successfully!")
    else:
        print("❌ No data was downloaded. Check your internet connection.")


if __name__ == "__main__":
    main()
