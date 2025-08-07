import requests
import pandas as pd
import time
import os
from datetime import datetime
import pytz
import logging
from typing import List, Dict, Any

# ================= Configuration =================
BASE_URL = "https://api.binance.com/api/v3/klines"
SYMBOL = "BTCUSDT"
TIMEFRAMES = ["1m", "3m", "5m", "15m", "30m","1h", "4h", "1d"]
LIMIT = 1000  # Max candles per request
OUTPUT_DIR = "data/historical"
os.makedirs(OUTPUT_DIR, exist_ok=True)

# ================= Logger Setup =================
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('historical_data.log', encoding='utf-8'),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)

# ================= Utility Functions =================
def to_ist(ts_ms: int) -> str:
    """Convert UTC timestamp to IST string (matches live stream format)"""
    ist = pytz.timezone('Asia/Kolkata')
    dt = datetime.utcfromtimestamp(ts_ms / 1000).replace(tzinfo=pytz.utc).astimezone(ist)
    return dt.strftime("%d-%m-%y %H:%M:%S")

def validate_klines(data: List[List[Any]]) -> bool:
    """Validate Binance kline structure"""
    required_columns = 12  # Binance returns 12 fields per kline
    return all(len(candle) == required_columns for candle in data)

# ================= Data Processing =================
def process_klines(data: List[List[Any]], tf: str) -> pd.DataFrame:
    """Convert raw klines to our standardized format"""
    if not validate_klines(data):
        raise ValueError("Invalid kline data structure")
    
    # Build DataFrame from raw data
    df = pd.DataFrame(data, columns=[
        "Open Time", "Open", "High", "Low", "Close", "Volume",
        "Close Time", "Quote Volume", "Trades", "Taker Buy Base", 
        "Taker Buy Quote", "Ignore"
    ])
    
    # Convert to our standard format (matches live stream)
    processed = pd.DataFrame()
    processed["Timestamp"] = df["Open Time"].astype(int)
    processed["IST Time"] = df["Open Time"].apply(to_ist)
    processed["Open"] = df["Open"].astype(float)
    processed["High"] = df["High"].astype(float)
    processed["Low"] = df["Low"].astype(float)
    processed["Close"] = df["Close"].astype(float)
    processed["Volume"] = df["Volume"].astype(float)
    processed["Close Time"] = df["Close Time"].apply(to_ist)
    processed["Quote Volume"] = df["Quote Volume"].astype(float)
    processed["Trades"] = df["Trades"].astype(int)
    processed["Taker Buy Base"] = df["Taker Buy Base"].astype(float)
    processed["Taker Buy Quote"] = df["Taker Buy Quote"].astype(float)
    processed["Candle Complete"] = True  # Historical candles are always finalized
    
    # Check for continuity
    interval_ms = int(tf[:-1]) * 60 * 1000
    gaps = processed["Timestamp"].diff().dropna() != interval_ms
    if gaps.any():
        logger.warning(f"⚠️ {tf} has {gaps.sum()} missing candle(s)")
    else:
        logger.info(f"✅ {tf} data is continuous")
    
    return processed

# ================= Data Fetching =================
def fetch_historical_data(tf: str, total_candles: int = 5000) -> None:
    """Fetch historical candles and save to CSV"""
    logger.info(f"\nFetching {total_candles} {tf} candles for {SYMBOL}")
    
    all_candles = []
    end_time = int(time.time() * 1000)
    
    while len(all_candles) < total_candles:
        # API request
        url = f"{BASE_URL}?symbol={SYMBOL}&interval={tf}&limit={LIMIT}&endTime={end_time}"
        try:
            response = requests.get(url)
            response.raise_for_status()
            new_data = response.json()
            
            if not new_data:
                logger.info("Reached beginning of available data")
                break
                
            # Prepend new candles (chronological order)
            all_candles = new_data + all_candles
            end_time = new_data[0][0] - 1  # Move window backward
            
            # Log progress
            first_ts = pd.to_datetime(new_data[0][0], unit='ms').tz_localize('UTC').tz_convert('Asia/Kolkata')
            last_ts = pd.to_datetime(new_data[-1][0], unit='ms').tz_localize('UTC').tz_convert('Asia/Kolkata')
            logger.info(
                f"Fetched {len(new_data)} candles | "
                f"Total: {len(all_candles)} | "
                f"Range: {first_ts} to {last_ts}"
            )
            
            # Rate limiting
            time.sleep(0.3)
            
        except Exception as e:
            logger.error(f"API request failed: {e}")
            time.sleep(5)
            continue
    
    # Process and save data
    if all_candles:
        df = process_klines(all_candles[:total_candles], tf)
        filename = os.path.join(OUTPUT_DIR, f"{tf}.csv")
        df.to_csv(filename, index=False)
        logger.info(f"📁 Saved {len(df)} candles to {filename}")
    else:
        logger.warning("No data fetched")

# ================= Main Execution =================
if __name__ == "__main__":
    logger.info("Starting historical data collection...")
    
    for timeframe in TIMEFRAMES:
        try:
            fetch_historical_data(timeframe)
        except Exception as e:
            logger.error(f"Failed to fetch {timeframe} data: {e}")
            continue
    
    logger.info("Historical data collection complete!")