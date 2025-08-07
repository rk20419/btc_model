import websocket
import json
import pandas as pd
import os
from datetime import datetime
import pytz
import signal
import sys
import time
import logging
from typing import Dict, Any

# ================= Configuration =================
SYMBOL = "btcusdt"
TIMEFRAMES = ["1m", "3m", "5m", "15m", "30m","1h", "4h", "1d"]
OUTPUT_DIR = "data/live"
os.makedirs(OUTPUT_DIR, exist_ok=True)

# ================= Logger Setup =================
class SafeStreamHandler(logging.StreamHandler):
    def emit(self, record):
        try:
            msg = self.format(record)
            stream = self.stream
            stream.write(msg + self.terminator)
            self.flush()
        except UnicodeEncodeError:
            msg = record.msg.encode('ascii', errors='replace').decode('ascii')
            record.msg = msg
            super().emit(record)

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('trading_bot.log', encoding='utf-8'),
        SafeStreamHandler()
    ]
)
logger = logging.getLogger(__name__)

# ================= Type Definitions =================
CandleType = Dict[str, Any]

# ================= Utility Functions =================
def to_ist(ts_ms: int) -> str:
    """Convert UTC timestamp to IST string"""
    try:
        ist = pytz.timezone('Asia/Kolkata')
        dt = datetime.utcfromtimestamp(ts_ms / 1000).replace(tzinfo=pytz.utc).astimezone(ist)
        return dt.strftime("%d-%m-%y %H:%M:%S")
    except Exception as e:
        logger.error(f"Timestamp conversion error: {e}")
        return ""

def validate_kline(kline: Dict) -> bool:
    """Validate Binance kline structure"""
    required = ['t', 'o', 'h', 'l', 'c', 'v', 'T', 'q', 'n', 'V', 'Q', 'x']
    return all(key in kline for key in required)

# ================= Data Processing =================
def map_to_custom_headers(kline: Dict) -> CandleType:
    """Convert Binance kline to CSV-friendly format"""
    if not validate_kline(kline):
        raise ValueError("Invalid kline structure")
    
    return {
        "Timestamp": int(kline["t"]),
        "IST Time": to_ist(kline["t"]), 
        "Open": float(kline["o"]),
        "High": float(kline["h"]),
        "Low": float(kline["l"]),
        "Close": float(kline["c"]),
        "Volume": float(kline["v"]),
        "Close Time": to_ist(kline["T"]),
        "Quote Volume": float(kline["q"]),
        "Trades": int(kline["n"]),
        "Taker Buy Base": float(kline["V"]),
        "Taker Buy Quote": float(kline["Q"]),
        "Candle Complete": bool(kline["x"])
    }

def save_to_csv(tf: str, candle: CandleType):
    """Save candle data to CSV file"""
    filename = os.path.join(OUTPUT_DIR, f"{tf}.csv")
    columns = [
        "Timestamp", "IST Time", "Open", "High", "Low", "Close", 
        "Volume", "Close Time", "Quote Volume", "Trades",
        "Taker Buy Base", "Taker Buy Quote", "Candle Complete"
    ]
    
    try:
        # Create new DataFrame for current candle
        df = pd.DataFrame([candle], columns=columns)
        
        if os.path.exists(filename):
            # Read existing data
            existing = pd.read_csv(filename)
            
            # Check if we're updating the last candle or appending new one
            if not existing.empty and existing.iloc[-1]["Timestamp"] == candle["Timestamp"]:
                existing.iloc[-1] = candle  # Update existing row
            else:
                existing = pd.concat([existing, df], ignore_index=True)  # Append new row
            
            # Save back to CSV
            existing.to_csv(filename, index=False)
        else:
            # Create new file
            df.to_csv(filename, index=False)
            
    except Exception as e:
        logger.error(f"Failed to save {tf} candle: {e}")

# ================= WebSocket Handlers =================
class BinanceWebSocket:
    def __init__(self):
        self.ws = None
        self.last_message_time = time.time()
        self.reconnect_attempts = 0
        self.MAX_RECONNECTS = 5
        self.shutdown_flag = False

    def on_message(self, ws, message):
        self.last_message_time = time.time()
        try:
            msg = json.loads(message)
            if "stream" not in msg or "data" not in msg:
                return

            stream = msg["stream"]
            data = msg["data"]
            tf = stream.split("@")[1].replace("kline_", "")
            k = data["k"]

            if not validate_kline(k):
                logger.warning(f"Invalid kline data for {tf}")
                return

            candle = map_to_custom_headers(k)
            save_to_csv(tf, candle)

            # Human-friendly log message
            status = "✅ Finalized" if candle["Candle Complete"] else "🟡 Updating"
            log_msg = (
                f"{status} [{tf}] {candle['IST Time']} | "
                f"O:{candle['Open']:.2f} H:{candle['High']:.2f} "
                f"L:{candle['Low']:.2f} C:{candle['Close']:.2f} | "
                f"Vol: {candle['Volume']:.2f} BTC"
            )
            logger.info(log_msg)

        except Exception as e:
            logger.error(f"Message processing error: {e}")

    def on_error(self, ws, error):
        if not self.shutdown_flag:
            logger.error(f"WebSocket error: {error}")
            self.reconnect()

    def on_close(self, ws, close_status_code, close_msg):
        if not self.shutdown_flag:
            logger.info(f"WebSocket closed (code: {close_status_code}, reason: {close_msg})")
            self.reconnect()

    def on_open(self, ws):
        self.reconnect_attempts = 0
        logger.info("WebSocket connected")
        params = [f"{SYMBOL}@kline_{tf}" for tf in TIMEFRAMES]
        sub_msg = {
            "method": "SUBSCRIBE",
            "params": params,
            "id": int(time.time())
        }
        ws.send(json.dumps(sub_msg))

    def reconnect(self):
        if not self.shutdown_flag and self.reconnect_attempts < self.MAX_RECONNECTS:
            self.reconnect_attempts += 1
            delay = min(2 ** self.reconnect_attempts, 30)  # Exponential backoff
            logger.info(f"Reconnecting attempt {self.reconnect_attempts} in {delay}s...")
            time.sleep(delay)
            self.run()
        elif not self.shutdown_flag:
            logger.error("Max reconnection attempts reached. Exiting.")
            sys.exit(1)

    def run(self):
        stream_url = f"wss://stream.binance.com:9443/stream?streams={'/'.join([f'{SYMBOL}@kline_{tf}' for tf in TIMEFRAMES])}"
        self.ws = websocket.WebSocketApp(stream_url,
                                      on_open=self.on_open,
                                      on_message=self.on_message,
                                      on_error=self.on_error,
                                      on_close=self.on_close)
        
        # Start heartbeat monitor
        import threading
        threading.Thread(target=self.heartbeat_check, daemon=True).start()
        
        self.ws.run_forever(ping_interval=30, ping_timeout=10)

    def heartbeat_check(self):
        while not self.shutdown_flag:
            if time.time() - self.last_message_time > 60:
                logger.warning("No messages for 60s. Reconnecting...")
                self.ws.close()
                break
            time.sleep(10)

# ================= Main Execution =================
def signal_handler(sig, frame):
    logger.info("Graceful shutdown initiated")
    ws_client.shutdown_flag = True
    sys.exit(0)

if __name__ == "__main__":
    ws_client = BinanceWebSocket()
    signal.signal(signal.SIGINT, signal_handler)
    logger.info("Starting BTC/USDT WebSocket listener...")
    try:
        ws_client.run()
    except Exception as e:
        logger.error(f"Fatal error: {e}")
        sys.exit(1)