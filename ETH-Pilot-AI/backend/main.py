"""
ETH Pilot AI - Cloud Backend Engine V3.0
Autonomous Trend, Momentum & Volatility (ATR) Futures Trading System
Engineered for Delta Exchange India (BTCUSD & ETHUSD)
"""

import os
import time
import math
import asyncio
import logging
from typing import Dict, Any, List, Optional
from datetime import datetime, timezone
import httpx
from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import HTMLResponse
from pydantic import BaseModel

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("ETH-Pilot-V3")

app = FastAPI(title="ETH Pilot AI Engine V3.0", version="3.0.0")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

DELTA_API_BASE = "https://api.india.delta.exchange"
DEFAULT_CAPITAL_INR = 100000.0
TAKER_FEE_RATE = 0.0005  # 0.05% taker fee per side

class BotState:
    def __init__(self):
        self.mode = "PAPER"
        self.is_emergency_stopped = False
        self.auto_bot_running = True
        self.active_strategy = "TREND_ATR_MOMENTUM"
        
        self.wallet_balance_inr = DEFAULT_CAPITAL_INR
        self.available_margin_inr = DEFAULT_CAPITAL_INR
        
        self.prices: Dict[str, float] = {"ETHUSD": 0.0, "BTCUSD": 0.0}
        self.price_history: Dict[str, List[float]] = {"ETHUSD": [], "BTCUSD": []}
        self.candles_1m: Dict[str, List[Dict[str, float]]] = {"ETHUSD": [], "BTCUSD": []}
        self.candles_5m: Dict[str, List[Dict[str, float]]] = {"ETHUSD": [], "BTCUSD": []}
        
        self.indicators: Dict[str, Dict[str, Any]] = {
            "ETHUSD": {"ema9": 0.0, "ema21": 0.0, "ema50": 0.0, "rsi": 50.0, "atr": 0.0, "trend": "NEUTRAL", "last_signal": "NONE", "reason": "Initializing"},
            "BTCUSD": {"ema9": 0.0, "ema21": 0.0, "ema50": 0.0, "rsi": 50.0, "atr": 0.0, "trend": "NEUTRAL", "last_signal": "NONE", "reason": "Initializing"},
        }
        
        self.positions: List[Dict[str, Any]] = []
        self.trade_history: List[Dict[str, Any]] = []
        self.logs: List[Dict[str, str]] = []
        
        self.last_trade_time: Dict[str, float] = {"ETHUSD": 0.0, "BTCUSD": 0.0}
        self.cooldown_seconds = 60.0  # 1 min cooldown between trades
        self.server_start_time = time.time()
        self.last_poll_time = 0.0
        self.total_trades_count = 0
        self.winning_trades_count = 0
        self.losing_trades_count = 0

    def add_log(self, level: str, message: str):
        entry = {
            "time": datetime.now(timezone.utc).strftime("%H:%M:%S"),
            "level": level,
            "msg": message
        }
        self.logs.insert(0, entry)
        if len(self.logs) > 50:
            self.logs = self.logs[:50]
        logger.info(f"[{level}] {message}")

state = BotState()

# ==================== QUANTITATIVE INDICATOR CALCULATIONS ====================

def calc_ema(values: List[float], period: int) -> float:
    if not values or len(values) < period:
        return values[-1] if values else 0.0
    multiplier = 2.0 / (period + 1.0)
    ema = sum(values[:period]) / period
    for val in values[period:]:
        ema = (val - ema) * multiplier + ema
    return ema

def calc_rsi(closes: List[float], period: int = 14) -> float:
    if len(closes) < period + 1:
        return 50.0
    gains, losses = [], []
    for i in range(1, len(closes)):
        change = closes[i] - closes[i - 1]
        gains.append(max(0.0, change))
        losses.append(max(0.0, -change))
    
    if len(gains) < period:
        return 50.0
        
    avg_gain = sum(gains[-period:]) / period
    avg_loss = sum(losses[-period:]) / period
    
    if avg_loss == 0.0:
        return 100.0 if avg_gain > 0 else 50.0
    rs = avg_gain / avg_loss
    return 100.0 - (100.0 / (1.0 + rs))

def calc_atr(candles: List[Dict[str, float]], period: int = 14) -> float:
    if len(candles) < period + 1:
        if candles:
            return max(candles[-1]["high"] - candles[-1]["low"], candles[-1]["close"] * 0.005)
        return 10.0
    
    tr_list = []
    for i in range(1, len(candles)):
        h = candles[i]["high"]
        l = candles[i]["low"]
        prev_c = candles[i - 1]["close"]
        tr = max(h - l, abs(h - prev_c), abs(l - prev_c))
        tr_list.append(tr)
    
    if len(tr_list) < period:
        return sum(tr_list) / len(tr_list) if tr_list else 10.0
    return sum(tr_list[-period:]) / period

# ==================== MARKET DATA FETCHER ====================

async def fetch_delta_candles(client: httpx.AsyncClient, symbol: str, resolution: str = "1m", limit: int = 60):
    try:
        end_time = int(time.time())
        step_sec = 60 if resolution == "1m" else 300
        start_time = end_time - (step_sec * limit)
        url = f"{DELTA_API_BASE}/v2/history/candles?symbol={symbol}&resolution={resolution}&start={start_time}&end={end_time}"
        resp = await client.get(url, timeout=5.0)
        if resp.status_code == 200:
            data = resp.json().get("result", [])
            candles = []
            for item in data:
                candles.append({
                    "open": float(item["open"]),
                    "high": float(item["high"]),
                    "low": float(item["low"]),
                    "close": float(item["close"]),
                    "volume": float(item.get("volume", 0.0)),
                    "time": item.get("time", 0)
                })
            candles.sort(key=lambda x: x["time"])
            return candles
    except Exception as e:
        logger.debug(f"Candle fetch error for {symbol} ({resolution}): {e}")
    return []

async def fetch_delta_ticker(client: httpx.AsyncClient, symbol: str) -> Optional[float]:
    try:
        url = f"{DELTA_API_BASE}/v2/tickers/{symbol}"
        resp = await client.get(url, timeout=4.0)
        if resp.status_code == 200:
            data = resp.json()
            mark = data.get("result", {}).get("mark_price")
            if mark:
                return float(mark)
            close = data.get("result", {}).get("close")
            if close:
                return float(close)
    except Exception as e:
        logger.debug(f"Ticker error for {symbol}: {e}")
    return None

# ==================== STRATEGY ANALYSIS & SIGNAL EVALUATION ====================

def evaluate_strategy(symbol: str) -> Dict[str, Any]:
    candles = state.candles_1m.get(symbol, [])
    curr_price = state.prices.get(symbol, 0.0)
    
    if len(candles) < 25 or curr_price <= 0:
        return {"action": "HOLD", "reason": "Building historical candle database..."}
    
    closes = [c["close"] for c in candles]
    closes.append(curr_price)
    
    ema9 = calc_ema(closes, 9)
    ema21 = calc_ema(closes, 21)
    ema50 = calc_ema(closes, 50)
    rsi = calc_rsi(closes, 14)
    atr = calc_atr(candles, 14)
    
    # Store indicator snapshot for UI dashboard
    trend_desc = "BULLISH" if ema9 > ema21 > ema50 else "BEARISH" if ema9 < ema21 < ema50 else "CHOPPY / NEUTRAL"
    state.indicators[symbol] = {
        "ema9": round(ema9, 2),
        "ema21": round(ema21, 2),
        "ema50": round(ema50, 2),
        "rsi": round(rsi, 2),
        "atr": round(atr, 2),
        "trend": trend_desc,
        "last_signal": "NONE",
        "reason": ""
    }
    
    # Check cooldown
    time_since_last = time.time() - state.last_trade_time.get(symbol, 0)
    if time_since_last < state.cooldown_seconds:
        wait_left = int(state.cooldown_seconds - time_since_last)
        reason = f"Post-trade cooldown ({wait_left}s remaining)"
        state.indicators[symbol]["reason"] = reason
        return {"action": "HOLD", "reason": reason}
    
    # Check existing position for this symbol
    has_pos = any(p["symbol"] == symbol for p in state.positions)
    if has_pos:
        reason = f"Position already active on {symbol}. Managing risk."
        state.indicators[symbol]["reason"] = reason
        return {"action": "HOLD", "reason": reason}
    
    # 1. BULLISH ENTRY RULES (LONG):
    # - Fast EMA9 > Medium EMA21
    # - Price > EMA50 (Higher timeframe trend support)
    # - RSI between 48 and 68 (Strong bullish momentum without being overbought)
    # - Minimum ATR to ensure sufficient volatility
    if (ema9 > ema21) and (curr_price > ema50) and (48.0 <= rsi <= 68.0) and (atr > curr_price * 0.0008):
        stop_loss = curr_price - (1.5 * atr)
        take_profit = curr_price + (3.0 * atr)
        reason = f"Bullish Trend (EMA 9>21>50) + Healthy Momentum (RSI {round(rsi,1)})"
        state.indicators[symbol]["last_signal"] = "BUY"
        state.indicators[symbol]["reason"] = reason
        return {
            "action": "BUY",
            "side": "BUY",
            "sl": stop_loss,
            "tp": take_profit,
            "atr": atr,
            "reason": reason
        }
    
    # 2. BEARISH ENTRY RULES (SHORT):
    # - Fast EMA9 < Medium EMA21
    # - Price < EMA50 (Higher timeframe trend resistance)
    # - RSI between 32 and 52 (Strong bearish momentum without being oversold)
    # - Minimum ATR to ensure sufficient volatility
    if (ema9 < ema21) and (curr_price < ema50) and (32.0 <= rsi <= 52.0) and (atr > curr_price * 0.0008):
        stop_loss = curr_price + (1.5 * atr)
        take_profit = curr_price - (3.0 * atr)
        reason = f"Bearish Trend (EMA 9<21<50) + Selling Pressure (RSI {round(rsi,1)})"
        state.indicators[symbol]["last_signal"] = "SELL"
        state.indicators[symbol]["reason"] = reason
        return {
            "action": "SELL",
            "side": "SELL",
            "sl": stop_loss,
            "tp": take_profit,
            "atr": atr,
            "reason": reason
        }
    
    # Neutral state reasoning
    if rsi > 68:
        reason = f"Waiting: Market Overbought (RSI {round(rsi,1)} > 68)"
    elif rsi < 32:
        reason = f"Waiting: Market Oversold (RSI {round(rsi,1)} < 32)"
    elif abs(ema9 - ema21) < (curr_price * 0.0002):
        reason = "Waiting: EMAs Compressed (Market Consolidating)"
    else:
        reason = f"Scanning {trend_desc} Setup (RSI: {round(rsi,1)}, ATR: {round(atr,2)})"
    
    state.indicators[symbol]["reason"] = reason
    return {"action": "HOLD", "reason": reason}

# ==================== POSITION MANAGER & RISK CONTROLS ====================

def execute_signal_trade(symbol: str, signal: Dict[str, Any]):
    price = state.prices.get(symbol, 0.0)
    if price <= 0:
        return
        
    margin_inr = 1500.0  # Safe allocation: ₹1,500 per trade
    leverage = 15.0      # Safe dynamic leverage strictly <= 25x cap
    
    if state.available_margin_inr < margin_inr:
        state.add_log("WARN", f"Insufficient margin (₹{state.available_margin_inr:.2f}) for auto trade")
        return
        
    notional_inr = margin_inr * leverage
    notional_usd = notional_inr / 88.0
    size_contracts = notional_usd / price
    
    entry_fee_inr = notional_inr * TAKER_FEE_RATE
    state.wallet_balance_inr -= entry_fee_inr
    state.available_margin_inr -= margin_inr
    
    pos_id = f"POS-{int(time.time() * 1000) % 1000000}"
    pos = {
        "id": pos_id,
        "symbol": symbol,
        "side": signal["side"],
        "size": round(size_contracts, 6),
        "entry_price": round(price, 2),
        "current_price": round(price, 2),
        "margin": margin_inr,
        "leverage": leverage,
        "notional_inr": notional_inr,
        "stop_loss": round(signal["sl"], 2),
        "take_profit": round(signal["tp"], 2),
        "atr": round(signal.get("atr", 10.0), 2),
        "break_even_set": False,
        "unrealized_pnl_inr": 0.0,
        "pnl_pct": 0.0,
        "open_time": time.time(),
        "reason": signal["reason"]
    }
    
    state.positions.append(pos)
    state.last_trade_time[symbol] = time.time()
    state.add_log("TRADE", f"AUTO {signal['side']} {symbol} @ ${price:.2f} | Margin: ₹{margin_inr} ({int(leverage)}x) | SL: ${signal['sl']:.2f}, TP: ${signal['tp']:.2f}")

def update_and_evaluate_positions():
    closed_indices = []
    
    for idx, pos in enumerate(state.positions):
        sym = pos["symbol"]
        curr_price = state.prices.get(sym, 0.0)
        if curr_price <= 0:
            continue
            
        pos["current_price"] = curr_price
        entry = pos["entry_price"]
        side = pos["side"]
        notional = pos["notional_inr"]
        atr = pos.get("atr", 10.0)
        
        # PnL math
        if side == "BUY":
            price_change_pct = (curr_price - entry) / entry
        else:
            price_change_pct = (entry - curr_price) / entry
            
        unrealized_pnl = notional * price_change_pct
        pos["unrealized_pnl_inr"] = round(unrealized_pnl, 2)
        pos["pnl_pct"] = round(price_change_pct * pos["leverage"] * 100.0, 2)
        
        # 1. Break-Even Trailing: If profit reaches +1.0x ATR, lock Stop Loss to Entry
        if not pos["break_even_set"]:
            if (side == "BUY" and curr_price >= entry + (1.0 * atr)) or \
               (side == "SELL" and curr_price <= entry - (1.0 * atr)):
                pos["stop_loss"] = entry  # Lock to entry
                pos["break_even_set"] = True
                state.add_log("INFO", f"Trailing Stop activated for {pos['id']} ({sym}): SL moved to Breakeven (${entry:.2f})")

        # 2. Check Stop Loss trigger
        hit_sl = False
        if side == "BUY" and curr_price <= pos["stop_loss"]:
            hit_sl = True
        elif side == "SELL" and curr_price >= pos["stop_loss"]:
            hit_sl = True
            
        # 3. Check Take Profit trigger
        hit_tp = False
        if side == "BUY" and curr_price >= pos["take_profit"]:
            hit_tp = True
        elif side == "SELL" and curr_price <= pos["take_profit"]:
            hit_tp = True
            
        if hit_sl or hit_tp:
            exit_reason = "TAKE_PROFIT" if hit_tp else "STOP_LOSS"
            exit_fee = notional * TAKER_FEE_RATE
            realized_pnl = unrealized_pnl - exit_fee
            
            state.wallet_balance_inr += (pos["margin"] + realized_pnl)
            state.available_margin_inr += pos["margin"]
            
            trade_record = {
                "id": pos["id"],
                "symbol": sym,
                "side": side,
                "entry_price": entry,
                "exit_price": curr_price,
                "pnl_inr": round(realized_pnl, 2),
                "pnl_pct": pos["pnl_pct"],
                "reason": f"{exit_reason} Triggered",
                "exit_time": datetime.now(timezone.utc).strftime("%H:%M:%S")
            }
            state.trade_history.insert(0, trade_record)
            state.total_trades_count += 1
            if realized_pnl > 0:
                state.winning_trades_count += 1
            else:
                state.losing_trades_count += 1
                
            state.last_trade_time[sym] = time.time()  # Start cooldown timer
            closed_indices.append(idx)
            
            pnl_tag = f"+₹{realized_pnl:.2f}" if realized_pnl >= 0 else f"-₹{abs(realized_pnl):.2f}"
            state.add_log("CLOSE", f"CLOSED {pos['id']} {sym} {side} @ ${curr_price:.2f} | Reason: {exit_reason} | Result: {pnl_tag}")

    for idx in sorted(closed_indices, reverse=True):
        state.positions.pop(idx)

# ==================== 24/7 BACKGROUND TICKER & STRATEGY LOOP ====================

async def background_trading_loop():
    logger.info("Starting ETH Pilot AI V3.0 Quantitative Engine...")
    symbols = ["ETHUSD", "BTCUSD"]
    
    async with httpx.AsyncClient() as client:
        # Pre-seed historical candles on startup
        for sym in symbols:
            candles = await fetch_delta_candles(client, sym, resolution="1m", limit=50)
            if candles:
                state.candles_1m[sym] = candles
                logger.info(f"Loaded {len(candles)} historical 1m candles for {sym}")
                
        while True:
            try:
                state.last_poll_time = time.time()
                
                # 1. Fetch live mark prices
                for sym in symbols:
                    price = await fetch_delta_ticker(client, sym)
                    if price and price > 0:
                        state.prices[sym] = price
                        
                # 2. Every 20 seconds, refresh historical 1m candles
                if int(time.time()) % 20 < 4:
                    for sym in symbols:
                        c_data = await fetch_delta_candles(client, sym, resolution="1m", limit=50)
                        if c_data:
                            state.candles_1m[sym] = c_data

                # 3. Update existing open positions (SL/TP & Trailing stops)
                update_and_evaluate_positions()

                # 4. If Auto-Bot is active and no emergency halt, scan signals
                if state.auto_bot_running and not state.is_emergency_stopped:
                    for sym in symbols:
                        signal = evaluate_strategy(sym)
                        if signal["action"] in ["BUY", "SELL"]:
                            execute_signal_trade(sym, signal)

            except Exception as e:
                logger.error(f"Error in background trading loop: {e}")

            await asyncio.sleep(3.0)  # Steady 3-second cycle

@app.on_event("startup")
async def startup_event():
    asyncio.create_task(background_trading_loop())

# ==================== REST API ENDPOINTS ====================

@app.get("/health")
def health_check():
    return {
        "status": "HEALTHY",
        "engine_version": "3.0.0",
        "uptime_seconds": int(time.time() - state.server_start_time),
        "auto_bot_running": state.auto_bot_running,
        "active_positions": len(state.positions)
    }

@app.get("/api/state")
def get_system_state():
    total_pnl = sum(p["unrealized_pnl_inr"] for p in state.positions)
    win_rate = (state.winning_trades_count / state.total_trades_count * 100.0) if state.total_trades_count > 0 else 0.0
    return {
        "mode": state.mode,
        "auto_bot_running": state.auto_bot_running,
        "is_emergency_stopped": state.is_emergency_stopped,
        "strategy": state.active_strategy,
        "wallet_balance_inr": round(state.wallet_balance_inr, 2),
        "available_margin_inr": round(state.available_margin_inr, 2),
        "total_unrealized_pnl_inr": round(total_pnl, 2),
        "prices": state.prices,
        "indicators": state.indicators,
        "positions": state.positions,
        "trade_history": state.trade_history[:25],
        "logs": state.logs[:20],
        "stats": {
            "total_trades": state.total_trades_count,
            "wins": state.winning_trades_count,
            "losses": state.losing_trades_count,
            "win_rate_pct": round(win_rate, 1)
        }
    }

class ManualTradeRequest(BaseModel):
    symbol: str
    side: str
    margin_inr: float = 1000.0
    leverage: float = 10.0
    stop_loss_usd: Optional[float] = None
    take_profit_usd: Optional[float] = None

@app.post("/api/trade/manual")
def execute_manual_trade(req: ManualTradeRequest):
    sym = req.symbol.upper()
    if sym not in state.prices or state.prices[sym] <= 0:
        raise HTTPException(status_code=400, detail="Price data not available for symbol")
    
    if req.leverage > 25.0:
        raise HTTPException(status_code=400, detail="Leverage cannot exceed user cap of 25x")
        
    if state.available_margin_inr < req.margin_inr:
        raise HTTPException(status_code=400, detail="Insufficient available margin")

    price = state.prices[sym]
    notional_inr = req.margin_inr * req.leverage
    notional_usd = notional_inr / 88.0
    size_contracts = notional_usd / price

    fee = notional_inr * TAKER_FEE_RATE
    state.wallet_balance_inr -= fee
    state.available_margin_inr -= req.margin_inr

    # Default 1.5% SL and 3.0% TP if not specified
    sl = req.stop_loss_usd if req.stop_loss_usd else (price * 0.985 if req.side.upper() == "BUY" else price * 1.015)
    tp = req.take_profit_usd if req.take_profit_usd else (price * 1.03 if req.side.upper() == "BUY" else price * 0.97)

    pos_id = f"MAN-{int(time.time() * 1000) % 1000000}"
    pos = {
        "id": pos_id,
        "symbol": sym,
        "side": req.side.upper(),
        "size": round(size_contracts, 6),
        "entry_price": round(price, 2),
        "current_price": round(price, 2),
        "margin": req.margin_inr,
        "leverage": req.leverage,
        "notional_inr": notional_inr,
        "stop_loss": round(sl, 2),
        "take_profit": round(tp, 2),
        "atr": round(price * 0.005, 2),
        "break_even_set": False,
        "unrealized_pnl_inr": 0.0,
        "pnl_pct": 0.0,
        "open_time": time.time(),
        "reason": "Direct Manual Execution"
    }
    state.positions.append(pos)
    state.add_log("MANUAL", f"MANUAL {pos['side']} {sym} @ ${price:.2f} | Margin: ₹{req.margin_inr}")
    return {"status": "SUCCESS", "position": pos}

@app.post("/api/positions/close/{pos_id}")
def close_single_position(pos_id: str):
    for idx, pos in enumerate(state.positions):
        if pos["id"] == pos_id:
            curr_price = state.prices.get(pos["symbol"], pos["entry_price"])
            notional = pos["notional_inr"]
            if pos["side"] == "BUY":
                pnl = notional * ((curr_price - pos["entry_price"]) / pos["entry_price"])
            else:
                pnl = notional * ((pos["entry_price"] - curr_price) / pos["entry_price"])
                
            fee = notional * TAKER_FEE_RATE
            net_pnl = pnl - fee
            
            state.wallet_balance_inr += (pos["margin"] + net_pnl)
            state.available_margin_inr += pos["margin"]
            
            record = {
                "id": pos["id"],
                "symbol": pos["symbol"],
                "side": pos["side"],
                "entry_price": pos["entry_price"],
                "exit_price": curr_price,
                "pnl_inr": round(net_pnl, 2),
                "pnl_pct": pos["pnl_pct"],
                "reason": "Manual Close Request",
                "exit_time": datetime.now(timezone.utc).strftime("%H:%M:%S")
            }
            state.trade_history.insert(0, record)
            state.positions.pop(idx)
            state.add_log("CLOSE", f"Manually closed {pos_id} on {pos['symbol']}")
            return {"status": "SUCCESS", "closed_trade": record}
            
    raise HTTPException(status_code=404, detail="Position not found")

@app.post("/api/automation/toggle")
def toggle_automation():
    state.auto_bot_running = not state.auto_bot_running
    state.add_log("AUTO", f"Auto Trading {'ENABLED' if state.auto_bot_running else 'PAUSED'}")
    return {"auto_bot_running": state.auto_bot_running}

@app.post("/api/emergency")
def emergency_flatten():
    state.is_emergency_stopped = True
    state.auto_bot_running = False
    
    for pos in state.positions:
        curr_price = state.prices.get(pos["symbol"], pos["entry_price"])
        notional = pos["notional_inr"]
        pnl = notional * ((curr_price - pos["entry_price"]) / pos["entry_price"] if pos["side"] == "BUY" else (pos["entry_price"] - curr_price) / pos["entry_price"])
        state.wallet_balance_inr += (pos["margin"] + pnl)
        state.available_margin_inr += pos["margin"]
        state.trade_history.insert(0, {
            "id": pos["id"],
            "symbol": pos["symbol"],
            "side": pos["side"],
            "entry_price": pos["entry_price"],
            "exit_price": curr_price,
            "pnl_inr": round(pnl, 2),
            "pnl_pct": 0.0,
            "reason": "EMERGENCY FLATTEN",
            "exit_time": datetime.now(timezone.utc).strftime("%H:%M:%S")
        })
    state.positions.clear()
    state.add_log("WARN", "EMERGENCY FLATTEN: All positions closed and bot halted.")
    return {"status": "EMERGENCY_TRIGGERED"}

@app.post("/api/emergency/reset")
def reset_emergency():
    state.is_emergency_stopped = False
    state.auto_bot_running = True
    state.wallet_balance_inr = DEFAULT_CAPITAL_INR
    state.available_margin_inr = DEFAULT_CAPITAL_INR
    state.trade_history.clear()
    state.total_trades_count = 0
    state.winning_trades_count = 0
    state.losing_trades_count = 0
    state.add_log("INFO", "System Reset: Balance restored to ₹100,000")
    return {"status": "SYSTEM_RESET_OK"}

# ==================== LIVE MOBILE DASHBOARD (HTML / GET /) ====================

@app.get("/", response_class=HTMLResponse)
def live_web_dashboard():
    return """
    <!DOCTYPE html>
    <html lang="en">
    <head>
      <meta charset="UTF-8">
      <meta name="viewport" content="width=device-width, initial-scale=1.0">
      <title>ETH Pilot AI - Quantitative Terminal V3.0</title>
      <style>
        :root { --bg: #0b0e14; --card: #151a24; --border: #232b3b; --accent: #38bdf8; --green: #22c55e; --red: #ef4444; --text: #f1f5f9; --sub: #94a3b8; }
        body { margin: 0; font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif; background: var(--bg); color: var(--text); padding: 12px; }
        .hdr { display: flex; justify-content: space-between; align-items: center; border-bottom: 1px solid var(--border); padding-bottom: 10px; margin-bottom: 12px; }
        .badge { background: #0284c7; color: #fff; padding: 4px 8px; border-radius: 6px; font-size: 11px; font-weight: bold; }
        .grid { display: grid; grid-template-columns: 1fr 1fr; gap: 10px; margin-bottom: 12px; }
        .card { background: var(--card); border: 1px solid var(--border); border-radius: 8px; padding: 12px; }
        .val { font-size: 18px; font-weight: bold; color: var(--accent); margin-top: 4px; }
        .pnl-pos { color: var(--green); } .pnl-neg { color: var(--red); }
        .btn { padding: 8px 12px; border: none; border-radius: 6px; font-weight: bold; cursor: pointer; color: white; width: 100%; margin-top: 6px; font-size: 12px; }
        .btn-green { background: #16a34a; } .btn-red { background: #dc2626; } .btn-blue { background: #0284c7; }
        table { width: 100%; border-collapse: collapse; font-size: 12px; margin-top: 8px; }
        th, td { padding: 6px; text-align: left; border-bottom: 1px solid var(--border); }
        .log-box { font-family: monospace; font-size: 11px; max-height: 120px; overflow-y: auto; background: #06080c; padding: 8px; border-radius: 6px; border: 1px solid var(--border); }
        .tag-buy { color: var(--green); font-weight: bold; }
        .tag-sell { color: var(--red); font-weight: bold; }
      </style>
      <script>
        async function fetchState() {
          try {
            const res = await fetch('/api/state');
            const data = await res.json();
            
            document.getElementById('eth_price').innerText = '$' + (data.prices.ETHUSD || 0).toFixed(2);
            document.getElementById('btc_price').innerText = '$' + (data.prices.BTCUSD || 0).toFixed(2);
            document.getElementById('wallet').innerText = '₹' + data.wallet_balance_inr.toLocaleString('en-IN', {minimumFractionDigits: 2});
            
            // Indicators
            const ethI = data.indicators.ETHUSD || {};
            const btcI = data.indicators.BTCUSD || {};
            document.getElementById('eth_reason').innerText = ethI.reason || 'Scanning...';
            document.getElementById('btc_reason').innerText = btcI.reason || 'Scanning...';
            document.getElementById('eth_metrics').innerText = `RSI: ${ethI.rsi || 50} | Trend: ${ethI.trend || 'N/A'}`;
            document.getElementById('btc_metrics').innerText = `RSI: ${btcI.rsi || 50} | Trend: ${btcI.trend || 'N/A'}`;

            // Win Rate
            document.getElementById('stats').innerText = `Trades: ${data.stats.total_trades} | Win Rate: ${data.stats.win_rate_pct}% (W: ${data.stats.wins} / L: ${data.stats.losses})`;

            // Bot toggle button
            const btnToggle = document.getElementById('btn_toggle');
            if (data.auto_bot_running) {
              btnToggle.innerText = 'AUTO TRADING: ACTIVE';
              btnToggle.className = 'btn btn-green';
            } else {
              btnToggle.innerText = 'AUTO TRADING: PAUSED';
              btnToggle.className = 'btn btn-red';
            }

            // Positions
            const posBody = document.getElementById('pos_body');
            posBody.innerHTML = '';
            if (data.positions.length === 0) {
              posBody.innerHTML = '<tr><td colspan="5" style="color:var(--sub); text-align:center;">No active positions. Scanning quantitative signals...</td></tr>';
            } else {
              data.positions.forEach(p => {
                const pnlClass = p.unrealized_pnl_inr >= 0 ? 'pnl-pos' : 'pnl-neg';
                const sideClass = p.side === 'BUY' ? 'tag-buy' : 'tag-sell';
                posBody.innerHTML += `<tr>
                  <td><b>${p.symbol}</b> <span class="${sideClass}">${p.side}</span></td>
                  <td>$${p.entry_price}</td>
                  <td>$${p.current_price}</td>
                  <td class="${pnlClass}">₹${p.unrealized_pnl_inr} (${p.pnl_pct}%)</td>
                  <td><button class="btn btn-red" style="padding:2px 6px; width:auto; font-size:10px;" onclick="closePos('${p.id}')">Close</button></td>
                </tr>`;
              });
            }

            // History
            const histBody = document.getElementById('hist_body');
            histBody.innerHTML = '';
            data.trade_history.slice(0, 6).forEach(h => {
              const pnlClass = h.pnl_inr >= 0 ? 'pnl-pos' : 'pnl-neg';
              histBody.innerHTML += `<tr>
                <td>${h.exit_time}</td>
                <td>${h.symbol} ${h.side}</td>
                <td class="${pnlClass}">₹${h.pnl_inr}</td>
                <td><small>${h.reason}</small></td>
              </tr>`;
            });

            // Logs
            const logBox = document.getElementById('log_box');
            logBox.innerHTML = data.logs.slice(0, 10).map(l => `<div><span style="color:var(--sub)">[${l.time}]</span> <b>[${l.level}]</b> ${l.msg}</div>`).join('');

          } catch (e) { console.error(e); }
        }

        async function toggleAuto() { await fetch('/api/automation/toggle', {method: 'POST'}); fetchState(); }
        async function closePos(id) { await fetch('/api/positions/close/' + id, {method: 'POST'}); fetchState(); }
        async function emergencyHalt() { if(confirm('EMERGENCY: Close all positions and stop bot?')) { await fetch('/api/emergency', {method: 'POST'}); fetchState(); } }
        async function resetSystem() { if(confirm('Reset paper wallet to ₹100,000?')) { await fetch('/api/emergency/reset', {method: 'POST'}); fetchState(); } }

        setInterval(fetchState, 3000);
        window.onload = fetchState;
      </script>
    </head>
    <body>
      <div class="hdr">
        <div>
          <h2 style="margin:0; font-size:18px;">ETH Pilot AI <span class="badge">V3.0 QUANT</span></h2>
          <div id="stats" style="font-size:11px; color:var(--sub); margin-top:3px;">Trades: 0 | Win Rate: 0%</div>
        </div>
        <div style="text-align:right;">
          <div style="font-size:11px; color:var(--sub)">Equity (INR)</div>
          <div id="wallet" class="val" style="font-size:16px;">₹100,000.00</div>
        </div>
      </div>

      <div class="grid">
        <div class="card">
          <div style="display:flex; justify-content:space-between;">
            <b style="color:var(--accent)">ETH/USD</b>
            <span id="eth_price" style="font-weight:bold;">$0.00</span>
          </div>
          <div id="eth_metrics" style="font-size:11px; color:var(--sub); margin-top:4px;">RSI: -- | Trend: --</div>
          <div id="eth_reason" style="font-size:10px; color:#fde047; margin-top:4px;">Scanning...</div>
        </div>
        <div class="card">
          <div style="display:flex; justify-content:space-between;">
            <b style="color:var(--accent)">BTC/USD</b>
            <span id="btc_price" style="font-weight:bold;">$0.00</span>
          </div>
          <div id="btc_metrics" style="font-size:11px; color:var(--sub); margin-top:4px;">RSI: -- | Trend: --</div>
          <div id="btc_reason" style="font-size:10px; color:#fde047; margin-top:4px;">Scanning...</div>
        </div>
      </div>

      <div class="card" style="margin-bottom:12px;">
        <div style="display:flex; justify-content:space-between; align-items:center;">
          <b style="font-size:13px;">Active Positions</b>
          <button id="btn_toggle" class="btn btn-green" style="width:auto; padding:4px 10px; font-size:11px;" onclick="toggleAuto()">AUTO TRADING</button>
        </div>
        <table>
          <thead>
            <tr style="color:var(--sub);">
              <th>Contract</th><th>Entry</th><th>Mark</th><th>PnL (INR)</th><th>Action</th>
            </tr>
          </thead>
          <tbody id="pos_body"></tbody>
        </table>
      </div>

      <div class="card" style="margin-bottom:12px;">
        <b style="font-size:13px;">Recent Trade History</b>
        <table>
          <thead>
            <tr style="color:var(--sub);">
              <th>Time</th><th>Market</th><th>PnL</th><th>Reason</th>
            </tr>
          </thead>
          <tbody id="hist_body"></tbody>
        </table>
      </div>

      <div class="card" style="margin-bottom:12px;">
        <b style="font-size:13px;">Engine Activity Log</b>
        <div id="log_box" class="log-box" style="margin-top:6px;"></div>
      </div>

      <div class="grid">
        <button class="btn btn-red" onclick="emergencyHalt()">EMERGENCY HALT</button>
        <button class="btn btn-blue" onclick="resetSystem()">RESET WALLET (₹100k)</button>
      </div>
    </body>
    </html>
    """
