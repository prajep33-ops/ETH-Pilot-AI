import asyncio
import os
import time
import math
from datetime import datetime, timezone
from typing import Dict, List, Optional
from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
import httpx
from pydantic import BaseModel

app = FastAPI(
    title="ETH Pilot AI 5s Rapid Scalp Engine",
    description="24/7 Rapid 5-Second Paper Trading Trial Engine",
    version="2.3.5"
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

DELTA_BASE_URL = "https://api.india.delta.exchange"

class Bar5s:
    def __init__(self, t: int, o: float, h: float, l: float, c: float):
        self.t = t
        self.o = o
        self.h = h
        self.l = l
        self.c = c

class MarketState:
    def __init__(self, symbol: str):
        self.symbol = symbol
        self.bid: float = 0.0
        self.ask: float = 0.0
        self.price: float = 0.0
        self.latency_ms: int = 0
        self.last_updated: float = 0.0
        self.is_healthy: bool = False
        self.bars: List[Bar5s] = []
        self.current_bar: Optional[Bar5s] = None
        self.last_bar_bucket: int = 0

class Position(BaseModel):
    id: str
    symbol: str
    side: str  # "LONG" or "SHORT"
    entry_price: float
    margin: float
    leverage: int
    notional: float
    stop_loss: float
    take_profit: float
    mode: str
    opened_at: str
    open_timestamp: float

class ServerState:
    def __init__(self):
        self.start_time = time.time()
        self.markets: Dict[str, MarketState] = {
            "ETHUSD": MarketState("ETHUSD"),
            "BTCUSD": MarketState("BTCUSD")
        }
        self.account_mode: str = "PAPER"
        self.paper_balance: float = 100000.0  # ₹1,00,000 INR
        self.allocation_percent: float = 10.0  # 10%
        self.max_leverage: int = 25  # Max 25x
        self.auto_bot_running: bool = False
        self.emergency_locked: bool = False
        self.positions: List[Position] = []
        self.trade_history: List[Dict] = []
        self.last_5s_log: str = "WARMING_UP"

state = ServerState()

class ManualOrderRequest(BaseModel):
    symbol: str
    side: str
    margin_amount: float
    leverage: int
    stop_loss: Optional[float] = None
    take_profit: Optional[float] = None

@app.on_event("startup")
async def startup_event():
    asyncio.create_task(market_monitoring_loop())
    asyncio.create_task(rapid_5s_engine_loop())

async def fetch_ticker(client: httpx.AsyncClient, symbol: str):
    start = time.perf_counter()
    try:
        url = f"{DELTA_BASE_URL}/v2/tickers/{symbol}"
        resp = await client.get(url, timeout=3.5)
        elapsed_ms = int((time.perf_counter() - start) * 1000)
        if resp.status_code == 200:
            data = resp.json()
            if data.get("success"):
                quotes = data["result"]["quotes"]
                bid = float(quotes["best_bid"])
                ask = float(quotes["best_ask"])
                m = state.markets[symbol]
                m.bid = bid
                m.ask = ask
                m.price = round((bid + ask) / 2, 2)
                m.latency_ms = elapsed_ms
                m.last_updated = time.time()
                m.is_healthy = True

                # Form 5-second synthetic bar
                now_sec = int(time.time())
                bucket = (now_sec // 5) * 5

                if m.current_bar is None or m.last_bar_bucket != bucket:
                    if m.current_bar is not None:
                        m.bars.append(m.current_bar)
                        if len(m.bars) > 40:  # Keep last 40 bars (200s)
                            m.bars.pop(0)
                    m.current_bar = Bar5s(bucket, m.price, m.price, m.price, m.price)
                    m.last_bar_bucket = bucket
                else:
                    m.current_bar.h = max(m.current_bar.h, m.price)
                    m.current_bar.l = min(m.current_bar.l, m.price)
                    m.current_bar.c = m.price
                return
    except Exception:
        pass
    state.markets[symbol].is_healthy = False

async def market_monitoring_loop():
    """Polls Delta prices every 1.2s to build accurate 5s bars and monitor SL/TP."""
    async with httpx.AsyncClient() as client:
        while True:
            try:
                await asyncio.gather(
                    fetch_ticker(client, "ETHUSD"),
                    fetch_ticker(client, "BTCUSD")
                )
                check_open_positions()
            except Exception as e:
                print(f"[Ticker Error] {e}")
            await asyncio.sleep(1.2)

def check_open_positions():
    """Evaluates micro-scalp Stop Loss, Take Profit, and max hold time."""
    if not state.positions:
        return

    remaining = []
    now = time.time()
    for pos in state.positions:
        m = state.markets.get(pos.symbol)
        if not m or not m.is_healthy:
            remaining.append(pos)
            continue

        curr_p = m.bid if pos.side == "LONG" else m.ask
        closed = False
        reason = ""

        # Check Stop Loss
        if pos.side == "LONG" and curr_p <= pos.stop_loss:
            closed = True
            reason = "Stop Loss Hit (5s Scalp)"
        elif pos.side == "SHORT" and curr_p >= pos.stop_loss:
            closed = True
            reason = "Stop Loss Hit (5s Scalp)"

        # Check Take Profit
        if not closed:
            if pos.side == "LONG" and curr_p >= pos.take_profit:
                closed = True
                reason = "Take Profit Hit (5s Scalp)"
            elif pos.side == "SHORT" and curr_p <= pos.take_profit:
                closed = True
                reason = "Take Profit Hit (5s Scalp)"

        # Rapid Scalp Time Exit: 60s max hold to recycle capital quickly
        if not closed and (now - pos.open_timestamp) > 60:
            closed = True
            reason = "60s Scalp Timeout Exit"

        if closed:
            pnl_pct = (curr_p - pos.entry_price) / pos.entry_price if pos.side == "LONG" else (pos.entry_price - curr_p) / pos.entry_price
            gross = pos.notional * pnl_pct
            fee = pos.notional * 0.0010  # 0.10% fee
            net_pnl = gross - fee

            state.paper_balance += (pos.margin + net_pnl)
            state.trade_history.insert(0, {
                "id": pos.id,
                "symbol": pos.symbol,
                "side": pos.side,
                "entry_price": pos.entry_price,
                "exit_price": curr_p,
                "leverage": pos.leverage,
                "margin": pos.margin,
                "net_pnl": round(net_pnl, 2),
                "reason": reason,
                "mode": pos.mode,
                "closed_at": datetime.now(timezone.utc).strftime("%H:%M:%S UTC")
            })
        else:
            remaining.append(pos)

    state.positions = remaining

async def rapid_5s_engine_loop():
    """Evaluates 5-second momentum strategy every 5 seconds."""
    while True:
        try:
            await asyncio.sleep(5.0)
            if not state.auto_bot_running or state.emergency_locked:
                state.last_5s_log = "AUTO_PAUSED"
                continue

            # In this trial, maintain up to 1 position at a time
            if len(state.positions) >= 1:
                state.last_5s_log = f"TRADE_IN_PROGRESS ({state.positions[0].symbol})"
                continue

            # Target ETHUSD first (faster micro moves), then BTCUSD
            for sym in ["ETHUSD", "BTCUSD"]:
                m = 
