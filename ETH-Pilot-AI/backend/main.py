import asyncio
import os
import time
from datetime import datetime, timezone
from typing import Dict, List, Optional
from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
import httpx
from pydantic import BaseModel

app = FastAPI(
    title="ETH Pilot AI Cloud Engine",
    description="24/7 Autonomous Market Monitor & Execution Backend",
    version="2.1.0"
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

DELTA_BASE_URL = "https://api.india.delta.exchange"

class MarketState:
    def __init__(self, symbol: str):
        self.symbol = symbol
        self.bid: float = 0.0
        self.ask: float = 0.0
        self.price: float = 0.0
        self.latency_ms: int = 0
        self.last_updated: float = 0.0
        self.is_healthy: bool = False

class PositionState(BaseModel):
    id: str
    symbol: str
    side: str  # "LONG" or "SHORT"
    entry_price: float
    margin: float
    leverage: int
    notional: float
    stop_loss: Optional[float] = None
    take_profit: Optional[float] = None
    mode: str  # "MANUAL", "AI_ASSIST", "FULL_AUTO"
    opened_at: str

class ServerState:
    def __init__(self):
        self.start_time = time.time()
        self.markets: Dict[str, MarketState] = {
            "BTCUSD": MarketState("BTCUSD"),
            "ETHUSD": MarketState("ETHUSD")
        }
        self.account_mode: str = "PAPER"
        self.paper_balance: float = 100000.0  # ₹1,00,000 INR
        self.allocation_percent: float = 10.0  # 10% default
        self.max_leverage: int = 25  # Max 25x
        self.auto_bot_running: bool = False
        self.emergency_locked: bool = False
        self.positions: List[PositionState] = []
        self.trade_history: List[Dict] = []
        self.cycle_count: int = 0

state = ServerState()

class ManualOrderRequest(BaseModel):
    symbol: str  # "BTCUSD" or "ETHUSD"
    side: str    # "BUY" or "SELL"
    margin_amount: float
    leverage: int
    stop_loss: Optional[float] = None
    take_profit: Optional[float] = None

class RiskSettingsRequest(BaseModel):
    allocation_percent: float
    max_leverage: int

@app.on_event("startup")
async def startup_event():
    asyncio.create_task(market_monitoring_loop())

async def fetch_ticker(client: httpx.AsyncClient, symbol: str):
    start = time.perf_counter()
    try:
        url = f"{DELTA_BASE_URL}/v2/tickers/{symbol}"
        resp = await client.get(url, timeout=5.0)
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
                return
    except Exception:
        pass
    state.markets[symbol].is_healthy = False

async def market_monitoring_loop():
    """Runs 24/7 on the cloud server regardless of phone status."""
    async with httpx.AsyncClient() as client:
        while True:
            try:
                state.cycle_count += 1
                await asyncio.gather(
                    fetch_ticker(client, "BTCUSD"),
                    fetch_ticker(client, "ETHUSD")
                )
                check_open_positions()
            except Exception as e:
                print(f"[Loop Error] {e}")
            await asyncio.sleep(2.0)

def check_open_positions():
    """Evaluates stop-loss and take-profit for active paper positions."""
    if not state.positions:
        return

    remaining_positions = []
    for pos in state.positions:
        m = state.markets.get(pos.symbol)
        if not m or not m.is_healthy:
            remaining_positions.append(pos)
            continue

        curr_price = m.bid if pos.side == "LONG" else m.ask
        closed = False
        reason = ""

        # Check Stop Loss
        if pos.stop_loss:
            if pos.side == "LONG" and curr_price <= pos.stop_loss:
                closed = True
                reason = "Stop Loss Hit"
            elif pos.side == "SHORT" and curr_price >= pos.stop_loss:
                closed = True
                reason = "Stop Loss Hit"

        # Check Take Profit
        if not closed and pos.take_profit:
            if pos.side == "LONG" and curr_price >= pos.take_profit:
                closed = True
                reason = "Take Profit Hit"
            elif pos.side == "SHORT" and curr_price <= pos.take_profit:
                closed = True
                reason = "Take Profit Hit"

        if closed:
            # PnL formula
            pnl_pct = (curr_price - pos.entry_price) / pos.entry_price if pos.side == "LONG" else (pos.entry_price - curr_price) / pos.entry_price
            gross_pnl = pos.notional * pnl_pct
            fee = pos.notional * 0.0014  # 0.14% round-trip fee
            net_pnl = gross_pnl - fee
            state.paper_balance += (pos.margin + net_pnl)

            state.trade_history.insert(0, {
                "id": pos.id,
                "symbol": pos.symbol,
                "side": pos.side,
                "entry_price": pos.entry_price,
                "exit_price": curr_price,
                "leverage": pos.leverage,
                "margin": pos.margin,
                "net_pnl": round(net_pnl, 2),
                "reason": reason,
                "mode": pos.mode,
                "closed_at": datetime.now(timezone.utc).strftime("%H:%M:%S UTC")
            })
        else:
            remaining_positions.append(pos)

    state.positions = remaining_positions

@app.get("/")
def root():
    return {
        "app": "ETH Pilot AI Backend",
        "status": "RUNNING_24_7",
        "uptime_seconds": int(time.time() - state.start_time),
        "cycles": state.cycle_count
    }

@app.get("/health")
def health_check():
    now = time.time()
    btc = state.markets["BTCUSD"]
    eth = state.markets["ETHUSD"]
    return {
        "server_status": "ONLINE",
        "server_utc_time": datetime.now(timezone.utc).isoformat(),
        "uptime_seconds": int(now - state.start_time),
        "internet_connected": True,
        "delta_connection": {
            "BTCUSD": {
                "price": btc.price,
                "bid": btc.bid,
                "ask": btc.ask,
                "latency_ms": btc.latency_ms,
                "age_seconds": round(now - btc.last_updated, 1) if btc.last_updated else None,
                "healthy": btc.is_healthy
            },
            "ETHUSD": {
                "price": eth.price,
                "bid": eth.bid,
                "ask": eth.ask,
                "latency_ms": eth.latency_ms,
                "age_seconds": round(now - eth.last_updated, 1) if eth.last_updated else None,
                "healthy": eth.is_healthy
            }
        },
        "paper_balance_inr": round(state.paper_balance, 2),
        "active_positions_count": len(state.positions),
        "auto_bot_running": state.auto_bot_running,
        "emergency_locked": state.emergency_locked
    }

@app.get("/api/state")
def get_full_state():
    return {
        "account_mode": state.account_mode,
        "paper_balance": round(state.paper_balance, 2),
        "allocation_percent": state.allocation_percent,
        "allocated_capital": round(state.paper_balance * (state.allocation_percent / 100.0), 2),
        "max_leverage": state.max_leverage,
        "auto_bot_running": state.auto_bot_running,
        "emergency_locked": state.emergency_locked,
        "markets": {
            s: {
                "symbol": m.symbol,
                "price": m.price,
                "bid": m.bid,
                "ask": m.ask,
                "latency_ms": m.latency_ms,
                "is_healthy": m.is_healthy
            }
            for s, m in state.markets.items()
        },
        "positions": [p.dict() for p in state.positions],
        "trade_history": state.trade_history[:20]
    }

@app.post("/api/trade/manual")
def execute_manual_trade(req: ManualOrderRequest):
    """
    Direct, unhindered manual BUY/SELL execution.
    No AI score required. No EMA crossover required.
    Runs whenever you want to place a trade.
    """
    if state.emergency_locked:
        raise HTTPException(status_code=400, detail="Emergency Stop active. Trading locked.")

    if req.symbol not in state.markets:
        raise HTTPException(status_code=400, detail="Invalid symbol. Use BTCUSD or ETHUSD.")

    market = state.markets[req.symbol]
    if not market.is_healthy or market.price <= 0:
        raise HTTPException(status_code=503, detail="Market data unavailable. Please wait.")

    if req.leverage < 1 or req.leverage > 25:
        raise HTTPException(status_code=400, detail="Leverage must be between 1x and 25x.")

    if req.margin_amount <= 0 or req.margin_amount > state.paper_balance:
        raise HTTPException(status_code=400, detail="Insufficient paper margin available.")

    entry_price = market.ask if req.side == "BUY" else market.bid
    side_label = "LONG" if req.side == "BUY" else "SHORT"
    notional = req.margin_amount * req.leverage

    order_id = f"MAN-{int(time.time()*1000)}"
    new_pos = PositionState(
        id=order_id,
        symbol=req.symbol,
        side=side_label,
        entry_price=entry_price,
        margin=req.margin_amount,
        leverage=req.leverage,
        notional=notional,
        stop_loss=req.stop_loss,
        take_profit=req.take_profit,
        mode="MANUAL",
        opened_at=datetime.now(timezone.utc).strftime("%H:%M:%S UTC")
    )

    state.paper_balance -= req.margin_amount
    state.positions.append(new_pos)

    return {
        "status": "FILLED",
        "order_id": order_id,
        "symbol": req.symbol,
        "side": side_label,
        "entry_price": entry_price,
        "margin": req.margin_amount,
        "leverage": req.leverage,
        "notional": notional,
        "remaining_balance": round(state.paper_balance, 2)
    }

@app.post("/api/positions/close/{pos_id}")
def close_position(pos_id: str):
    """Closes an open position immediately at current market price."""
    for i, pos in enumerate(state.positions):
        if pos.id == pos_id:
            m = state.markets[pos.symbol]
            curr_price = m.bid if pos.side == "LONG" else m.ask
            pnl_pct = (curr_price - pos.entry_price) / pos.entry_price if pos.side == "LONG" else (pos.entry_price - curr_price) / pos.entry_price
            gross_pnl = pos.notional * pnl_pct
            fee = pos.notional * 0.0014
            net_pnl = gross_pnl - fee

            state.paper_balance += (pos.margin + net_pnl)
            closed_pos = state.positions.pop(i)

            record = {
                "id": closed_pos.id,
                "symbol": closed_pos.symbol,
                "side": closed_pos.side,
                "entry_price": closed_pos.entry_price,
                "exit_price": curr_price,
                "leverage": closed_pos.leverage,
                "margin": closed_pos.margin,
                "net_pnl": round(net_pnl, 2),
                "reason": "Manual Close",
                "mode": closed_pos.mode,
                "closed_at": datetime.now(timezone.utc).strftime("%H:%M:%S UTC")
            }
            state.trade_history.insert(0, record)
            return {"status": "CLOSED", "trade": record}

    raise HTTPException(status_code=404, detail="Position not found")

@app.post("/api/automation/toggle")
def toggle_auto_bot():
    if state.emergency_locked:
        raise HTTPException(status_code=400, detail="Cannot start: Emergency stop is active.")
    state.auto_bot_running = not state.auto_bot_running
    return {"auto_bot_running": state.auto_bot_running}

@app.post("/api/emergency")
def emergency_stop():
    """Cancels all active positions, locks new entries."""
    state.emergency_locked = True
    state.auto_bot_running = False

    # Close all positions immediately
    closed_count = 0
    while state.positions:
        pos = state.positions.pop(0)
        m = state.markets[pos.symbol]
        curr_price = m.bid if pos.side == "LONG" else m.ask
        state.paper_balance += pos.margin
        closed_count += 1

    return {
        "status": "EMERGENCY_STOP_EXECUTED",
        "positions_flattened": closed_count,
        "trading_locked": True
    }

@app.post("/api/emergency/reset")
def reset_emergency():
    state.emergency_locked = False
    return {"emergency_locked": False, "status": "READY"}
