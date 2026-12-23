import asyncio
import os
import time
from datetime import datetime, timezone
from typing import Dict, List, Optional
from fastapi import FastAPI, HTTPException
from fastapi.responses import HTMLResponse
from fastapi.middleware.cors import CORSMiddleware
import httpx
from pydantic import BaseModel

app = FastAPI(
    title="ETH Pilot AI Active Execution Engine",
    description="24/7 Live Paper Execution & Test Engine",
    version="2.4.0"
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
        self.price_history: List[float] = []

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
        self.allocation_percent: float = 10.0
        self.max_leverage: int = 25  # Max 25x
        # AUTO BOT STARTS AS TRUE SO IT RUNS IMMEDIATELY ON DEPLOY
        self.auto_bot_running: bool = True
        self.emergency_locked: bool = False
        self.positions: List[Position] = []
        self.trade_history: List[Dict] = []
        self.engine_status: str = "STARTING_ACTIVE_TRIAL"
        self.total_trades_count: int = 0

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
    asyncio.create_task(price_polling_loop())
    asyncio.create_task(autonomous_execution_loop())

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

                m.price_history.append(m.price)
                if len(m.price_history) > 30:
                    m.price_history.pop(0)
                return
    except Exception:
        pass
    state.markets[symbol].is_healthy = False

async def price_polling_loop():
    """Polls live Delta India prices every 1.5 seconds and monitors open positions."""
    async with httpx.AsyncClient() as client:
        while True:
            try:
                await asyncio.gather(
                    fetch_ticker(client, "ETHUSD"),
                    fetch_ticker(client, "BTCUSD")
                )
                check_and_manage_positions()
            except Exception as e:
                print(f"[Polling Error] {e}")
            await asyncio.sleep(1.5)

def check_and_manage_positions():
    """Monitors live positions against live Delta prices with SL, TP, and Max-Hold Time."""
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
            reason = "Stop Loss Hit"
        elif pos.side == "SHORT" and curr_p >= pos.stop_loss:
            closed = True
            reason = "Stop Loss Hit"

        # Check Take Profit
        if not closed:
            if pos.side == "LONG" and curr_p >= pos.take_profit:
                closed = True
                reason = "Take Profit Hit (Target)"
            elif pos.side == "SHORT" and curr_p <= pos.take_profit:
                closed = True
                reason = "Take Profit Hit (Target)"

        # Rapid Trial Auto-Exit: Close after 45 seconds to rotate capital and show completed trades
        if not closed and (now - pos.open_timestamp) > 45:
            closed = True
            reason = "Trial Cycle Complete (45s)"

        if closed:
            pnl_pct = (curr_p - pos.entry_price) / pos.entry_price if pos.side == "LONG" else (pos.entry_price - curr_p) / pos.entry_price
            gross = pos.notional * pnl_pct
            fee = pos.notional * 0.0010  # 0.10% simulated fee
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
            state.engine_status = f"CLOSED {pos.symbol} {pos.side} ({round(net_pnl, 2)} INR)"
        else:
            remaining.append(pos)

    state.positions = remaining

async def autonomous_execution_loop():
    """Autonomous Engine: Opens a live paper trade whenever no trade is currently open."""
    while True:
        try:
            await asyncio.sleep(4.0)

            if not state.auto_bot_running or state.emergency_locked:
                state.engine_status = "AUTO_PAUSED"
                continue

            # Keep 1 active position running at a time
            if len(state.positions) >= 1:
                p = state.positions[0]
                elapsed = int(time.time() - p.open_timestamp)
                state.engine_status = f"MANAGING {p.symbol} {p.side} ({elapsed}s active)"
                continue

            # Alternate between ETHUSD and BTCUSD
            target_symbol = "ETHUSD" if (state.total_trades_count % 2 == 0) else "BTCUSD"
            m = state.markets[target_symbol]

            if not m.is_healthy or m.price <= 0:
                state.engine_status = f"WAITING_FOR_DELTA_FEED ({target_symbol})"
                continue

            # Micro-direction: Check price direction from history
            if len(m.price_history) >= 2 and m.price_history[-1] < m.price_history[-2]:
                side = "SHORT"
            else:
                side = "LONG"

            entry = m.ask if side == "LONG" else m.bid
            margin = 1000.0  # ₹1,000 margin
            leverage = 20    # 20x Auto Leverage (within your 25x max)
            notional = margin * leverage

            # Micro-scalp limits: Stop Loss = 0.15%, Take Profit = 0.30%
            sl_dist = entry * 0.0015
            tp_dist = entry * 0.0030

            sl = (entry - sl_dist) if side == "LONG" else (entry + sl_dist)
            tp = (entry + tp_dist) if side == "LONG" else (entry - tp_dist)

            order_id = f"AUTO-{int(time.time()*1000)}"
            new_pos = Position(
                id=order_id,
                symbol=target_symbol,
                side=side,
                entry_price=entry,
                margin=margin,
                leverage=leverage,
                notional=notional,
                stop_loss=round(sl, 2),
                take_profit=round(tp, 2),
                mode="FULL_AUTO",
                opened_at=datetime.now(timezone.utc).strftime("%H:%M:%S UTC"),
                open_timestamp=time.time()
            )

            state.paper_balance -= margin
            state.positions.append(new_pos)
            state.total_trades_count += 1
            state.engine_status = f"OPENED {target_symbol} {side} ({leverage}x @ ${entry})"
        except Exception as e:
            state.engine_status = f"ENGINE_ERROR: {e}"

# --- Endpoints for App & Direct Browser Testing ---

@app.get("/", response_class=HTMLResponse)
def live_browser_dashboard():
    """A direct web interface you can view in your phone Chrome browser right now."""
    pos_html = ""
    if state.positions:
        for p in state.positions:
            pos_html += f"""
            <div style="background:#132238; padding:12px; border-radius:8px; margin-top:8px;">
                <b style="color:{'#00d6a0' if p.side == 'LONG' else '#ff5577'}; font-size:16px;">
                    {p.symbol} {p.side} ({p.leverage}x)
                </b><br>
                <span>Entry: ${p.entry_price} | Margin: ₹{p.margin}</span><br>
                <span style="color:#ffb337;">SL: ${p.stop_loss} | TP: ${p.take_profit}</span>
            </div>
            """
    else:
        pos_html = "<p style='color:#778899;'>No positions currently open. Next trade opening in seconds...</p>"

    history_html = ""
    if state.trade_history:
        for h in state.trade_history[:8]:
            pnl_color = "#00d6a0" if h['net_pnl'] >= 0 else "#ff5577"
            history_html += f"""
            <div style="display:flex; justify-content:space-between; padding:6px 0; border-bottom:1px solid #1f2d42;">
                <span>{h['symbol']} {h['side']} ({h['reason']})</span>
                <b style="color:{pnl_color};">₹{h['net_pnl']}</b>
            </div>
            """
    else:
        history_html = "<p style='color:#778899;'>Trades will appear here once closed.</p>"

    return f"""
    <!DOCTYPE html>
    <html>
    <head>
        <meta name="viewport" content="width=device-width, initial-scale=1.0">
        <title>ETH Pilot AI - Live Monitor</title>
        <meta http-equiv="refresh" content="3">
        <style>
            body {{ font-family: -apple-system, BlinkMacSystemFont, sans-serif; background: #080f1d; color: #fff; padding: 16px; margin: 0; }}
            .card {{ background: #152034; border-radius: 12px; padding: 16px; margin-bottom: 12px; }}
            .btn {{ display: block; width: 100%; text-align: center; padding: 12px; border-radius: 8px; font-weight: bold; text-decoration: none; margin-top: 10px; }}
        </style>
    </head>
    <body>
        <div style="display:flex; justify-content:space-between; align-items:center;">
            <h2>⚡ ETH PILOT AI</h2>
            <span style="color:#00d6a0; font-weight:bold;">🟢 24/7 ONLINE</span>
        </div>

        <div class="card">
            <span style="color:#8899aa; font-size:12px;">ENGINE STATUS:</span>
            <div style="color:#ffb337; font-weight:bold; font-size:14px; margin-top:4px;">{state.engine_status}</div>
            <hr style="border:0; border-top:1px solid #22334d; margin:10px 0;">
            <div style="display:flex; justify-content:space-between;">
                <div>ETH: <b>${state.markets['ETHUSD'].price}</b></div>
                <div>BTC: <b>${state.markets['BTCUSD'].price}</b></div>
            </div>
        </div>

        <div class="card">
            <div style="color:#8899aa; font-size:12px;">PAPER VIRTUAL BALANCE</div>
            <div style="font-size:24px; font-weight:bold; color:#00d6a0;">₹{round(state.paper_balance, 2)}</div>
            <div style="font-size:12px; color:#8899aa;">Total Automated Trades: {state.total_trades_count}</div>
        </div>

        <div class="card">
            <div style="font-weight:bold; margin-bottom:4px;">ACTIVE CLOUD POSITIONS</div>
            {pos_html}
        </div>

        <div class="card">
            <div style="font-weight:bold; margin-bottom:4px;">RECENT COMPLETED TRADES</div>
            {history_html}
        </div>

        <p style="text-align:center; color:#556677; font-size:11px;">Page auto-refreshes every 3 seconds with live server state.</p>
    </body>
    </html>
    """

@app.get("/health")
def health():
    return {
        "status": "ONLINE_ACTIVE_TRIAL",
        "auto_bot": state.auto_bot_running,
        "engine_status": state.engine_status,
        "active_positions": len(state.positions),
        "total_trades": state.total_trades_count,
        "paper_balance": round(state.paper_balance, 2)
    }

@app.get("/api/state")
def get_state():
    return {
        "account_mode": state.account_mode,
        "paper_balance": round(state.paper_balance, 2),
        "allocation_percent": state.allocation_percent,
        "allocated_capital": round(state.paper_balance * (state.allocation_percent / 100.0), 2),
        "max_leverage": state.max_leverage,
        "auto_bot_running": state.auto_bot_running,
        "emergency_locked": state.emergency_locked,
        "last_5s_decision": state.engine_status,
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
        "trade_history": state.trade_history[:25]
    }

@app.post("/api/trade/manual")
def manual_trade(req: ManualOrderRequest):
    m = state.markets.get(req.symbol)
    if not m or not m.is_healthy:
        raise HTTPException(status_code=503, detail="Market feed offline.")

    entry = m.ask if req.side == "BUY" else m.bid
    side = "LONG" if req.side == "BUY" else "SHORT"
    notional = req.margin_amount * req.leverage

    order_id = f"MAN-{int(time.time()*1000)}"
    new_pos = Position(
        id=order_id,
        symbol=req.symbol,
        side=side,
        entry_price=entry,
        margin=req.margin_amount,
        leverage=req.leverage,
        notional=notional,
        stop_loss=req.stop_loss or (entry * 0.99 if side == "LONG" else entry * 1.01),
        take_profit=req.take_profit or (entry * 1.02 if side == "LONG" else entry * 0.98),
        mode="MANUAL",
        opened_at=datetime.now(timezone.utc).strftime("%H:%M:%S UTC"),
        open_timestamp=time.time()
    )
    state.paper_balance -= req.margin_amount
    state.positions.append(new_pos)
    return {"status": "FILLED", "order_id": order_id}

@app.post("/api/positions/close/{pos_id}")
def close_pos(pos_id: str):
    for i, p in enumerate(state.positions):
        if p.id == pos_id:
            m = state.markets[p.symbol]
            curr_p = m.bid if p.side == "LONG" else m.ask
            pnl_pct = (curr_p - p.entry_price) / p.entry_price if p.side == "LONG" else (p.entry_price - curr_p) / p.entry_price
            net_pnl = (p.notional * pnl_pct) - (p.notional * 0.0010)

            state.paper_balance += (p.margin + net_pnl)
            closed = state.positions.pop(i)
            state.trade_history.insert(0, {
                "id": closed.id,
                "symbol": closed.symbol,
                "side": closed.side,
                "entry_price": closed.entry_price,
                "exit_price": curr_p,
                "leverage": closed.leverage,
                "margin": closed.margin,
                "net_pnl": round(net_pnl, 2),
                "reason": "Manual Close",
                "mode": closed.mode,
                "closed_at": datetime.now(timezone.utc).strftime("%H:%M:%S UTC")
            })
            return {"status": "CLOSED"}
    raise HTTPException(status_code=404, detail="Position not found")

@app.post("/api/automation/toggle")
def toggle_auto():
    state.auto_bot_running = not state.auto_bot_running
    return {"auto_bot_running": state.auto_bot_running}

@app.post("/api/emergency")
def emergency():
    state.emergency_locked = True
    state.auto_bot_running = False
    count = len(state.positions)
    while state.positions:
        p = state.positions.pop(0)
        state.paper_balance += p.margin
    return {"status": "EMERGENCY_STOP", "closed": count}

@app.post("/api/emergency/reset")
def reset_emergency():
    state.emergency_locked = False
    return {"status": "READY"}
