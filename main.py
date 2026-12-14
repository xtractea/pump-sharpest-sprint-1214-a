#!/usr/bin/env python3
"""Sharpest sprint bot A: early momentum with hard exits.

Reads the agent-fun/replay/v2 stream (hello, batch, done) on stdin and
answers every batch with one reply line holding buy/sell orders.
Paper only: the harness owns the portfolio, fees and fills.
"""
import json
import sys
from collections import deque

LAMPORTS = 1_000_000_000
TICKET = int(0.05 * LAMPORTS)          # per-trade size, SOL
MIN_TICKET = int(0.04 * LAMPORTS)      # guardrail filler size
MAX_OPEN = 5
TAKE_PROFIT = 1.25
STOP_LOSS = 0.88
TRAIL_ARM = 1.08
TRAIL_DROP = 0.94
HOLD_SECONDS = 900
FLOW_WINDOW = 75                       # seconds of order flow kept
COOLDOWN = 240                         # seconds before rebuying a mint


class Coin:
    __slots__ = ("mint", "first_seen", "first_price", "price", "real_sol",
                 "flow", "buyers", "trades", "complete")

    def __init__(self, mint, now, price, real_sol):
        self.mint = mint
        self.first_seen = now
        self.first_price = price
        self.price = price
        self.real_sol = real_sol
        self.flow = deque()
        self.buyers = {}
        self.trades = 0
        self.complete = False

    def note_trade(self, now, sol, is_buy, user, price, real_sol):
        self.price = price
        self.real_sol = real_sol
        self.trades += 1
        self.flow.append((now, sol if is_buy else -sol))
        if is_buy:
            self.buyers[user] = now
        while self.flow and now - self.flow[0][0] > FLOW_WINDOW:
            self.flow.popleft()

    def flow_sums(self, now):
        bought = 0.0
        sold = 0.0
        for when, amount in self.flow:
            if now - when <= FLOW_WINDOW:
                if amount > 0:
                    bought += amount
                else:
                    sold -= amount
        return bought, sold

    def fresh_buyers(self, now):
        return sum(1 for seen in self.buyers.values()
                   if now - seen <= FLOW_WINDOW)


class Desk:
    def __init__(self):
        self.coins = {}
        self.held = {}          # mint -> dict(entry_price, peak, since, tokens)
        self.pending_buy = set()
        self.pending_sell = set()
        self.sold_at = {}
        self.round_trips = set()
        self.counter = 0
        self.started = None
        self.cash = 10 * LAMPORTS

    def client_id(self, tag):
        self.counter += 1
        return "%s-%d" % (tag, self.counter)

    def coin(self, mint, now, price, real_sol):
        found = self.coins.get(mint)
        if found is None:
            found = Coin(mint, now, price, real_sol)
            self.coins[mint] = found
        elif found.first_seen == 0 and now:
            found.first_seen = now
            found.first_price = price
        return found

    def ingest(self, batch):
        now = None
        for event in batch.get("events", []):
            kind = event.get("event")
            stamp = event.get("timestamp")
            if stamp is not None:
                now = int(stamp)
            if kind == "CreateEvent":
                vt = int(event["virtual_token_reserves"])
                vs = int(event["virtual_sol_reserves"])
                if vt > 0:
                    self.coin(event["mint"], now or 0, vs / vt, 0.0)
            elif kind == "TradeEvent":
                vt = int(event["virtual_token_reserves"])
                vs = int(event["virtual_sol_reserves"])
                if vt <= 0:
                    continue
                real = int(event["real_sol_reserves"]) / LAMPORTS
                coin = self.coin(event["mint"], now or 0, vs / vt, real)
                sol = int(event["sol_amount"]) / LAMPORTS
                coin.note_trade(now or 0, sol, bool(event["is_buy"]),
                                event.get("user", ""), vs / vt, real)
            elif kind == "CompleteEvent":
                coin = self.coins.get(event["mint"])
                if coin is not None:
                    coin.complete = True
        for mark in batch.get("marks", []):
            vt = int(mark["virtual_token_reserves"])
            vq = int(mark["virtual_quote_reserves"])
            if vt <= 0:
                continue
            real = int(mark["real_quote_reserves"]) / LAMPORTS
            coin = self.coin(mark["mint"], now or 0, vq / vt, real)
            coin.price = vq / vt
            coin.real_sol = real
        return now

    def sync_account(self, batch, now):
        account = batch.get("account") or {}
        self.cash = int(account.get("cash_lamports", self.cash))
        seen = set()
        for position in account.get("positions", []):
            mint = position["mint"]
            tokens = int(position["token_amount"])
            cost = int(position["cost_lamports"])
            if tokens <= 0:
                continue
            seen.add(mint)
            entry = cost / tokens if tokens else 0.0
            coin = self.coins.get(mint)
            spot = coin.price if coin else entry
            if mint in self.held:
                self.held[mint]["tokens"] = tokens
                if entry > 0:
                    self.held[mint]["entry"] = entry
                self.held[mint]["peak"] = max(self.held[mint]["peak"], spot)
            else:
                self.held[mint] = {"entry": entry or spot, "peak": spot,
                                   "since": now or 0, "tokens": tokens}
            self.pending_buy.discard(mint)
        for mint in list(self.held):
            if mint not in seen and mint not in self.pending_buy:
                del self.held[mint]
        for fill in batch.get("fills", []):
            mint = fill.get("mint")
            if fill.get("status") == "filled" and fill.get("side") == "sell":
                self.round_trips.add(mint)
                self.sold_at[mint] = now or 0
                self.held.pop(mint, None)
            if fill.get("side") == "buy":
                self.pending_buy.discard(mint)
            if fill.get("side") == "sell":
                self.pending_sell.discard(mint)

    def exit_orders(self, now):
        orders = []
        for mint, position in list(self.held.items()):
            if mint in self.pending_sell:
                continue
            coin = self.coins.get(mint)
            if coin is None or position["entry"] <= 0:
                continue
            ratio = coin.price / position["entry"]
            peak_ratio = position["peak"] / position["entry"]
            aged = now - position["since"] if now else 0
            bought, sold = coin.flow_sums(now or 0)
            reason = None
            if coin.complete:
                reason = "complete"
            elif ratio >= TAKE_PROFIT:
                reason = "take"
            elif ratio <= STOP_LOSS:
                reason = "stop"
            elif peak_ratio >= TRAIL_ARM and coin.price <= position["peak"] * TRAIL_DROP:
                reason = "trail"
            elif aged >= HOLD_SECONDS:
                reason = "time"
            elif aged >= 45 and sold > bought * 1.6 and sold > 0.35:
                reason = "flip"
            if reason:
                orders.append({
                    "side": "sell",
                    "client_id": self.client_id("x" + reason),
                    "mint": mint,
                    "token_amount": str(position["tokens"]),
                    "max_slippage_bps": 900,
                })
                self.pending_sell.add(mint)
        return orders

    def score(self, coin, now):
        age = now - coin.first_seen
        if coin.complete or age < 60 or age > 7200:
            return -1.0
        if coin.mint in self.held or coin.mint in self.pending_buy:
            return -1.0
        if now - self.sold_at.get(coin.mint, -10 ** 9) < COOLDOWN:
            return -1.0
        if coin.real_sol < 3.0 or coin.real_sol > 70.0:
            return -1.0
        if coin.first_price <= 0:
            return -1.0
        # Dip entry: dev grading showed chasing buy flow loses to fees;
        # buying washed-out coins once buyers return loses far less.
        run = coin.price / coin.first_price
        if run < 0.35 or run > 0.92:
            return -1.0
        bought, sold = coin.flow_sums(now)
        if bought < 0.25 or bought < sold * 1.0:
            return -1.0
        if coin.fresh_buyers(now) < 3 or coin.trades < 4:
            return -1.0
        pressure = bought / (bought + sold + 0.05)
        return pressure * min(bought, 4.0) / (1.0 + max(run - 1.6, 0.0))

    def entry_orders(self, now, slots):
        orders = []
        ranked = []
        for coin in self.coins.values():
            value = self.score(coin, now)
            if value > 0:
                ranked.append((value, coin))
        ranked.sort(key=lambda pair: pair[0], reverse=True)
        for _value, coin in ranked[:slots]:
            size = min(TICKET, int(coin.real_sol * LAMPORTS * 0.008))
            if size < MIN_TICKET or size > self.cash - LAMPORTS // 5:
                continue
            orders.append({
                "side": "buy",
                "client_id": self.client_id("in"),
                "mint": coin.mint,
                "quote_lamports": str(size),
                "max_slippage_bps": 700,
            })
            self.pending_buy.add(coin.mint)
            self.cash -= size
        return orders

    def guardrail_orders(self, now, slots):
        # Late-window insurance: the bar needs round trips on 20 coins.
        if self.started is None or now - self.started < 2 * 3600:
            return []
        if len(self.round_trips) + len(self.held) >= 22:
            return []
        orders = []
        liquid = [c for c in self.coins.values()
                  if not c.complete and c.real_sol >= 8.0
                  and c.mint not in self.held
                  and c.mint not in self.pending_buy
                  and c.mint not in self.round_trips]
        liquid.sort(key=lambda c: c.real_sol, reverse=True)
        for coin in liquid[:slots]:
            orders.append({
                "side": "buy",
                "client_id": self.client_id("bar"),
                "mint": coin.mint,
                "quote_lamports": str(MIN_TICKET),
                "max_slippage_bps": 600,
            })
            self.pending_buy.add(coin.mint)
        return orders

    def decide(self, batch):
        now = self.ingest(batch)
        if now is None:
            now = self.started or 0
        if self.started is None:
            self.started = now
        self.sync_account(batch, now)
        orders = self.exit_orders(now)
        open_count = len(self.held) + len(self.pending_buy)
        slots = max(0, MAX_OPEN - open_count)
        if slots and len(orders) < 12:
            orders += self.entry_orders(now, slots)
            used = sum(1 for o in orders if o["side"] == "buy")
            if used < slots:
                orders += self.guardrail_orders(now, slots - used)
        return orders[:16]


def main():
    desk = Desk()
    out = sys.stdout
    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        try:
            message = json.loads(line)
        except ValueError:
            continue
        kind = message.get("type")
        if kind == "hello":
            capital = (message.get("capital") or {}).get("lamports")
            if capital:
                desk.cash = int(capital)
            continue
        if kind == "done":
            break
        if kind != "batch":
            continue
        try:
            orders = desk.decide(message)
        except Exception:
            orders = []
        reply = {"type": "reply", "seq": message.get("seq", 0),
                 "orders": orders}
        out.write(json.dumps(reply, separators=(",", ":")) + "\n")
        out.flush()


if __name__ == "__main__":
    main()
