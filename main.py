#!/usr/bin/env python3
"""Deterministic pump.fun replay bot.

Protocol (agent-fun/replay/v2): the harness sends a hello line, then one
batch per slot step carrying events, marks, fills and the account; the bot
answers every batch with a reply echoing its seq and carrying orders.
No network, no randomness, no wall clock: decisions depend only on the
hello, the batch stream and the fills the harness reports back.
"""

import json
import sys
from collections import deque

# --- strategy constants -------------------------------------------------
BUY_LAMPORTS = 180_000_000          # target ticket: 0.18 SOL
MIN_BUY_LAMPORTS = 25_000_000       # never bother below 0.025 SOL
RESERVE_BPS = 80                    # stay under the 100 bps order cap
MIN_REAL_RESERVE = 2_500_000_000    # coin must hold >= 2.5 SOL real
MAX_REAL_RESERVE = 60_000_000_000   # skip near-graduation curves
MOMENTUM_WINDOW = 90                # slots of price history compared
MIN_MOMENTUM = 0.22                 # price up at least 22% over window
MAX_RUNUP = 2.6                     # skip coins already up 2.6x from first sight
MIN_BUYERS = 4                      # distinct buyers in the window
MIN_BUY_SHARE = 0.72                # buy lamports share of window flow
MIN_WINDOW_FLOW = 400_000_000       # >= 0.4 SOL traded in window
MAX_COIN_AGE = 6000                 # only trade coins first seen recently
TAKE_PROFIT = 0.38                  # sell all at +38% over entry
STOP_LOSS = -0.20                   # sell all at -20% under entry
TRAIL_ARM = 0.55                    # once +55%, trail the peak ...
TRAIL_GAP = 0.22                    # ... and exit 22% below that peak
MAX_HOLD_SLOTS = 1800               # time stop (~12 minutes of slots)
STALE_SLOTS = 700                   # exit if the coin stops trading
MAX_POSITIONS = 5
BUY_SLIPPAGE_BPS = 900
SELL_SLIPPAGE_BPS = 1200
PENDING_EXPIRY = 40                 # slots before a pending order is forgotten


class Coin:
    __slots__ = ("mint", "first_slot", "first_price", "last_slot", "price",
                 "real_reserve", "prices", "flow", "complete")

    def __init__(self, mint, slot, price):
        self.mint = mint
        self.first_slot = slot
        self.first_price = price
        self.last_slot = slot
        self.price = price
        self.real_reserve = 0
        self.prices = deque()       # (slot, price)
        self.flow = deque()         # (slot, signed_lamports, user)
        self.complete = False


class Bot:
    def __init__(self):
        self.cash = 0
        self.coins = {}
        self.positions = {}         # mint -> dict(tokens, cost, entry, since, peak)
        self.pending = {}           # client_id -> (mint, side, slot)
        self.pending_mints = set()
        self.traded = set()         # mints already round-tripped / attempted
        self.counter = 0

    # -- bookkeeping ------------------------------------------------------
    def next_id(self, tag):
        self.counter += 1
        return "%s-%d" % (tag, self.counter)

    def coin(self, mint, slot, price):
        c = self.coins.get(mint)
        if c is None:
            c = Coin(mint, slot, price)
            self.coins[mint] = c
        return c

    def observe_trade(self, ev, slot):
        vsol = int(ev.get("virtual_sol_reserves") or 0)
        vtok = int(ev.get("virtual_token_reserves") or 0)
        if vsol <= 0 or vtok <= 0:
            return
        price = vsol / vtok
        c = self.coin(ev["mint"], slot, price)
        c.price = price
        c.last_slot = slot
        c.real_reserve = int(ev.get("real_sol_reserves") or 0)
        c.prices.append((slot, price))
        sol = int(ev.get("sol_amount") or 0)
        signed = sol if ev.get("is_buy") else -sol
        c.flow.append((slot, signed, ev.get("user") or ""))
        self.trim(c, slot)

    def observe_mark(self, mark, slot):
        vsol = int(mark.get("virtual_quote_reserves") or 0)
        vtok = int(mark.get("virtual_token_reserves") or 0)
        if vsol <= 0 or vtok <= 0:
            return
        price = vsol / vtok
        c = self.coin(mark["mint"], slot, price)
        c.price = price
        c.last_slot = slot
        c.real_reserve = int(mark.get("real_quote_reserves") or c.real_reserve)
        c.prices.append((slot, price))
        self.trim(c, slot)

    def trim(self, c, slot):
        horizon = slot - MOMENTUM_WINDOW - 5
        while c.prices and c.prices[0][0] < horizon:
            c.prices.popleft()
        while c.flow and c.flow[0][0] < horizon:
            c.flow.popleft()

    def apply_fills(self, fills, slot):
        for f in fills:
            cid = f.get("client_id") or ""
            pend = self.pending.pop(cid, None)
            if pend is not None:
                self.pending_mints.discard(pend[0])
            if f.get("status") != "filled":
                continue
            mint = f["mint"]
            quote = int(f.get("quote_lamports") or 0)
            tokens = int(f.get("token_amount") or 0)
            if f.get("side") == "buy" and tokens > 0:
                entry = quote / tokens if tokens else 0.0
                old = self.positions.get(mint)
                if old is None:
                    self.positions[mint] = {
                        "tokens": tokens, "cost": quote, "entry": entry,
                        "since": slot, "peak": entry,
                    }
                else:
                    old["tokens"] += tokens
                    old["cost"] += quote
                    if old["tokens"] > 0:
                        old["entry"] = old["cost"] / old["tokens"]
            elif f.get("side") == "sell":
                pos = self.positions.get(mint)
                if pos is not None:
                    pos["tokens"] -= tokens
                    if pos["tokens"] <= 0:
                        del self.positions[mint]

    def sync_account(self, account, slot):
        if not account:
            return
        self.cash = int(account.get("cash_lamports") or 0)
        seen = set()
        for p in account.get("positions") or []:
            mint = p["mint"]
            tokens = int(p.get("token_amount") or 0)
            cost = int(p.get("cost_lamports") or 0)
            seen.add(mint)
            pos = self.positions.get(mint)
            if pos is None:
                entry = cost / tokens if tokens else 0.0
                self.positions[mint] = {
                    "tokens": tokens, "cost": cost, "entry": entry,
                    "since": slot, "peak": entry,
                }
            else:
                pos["tokens"] = tokens
                pos["cost"] = cost
                if tokens > 0 and cost > 0:
                    pos["entry"] = cost / tokens
        for mint in list(self.positions):
            if mint not in seen and mint not in self.pending_mints:
                del self.positions[mint]

    # -- decisions --------------------------------------------------------
    def exit_orders(self, slot):
        orders = []
        for mint in sorted(self.positions):
            if mint in self.pending_mints:
                continue
            pos = self.positions[mint]
            c = self.coins.get(mint)
            if c is None or pos["entry"] <= 0 or pos["tokens"] <= 0:
                continue
            if c.price > pos["peak"]:
                pos["peak"] = c.price
            gain = c.price / pos["entry"] - 1.0
            age = slot - pos["since"]
            reason = None
            if gain >= TAKE_PROFIT and pos["peak"] / pos["entry"] - 1.0 < TRAIL_ARM:
                reason = "tp"
            elif gain <= STOP_LOSS:
                reason = "sl"
            elif (pos["peak"] / pos["entry"] - 1.0 >= TRAIL_ARM
                  and c.price <= pos["peak"] * (1.0 - TRAIL_GAP)):
                reason = "trail"
            elif age >= MAX_HOLD_SLOTS:
                reason = "time"
            elif slot - c.last_slot >= STALE_SLOTS and age >= 120:
                reason = "stale"
            elif c.complete:
                reason = "done"
            if reason is None:
                continue
            cid = self.next_id("s" + reason)
            orders.append({
                "side": "sell", "client_id": cid, "mint": mint,
                "token_amount": str(pos["tokens"]),
                "max_slippage_bps": SELL_SLIPPAGE_BPS,
            })
            self.pending[cid] = (mint, "sell", slot)
            self.pending_mints.add(mint)
        return orders

    def score_coin(self, c, slot):
        """Return a momentum score, or None when the coin does not qualify."""
        if c.complete or c.mint in self.traded or c.mint in self.positions:
            return None
        if c.mint in self.pending_mints:
            return None
        if slot - c.first_slot > MAX_COIN_AGE:
            return None
        if not (MIN_REAL_RESERVE <= c.real_reserve <= MAX_REAL_RESERVE):
            return None
        if c.first_price > 0 and c.price / c.first_price > MAX_RUNUP:
            return None
        if len(c.prices) < 3:
            return None
        old_price = None
        for s, p in c.prices:
            if s <= slot - MOMENTUM_WINDOW // 2:
                old_price = p
            else:
                break
        if not old_price:
            return None
        momentum = c.price / old_price - 1.0
        if momentum < MIN_MOMENTUM:
            return None
        buy_flow = 0
        sell_flow = 0
        buyers = set()
        for s, signed, user in c.flow:
            if signed > 0:
                buy_flow += signed
                if user:
                    buyers.add(user)
            else:
                sell_flow -= signed
        total = buy_flow + sell_flow
        if total < MIN_WINDOW_FLOW or len(buyers) < MIN_BUYERS:
            return None
        if buy_flow / total < MIN_BUY_SHARE:
            return None
        return momentum * (buy_flow / total)

    def entry_orders(self, slot, slots_free):
        if slots_free <= 0:
            return []
        ranked = []
        for mint in sorted(self.coins):
            c = self.coins[mint]
            if slot - c.last_slot > 25:
                continue
            score = self.score_coin(c, slot)
            if score is not None:
                ranked.append((-score, mint))
        ranked.sort()
        orders = []
        cash = self.cash
        for _neg, mint in ranked:
            if len(orders) >= slots_free:
                break
            c = self.coins[mint]
            size = min(BUY_LAMPORTS, c.real_reserve * RESERVE_BPS // 10000)
            if size < MIN_BUY_LAMPORTS or size > cash - 50_000_000:
                continue
            cid = self.next_id("buy")
            orders.append({
                "side": "buy", "client_id": cid, "mint": mint,
                "quote_lamports": str(size),
                "max_slippage_bps": BUY_SLIPPAGE_BPS,
            })
            self.pending[cid] = (mint, "buy", slot)
            self.pending_mints.add(mint)
            self.traded.add(mint)
            cash -= size
        return orders

    def handle_batch(self, msg):
        slot = int(msg.get("slot") or 0)
        for ev in msg.get("events") or []:
            kind = ev.get("event")
            if kind == "TradeEvent":
                self.observe_trade(ev, slot)
            elif kind == "CompleteEvent":
                c = self.coins.get(ev.get("mint") or "")
                if c is not None:
                    c.complete = True
        for mark in msg.get("marks") or []:
            self.observe_mark(mark, slot)
        self.apply_fills(msg.get("fills") or [], slot)
        self.sync_account(msg.get("account"), slot)
        for cid, (mint, _side, sent) in list(self.pending.items()):
            if slot - sent > PENDING_EXPIRY:
                del self.pending[cid]
                self.pending_mints.discard(mint)
        orders = self.exit_orders(slot)
        open_count = len(self.positions) + sum(
            1 for _m, side, _s in self.pending.values() if side == "buy")
        orders += self.entry_orders(slot, MAX_POSITIONS - open_count)
        return orders[:16]


def main():
    bot = Bot()
    out = sys.stdout
    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        try:
            msg = json.loads(line)
        except ValueError:
            continue
        kind = msg.get("type")
        if kind == "hello":
            capital = (msg.get("capital") or {}).get("lamports")
            if capital:
                bot.cash = int(capital)
        elif kind == "batch":
            orders = bot.handle_batch(msg)
            reply = {"type": "reply", "seq": msg.get("seq", 0), "orders": orders}
            out.write(json.dumps(reply, separators=(",", ":")) + "\n")
            out.flush()
        elif kind == "done":
            break


if __name__ == "__main__":
    main()
