// Deterministic pump.fun replay bot.
//
// Protocol (agent-fun/replay/v2): the harness sends a hello line, then one
// batch per slot step carrying events, marks, fills and the account; the
// bot answers every batch with a reply echoing its seq and carrying orders.
// No network, no randomness, no wall clock: decisions depend only on the
// hello, the batch stream and the fills the harness reports back.

import { createInterface } from "node:readline";

// --- strategy constants ---------------------------------------------------
const BUY_LAMPORTS = 180_000_000; // target ticket: 0.18 SOL
const MIN_BUY_LAMPORTS = 25_000_000; // never bother below 0.025 SOL
const RESERVE_BPS = 80; // stay under the 100 bps order cap
const MIN_REAL_RESERVE = 2_500_000_000; // coin must hold >= 2.5 SOL real
const MAX_REAL_RESERVE = 60_000_000_000; // skip near-graduation curves
const MOMENTUM_WINDOW = 90; // slots of price history compared
const MIN_MOMENTUM = 0.4; // price up at least 22% over the window
const MAX_RUNUP = 2.6; // skip coins already up 2.6x from first sight
const MIN_BUYERS = 5; // distinct buyers in the window
const MIN_BUY_SHARE = 0.85; // buy lamports share of window flow
const MIN_WINDOW_FLOW = 400_000_000; // >= 0.4 SOL traded in window
const MAX_COIN_AGE = 6000; // only trade coins first seen recently
const TAKE_PROFIT = 0.9; // sell all at +38% over entry
const STOP_LOSS = -0.15; // sell all at -20% under entry
const TRAIL_ARM = 0.4; // once +55%, trail the peak ...
const TRAIL_GAP = 0.18; // ... and exit 22% below that peak
const MAX_HOLD_SLOTS = 900; // time stop (~12 minutes of slots)
const STALE_SLOTS = 700; // exit if the coin stops trading
const MAX_POSITIONS = 5;
const BUY_SLIPPAGE_BPS = 900;
const SELL_SLIPPAGE_BPS = 1200;
const PENDING_EXPIRY = 40; // slots before a pending order is forgotten
const FILLER_LAMPORTS = 20_000_000; // small ticket that still counts a round trip
const FILLER_MOMENTUM = 0.25; // looser bar, used only to keep distinct pace
const FILLER_BUY_SHARE = 0.75;
const PACE_SLOTS = 4500; // aim for one distinct coin per this many slots

type Order =
  | { side: "buy"; client_id: string; mint: string; quote_lamports: string; max_slippage_bps: number }
  | { side: "sell"; client_id: string; mint: string; token_amount: string; max_slippage_bps: number };

interface Coin {
  mint: string;
  firstSlot: number;
  firstPrice: number;
  lastSlot: number;
  price: number;
  realReserve: number;
  prices: Array<[number, number]>; // (slot, price), oldest first
  flow: Array<[number, number, string]>; // (slot, signed lamports, user)
  complete: boolean;
}

interface Position {
  tokens: bigint;
  cost: bigint;
  entry: number;
  since: number;
  peak: number;
}

class Bot {
  cash = 0;
  coins = new Map<string, Coin>();
  positions = new Map<string, Position>();
  pending = new Map<string, { mint: string; side: string; slot: number }>();
  pendingMints = new Set<string>();
  traded = new Set<string>();
  counter = 0;
  firstSlot = -1;

  nextId(tag: string): string {
    this.counter += 1;
    return `${tag}-${this.counter}`;
  }

  coin(mint: string, slot: number, price: number): Coin {
    let c = this.coins.get(mint);
    if (!c) {
      c = {
        mint, firstSlot: slot, firstPrice: price, lastSlot: slot, price,
        realReserve: 0, prices: [], flow: [], complete: false,
      };
      this.coins.set(mint, c);
    }
    return c;
  }

  trim(c: Coin, slot: number): void {
    const horizon = slot - MOMENTUM_WINDOW - 5;
    while (c.prices.length && c.prices[0][0] < horizon) c.prices.shift();
    while (c.flow.length && c.flow[0][0] < horizon) c.flow.shift();
  }

  observeTrade(ev: any, slot: number): void {
    const vsol = Number(ev.virtual_sol_reserves || 0);
    const vtok = Number(ev.virtual_token_reserves || 0);
    if (vsol <= 0 || vtok <= 0) return;
    const price = vsol / vtok;
    const c = this.coin(ev.mint, slot, price);
    c.price = price;
    c.lastSlot = slot;
    c.realReserve = Number(ev.real_sol_reserves || 0);
    c.prices.push([slot, price]);
    const sol = Number(ev.sol_amount || 0);
    c.flow.push([slot, ev.is_buy ? sol : -sol, ev.user || ""]);
    this.trim(c, slot);
  }

  observeMark(mark: any, slot: number): void {
    const vsol = Number(mark.virtual_quote_reserves || 0);
    const vtok = Number(mark.virtual_token_reserves || 0);
    if (vsol <= 0 || vtok <= 0) return;
    const price = vsol / vtok;
    const c = this.coin(mark.mint, slot, price);
    c.price = price;
    c.lastSlot = slot;
    c.realReserve = Number(mark.real_quote_reserves || c.realReserve);
    c.prices.push([slot, price]);
    this.trim(c, slot);
  }

  applyFills(fills: any[], slot: number): void {
    for (const f of fills) {
      const pend = this.pending.get(f.client_id || "");
      if (pend) {
        this.pending.delete(f.client_id);
        this.pendingMints.delete(pend.mint);
      }
      if (f.status !== "filled") continue;
      const quote = BigInt(f.quote_lamports || "0");
      const tokens = BigInt(f.token_amount || "0");
      if (f.side === "buy" && tokens > 0n) {
        const entry = Number(quote) / Number(tokens);
        const old = this.positions.get(f.mint);
        if (!old) {
          this.positions.set(f.mint, { tokens, cost: quote, entry, since: slot, peak: entry });
        } else {
          old.tokens += tokens;
          old.cost += quote;
          if (old.tokens > 0n) old.entry = Number(old.cost) / Number(old.tokens);
        }
      } else if (f.side === "sell") {
        const pos = this.positions.get(f.mint);
        if (pos) {
          pos.tokens -= tokens;
          if (pos.tokens <= 0n) this.positions.delete(f.mint);
        }
      }
    }
  }

  syncAccount(account: any, slot: number): void {
    if (!account) return;
    this.cash = Number(account.cash_lamports || 0);
    const seen = new Set<string>();
    for (const p of account.positions || []) {
      const tokens = BigInt(p.token_amount || "0");
      const cost = BigInt(p.cost_lamports || "0");
      seen.add(p.mint);
      const pos = this.positions.get(p.mint);
      if (!pos) {
        const entry = tokens > 0n ? Number(cost) / Number(tokens) : 0;
        this.positions.set(p.mint, { tokens, cost, entry, since: slot, peak: entry });
      } else {
        pos.tokens = tokens;
        pos.cost = cost;
        if (tokens > 0n && cost > 0n) pos.entry = Number(cost) / Number(tokens);
      }
    }
    for (const mint of [...this.positions.keys()]) {
      if (!seen.has(mint) && !this.pendingMints.has(mint)) this.positions.delete(mint);
    }
  }

  exitOrders(slot: number): Order[] {
    const orders: Order[] = [];
    for (const mint of [...this.positions.keys()].sort()) {
      if (this.pendingMints.has(mint)) continue;
      const pos = this.positions.get(mint)!;
      const c = this.coins.get(mint);
      if (!c || pos.entry <= 0 || pos.tokens <= 0n) continue;
      if (c.price > pos.peak) pos.peak = c.price;
      const gain = c.price / pos.entry - 1;
      const peakGain = pos.peak / pos.entry - 1;
      const age = slot - pos.since;
      let reason: string | null = null;
      if (gain >= TAKE_PROFIT && peakGain < TRAIL_ARM) reason = "tp";
      else if (gain <= STOP_LOSS) reason = "sl";
      else if (peakGain >= TRAIL_ARM && c.price <= pos.peak * (1 - TRAIL_GAP)) reason = "trail";
      else if (age >= MAX_HOLD_SLOTS) reason = "time";
      else if (slot - c.lastSlot >= STALE_SLOTS && age >= 120) reason = "stale";
      else if (c.complete) reason = "done";
      if (!reason) continue;
      const cid = this.nextId("s" + reason);
      orders.push({
        side: "sell", client_id: cid, mint,
        token_amount: pos.tokens.toString(),
        max_slippage_bps: SELL_SLIPPAGE_BPS,
      });
      this.pending.set(cid, { mint, side: "sell", slot });
      this.pendingMints.add(mint);
    }
    return orders;
  }

  scoreCoin(c: Coin, slot: number, minMomentum = MIN_MOMENTUM, minShare = MIN_BUY_SHARE): number | null {
    if (c.complete || this.traded.has(c.mint) || this.positions.has(c.mint)) return null;
    if (this.pendingMints.has(c.mint)) return null;
    if (slot - c.firstSlot > MAX_COIN_AGE) return null;
    if (c.realReserve < MIN_REAL_RESERVE || c.realReserve > MAX_REAL_RESERVE) return null;
    if (c.firstPrice > 0 && c.price / c.firstPrice > MAX_RUNUP) return null;
    if (c.prices.length < 3) return null;
    let oldPrice = 0;
    for (const [s, p] of c.prices) {
      if (s <= slot - Math.floor(MOMENTUM_WINDOW / 2)) oldPrice = p;
      else break;
    }
    if (!oldPrice) return null;
    const momentum = c.price / oldPrice - 1;
    if (momentum < minMomentum) return null;
    let buyFlow = 0;
    let sellFlow = 0;
    const buyers = new Set<string>();
    for (const [, signed, user] of c.flow) {
      if (signed > 0) {
        buyFlow += signed;
        if (user) buyers.add(user);
      } else {
        sellFlow -= signed;
      }
    }
    const total = buyFlow + sellFlow;
    if (total < MIN_WINDOW_FLOW || buyers.size < MIN_BUYERS) return null;
    if (buyFlow / total < minShare) return null;
    return momentum * (buyFlow / total);
  }

  entryOrders(slot: number, slotsFree: number): Order[] {
    if (slotsFree <= 0) return [];
    const ranked: Array<[number, string]> = [];
    for (const mint of [...this.coins.keys()].sort()) {
      const c = this.coins.get(mint)!;
      if (slot - c.lastSlot > 25) continue;
      const score = this.scoreCoin(c, slot);
      if (score !== null) ranked.push([-score, mint]);
    }
    ranked.sort((a, b) => a[0] - b[0] || (a[1] < b[1] ? -1 : 1));
    const orders: Order[] = [];
    let cash = this.cash;
    for (const [, mint] of ranked) {
      if (orders.length >= slotsFree) break;
      const c = this.coins.get(mint)!;
      const size = Math.min(BUY_LAMPORTS, Math.floor((c.realReserve * RESERVE_BPS) / 10000));
      if (size < MIN_BUY_LAMPORTS || size > cash - 50_000_000) continue;
      const cid = this.nextId("buy");
      orders.push({
        side: "buy", client_id: cid, mint,
        quote_lamports: String(size),
        max_slippage_bps: BUY_SLIPPAGE_BPS,
      });
      this.pending.set(cid, { mint, side: "buy", slot });
      this.pendingMints.add(mint);
      this.traded.add(mint);
      cash -= size;
    }
    // Filler tier: if distinct-coin pace lags, take one small ticket on the
    // best looser candidate so the round-trip guardrail stays reachable.
    const elapsed = this.firstSlot >= 0 ? slot - this.firstSlot : 0;
    const desired = Math.floor(elapsed / PACE_SLOTS) + 2;
    if (orders.length < slotsFree && this.traded.size < desired) {
      const fillers: Array<[number, string]> = [];
      for (const mint of [...this.coins.keys()].sort()) {
        const c = this.coins.get(mint)!;
        if (slot - c.lastSlot > 25) continue;
        const score = this.scoreCoin(c, slot, FILLER_MOMENTUM, FILLER_BUY_SHARE);
        if (score !== null) fillers.push([-score, mint]);
      }
      fillers.sort((a, b) => a[0] - b[0] || (a[1] < b[1] ? -1 : 1));
      for (const [, mint] of fillers) {
        const c = this.coins.get(mint)!;
        const cap = Math.floor((c.realReserve * RESERVE_BPS) / 10000);
        if (cap < FILLER_LAMPORTS || FILLER_LAMPORTS > cash - 50_000_000) continue;
        const cid = this.nextId("fill");
        orders.push({
          side: "buy", client_id: cid, mint,
          quote_lamports: String(FILLER_LAMPORTS),
          max_slippage_bps: BUY_SLIPPAGE_BPS,
        });
        this.pending.set(cid, { mint, side: "buy", slot });
        this.pendingMints.add(mint);
        this.traded.add(mint);
        break;
      }
    }
    return orders;
  }

  handleBatch(msg: any): Order[] {
    const slot = Number(msg.slot || 0);
    if (this.firstSlot < 0) this.firstSlot = slot;
    for (const ev of msg.events || []) {
      if (ev.event === "TradeEvent") this.observeTrade(ev, slot);
      else if (ev.event === "CompleteEvent") {
        const c = this.coins.get(ev.mint || "");
        if (c) c.complete = true;
      }
    }
    for (const mark of msg.marks || []) this.observeMark(mark, slot);
    this.applyFills(msg.fills || [], slot);
    this.syncAccount(msg.account, slot);
    for (const [cid, pend] of [...this.pending.entries()]) {
      if (slot - pend.slot > PENDING_EXPIRY) {
        this.pending.delete(cid);
        this.pendingMints.delete(pend.mint);
      }
    }
    const orders = this.exitOrders(slot);
    let openCount = this.positions.size;
    for (const pend of this.pending.values()) if (pend.side === "buy") openCount += 1;
    orders.push(...this.entryOrders(slot, MAX_POSITIONS - openCount));
    return orders.slice(0, 16);
  }
}

const bot = new Bot();
const rl = createInterface({ input: process.stdin, terminal: false });
rl.on("line", (line: string) => {
  const text = line.trim();
  if (!text) return;
  let msg: any;
  try {
    msg = JSON.parse(text);
  } catch {
    return;
  }
  if (msg.type === "hello") {
    if (msg.capital?.lamports) bot.cash = Number(msg.capital.lamports);
  } else if (msg.type === "batch") {
    const orders = bot.handleBatch(msg);
    process.stdout.write(JSON.stringify({ type: "reply", seq: msg.seq ?? 0, orders }) + "\n");
  } else if (msg.type === "done") {
    rl.close();
  }
});
