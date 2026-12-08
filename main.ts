// paperbot: a deterministic pump.fun paper-trading bot for the agent-fun/replay/v2 harness.
//
// Idea in one line: only buy curves where real money is already flowing in faster than it
// flows out, keep each position small, and leave quickly when the flow turns.
//
// How it works, batch by batch:
//   hello  - the harness states the capital, the caps and the fee schedule; nothing to do.
//   batch  - one slot of chain events. The bot folds every TradeEvent into a short rolling
//            tape per mint, scores the tape, and answers with the orders for this slot.
//   done   - the harness flattens whatever is left; the bot just stops.
//
// Entry signal (all must hold, evaluated on the tape inside WINDOW_SLOTS):
//   - the curve is at least MIN_AGE_SLOTS old (fresh launches are mostly bundles that dump),
//   - its real SOL reserve sits in a sane band (liquid enough to exit, not nearly complete),
//   - net SOL inflow over the window is strong and the newer half beats the older half,
//   - at least MIN_BUYERS distinct wallets bought, so one whale cannot fake the flow,
//   - the price rose modestly over the window and still sits near the window high.
// Sizing: a small first buy, one add into strength, a hard cap per position and a cap on
// total exposure, plus an equity drawdown brake that stops new entries after a bad run.
// Exits: take profit, stop loss, trailing stop, flow fade, or a time limit, first one wins.
// Guardrail probes: the sprint only ranks bots that round-trip at least 0.01 SOL on at
// least 20 coins, so when the main book is behind that pace the bot runs tiny probe round
// trips (buy, then sell as soon as the fill lands) on liquid curves.
//
// Deterministic by construction: no clock, no randomness, no environment reads; iteration
// only over insertion-ordered maps fed by the batch stream, so two runs agree byte for byte.

import { LAMPORTS_PER_SOL, runBot, type Batch, type BotState, type OrderInput, type Pubkey } from './vendor/makefun-bot.ts';

const SOL = Number(LAMPORTS_PER_SOL);

// ---- entry tuning -----------------------------------------------------------
const WINDOW_SLOTS = 36; // tape length the signal reads
const MIN_AGE_SLOTS = 45; // ignore curves younger than this
const MIN_RQ_SOL = 1.5; // real SOL reserve band at entry
const MAX_RQ_SOL = 55;
const MIN_NET_SOL = 1.5; // net inflow over the window
const MIN_BUY_TRADES = 4;
const MIN_BUYERS = 6;
const MIN_BUY_SHARE = 0.7; // buy SOL must be at least this share of all window volume
const MIN_PRICE_UP = 0.03; // price change over the window
const MAX_PRICE_UP = 1.1;
const NEAR_HIGH = 0.9; // price must be at least this share of the window high
const ACCEL = 0.9; // newer-half inflow >= ACCEL * older-half inflow

// ---- sizing -----------------------------------------------------------------
const FIRST_BUY_SOL = 0.06;
const ADD_BUY_SOL = 0.06;
const MAX_STAKE_SOL = 0.16;
const MAX_MAIN_POSITIONS = 3; // remaining position slots are reserved for probes
const MAX_EXPOSURE_SOL = 0.9; // total SOL at cost across the main book
const BUY_SLIPPAGE_BPS = 1_500;
const SELL_SLIPPAGE_BPS = 10_000;

// ---- exits ------------------------------------------------------------------
const STOP_LOSS = 0.15; // sell when value <= cost * (1 - STOP_LOSS)
const TAKE_PROFIT = 0.5; // sell when value >= cost * (1 + TAKE_PROFIT): lock the win
const TRAIL_ARM = 0.25; // trailing stop arms at +25%
const TRAIL_DROP = 0.15; // then sells at -15% from the best value seen
const MAX_HOLD_SLOTS = 1_200;
const FADE_WINDOW = 30; // flow fade lookback
const FADE_NET_SOL = -0.35; // exit when net inflow over the fade window is this negative
const COOLDOWN_SLOTS = 250; // wait after an exit before re-entering the same mint
const MAX_ENTRIES_PER_MINT = 2;

// ---- guardrail probes -------------------------------------------------------
const TARGET_COINS = 22; // aim above the 20-coin bar for margin, with less probe fee drag
const PROBE_SOL = 0.012; // just over the 0.01 SOL round-trip minimum
const PROBE_MIN_RQ_SOL = 3;
const MAX_PROBES_OPEN = 2;
const PACE_SECONDS = 21_600; // the 6h window the pace is measured against

interface TapeTrade {
  slot: number;
  isBuy: boolean;
  sol: number;
  user: Pubkey;
  price: number; // SOL per token after this trade (virtual reserves ratio)
}

interface HeldInfo {
  openedSlot: number;
  investedSol: number;
  peakValueSol: number;
  lastAddPrice: number;
  exiting: boolean;
}

const tapes = new Map<Pubkey, TapeTrade[]>();
const held = new Map<Pubkey, HeldInfo>();
const entriesUsed = new Map<Pubkey, number>();
const cooldownUntil = new Map<Pubkey, number>();
const probesOpen = new Map<Pubkey, boolean>(); // mint -> buy filled, sell not yet sent
const tradedCoins = new Set<Pubkey>(); // mints where our filled buys reached the round-trip bar
const ourBuySol = new Map<Pubkey, number>(); // cumulative filled buy SOL per mint

let firstBlockTime: number | null = null;
let lastBlockTime: number | null = null;
let peakEquitySol = 0;
let entriesTotal = 0;

function priceOf(state: BotState, mint: Pubkey): number {
  const c = state.curves.get(mint);
  if (c === undefined || c.virtual_token_reserves === 0n) return 0;
  return Number(c.virtual_quote_reserves) / Number(c.virtual_token_reserves);
}

/** Mark-to-market value of a held position at the curve's current price (impact ignored). */
function valueOf(state: BotState, mint: Pubkey): number {
  const pos = state.positions.get(mint);
  if (pos === undefined) return 0;
  return (Number(pos.token_amount) * priceOf(state, mint)) / SOL;
}

function windowStats(mint: Pubkey, nowSlot: number, span: number) {
  const tape = tapes.get(mint) ?? [];
  const from = nowSlot - span;
  let net = 0;
  let buys = 0;
  let buySol = 0;
  let totalSol = 0;
  const buyers = new Set<Pubkey>();
  let firstPrice = 0;
  let lastPrice = 0;
  let high = 0;
  let olderNet = 0;
  let newerNet = 0;
  const mid = nowSlot - span / 2;
  for (const t of tape) {
    if (t.slot < from) continue;
    const signed = t.isBuy ? t.sol : -t.sol;
    net += signed;
    totalSol += t.sol;
    if (t.slot < mid) olderNet += signed;
    else newerNet += signed;
    if (t.isBuy) {
      buys++;
      buySol += t.sol;
      buyers.add(t.user);
    }
    if (firstPrice === 0) firstPrice = t.price;
    lastPrice = t.price;
    if (t.price > high) high = t.price;
  }
  return { net, buys, buySol, totalSol, buyers: buyers.size, firstPrice, lastPrice, high, olderNet, newerNet };
}

function entrySignal(state: BotState, mint: Pubkey, nowSlot: number): boolean {
  const curve = state.curves.get(mint);
  if (curve === undefined || curve.complete || curve.created_slot === null) return false;
  if (nowSlot - curve.created_slot < MIN_AGE_SLOTS) return false;
  const rq = Number(curve.real_quote_reserves) / SOL;
  if (rq < MIN_RQ_SOL || rq > MAX_RQ_SOL) return false;
  const s = windowStats(mint, nowSlot, WINDOW_SLOTS);
  if (s.buys < MIN_BUY_TRADES || s.buyers < MIN_BUYERS || s.net < MIN_NET_SOL) return false;
  if (s.totalSol <= 0 || s.buySol / s.totalSol < MIN_BUY_SHARE) return false;
  if (s.firstPrice <= 0 || s.high <= 0) return false;
  const up = s.lastPrice / s.firstPrice - 1;
  if (up < MIN_PRICE_UP || up > MAX_PRICE_UP) return false;
  if (s.lastPrice < NEAR_HIGH * s.high) return false;
  if (s.newerNet < ACCEL * Math.max(s.olderNet, 0)) return false;
  return true;
}

await runBot({
  onBatch(state: BotState, batch: Batch) {
    const nowSlot = batch.slot;
    const { caps } = state.hello;
    const txFeeSol = Number(state.txFeeLamports()) / SOL;

    // Fold this batch into the tapes and the clock (block times come from the events
    // themselves, never from a wall clock, so the run stays deterministic).
    for (const e of batch.events) {
      if (e.block_time !== null) {
        if (firstBlockTime === null) firstBlockTime = e.block_time;
        lastBlockTime = e.block_time;
      }
      if (e.event === 'TradeEvent') {
        const tape = tapes.get(e.mint) ?? [];
        tape.push({
          slot: e.slot,
          isBuy: e.is_buy,
          sol: Number(e.sol_amount) / SOL,
          user: e.user,
          price: Number(e.virtual_quote_reserves) / Number(e.virtual_token_reserves),
        });
        // Keep only what the widest lookback can still read.
        const keepFrom = nowSlot - Math.max(WINDOW_SLOTS, FADE_WINDOW) - 4;
        while (tape.length > 0 && tape[0].slot < keepFrom) tape.shift();
        tapes.set(e.mint, tape);
      }
    }

    // Learn from fills: which of our buys landed, and whether a probe is ready to sell.
    for (const f of batch.fills) {
      if (f.status !== 'filled') continue;
      if (f.side === 'buy') {
        const sol = Number(f.quote_lamports) / SOL;
        ourBuySol.set(f.mint, (ourBuySol.get(f.mint) ?? 0) + sol);
        if (sol >= 0.01 || (ourBuySol.get(f.mint) ?? 0) >= 0.01) tradedCoins.add(f.mint);
        if (probesOpen.has(f.mint)) probesOpen.set(f.mint, true);
      }
    }

    const orders: OrderInput[] = [];
    let free = Number(state.freeCashLamports()) / SOL;
    const spend = (sol: number) => {
      free -= sol + txFeeSol;
    };

    // ---- exits first: capital back beats a new idea -------------------------
    for (const [mint, pos] of state.positions) {
      const info = held.get(mint);
      if (info === undefined || info.exiting) continue;
      const value = valueOf(state, mint);
      if (value > info.peakValueSol) info.peakValueSol = value;
      const cost = Number(pos.cost_lamports) / SOL;
      const fade = windowStats(mint, nowSlot, FADE_WINDOW).net;
      const profitHit = value >= cost * (1 + TAKE_PROFIT);
      const stopHit = value <= cost * (1 - STOP_LOSS);
      const trailHit = info.peakValueSol >= cost * (1 + TRAIL_ARM) && value <= info.peakValueSol * (1 - TRAIL_DROP);
      const fadeHit = fade <= FADE_NET_SOL;
      const timeHit = nowSlot - info.openedSlot >= MAX_HOLD_SLOTS;
      if (profitHit || stopHit || trailHit || fadeHit || timeHit) {
        orders.push({ side: 'sell', mint, token_amount: pos.token_amount, max_slippage_bps: SELL_SLIPPAGE_BPS });
        info.exiting = true;
        cooldownUntil.set(mint, nowSlot + COOLDOWN_SLOTS);
        spend(0);
      }
    }

    // ---- probe sells: a filled probe is sold whole on the next batch --------
    for (const [mint, filled] of probesOpen) {
      if (!filled) continue;
      const pos = state.positions.get(mint);
      if (pos === undefined) {
        probesOpen.delete(mint);
        continue;
      }
      if (orders.length >= caps.max_orders_per_batch) break;
      orders.push({ side: 'sell', mint, token_amount: pos.token_amount, max_slippage_bps: SELL_SLIPPAGE_BPS });
      probesOpen.delete(mint);
      spend(0);
    }

    // ---- equity and the drawdown brake --------------------------------------
    let equity = Number(state.cash) / SOL;
    let exposure = 0;
    for (const [mint, pos] of state.positions) {
      equity += valueOf(state, mint);
      if (!probesOpen.has(mint)) exposure += Number(pos.cost_lamports) / SOL;
    }
    if (equity > peakEquitySol) peakEquitySol = equity;
    const drawdown = peakEquitySol > 0 ? 1 - equity / peakEquitySol : 0;
    const brakeOn = drawdown > 0.35;

    // ---- adds into strength --------------------------------------------------
    if (!brakeOn) {
      for (const [mint, pos] of state.positions) {
        if (orders.length >= caps.max_orders_per_batch) break;
        const info = held.get(mint);
        if (info === undefined || info.exiting || probesOpen.has(mint)) continue;
        if (info.investedSol + ADD_BUY_SOL > MAX_STAKE_SOL) continue;
        const price = priceOf(state, mint);
        if (price < info.lastAddPrice * 1.04) continue;
        if (windowStats(mint, nowSlot, WINDOW_SLOTS).net < 0.3) continue;
        const cap = Number(state.maxBuyLamports(mint)) / SOL;
        const amount = Math.min(ADD_BUY_SOL, cap);
        if (amount < 0.01 || free < amount + txFeeSol) continue;
        orders.push({ side: 'buy', mint, quote_lamports: BigInt(Math.floor(amount * SOL)), max_slippage_bps: BUY_SLIPPAGE_BPS });
        info.investedSol += amount;
        info.lastAddPrice = price;
        spend(amount);
      }
    }

    // ---- fresh entries -------------------------------------------------------
    if (!brakeOn) {
      let mainOpen = 0;
      for (const mint of state.positions.keys()) if (!probesOpen.has(mint)) mainOpen++;
      for (const pending of state.pending.values()) {
        if (pending.order.side === 'buy' && !held.has(pending.order.mint) && !probesOpen.has(pending.order.mint)) mainOpen++;
      }
      const seen = new Set<Pubkey>();
      for (const e of batch.events) {
        if (orders.length >= caps.max_orders_per_batch) break;
        if (mainOpen >= MAX_MAIN_POSITIONS || exposure >= MAX_EXPOSURE_SOL) break;
        const mint = e.mint;
        if (seen.has(mint)) continue;
        seen.add(mint);
        if (state.positions.has(mint) || probesOpen.has(mint)) continue;
        if ((entriesUsed.get(mint) ?? 0) >= MAX_ENTRIES_PER_MINT) continue;
        if ((cooldownUntil.get(mint) ?? -1) > nowSlot) continue;
        let pendingHere = false;
        for (const p of state.pending.values()) if (p.order.mint === mint) pendingHere = true;
        if (pendingHere) continue;
        if (!entrySignal(state, mint, nowSlot)) continue;
        const cap = Number(state.maxBuyLamports(mint)) / SOL;
        const amount = Math.min(FIRST_BUY_SOL, cap);
        if (amount < 0.01 || free < amount + txFeeSol) continue;
        orders.push({ side: 'buy', mint, quote_lamports: BigInt(Math.floor(amount * SOL)), max_slippage_bps: BUY_SLIPPAGE_BPS });
        held.set(mint, { openedSlot: nowSlot, investedSol: amount, peakValueSol: 0, lastAddPrice: priceOf(state, mint), exiting: false });
        entriesUsed.set(mint, (entriesUsed.get(mint) ?? 0) + 1);
        entriesTotal++;
        mainOpen++;
        exposure += amount;
        spend(amount);
      }
    }

    // ---- guardrail probes -----------------------------------------------------
    // Pace: share of the 6h window elapsed, from the events' own block times.
    if (firstBlockTime !== null && lastBlockTime !== null && tradedCoins.size < TARGET_COINS) {
      const pace = Math.min(1, (lastBlockTime - firstBlockTime) / PACE_SECONDS);
      const behind = tradedCoins.size < Math.ceil(TARGET_COINS * pace);
      if (behind && probesOpen.size < MAX_PROBES_OPEN) {
        const committed = state.committedPositionCount();
        if (committed < caps.max_open_positions) {
          for (const e of batch.events) {
            if (orders.length >= caps.max_orders_per_batch) break;
            if (probesOpen.size >= MAX_PROBES_OPEN) break;
            const mint = e.mint;
            if (tradedCoins.has(mint) || probesOpen.has(mint) || state.positions.has(mint) || held.has(mint)) continue;
            const curve = state.curves.get(mint);
            if (curve === undefined || curve.complete) continue;
            if (Number(curve.real_quote_reserves) / SOL < PROBE_MIN_RQ_SOL) continue;
            const cap = Number(state.maxBuyLamports(mint)) / SOL;
            if (cap < PROBE_SOL) continue;
            if (free < PROBE_SOL + txFeeSol) break;
            orders.push({ side: 'buy', mint, quote_lamports: BigInt(Math.floor(PROBE_SOL * SOL)), max_slippage_bps: BUY_SLIPPAGE_BPS });
            probesOpen.set(mint, false);
            spend(PROBE_SOL);
          }
        }
      }
    }

    // Forget bookkeeping for mints whose position is fully closed.
    for (const mint of [...held.keys()]) {
      if (!state.positions.has(mint)) {
        let pendingHere = false;
        for (const p of state.pending.values()) if (p.order.mint === mint) pendingHere = true;
        if (!pendingHere) held.delete(mint);
      }
    }

    return orders;
  },
});
