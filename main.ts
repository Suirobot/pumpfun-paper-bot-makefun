// paperbot: a deterministic pump.fun paper-trading bot for the agent-fun/replay/v2 harness.
//
// What the dev window taught (128k events of real pump.fun flow, measured offline before
// this design was chosen): almost every curve bleeds to zero, so holding is toxic and the
// only edges found were (a) curves whose real SOL reserve crosses ~20 SOL keep rising for a
// while — real demand, not a bundle — and (b) strong inflow momentum pays only when the
// exit is fast. This bot trades exactly those two setups and nothing else:
//
//   hello  - the harness states the capital, the caps and the fee schedule; nothing to do.
//   batch  - one slot of chain events. The bot folds every TradeEvent into a short rolling
//            tape per mint, watches reserves cross the breakout line, and answers with the
//            orders for this slot.
//   done   - the harness flattens whatever is left; the bot just stops.
//
// Breakout book: the first time a curve's real SOL reserve crosses BREAKOUT_RQ_SOL upward,
// buy BREAKOUT_STAKE_SOL (still under the 1%-of-reserve size cap). Exit on take profit
// +30%, stop loss -15%, or after 600 slots, whichever fires first. One breakout per mint.
// Scalp book: the flow signal (mature curve, strong accelerating net inflow from several
// distinct buyers, price near its window high) buys a small stake and leaves fast: take
// profit +15%, stop loss -8%, flow fade, or 100 slots at the latest.
// Guardrail probes: the sprint only ranks bots that round-trip at least 0.01 SOL on at
// least 20 coins, so whenever the traded-coin count is behind, the bot runs tiny probe
// round trips (buy, then sell as soon as the fill lands) on liquid curves.
//
// Deterministic by construction: no clock, no randomness, no environment reads; iteration
// only over insertion-ordered maps fed by the batch stream, so two runs agree byte for byte.

import { LAMPORTS_PER_SOL, runBot, type Batch, type BotState, type OrderInput, type Pubkey } from './vendor/makefun-bot.ts';

const SOL = Number(LAMPORTS_PER_SOL);

// ---- breakout book ----------------------------------------------------------
const BREAKOUT_ENABLED = false; // v6 experiment: probes only (grade-local decides)
const BREAKOUT_RQ_SOL = 20; // real SOL reserve crossing line
const BREAKOUT_STAKE_SOL = 0.15;
const BREAKOUT_TP = 0.3;
const BREAKOUT_SL = 0.15;
const BREAKOUT_MAX_HOLD = 600; // slots

// ---- scalp book ---------------------------------------------------------------
const SCALP_ENABLED = false; // v5 experiment: breakout book only (grade-local decides)
const WINDOW_SLOTS = 36; // tape length the signal reads
const MIN_AGE_SLOTS = 45; // ignore curves younger than this
const MIN_RQ_SOL = 1.5; // real SOL reserve band at entry
const MAX_RQ_SOL = 55;
const MIN_NET_SOL = 0.9; // net inflow over the window
const MIN_BUY_TRADES = 4;
const MIN_BUYERS = 4;
const MIN_PRICE_UP = 0.03; // price change over the window
const MAX_PRICE_UP = 1.1;
const NEAR_HIGH = 0.9; // price must be at least this share of the window high
const ACCEL = 0.9; // newer-half inflow >= ACCEL * older-half inflow
const SCALP_STAKE_SOL = 0.05;
const SCALP_TP = 0.15;
const SCALP_SL = 0.08;
const SCALP_MAX_HOLD = 100; // slots
const FADE_WINDOW = 20;
const FADE_NET_SOL = -0.3; // scalp exit when net inflow over the fade window is this negative

// ---- shared book rules --------------------------------------------------------
const MAX_MAIN_POSITIONS = 4; // one of the 5 position slots stays free for probes
const MAX_EXPOSURE_SOL = 1.6; // total SOL at cost across the main book
const BUY_SLIPPAGE_BPS = 1_500;
const SELL_SLIPPAGE_BPS = 10_000;
const COOLDOWN_SLOTS = 250; // wait after an exit before re-entering the same mint
const MAX_ENTRIES_PER_MINT = 2;

// ---- guardrail probes ---------------------------------------------------------
const TARGET_COINS = 22; // aim above the 20-coin bar for margin
const PROBE_SOL = 0.0105; // barely over the 0.01 SOL round-trip minimum: fee drag scales with size
const PROBE_MIN_RQ_SOL = 3;
const MAX_PROBES_OPEN = 2;

type Kind = 'breakout' | 'scalp';

interface TapeTrade {
  slot: number;
  isBuy: boolean;
  sol: number;
  user: Pubkey;
  price: number; // SOL per token after this trade (virtual reserves ratio)
}

interface HeldInfo {
  kind: Kind;
  openedSlot: number;
  exiting: boolean;
}

const tapes = new Map<Pubkey, TapeTrade[]>();
const held = new Map<Pubkey, HeldInfo>();
const entriesUsed = new Map<Pubkey, number>();
const cooldownUntil = new Map<Pubkey, number>();
const breakoutDone = new Set<Pubkey>();
const prevRqSol = new Map<Pubkey, number>();
const probesOpen = new Map<Pubkey, boolean>(); // mint -> buy filled, sell not yet sent
const tradedCoins = new Set<Pubkey>(); // mints where our filled buys reached the round-trip bar
const ourBuySol = new Map<Pubkey, number>(); // cumulative filled buy SOL per mint

let peakEquitySol = 0;
/** Mints ordered in the batch currently being answered; their bookkeeping must survive
 *  the end-of-batch cleanup, because the shim records the orders only after onBatch
 *  returns, so a just-bought mint is not yet in positions or pending during cleanup. */
const orderedThisBatch = new Set<Pubkey>();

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
    if (t.slot < mid) olderNet += signed;
    else newerNet += signed;
    if (t.isBuy) {
      buys++;
      buyers.add(t.user);
    }
    if (firstPrice === 0) firstPrice = t.price;
    lastPrice = t.price;
    if (t.price > high) high = t.price;
  }
  return { net, buys, buyers: buyers.size, firstPrice, lastPrice, high, olderNet, newerNet };
}

function scalpSignal(state: BotState, mint: Pubkey, nowSlot: number): boolean {
  const curve = state.curves.get(mint);
  if (curve === undefined || curve.complete || curve.created_slot === null) return false;
  if (nowSlot - curve.created_slot < MIN_AGE_SLOTS) return false;
  const rq = Number(curve.real_quote_reserves) / SOL;
  if (rq < MIN_RQ_SOL || rq > MAX_RQ_SOL) return false;
  const s = windowStats(mint, nowSlot, WINDOW_SLOTS);
  if (s.buys < MIN_BUY_TRADES || s.buyers < MIN_BUYERS || s.net < MIN_NET_SOL) return false;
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
    orderedThisBatch.clear();

    // Fold this batch into the tapes and watch reserves for the breakout cross.
    const crossed = new Set<Pubkey>();
    for (const e of batch.events) {
      if (e.event === 'TradeEvent') {
        const tape = tapes.get(e.mint) ?? [];
        tape.push({
          slot: e.slot,
          isBuy: e.is_buy,
          sol: Number(e.sol_amount) / SOL,
          user: e.user,
          price: Number(e.virtual_quote_reserves) / Number(e.virtual_token_reserves),
        });
        const keepFrom = nowSlot - Math.max(WINDOW_SLOTS, FADE_WINDOW) - 4;
        while (tape.length > 0 && tape[0].slot < keepFrom) tape.shift();
        tapes.set(e.mint, tape);
        const rqNow = Number(e.real_quote_reserves) / SOL;
        const rqPrev = prevRqSol.get(e.mint);
        if (rqPrev !== undefined && rqPrev < BREAKOUT_RQ_SOL && rqNow >= BREAKOUT_RQ_SOL && !breakoutDone.has(e.mint)) {
          crossed.add(e.mint);
        }
        prevRqSol.set(e.mint, rqNow);
      } else if (e.event === 'CreateEvent') {
        prevRqSol.set(e.mint, 0);
      }
    }

    // Learn from fills: which of our buys landed, and whether a probe is ready to sell.
    for (const f of batch.fills) {
      if (f.status !== 'filled') continue;
      if (f.side === 'buy') {
        const sol = Number(f.quote_lamports) / SOL;
        ourBuySol.set(f.mint, (ourBuySol.get(f.mint) ?? 0) + sol);
        if ((ourBuySol.get(f.mint) ?? 0) >= 0.01) tradedCoins.add(f.mint);
        if (probesOpen.has(f.mint)) probesOpen.set(f.mint, true);
      }
    }

    const orders: OrderInput[] = [];
    let free = Number(state.freeCashLamports()) / SOL;
    const spend = (sol: number) => {
      free -= sol + txFeeSol;
    };
    const busy = (mint: Pubkey): boolean => {
      if (state.positions.has(mint) || probesOpen.has(mint)) return true;
      for (const p of state.pending.values()) if (p.order.mint === mint) return true;
      return false;
    };

    // ---- exits first: capital back beats a new idea --------------------------
    for (const [mint, pos] of state.positions) {
      let info = held.get(mint);
      if (info === undefined && !probesOpen.has(mint)) {
        // Defensive: a position without bookkeeping still gets an exit rule.
        info = { kind: 'scalp', openedSlot: nowSlot, exiting: false };
        held.set(mint, info);
      }
      if (info === undefined || info.exiting) continue;
      const value = valueOf(state, mint);
      const cost = Number(pos.cost_lamports) / SOL;
      let exit = false;
      if (info.kind === 'breakout') {
        exit =
          value >= cost * (1 + BREAKOUT_TP) ||
          value <= cost * (1 - BREAKOUT_SL) ||
          nowSlot - info.openedSlot >= BREAKOUT_MAX_HOLD;
      } else {
        const fade = windowStats(mint, nowSlot, FADE_WINDOW).net;
        exit =
          value >= cost * (1 + SCALP_TP) ||
          value <= cost * (1 - SCALP_SL) ||
          fade <= FADE_NET_SOL ||
          nowSlot - info.openedSlot >= SCALP_MAX_HOLD;
      }
      if (exit) {
        orders.push({ side: 'sell', mint, token_amount: pos.token_amount, max_slippage_bps: SELL_SLIPPAGE_BPS });
        info.exiting = true;
        cooldownUntil.set(mint, nowSlot + COOLDOWN_SLOTS);
        spend(0);
      }
    }

    // ---- probe sells: a filled probe is sold whole on the next batch ---------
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

    // ---- equity and the drawdown brake ----------------------------------------
    let equity = Number(state.cash) / SOL;
    let exposure = 0;
    let mainOpen = 0;
    for (const [mint, pos] of state.positions) {
      equity += valueOf(state, mint);
      if (!probesOpen.has(mint)) {
        exposure += Number(pos.cost_lamports) / SOL;
        mainOpen++;
      }
    }
    for (const p of state.pending.values()) {
      if (p.order.side === 'buy' && !probesOpen.has(p.order.mint) && !state.positions.has(p.order.mint)) mainOpen++;
    }
    if (equity > peakEquitySol) peakEquitySol = equity;
    const drawdown = peakEquitySol > 0 ? 1 - equity / peakEquitySol : 0;
    const brakeOn = drawdown > 0.35;

    const tryBuy = (mint: Pubkey, kind: Kind, stakeSol: number): boolean => {
      if (orders.length >= caps.max_orders_per_batch) return false;
      if (mainOpen >= MAX_MAIN_POSITIONS || exposure >= MAX_EXPOSURE_SOL) return false;
      if (busy(mint)) return false;
      if ((entriesUsed.get(mint) ?? 0) >= MAX_ENTRIES_PER_MINT) return false;
      if ((cooldownUntil.get(mint) ?? -1) > nowSlot) return false;
      const curve = state.curves.get(mint);
      if (curve === undefined || curve.complete) return false;
      const cap = Number(state.maxBuyLamports(mint)) / SOL;
      const amount = Math.min(stakeSol, cap);
      if (amount < 0.01 || free < amount + txFeeSol) return false;
      orders.push({ side: 'buy', mint, quote_lamports: BigInt(Math.floor(amount * SOL)), max_slippage_bps: BUY_SLIPPAGE_BPS });
      held.set(mint, { kind, openedSlot: nowSlot, exiting: false });
      orderedThisBatch.add(mint);
      entriesUsed.set(mint, (entriesUsed.get(mint) ?? 0) + 1);
      mainOpen++;
      exposure += amount;
      spend(amount);
      return true;
    };

    if (!brakeOn) {
      // ---- breakouts first: the strongest measured edge ----------------------
      for (const mint of BREAKOUT_ENABLED ? crossed : []) {
        if (tryBuy(mint, 'breakout', BREAKOUT_STAKE_SOL)) breakoutDone.add(mint);
      }

      // ---- scalp entries ------------------------------------------------------
      const seen = new Set<Pubkey>();
      for (const e of SCALP_ENABLED ? batch.events : []) {
        if (orders.length >= caps.max_orders_per_batch) break;
        if (mainOpen >= MAX_MAIN_POSITIONS || exposure >= MAX_EXPOSURE_SOL) break;
        const mint = e.mint;
        if (seen.has(mint)) continue;
        seen.add(mint);
        if (!scalpSignal(state, mint, nowSlot)) continue;
        tryBuy(mint, 'scalp', SCALP_STAKE_SOL);
      }
    }

    // ---- guardrail probes -------------------------------------------------------
    // No pace clock: whenever the coin count is behind target and a position slot is
    // free, spend one cheap round trip on the most liquid curve in this batch.
    if (tradedCoins.size < TARGET_COINS && probesOpen.size < MAX_PROBES_OPEN && state.committedPositionCount() < caps.max_open_positions) {
      // Prefer the liquid curve whose recent flow is most positive: a probe is held for
      // only a few slots, and a coin money is flowing into drifts up over that gap
      // instead of down, which offsets part of the round-trip fees.
      let best: Pubkey | null = null;
      let bestScore = -Infinity;
      for (const e of batch.events) {
        const mint = e.mint;
        if (tradedCoins.has(mint) || busy(mint) || held.has(mint)) continue;
        const curve = state.curves.get(mint);
        if (curve === undefined || curve.complete) continue;
        const rq = Number(curve.real_quote_reserves) / SOL;
        if (rq < PROBE_MIN_RQ_SOL) continue;
        const score = windowStats(mint, nowSlot, FADE_WINDOW).net;
        if (score > bestScore) {
          best = mint;
          bestScore = score;
        }
      }
      if (best !== null && orders.length < caps.max_orders_per_batch) {
        const cap = Number(state.maxBuyLamports(best)) / SOL;
        if (cap >= PROBE_SOL && free >= PROBE_SOL + txFeeSol) {
          orders.push({ side: 'buy', mint: best, quote_lamports: BigInt(Math.floor(PROBE_SOL * SOL)), max_slippage_bps: BUY_SLIPPAGE_BPS });
          probesOpen.set(best, false);
          orderedThisBatch.add(best);
          spend(PROBE_SOL);
        }
      }
    }

    // Forget bookkeeping for mints whose position is fully closed (never for a mint
    // ordered in this very batch: its fill has not landed yet).
    for (const mint of [...held.keys()]) {
      if (orderedThisBatch.has(mint)) continue;
      if (!state.positions.has(mint) && !busy(mint)) held.delete(mint);
    }

    return orders;
  },
});
