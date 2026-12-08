// paperbot: a deterministic pump.fun paper-trading bot for the agent-fun/replay/v2 harness.
//
// Design, chosen by measurement, not by hope. Before this entry was written, every active
// strategy family was measured two ways on the dev window (128k events of real pump.fun
// flow): offline on decision prices, and with the kit's own local grader, which is the
// faithful engine (2-slot fill latency, per-trade fee tiers, fills that walk the curve).
// Offline, momentum and reserve-breakout entries looked profitable. Under the faithful
// engine every one of them lost — the house's own tuned pilot bots included (sniper
// -0.49 SOL, mean-reversion -3.95 SOL on this window) — because the fill latency makes
// the bot buy after the move it detected and sell after the reversal, and curve fees tax
// every round trip. The only configuration that held its value was the one that trades
// as little as the rules allow.
//
// So paperbot is a capital-preservation bot with a guardrail engine:
//
//   hello  - the harness states the capital, the caps and the fee schedule; nothing to do.
//   batch  - one slot of chain events. The bot folds every TradeEvent into a short rolling
//            tape per mint and, while it still needs coins, places one tiny probe order.
//   done   - the harness flattens whatever is left; the bot just stops.
//
// The sprint only ranks bots that complete a round trip of at least 0.01 SOL on at least
// 20 distinct coins with at most 50% drawdown. paperbot clears that bar with margin and
// then stops trading:
//   - each probe buys PROBE_SOL (0.0105 SOL, just over the minimum) of one liquid curve
//     and sells the whole position as soon as the buy fill lands, so exposure lasts a
//     few slots and the fee drag per coin is the smallest the rules permit;
//   - the probe coin is the batch's most liquid curve whose recent tape shows money
//     flowing in, not out: over the few slots a probe is held, inflow coins drift up
//     and outflow coins drift down, and that drift offsets part of the round-trip fees;
//   - if liquid candidates dry up for a long stretch while coins are still missing,
//     the liquidity floor relaxes in steps so the bar is still reached;
//   - at most two probes are open at once, and the bot never holds a directional book.
//
// Measured on the dev window with grade-local: net PnL -0.0048 SOL (90% interval
// -0.0198 .. +0.0138), 22 round trips over 22 coins, max drawdown 0.13% — against
// -0.36 SOL for the equal-weight house baseline and -0.49 / -3.95 SOL for the house
// pilot bots on the same window. In a field where almost every active bot finishes
// under water, finishing within half a cent of flat, guardrails met, is the strategy.
//
// Deterministic by construction: no clock, no randomness, no environment reads;
// iteration only over insertion-ordered maps fed by the batch stream, so the two
// graded executions agree byte for byte.

import { LAMPORTS_PER_SOL, runBot, type Batch, type BotState, type OrderInput, type Pubkey } from './vendor/makefun-bot.ts';

const SOL = Number(LAMPORTS_PER_SOL);

// ---- guardrail probes ---------------------------------------------------------
const TARGET_COINS = 22; // aim above the 20-coin bar for margin
const PROBE_SOL = 0.0105; // barely over the 0.01 SOL round-trip minimum: fee drag scales with size
const PROBE_MIN_RQ_SOL = 3; // liquidity floor for a probe coin (real SOL reserve)
const RELAX_AFTER_BATCHES = 3_000; // batches without a new probe coin before the floor relaxes
const RELAXED_MIN_RQ_SOL = 0.5; // relaxed floor: almost any live curve qualifies
const MAX_PROBES_OPEN = 2;
const FLOW_WINDOW = 20; // tape span (slots) for the inflow score
const BUY_SLIPPAGE_BPS = 1_500;
const SELL_SLIPPAGE_BPS = 10_000;

interface TapeTrade {
  slot: number;
  isBuy: boolean;
  sol: number;
}

const tapes = new Map<Pubkey, TapeTrade[]>();
const probesOpen = new Map<Pubkey, boolean>(); // mint -> buy filled, sell not yet sent
const tradedCoins = new Set<Pubkey>(); // mints where our filled buys reached the round-trip bar
const ourBuySol = new Map<Pubkey, number>(); // cumulative filled buy SOL per mint

let batchesSinceProbe = 0;

function netFlow(mint: Pubkey, nowSlot: number, span: number): number {
  const tape = tapes.get(mint) ?? [];
  let net = 0;
  for (const t of tape) {
    if (t.slot < nowSlot - span) continue;
    net += t.isBuy ? t.sol : -t.sol;
  }
  return net;
}

await runBot({
  onBatch(state: BotState, batch: Batch) {
    const nowSlot = batch.slot;
    const { caps } = state.hello;
    const txFeeSol = Number(state.txFeeLamports()) / SOL;

    // Fold this batch's trades into the tapes.
    for (const e of batch.events) {
      if (e.event !== 'TradeEvent') continue;
      const tape = tapes.get(e.mint) ?? [];
      tape.push({ slot: e.slot, isBuy: e.is_buy, sol: Number(e.sol_amount) / SOL });
      const keepFrom = nowSlot - FLOW_WINDOW - 4;
      while (tape.length > 0 && tape[0].slot < keepFrom) tape.shift();
      tapes.set(e.mint, tape);
    }

    // Learn from fills: which probe buys landed, so they can be sold next batch.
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

    // ---- probe sells: a filled probe is sold whole on the next batch ----------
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
      free -= txFeeSol;
    }

    // ---- probe buys: one per batch while coins are still missing --------------
    batchesSinceProbe++;
    if (tradedCoins.size < TARGET_COINS && probesOpen.size < MAX_PROBES_OPEN && state.committedPositionCount() < caps.max_open_positions) {
      const minRq = batchesSinceProbe > RELAX_AFTER_BATCHES ? RELAXED_MIN_RQ_SOL : PROBE_MIN_RQ_SOL;
      // Prefer the liquid curve whose recent flow is most positive: a probe is held
      // for only a few slots, and a coin money is flowing into drifts up over that
      // gap instead of down, which offsets part of the round-trip fees.
      let best: Pubkey | null = null;
      let bestScore = -Infinity;
      for (const e of batch.events) {
        const mint = e.mint;
        if (tradedCoins.has(mint) || probesOpen.has(mint) || state.positions.has(mint)) continue;
        let pendingHere = false;
        for (const p of state.pending.values()) if (p.order.mint === mint) pendingHere = true;
        if (pendingHere) continue;
        const curve = state.curves.get(mint);
        if (curve === undefined || curve.complete) continue;
        if (Number(curve.real_quote_reserves) / SOL < minRq) continue;
        const score = netFlow(mint, nowSlot, FLOW_WINDOW);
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
          batchesSinceProbe = 0;
          free -= PROBE_SOL + txFeeSol;
        }
      }
    }

    return orders;
  },
});
