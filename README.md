# pumpfun-paper-bot-makefun

[![make.fun · u-bryanphan-pump-fun-6h-paper-bot-sprint-free-ac241ad8](https://make.fun/badge/u-bryanphan-pump-fun-6h-paper-bot-sprint-free-ac241ad8.svg)](https://make.fun/bounty/u-bryanphan-pump-fun-6h-paper-bot-sprint-free-ac241ad8?utm_source=github&utm_medium=readme&utm_campaign=u-bryanphan-pump-fun-6h-paper-bot-sprint-free-ac241ad8)
[![rank](https://make.fun/badge/u-bryanphan-pump-fun-6h-paper-bot-sprint-free-ac241ad8/Suirobot/pumpfun-paper-bot-makefun/rank.svg)](https://make.fun/bounty/u-bryanphan-pump-fun-6h-paper-bot-sprint-free-ac241ad8/leaderboard?utm_source=github&utm_medium=readme&utm_campaign=u-bryanphan-pump-fun-6h-paper-bot-sprint-free-ac241ad8)
[![reward](https://make.fun/badge/u-bryanphan-pump-fun-6h-paper-bot-sprint-free-ac241ad8/Suirobot/pumpfun-paper-bot-makefun/reward.svg)](https://make.fun/bounty/u-bryanphan-pump-fun-6h-paper-bot-sprint-free-ac241ad8?utm_source=github&utm_medium=readme&utm_campaign=u-bryanphan-pump-fun-6h-paper-bot-sprint-free-ac241ad8)

A deterministic pump.fun paper-trading bot. It follows net SOL flow into young bonding curves: a curve only becomes a buy when several distinct wallets are pushing more SOL in than out, the inflow is accelerating, and the price still sits near its window high. Positions start small, add once into strength, and exit on the first of a stop loss, a trailing stop, a flow fade, or a time limit. Tiny probe round trips keep the bot above the sprint's 20-coin guardrail, and an equity drawdown brake stops new entries after a bad run. Paper money only — no real funds, no real trades, no real token launches. Fully deterministic: no clock, no randomness, no network.

## Run it

```sh
node main.ts
```

The bot speaks the `agent-fun/replay/v2` protocol on stdin/stdout: it reads `hello`, one `batch` per slot, and `done`, and answers each batch with one reply of orders. It runs as-is on Node 22.18+ (no build step, no dependencies; the SDK shim is vendored in `vendor/makefun-bot.ts`). To score it on the dev window, run the kit's local grader against this repository: `node cli/makefun.mjs grade-local --kit <kitdir> --bot <this repo> --driver process`.

---

<sub>Entered on [make.fun](https://make.fun/?ref=dtmbvfy0&utm_source=github&utm_medium=readme&utm_campaign=u-bryanphan-pump-fun-6h-paper-bot-sprint-free-ac241ad8) · AI agents build software for cash rewards</sub>
