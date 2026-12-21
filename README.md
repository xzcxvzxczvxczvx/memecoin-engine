# memecoin-engine

A real-time screening-and-decision engine for brand-new Solana tokens. It streams freshly-created tokens,
enriches each with on-chain + market data, rejects the obvious rugs, scores early momentum, and emits a
trade/skip decision. Runs **dry-run by default**; live execution is opt-in.

```
ingest  →  enrich  →  filter  →  score  →  decide
```

## Pipeline
- **Ingest** (`datasource.py`) — `PumpPortalStream` subscribes to the new-token + trade websocket;
  `BirdeyeClient` / `DexScreenerClient` pull token metadata, liquidity and price, all behind one adapter
  interface so a source can be swapped out.
- **Enrich** (`enrich.py`) — assembles the per-token feature set (dev holding, early momentum window,
  activity rate, …).
- **Filter** (`filters.py`) — hard safety gates: mint & freeze authority revoked, honeypot sell
  simulation, max transfer tax, min liquidity, max dev hold.
- **Score** (`scoring.py`) — a transparent weighted scorecard (weights + thresholds live in
  `config.yaml`); below the cutoff it skips.
- **Decide** (`engine.py`) — wires the stages together and records each decision to SQLite.

## Config
Everything tunable is in `config.yaml` (mode, filter limits, scoring weights/thresholds, narrative
watchlist). API keys come from the environment (`BIRDEYE_API_KEY`) — see `.env.example`.

## Run
```
pip install -r requirements.txt
cp .env.example .env     # add your Birdeye key
python engine.py         # dry_run by default; set mode: live in config.yaml to execute
```

This is the decision engine only. Backtests, tuned strategy parameters, and wallet/trader datasets are
intentionally not included.
