"""
engine.py — wires it all together: ingest -> enrich -> filter -> score -> decide.

mode=dry_run  : logs every decision + (later) outcome. Executes nothing.
mode=live     : calls executor.buy(). Build/enable last, after tuning.

Config is re-read per token, so /config edits take effect live.
Every decision is persisted to SQLite for relabeling/retraining.
"""
import os
import json
import asyncio
import logging
import sqlite3
from datetime import datetime, timezone

import yaml
from dotenv import load_dotenv

from datasource import PumpPortalStream, BirdeyeClient
from enrich import enrich
from filters import apply_filters
from scoring import score_token

load_dotenv()
CONFIG_PATH = os.getenv("CONFIG_PATH", "config.yaml")
DB_PATH = os.getenv("DB_PATH", "decisions.db")
log = logging.getLogger("trench")


def load_config() -> dict:
    with open(CONFIG_PATH) as f:
        return yaml.safe_load(f)


def init_db():
    db = sqlite3.connect(DB_PATH)
    db.execute("""CREATE TABLE IF NOT EXISTS decisions(
        ts TEXT, mint TEXT, action TEXT, reason TEXT,
        score REAL, sub_scores TEXT, features TEXT, outcome REAL)""")
    db.commit()
    return db


def record(db, mint, action, reason, score, sub, feats):
    db.execute(
        "INSERT INTO decisions VALUES (?,?,?,?,?,?,?,?)",
        (datetime.now(timezone.utc).isoformat(), mint, action, reason,
         score, json.dumps(sub), json.dumps(feats), None))
    db.commit()


async def run():
    cfg = load_config()
    logging.basicConfig(level=cfg.get("log_level", "INFO"))
    db = init_db()

    birdeye = BirdeyeClient(cfg["birdeye"]["base_url"], cfg["birdeye"]["chain"],
                            os.getenv("BIRDEYE_API_KEY"))
    stream = PumpPortalStream(cfg["pumpportal"]["ws_url"])

    log.info("trench-bot starting in %s mode", cfg["mode"].upper())

    async for evt in stream.new_tokens():
        cfg = load_config()  # hot-reload strategy each launch
        try:
            raw, feats = await enrich(evt, birdeye)
        except Exception as e:
            log.warning("enrich failed: %s", e)
            continue

        mint = raw["mint"]
        ok, reason = apply_filters(raw, feats, cfg)
        if not ok:
            log.info("FILTER  %s  reject=%s", mint[:8], reason)
            record(db, mint, "filtered", reason, 0.0, {}, vars(feats))
            continue

        ts = score_token(feats, cfg)
        if not ts.passed:
            log.info("SKIP    %s  score=%.2f", mint[:8], ts.score)
            record(db, mint, "skip", "below_threshold", ts.score,
                   ts.sub_scores, vars(feats))
            continue

        # PASSED
        if cfg["mode"] == "live":
            log.info("BUY     %s  score=%.2f  (LIVE)", mint[:8], ts.score)
            # from executor import buy; await buy(mint, cfg)   # enable when ready
            record(db, mint, "buy", "live", ts.score, ts.sub_scores, vars(feats))
        else:
            log.info("WOULD-BUY %s  score=%.2f  (dry-run)", mint[:8], ts.score)
            record(db, mint, "would_buy", "dry_run", ts.score,
                   ts.sub_scores, vars(feats))


if __name__ == "__main__":
    asyncio.run(run())
