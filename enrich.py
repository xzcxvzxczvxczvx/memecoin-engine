"""
enrich.py — turn raw provider data into (raw_facts, TokenFeatures).

This is the layer most worth improving over time: better bundle
de-anonymization and wash-trade detection = better scores. The MELT
paper's edge is mostly here, not in the scorer.

Right now it maps Birdeye fields + PumpPortal create-event into the 6
features. Where a true signal needs heavier computation (bundle graph,
honeypot sim) we leave a clearly-marked TODO and use a safe default.
"""
from typing import Tuple
from scoring import TokenFeatures
from datasource import BirdeyeClient


async def enrich(create_evt: dict, birdeye: BirdeyeClient) -> Tuple[dict, TokenFeatures]:
    mint = create_evt.get("mint") or create_evt.get("address", "")

    overview = await birdeye.token_overview(mint)
    security = await birdeye.token_security(mint)

    # --- raw facts for hard filters ---
    raw = {
        "mint": mint,
        "mint_revoked": security.get("mintAuthority") in (None, "", "11111111111111111111111111111111"),
        "freeze_revoked": security.get("freezeAuthority") in (None, "", "11111111111111111111111111111111"),
        "honeypot": False,            # TODO: sell-simulation via Jupiter quote
        "transfer_tax_pct": float(security.get("transferFeePercent", 0) or 0),
        "liquidity_usd": float(overview.get("liquidity", 0) or 0),
    }

    # --- features for scoring ---
    top10 = float(security.get("top10HolderPercent", 0) or 0)        # 0..1
    creator_pct = float(security.get("creatorPercentage", 0) or 0)   # 0..1
    holders = int(overview.get("holder", 0) or 0)
    trade_24h = int(overview.get("trade24h", 0) or 0)
    uniq_24h = int(overview.get("uniqueWallet24h", 0) or trade_24h)

    feats = TokenFeatures(
        # TODO: real bundle graph (group dev-funded wallets). Proxy = top10.
        bundle_hold_pct=top10,
        early_buyer_share=top10,        # TODO: first-N-buyer supply specifically
        dev_hold_pct=creator_pct,
        # TODO: real wash detection (same-wallet buy+sell). Rough proxy:
        wash_trade_ratio=max(0.0, 1.0 - (uniq_24h / trade_24h)) if trade_24h else 0.0,
        trader_num=uniq_24h,
        migration_velocity=(trade_24h / max(holders, 1)) if holders else 0.0,
    )
    return raw, feats
