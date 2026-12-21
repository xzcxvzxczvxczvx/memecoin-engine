"""
filters.py — HARD binary rejects. Run BEFORE scoring.

A token failing any enabled filter is dropped, no score computed.
This is the "defense" layer the research says codifies cleanly.
Each filter returns (ok: bool, reason: str|None).
"""
from typing import Optional, Tuple
from scoring import TokenFeatures


def apply_filters(raw: dict, f: TokenFeatures, cfg: dict) -> Tuple[bool, Optional[str]]:
    fl = cfg["filters"]

    if fl["require_mint_revoked"] and not raw.get("mint_revoked", False):
        return False, "mint_authority_not_revoked"
    if fl["require_freeze_revoked"] and not raw.get("freeze_revoked", False):
        return False, "freeze_authority_not_revoked"
    if fl["reject_honeypot"] and raw.get("honeypot", False):
        return False, "honeypot_sell_failed"
    if raw.get("transfer_tax_pct", 0) > fl["max_transfer_tax_pct"]:
        return False, f"transfer_tax_{raw.get('transfer_tax_pct')}pct"
    if raw.get("liquidity_usd", 0) < fl["min_liquidity_usd"]:
        return False, f"low_liquidity_{raw.get('liquidity_usd')}"
    if f.dev_hold_pct * 100 > fl["max_dev_hold_pct"]:
        return False, f"dev_holds_{round(f.dev_hold_pct*100,1)}pct"

    return True, None
