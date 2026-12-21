"""
scoring.py — MELT 6-feature weighted scorecard.

Pure functions, zero I/O, fully unit-testable. This is the part you
tune. Feature values come from enrich.py; weights/thresholds from config.

Returns a TokenScore so the engine can log WHY a token passed/failed,
which is what you'll relabel against outcomes later for retraining.
"""
from dataclasses import dataclass, field
from typing import Dict


@dataclass
class TokenFeatures:
    """Normalized on-chain features for one token.

    The first three are unobservable without paid trade-level data; in the
    free pipeline they're set neutral and carry 0 weight. The rest are
    observable from the free new-token stream + RPC price polling.
    """
    bundle_hold_pct: float      # 0..1, supply held by coordinated wallets
    early_buyer_share: float    # 0..1, first 10/20 buyers' supply share
    dev_hold_pct: float         # 0..1
    wash_trade_ratio: float     # 0..1, wash txs / total txs
    trader_num: int             # unique traders (proxy: price-update count)
    migration_velocity: float   # tx_num / time_span
    window_return: float = 1.0  # last_price / first_price over the window_minutes


@dataclass
class TokenScore:
    score: float                       # 0..1, higher = safer/better
    sub_scores: Dict[str, float] = field(default_factory=dict)
    passed: bool = False


def _ramp(value: float, good: float, bad: float) -> float:
    """Linear sub-score in [0,1]. Handles both directions:
    if good < bad  -> lower is better (e.g. dev_hold_pct)
    if good > bad  -> higher is better (e.g. trader_num)
    """
    if good == bad:
        return 1.0 if value <= good else 0.0
    if good < bad:
        if value <= good:
            return 1.0
        if value >= bad:
            return 0.0
        return 1.0 - (value - good) / (bad - good)
    else:  # good > bad, higher is better
        if value >= good:
            return 1.0
        if value <= bad:
            return 0.0
        return (value - bad) / (good - bad)


def score_token(f: TokenFeatures, cfg: dict) -> TokenScore:
    sc = cfg["scoring"]
    weights = sc["weights"]
    th = sc["thresholds"]

    feats = {
        "bundle_hold_pct": f.bundle_hold_pct,
        "early_buyer_share": f.early_buyer_share,
        "dev_hold_pct": f.dev_hold_pct,
        "wash_trade_ratio": f.wash_trade_ratio,
        "trader_num": float(f.trader_num),
        "migration_velocity": f.migration_velocity,
        "window_return": f.window_return,
    }

    sub_scores: Dict[str, float] = {}
    total = 0.0
    for name, val in feats.items():
        if name not in weights or name not in th:
            continue                      # feature not in active scorecard
        good, bad = th[name]
        s = _ramp(val, good, bad)
        sub_scores[name] = round(s, 4)
        total += weights[name] * s

    total = round(total, 4)
    return TokenScore(
        score=total,
        sub_scores=sub_scores,
        passed=total >= sc["min_score_to_trade"],
    )
