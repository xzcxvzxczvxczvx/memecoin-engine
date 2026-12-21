"""
datasource.py — provider adapters behind one interface.

Swap providers without touching engine logic. Implemented:
  - PumpPortalStream: WebSocket new-token + trade feed (free, no key)
  - BirdeyeClient:    REST token analytics (needs BIRDEYE_API_KEY)

enrich.py turns the raw responses here into TokenFeatures.

strat6 (narrative) adds:
  - DexScreenerClient: free, keyless. Boosts + token-profiles + trending +
    per-token socials. This is the free narrative-attention aggregator — boosts
    (someone paying to promote) and trending are proxies for "a narrative is
    forming"; socials give the X handle to follow for mention velocity.
"""
import json
import os
import asyncio
import time
from typing import AsyncIterator, Optional

import aiohttp
import websockets


class PumpPortalStream:
    """Yields newly-created pump.fun tokens as dicts."""

    def __init__(self, ws_url: str):
        self.ws_url = ws_url

    async def new_tokens(self) -> AsyncIterator[dict]:
        async for ws in websockets.connect(self.ws_url, ping_interval=20):
            try:
                await ws.send(json.dumps({"method": "subscribeNewToken"}))
                async for msg in ws:
                    data = json.loads(msg)
                    if data.get("txType") == "create" or "mint" in data:
                        yield data
            except websockets.ConnectionClosed:
                await asyncio.sleep(2)
                continue


class BirdeyeClient:
    def __init__(self, base_url: str, chain: str, api_key: Optional[str]):
        self.base_url = base_url.rstrip("/")
        self.chain = chain
        self.api_key = api_key or os.getenv("BIRDEYE_API_KEY", "")

    def _headers(self):
        return {"X-API-KEY": self.api_key, "x-chain": self.chain}

    async def token_overview(self, mint: str) -> dict:
        url = f"{self.base_url}/defi/token_overview"
        async with aiohttp.ClientSession() as s:
            async with s.get(url, params={"address": mint},
                             headers=self._headers(), timeout=10) as r:
                if r.status != 200:
                    return {}
                return (await r.json()).get("data", {}) or {}

    async def token_security(self, mint: str) -> dict:
        url = f"{self.base_url}/defi/token_security"
        async with aiohttp.ClientSession() as s:
            async with s.get(url, params={"address": mint},
                             headers=self._headers(), timeout=10) as r:
                if r.status != 200:
                    return {}
                return (await r.json()).get("data", {}) or {}


class DexScreenerClient:
    """Free, keyless DexScreener adapter — the strat6 narrative-attention source.

    Endpoints used (all GET, no auth, ~60 req/min):
      /token-boosts/latest/v1   — recently boosted tokens (paid promotion)
      /token-boosts/top/v1      — most-boosted tokens right now
      /token-profiles/latest/v1 — newly-created token profiles (desc + socials)
      /tokens/v1/{chain}/{addrs}— per-token pairs incl. info.socials + boosts
      /latest/dex/search        — search by name/ticker (narrative keyword match)

    We keep everything defensive: any non-200 or shape surprise -> [] / {}, so a
    provider hiccup can't wedge the engine.
    """

    BASE = "https://api.dexscreener.com"

    def __init__(self, chain: str = "solana", base_url: Optional[str] = None):
        self.chain = chain
        self.base = (base_url or self.BASE).rstrip("/")

    async def _get(self, path: str, params: Optional[dict] = None):
        url = f"{self.base}{path}"
        try:
            async with aiohttp.ClientSession() as s:
                async with s.get(url, params=params, timeout=10) as r:
                    if r.status != 200:
                        return None
                    return await r.json()
        except Exception:
            return None

    @staticmethod
    def _socials(info: dict) -> dict:
        """Flatten DexScreener token `info` into {websites, socials{type:url}}."""
        info = info or {}
        socials = {}
        for s in info.get("socials", []) or []:
            t = (s.get("type") or s.get("platform") or "").lower()
            u = s.get("url") or s.get("handle") or ""
            if t and u:
                socials[t] = u
        websites = [w.get("url") for w in (info.get("websites") or []) if w.get("url")]
        return {"socials": socials, "websites": websites}

    async def latest_boosts(self) -> list:
        """Recently boosted tokens on our chain. Boost = someone paid to promote."""
        data = await self._get("/token-boosts/latest/v1")
        rows = data if isinstance(data, list) else (data or {}).get("data", [])
        return [r for r in (rows or []) if r.get("chainId") == self.chain]

    async def top_boosts(self) -> list:
        data = await self._get("/token-boosts/top/v1")
        rows = data if isinstance(data, list) else (data or {}).get("data", [])
        return [r for r in (rows or []) if r.get("chainId") == self.chain]

    async def latest_profiles(self) -> list:
        """New token profiles (description + social links) on our chain."""
        data = await self._get("/token-profiles/latest/v1")
        rows = data if isinstance(data, list) else (data or {}).get("data", [])
        return [r for r in (rows or []) if r.get("chainId") == self.chain]

    async def token_pairs(self, addresses) -> list:
        """Per-token market + info (socials, boosts, price, liq). Up to 30 addrs."""
        if isinstance(addresses, str):
            addresses = [addresses]
        addrs = ",".join(addresses[:30])
        data = await self._get(f"/tokens/v1/{self.chain}/{addrs}")
        return data if isinstance(data, list) else (data or {}).get("pairs", []) or []

    async def search(self, query: str) -> list:
        """Keyword/ticker search — the on-chain narrative-match primitive."""
        data = await self._get("/latest/dex/search", {"q": query})
        pairs = (data or {}).get("pairs", []) or []
        return [p for p in pairs if p.get("chainId") == self.chain]

    async def narrative_candidates(
        self, poll_seconds: int = 30
    ) -> AsyncIterator[dict]:
        """Yield deduped narrative candidates from boosts + profiles.

        Each yield is a normalized dict the enrich layer can score:
          {mint, source, boost_amount, boost_total, description, socials,
           websites, url, first_seen}
        A token is a candidate when it is boosted (attention $) or freshly
        profiled with socials. Dedup by mint across polls; re-emit only on a
        rising boost total (narrative strengthening).
        """
        seen: dict = {}  # mint -> last boost_total we emitted on
        while True:
            batch = {}
            for row in await self.latest_boosts() + await self.top_boosts():
                mint = row.get("tokenAddress")
                if not mint:
                    continue
                links = self._socials({"socials": row.get("links", []),
                                       "websites": []})
                batch[mint] = {
                    "mint": mint,
                    "source": "boost",
                    "boost_amount": float(row.get("amount", 0) or 0),
                    "boost_total": float(row.get("totalAmount", 0) or 0),
                    "description": row.get("description", "") or "",
                    "socials": links["socials"],
                    "websites": [],
                    "url": row.get("url", ""),
                }
            for row in await self.latest_profiles():
                mint = row.get("tokenAddress")
                if not mint or mint in batch:
                    continue
                links = self._socials({"socials": row.get("links", []),
                                       "websites": []})
                batch[mint] = {
                    "mint": mint,
                    "source": "profile",
                    "boost_amount": 0.0,
                    "boost_total": 0.0,
                    "description": row.get("description", "") or "",
                    "socials": links["socials"],
                    "websites": [],
                    "url": row.get("url", ""),
                }

            now = time.time()
            for mint, cand in batch.items():
                prev = seen.get(mint)
                # emit if new, or boost total rose (narrative strengthening)
                if prev is None or cand["boost_total"] > prev:
                    seen[mint] = cand["boost_total"]
                    cand["first_seen"] = now
                    yield cand

            await asyncio.sleep(poll_seconds)
