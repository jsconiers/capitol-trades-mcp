# /// script
# requires-python = ">=3.10"
# dependencies = [
#     "fastmcp>=2.0.0",
#     "httpx>=0.27.0",
#     "beautifulsoup4>=4.12.0",
#     "lxml>=5.0.0",
# ]
# ///
"""
Capitol Trades MCP Server -- Python / FastMCP port of anguslin/mcp-capitol-trades,
extended with feed, lookup, filter, ranking, compliance and export tools.

Reads US politician stock-trade disclosures from https://www.capitoltrades.com.
No API key required.

DATA SOURCE: capitoltrades.com is a Next.js App Router app on Vercel. Each
/trades page embeds its trade records as structured JSON inside the React Server
Component flight stream (self.__next_f.push([1,"..."]) script chunks), under a
table component's "data" array. This server reads that JSON directly rather than
scraping presentational HTML. Issuer search pages embed issuer entities the same
way; the politician list page renders cards, so those are parsed from anchors.

Tools:
  Core (original surface):
    get_politician_trades, get_top_traded_assets, get_politician_stats,
    get_asset_stats, get_buy_momentum_assets, get_party_buy_momentum
  Feeds & lookups:
    get_recent_trades, search_politicians, search_issuers, get_trade_detail
  Filter dimensions:
    get_trades_by_sector, get_trades_by_state, get_trades_by_owner,
    get_trades_by_chamber
  Rankings & analytics:
    get_largest_trades, get_most_active_politicians, get_sector_momentum,
    get_politician_net_positions
  Compliance / disclosure quality:
    get_late_filings, get_disclosure_gap_leaderboard
  Cross-referencing:
    get_congress_activity_for_tickers
  Output / convenience:
    export_trades_csv, get_trades_in_date_range

Run (stdio):   uv run capital_trades_mcp.py
Verbose logs:  DEBUG=true uv run capital_trades_mcp.py
"""

from __future__ import annotations

import asyncio
import csv
import io
import json
import logging
import os
import re
import sys
import time
from datetime import date
from typing import Annotated, Any, Literal, Optional
from urllib.parse import (
    parse_qsl,
    quote,
    urlencode,
    urljoin,
    urlparse,
    urlunparse,
)

import httpx
from bs4 import BeautifulSoup
from fastmcp import FastMCP
from pydantic import Field

# ---------------------------------------------------------------------------
# Configuration & logging
# ---------------------------------------------------------------------------

BASE_URL = "https://www.capitoltrades.com"
TRADES_URL = f"{BASE_URL}/trades"
ISSUERS_URL = f"{BASE_URL}/issuers"
POLITICIANS_URL = f"{BASE_URL}/politicians"

REQUEST_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
    ),
    "Accept": (
        "text/html,application/xhtml+xml,application/xml;q=0.9,"
        "image/webp,*/*;q=0.8"
    ),
    "Accept-Language": "en-US,en;q=0.5",
}

PAGE_DELAY_SECONDS = 0.5   # politeness delay between paginated requests
REQUEST_TIMEOUT = 60.0     # seconds
CACHE_TTL_SECONDS = 600    # 10 minutes (matches the original ID cache TTL)

# Caps for the client-side filtering / ranking tools: how many recent trades to
# pull before filtering or aggregating. Larger = more complete, but slower.
WINDOW_SAMPLE_CAP = 500
STATS_CAP = 200
STOCK_ACT_DAYS = 45
_PARTIES = ("Democrat", "Republican", "Independent", "Libertarian", "Other")

# IMPORTANT: a stdio MCP server must keep stdout reserved for the protocol.
# Every log line therefore goes to stderr.
logging.basicConfig(
    stream=sys.stderr,
    level=logging.DEBUG if os.environ.get("DEBUG") == "true" else logging.INFO,
    format="%(asctime)s [capitol-trades] %(levelname)s %(message)s",
)
log = logging.getLogger("capitol-trades")

# ---------------------------------------------------------------------------
# In-memory TTL cache for slug lookups (mirrors the original 10-minute Map)
# ---------------------------------------------------------------------------

_id_cache: dict[str, tuple[str, float]] = {}


def _cache_get(key: str) -> Optional[str]:
    hit = _id_cache.get(key)
    if hit and (time.monotonic() - hit[1]) < CACHE_TTL_SECONDS:
        return hit[0]
    return None


def _cache_set(key: str, value: str) -> None:
    _id_cache[key] = (value, time.monotonic())


# ---------------------------------------------------------------------------
# HTTP
# ---------------------------------------------------------------------------

_client: Optional[httpx.AsyncClient] = None


def _get_client() -> httpx.AsyncClient:
    global _client
    if _client is None:
        _client = httpx.AsyncClient(
            headers=REQUEST_HEADERS,
            timeout=REQUEST_TIMEOUT,
            follow_redirects=True,
        )
    return _client


async def _fetch_html(url: str) -> str:
    resp = await _get_client().get(url)
    resp.raise_for_status()
    return resp.text


# ---------------------------------------------------------------------------
# Flight-data extraction
#
# Trade records live in the Next.js App Router RSC flight stream as plain JSON
# objects, each starting with the key "_issuerId". A single logical chunk can be
# split across several push() calls, so we concatenate every push string payload
# first, then scan the buffer with a JSON decoder (which handles the nested
# issuer/politician objects correctly).
# ---------------------------------------------------------------------------

_PUSH_RE = re.compile(r'self\.__next_f\.push\((\[.*?\])\)</script>', re.S)
_TRADE_NEEDLE = '{"_issuerId":'
_TOTAL_PAGES_RE = re.compile(r'"totalPages":(\d+)')


def _extract_flight(html: str) -> str:
    """Concatenate all __next_f flight-chunk string payloads into one buffer."""
    parts: list[str] = []
    for raw in _PUSH_RE.findall(html):
        try:
            chunk = json.loads(raw)
        except json.JSONDecodeError:
            continue
        if isinstance(chunk, list) and len(chunk) >= 2 and isinstance(chunk[1], str):
            parts.append(chunk[1])
    return "".join(parts)


def _extract_total_pages(html: str) -> Optional[int]:
    m = _TOTAL_PAGES_RE.search(_extract_flight(html))
    return int(m.group(1)) if m else None


def _format_name(pol: dict) -> str:
    first = pol.get("nickname") or pol.get("firstName") or ""
    last = pol.get("lastName") or ""
    return f"{first} {last}".strip()


def _normalize_trade(obj: dict, index: int) -> dict[str, Any]:
    """Map a raw flight trade object onto the server's output schema.

    Preserves the keys the aggregations rely on (issuer.name/ticker,
    politician.name/party/chamber, transaction.type) and adds the richer
    fields the JSON source provides.
    """
    issuer = obj.get("issuer") or {}
    pol = obj.get("politician") or {}
    gap = obj.get("reportingGap")
    value = obj.get("value")
    return {
        "index": index,
        "txId": obj.get("_txId"),
        "politician": {
            "name": _format_name(pol),
            "firstName": pol.get("firstName"),
            "lastName": pol.get("lastName"),
            "party": (pol.get("party") or "").capitalize(),
            "chamber": (pol.get("chamber") or "").capitalize(),
            "state": (pol.get("_stateId") or "").upper(),
            "id": obj.get("_politicianId"),
        },
        "issuer": {
            "name": issuer.get("issuerName") or "Unknown",
            "ticker": issuer.get("issuerTicker") or "N/A",
            "symbol": _clean_symbol(issuer.get("issuerTicker")),
            "sector": issuer.get("sector"),
            "country": (issuer.get("country") or "").upper() or None,
            "id": obj.get("_issuerId"),
        },
        "dates": {
            "disclosure": obj.get("pubDate"),
            "trade": obj.get("txDate"),
            "reportingGap": f"{gap} days" if gap is not None else "",
            "reportingGapDays": gap,
        },
        "transaction": {
            "type": (obj.get("txType") or "").lower(),
            "typeExtended": obj.get("txTypeExtended"),
            "price": obj.get("price"),
            "value": value,
            "size": f"${value:,}" if isinstance(value, (int, float)) else "",
            "owner": obj.get("owner"),
            "comment": obj.get("comment"),
        },
    }


def _parse_trades_page(html: str) -> list[dict[str, Any]]:
    """Extract trade records from the page's embedded RSC flight JSON."""
    flight = _extract_flight(html)
    decoder = json.JSONDecoder()
    trades: list[dict[str, Any]] = []
    i = 0
    while True:
        j = flight.find(_TRADE_NEEDLE, i)
        if j == -1:
            break
        try:
            obj, end = decoder.raw_decode(flight, j)
        except json.JSONDecodeError:
            i = j + len(_TRADE_NEEDLE)
            continue
        if isinstance(obj, dict) and "_txId" in obj:
            trades.append(_normalize_trade(obj, len(trades) + 1))
        i = end
    return trades


def _parse_issuer_entities(html: str) -> list[dict[str, Any]]:
    """Extract issuer entities from an /issuers search page's flight JSON.

    Issuer entities also start with "_issuerId" but carry "issuerName"/"stats"
    and (unlike trades) no "_txId".
    """
    flight = _extract_flight(html)
    decoder = json.JSONDecoder()
    out: list[dict[str, Any]] = []
    seen: set = set()
    i = 0
    while True:
        j = flight.find(_TRADE_NEEDLE, i)
        if j == -1:
            break
        try:
            obj, end = decoder.raw_decode(flight, j)
        except json.JSONDecodeError:
            i = j + len(_TRADE_NEEDLE)
            continue
        i = end
        if isinstance(obj, dict) and "issuerName" in obj and "_txId" not in obj:
            iid = obj.get("_issuerId")
            if iid in seen:
                continue
            seen.add(iid)
            stats = obj.get("stats") or {}
            out.append(
                {
                    "id": iid,
                    "name": obj.get("issuerName"),
                    "ticker": obj.get("issuerTicker"),
                    "sector": obj.get("sector"),
                    "countTrades": stats.get("countTrades"),
                    "countPoliticians": stats.get("countPoliticians"),
                    "volume": stats.get("volume"),
                    "lastTraded": stats.get("dateLastTraded"),
                }
            )
    return out


def _parse_politician_cards(html: str) -> list[dict[str, Any]]:
    """Parse politician results from /politicians page anchors + card text.

    The id is taken from the /politicians/<id> href (reliable); name, party,
    state and counts are parsed best-effort from the card's text content.
    """
    soup = BeautifulSoup(html, "lxml")
    out: list[dict[str, Any]] = []
    seen: set = set()
    for a in soup.select('a[href^="/politicians/"]'):
        href = a.get("href", "")
        pid = href.split("/politicians/")[1].split("?")[0].split("#")[0].strip()
        if not pid or pid in seen:
            continue
        seen.add(pid)
        text = a.get_text(" ", strip=True)
        name: Optional[str] = text or None
        party: Optional[str] = None
        state: Optional[str] = None
        for p in _PARTIES:
            k = text.find(p)
            if k > 0:
                name = text[:k].strip() or None
                party = p
                rest = text[k + len(p):]
                ti = rest.find("Trades")
                state = (rest[:ti].strip() or None) if ti > 0 else None
                break

        def _num(label: str) -> Optional[int]:
            m = re.search(label + r"\s*([\d,]+)", text)
            return int(m.group(1).replace(",", "")) if m else None

        out.append(
            {
                "id": pid,
                "name": name,
                "party": party,
                "state": state,
                "trades": _num("Trades"),
                "issuers": _num("Issuers"),
                "profileUrl": f"{BASE_URL}{href}",
            }
        )
    return out


# ---------------------------------------------------------------------------
# Pagination
# ---------------------------------------------------------------------------


def _with_page(url: str, page: int) -> str:
    """Return ``url`` with ``page=<page>`` set, dropping any existing page."""
    parts = urlparse(url)
    query = [(k, v) for k, v in parse_qsl(parts.query) if k != "page"]
    query.append(("page", str(page)))
    return urlunparse(parts._replace(query=urlencode(query)))


async def _scrape_trades(url: str, limit: int = 50) -> list[dict[str, Any]]:
    """Page through the /trades results, accumulating up to ``limit`` trades.

    Reads ``totalPages`` from the first page's flight data and stops there, so
    we never over-request past the end of the result set.
    """
    all_trades: list[dict[str, Any]] = []
    page = 1
    total_pages: Optional[int] = None
    while len(all_trades) < limit:
        page_url = _with_page(url, page)
        log.debug("Fetching page %d: %s", page, page_url)
        try:
            html = await _fetch_html(page_url)
        except Exception as exc:  # noqa: BLE001
            log.debug("Error fetching page %d: %s", page, exc)
            if page == 1:
                raise
            break
        if total_pages is None:
            total_pages = _extract_total_pages(html)
            log.debug("total_pages=%s", total_pages)
        page_trades = _parse_trades_page(html)
        if not page_trades:
            break
        for trade in page_trades:
            if len(all_trades) < limit:
                trade["index"] = len(all_trades) + 1
                all_trades.append(trade)
        if len(all_trades) >= limit:
            break
        if total_pages is not None and page >= total_pages:
            break
        page += 1
        await asyncio.sleep(PAGE_DELAY_SECONDS)
    log.debug("Total trades scraped: %d", len(all_trades))
    return all_trades


# Brief cache of full window scrapes, keyed by look-back days, so several
# analytical tools invoked back-to-back share one fetch instead of each
# re-paginating the site. Stores the largest scrape seen plus whether it
# exhausted the window ("complete"); a later request for a larger cap on an
# incomplete entry re-scrapes.
WINDOW_CACHE_TTL = 60  # seconds
_window_cache: dict[int, dict] = {}


async def _scrape_window(days: int, cap: int = WINDOW_SAMPLE_CAP) -> list[dict[str, Any]]:
    """Pull up to ``cap`` of the most-recent trades over the look-back window.

    Cached briefly per ``days`` (see WINDOW_CACHE_TTL) so back-to-back ranking,
    filter and compliance tools share one fetch instead of re-paginating.
    """
    now = time.monotonic()
    hit = _window_cache.get(days)
    if hit and (now - hit["ts"]) < WINDOW_CACHE_TTL:
        if hit["complete"] or len(hit["trades"]) >= cap:
            log.debug(
                "window cache hit days=%s cap=%s (have=%d complete=%s)",
                days, cap, len(hit["trades"]), hit["complete"],
            )
            return hit["trades"][:cap]
    trades = await _scrape_trades(f"{TRADES_URL}?txDate={days}d", cap)
    _window_cache[days] = {
        "trades": trades,
        "ts": now,
        "complete": len(trades) < cap,  # stopped before cap => window exhausted
    }
    return trades


# ---------------------------------------------------------------------------
# Slug resolution (issuer / politician) -- reads anchor links from the search
# pages; the filter URLs expect these slugs/ids.
# ---------------------------------------------------------------------------


def _extract_links(html: str, base: str) -> list[str]:
    soup = BeautifulSoup(html, "lxml")
    hrefs: list[str] = []
    seen: set[str] = set()
    for a in soup.select("a[href]"):
        href = a.get("href")
        if not href or href in seen:
            continue
        seen.add(href)
        try:
            hrefs.append(urljoin(base, href))
        except Exception:  # noqa: BLE001
            hrefs.append(href)
    return hrefs


async def _resolve_slug(query: str, kind: str) -> str:
    """Resolve an issuer/politician query string to its Capitol Trades slug."""
    cache_key = f"{kind}:{query.lower()}"
    cached = _cache_get(cache_key)
    if cached:
        log.debug("Cache hit for %s: %s", kind, query)
        return cached

    search_url = f"{BASE_URL}/{kind}?search={quote(query)}"
    links = _extract_links(await _fetch_html(search_url), search_url)
    target = next((h for h in links if f"{kind}/" in h), None)
    if not target:
        raise ValueError(f'Could not find {kind[:-1]} page for "{query}"')

    slug = target.split(f"{kind}/")[1].split("?")[0].split("#")[0].strip()
    if not slug:
        raise ValueError(f"Could not extract {kind[:-1]} id from URL: {target}")

    _cache_set(cache_key, slug)
    return slug


async def _get_issuer_id(symbol: str) -> str:
    return await _resolve_slug(symbol, "issuers")


async def _get_politician_id(politician: str) -> str:
    return await _resolve_slug(politician, "politicians")


async def _resolve_trade_filters(
    symbol: Optional[str],
    politician: Optional[str],
    party: Optional[str],
    type: Optional[list[str]],
    days: int,
) -> tuple[str, dict]:
    """Build the /trades query URL + an echo of the applied filters.

    Shared by get_politician_trades and export_trades_csv.
    """
    type = type or []
    params: list[tuple[str, str]] = []
    if symbol:
        params.append(("issuer", await _get_issuer_id(symbol)))
    if politician:
        params.append(("politician", await _get_politician_id(politician)))
    if party is not None:
        params.append(("party", party.lower()))

    all_types = {"BUY", "SELL", "RECEIVE", "EXCHANGE"}
    has_all_types = len(type) == 4 and set(type) == all_types
    is_all = len(type) == 0 or has_all_types
    if not is_all and type:
        params.append(("txType", ",".join(t.lower() for t in type)))

    params.append(("txDate", f"{days}d"))
    url = f"{TRADES_URL}?{urlencode(params)}"
    filters = {
        "symbol": symbol or None,
        "politician": politician or None,
        "party": party or "ALL",
        "type": "ALL" if is_all else type,
        "days": days,
    }
    return url, filters


# ---------------------------------------------------------------------------
# Pure aggregation / filter helpers (operate on already-scraped trade dicts;
# no I/O, which keeps them unit-testable without hitting the network)
# ---------------------------------------------------------------------------


def _tx_type(trade: dict) -> str:
    return (trade.get("transaction", {}).get("type") or "").lower()


def _value_of(trade: dict) -> float:
    v = trade.get("transaction", {}).get("value")
    return v if isinstance(v, (int, float)) else 0


def _buy_sell_ratio(buys: int, sells: int):
    if sells > 0:
        return round(buys / sells, 2)
    return buys if buys > 0 else 0


def _agg_top_traded(trades: list[dict], limit: int, days: int) -> dict:
    counts: dict[str, dict] = {}
    for t in trades:
        name = t["issuer"]["name"] or "Unknown"
        entry = counts.setdefault(
            name, {"count": 0, "ticker": t["issuer"]["ticker"]}
        )
        entry["count"] += 1
        if t["issuer"]["ticker"] and t["issuer"]["ticker"] != "N/A":
            entry["ticker"] = t["issuer"]["ticker"]
    ranked = sorted(
        (
            {"issuer": n, "ticker": d["ticker"], "symbol": _clean_symbol(d["ticker"]), "tradeCount": d["count"]}
            for n, d in counts.items()
        ),
        key=lambda x: x["tradeCount"],
        reverse=True,
    )[:limit]
    return {
        "limit": limit,
        "days": days,
        "totalAssets": len(ranked),
        "assets": ranked,
    }


def _agg_politician_stats(trades: list[dict], politician: str, days: int) -> dict:
    buys = sum(1 for t in trades if _tx_type(t) == "buy")
    sells = sum(1 for t in trades if _tx_type(t) == "sell")
    receives = sum(1 for t in trades if _tx_type(t) == "receive")
    exchanges = sum(1 for t in trades if _tx_type(t) == "exchange")

    assets: dict[str, dict] = {}
    for t in trades:
        name = t["issuer"]["name"] or "Unknown"
        entry = assets.setdefault(name, {"ticker": t["issuer"]["ticker"], "count": 0})
        entry["count"] += 1
    most_traded = sorted(
        (
            {"issuer": n, "ticker": d["ticker"], "symbol": _clean_symbol(d["ticker"]), "transactionCount": d["count"]}
            for n, d in assets.items()
        ),
        key=lambda x: x["transactionCount"],
        reverse=True,
    )[:10]

    return {
        "politician": politician,
        "days": days,
        "totalTrades": len(trades),
        "buys": buys,
        "sells": sells,
        "receives": receives,
        "exchanges": exchanges,
        "buySellRatio": _buy_sell_ratio(buys, sells),
        "mostTradedAssets": most_traded,
    }


def _agg_asset_stats(trades: list[dict], symbol: str, days: int) -> dict:
    buys = sum(1 for t in trades if _tx_type(t) == "buy")
    sells = sum(1 for t in trades if _tx_type(t) == "sell")
    receives = sum(1 for t in trades if _tx_type(t) == "receive")
    exchanges = sum(1 for t in trades if _tx_type(t) == "exchange")

    pols: dict[str, dict] = {}
    for t in trades:
        name = t["politician"]["name"] or "Unknown"
        entry = pols.setdefault(
            name,
            {
                "party": t["politician"]["party"],
                "chamber": t["politician"]["chamber"],
                "count": 0,
            },
        )
        entry["count"] += 1
    most_active = sorted(
        (
            {
                "politician": n,
                "party": d["party"],
                "chamber": d["chamber"],
                "transactionCount": d["count"],
            }
            for n, d in pols.items()
        ),
        key=lambda x: x["transactionCount"],
        reverse=True,
    )[:10]

    return {
        "symbol": symbol,
        "days": days,
        "totalTrades": len(trades),
        "buys": buys,
        "sells": sells,
        "receives": receives,
        "exchanges": exchanges,
        "buySellRatio": _buy_sell_ratio(buys, sells),
        "mostActiveTraders": most_active,
    }


def _agg_buy_momentum(trades: list[dict], limit: int, days: int) -> dict:
    assets: dict[str, dict] = {}
    for t in trades:
        name = t["issuer"]["name"] or "Unknown"
        a = assets.setdefault(
            name, {"ticker": t["issuer"]["ticker"], "buys": 0, "sells": 0, "total": 0}
        )
        a["total"] += 1
        tt = _tx_type(t)
        if tt == "buy":
            a["buys"] += 1
        elif tt == "sell":
            a["sells"] += 1

    rows = []
    for name, d in assets.items():
        if d["buys"] <= d["sells"]:  # net buyers only
            continue
        ratio = d["buys"] / d["sells"] if d["sells"] > 0 else d["buys"]
        rows.append((name, d, ratio))
    rows.sort(key=lambda r: (r[2], r[1]["buys"]), reverse=True)

    out = [
        {
            "rank": i + 1,
            "issuer": name,
            "ticker": d["ticker"], "symbol": _clean_symbol(d["ticker"]),
            "buys": d["buys"],
            "sells": d["sells"],
            "netBuys": d["buys"] - d["sells"],
            "buySellRatio": round(ratio, 2),
            "totalTransactions": d["total"],
        }
        for i, (name, d, ratio) in enumerate(rows[:limit])
    ]
    return {
        "limit": limit,
        "days": days,
        "totalAssets": len(out),
        "disclaimer": "This shows assets where politicians are net buyers. "
        "Not investment advice.",
        "assets": out,
    }


def _agg_party_momentum(trades: list[dict], limit: int, days: int) -> dict:
    assets: dict[str, dict] = {}
    for t in trades:
        name = t["issuer"]["name"] or "Unknown"
        a = assets.setdefault(
            name,
            {
                "ticker": t["issuer"]["ticker"],
                "dem": {"buys": 0, "sells": 0},
                "rep": {"buys": 0, "sells": 0},
            },
        )
        tt = _tx_type(t)
        party = (t["politician"]["party"] or "").lower()
        is_dem = "democrat" in party
        is_rep = "republican" in party
        if tt == "buy":
            if is_dem:
                a["dem"]["buys"] += 1
            if is_rep:
                a["rep"]["buys"] += 1
        elif tt == "sell":
            if is_dem:
                a["dem"]["sells"] += 1
            if is_rep:
                a["rep"]["sells"] += 1

    consensus: list[dict] = []
    dem_fav: list[dict] = []
    rep_fav: list[dict] = []
    for name, d in assets.items():
        dem_net = d["dem"]["buys"] - d["dem"]["sells"]
        rep_net = d["rep"]["buys"] - d["rep"]["sells"]
        dem_total = d["dem"]["buys"] + d["dem"]["sells"]
        rep_total = d["rep"]["buys"] + d["rep"]["sells"]
        block = {
            "issuer": name,
            "ticker": d["ticker"], "symbol": _clean_symbol(d["ticker"]),
            "democrats": {
                "buys": d["dem"]["buys"],
                "sells": d["dem"]["sells"],
                "netBuys": dem_net,
            },
            "republicans": {
                "buys": d["rep"]["buys"],
                "sells": d["rep"]["sells"],
                "netBuys": rep_net,
            },
        }
        if dem_net > 0 and rep_net > 0 and dem_total >= 2 and rep_total >= 2:
            consensus.append({**block, "score": dem_net + rep_net})
        if dem_net > 0 and dem_total >= rep_total:
            dem_fav.append({**block, "score": dem_net})
        if rep_net > 0 and rep_total >= dem_total:
            rep_fav.append({**block, "score": rep_net})

    def top(items: list[dict]) -> list[dict]:
        items.sort(key=lambda x: x["score"], reverse=True)
        return [{"rank": i + 1, **a} for i, a in enumerate(items[:limit])]

    return {
        "limit": limit,
        "days": days,
        "disclaimer": "This shows assets where politicians are net buyers. "
        "Not investment advice.",
        "consensus": top(consensus),
        "democratFavorites": top(dem_fav),
        "republicanFavorites": top(rep_fav),
    }


def _filter_trades(
    trades: list[dict],
    sector: Optional[str] = None,
    state: Optional[str] = None,
    owner: Optional[str] = None,
    chamber: Optional[str] = None,
) -> list[dict]:
    """Client-side filter on confirmed fields (case-insensitive)."""

    def ok(t: dict) -> bool:
        if sector and (t["issuer"]["sector"] or "").lower() != sector.lower():
            return False
        if state and (t["politician"]["state"] or "").upper() != state.upper():
            return False
        if owner and (t["transaction"]["owner"] or "").lower() != owner.lower():
            return False
        if chamber and (t["politician"]["chamber"] or "").lower() != chamber.lower():
            return False
        return True

    return [t for t in trades if ok(t)]


def _largest_trades(trades: list[dict], limit: int) -> list[dict]:
    ranked = sorted(
        (t for t in trades if isinstance(t["transaction"]["value"], (int, float))),
        key=lambda t: t["transaction"]["value"],
        reverse=True,
    )
    return ranked[:limit]


def _late_filings(trades: list[dict], min_gap: int, limit: int) -> list[dict]:
    flagged = [
        t
        for t in trades
        if isinstance(t["dates"]["reportingGapDays"], int)
        and t["dates"]["reportingGapDays"] >= min_gap
    ]
    flagged.sort(key=lambda t: t["dates"]["reportingGapDays"], reverse=True)
    return flagged[:limit]


def _agg_most_active_politicians(trades: list[dict], limit: int, days: int) -> dict:
    pols: dict[str, dict] = {}
    for t in trades:
        key = t["politician"]["name"] or "Unknown"
        e = pols.setdefault(
            key,
            {
                "id": t["politician"]["id"],
                "party": t["politician"]["party"],
                "chamber": t["politician"]["chamber"],
                "state": t["politician"]["state"],
                "trades": 0,
                "buys": 0,
                "sells": 0,
                "totalValue": 0,
            },
        )
        e["trades"] += 1
        tt = _tx_type(t)
        if tt == "buy":
            e["buys"] += 1
        elif tt == "sell":
            e["sells"] += 1
        e["totalValue"] += _value_of(t)
    ranked = sorted(
        ({"politician": k, **d} for k, d in pols.items()),
        key=lambda x: (x["trades"], x["totalValue"]),
        reverse=True,
    )[:limit]
    return {
        "days": days,
        "limit": limit,
        "totalPoliticians": len(pols),
        "politicians": ranked,
    }


def _agg_sector_momentum(trades: list[dict], limit: int, days: int) -> dict:
    secs: dict[str, dict] = {}
    for t in trades:
        s = t["issuer"]["sector"] or "unknown"
        e = secs.setdefault(s, {"buys": 0, "sells": 0, "trades": 0, "totalValue": 0})
        e["trades"] += 1
        tt = _tx_type(t)
        if tt == "buy":
            e["buys"] += 1
        elif tt == "sell":
            e["sells"] += 1
        e["totalValue"] += _value_of(t)
    rows = [
        {
            "sector": s,
            "buys": d["buys"],
            "sells": d["sells"],
            "netBuys": d["buys"] - d["sells"],
            "trades": d["trades"],
            "totalValue": d["totalValue"],
        }
        for s, d in secs.items()
    ]
    rows.sort(key=lambda x: x["netBuys"], reverse=True)
    return {"days": days, "limit": limit, "totalSectors": len(rows), "sectors": rows[:limit]}


def _agg_net_positions(trades: list[dict], politician: str, days: int) -> dict:
    assets: dict[str, dict] = {}
    for t in trades:
        name = t["issuer"]["name"] or "Unknown"
        e = assets.setdefault(
            name, {"ticker": t["issuer"]["ticker"], "buys": 0, "sells": 0, "netValue": 0}
        )
        tt = _tx_type(t)
        v = _value_of(t)
        if tt == "buy":
            e["buys"] += 1
            e["netValue"] += v
        elif tt == "sell":
            e["sells"] += 1
            e["netValue"] -= v
    positions = [
        {
            "issuer": n,
            "ticker": d["ticker"], "symbol": _clean_symbol(d["ticker"]),
            "buys": d["buys"],
            "sells": d["sells"],
            "netTrades": d["buys"] - d["sells"],
            "netValueEstimate": d["netValue"],
        }
        for n, d in assets.items()
    ]
    positions.sort(key=lambda x: abs(x["netValueEstimate"]), reverse=True)
    return {
        "politician": politician,
        "days": days,
        "totalAssets": len(positions),
        "positions": positions,
    }


def _agg_gap_leaderboard(trades: list[dict], limit: int, days: int) -> dict:
    pols: dict[str, dict] = {}
    for t in trades:
        g = t["dates"]["reportingGapDays"]
        if not isinstance(g, int):
            continue
        key = t["politician"]["name"] or "Unknown"
        e = pols.setdefault(
            key,
            {"party": t["politician"]["party"], "chamber": t["politician"]["chamber"], "gaps": []},
        )
        e["gaps"].append(g)
    rows = []
    for k, d in pols.items():
        gaps = d["gaps"]
        rows.append(
            {
                "politician": k,
                "party": d["party"],
                "chamber": d["chamber"],
                "trades": len(gaps),
                "avgGapDays": round(sum(gaps) / len(gaps), 1),
                "maxGapDays": max(gaps),
                "lateFilings": sum(1 for g in gaps if g > STOCK_ACT_DAYS),
            }
        )
    rows.sort(key=lambda x: x["avgGapDays"], reverse=True)
    return {
        "days": days,
        "limit": limit,
        "note": f"STOCK Act requires disclosure within {STOCK_ACT_DAYS} days.",
        "politicians": rows[:limit],
    }


_CSV_FIELDS = [
    "txId", "politician", "party", "chamber", "state", "issuer", "ticker",
    "sector", "txType", "txDate", "disclosureDate", "reportingGapDays",
    "price", "value", "owner",
]


def _trades_to_csv(trades: list[dict]) -> str:
    buf = io.StringIO()
    w = csv.writer(buf)
    w.writerow(_CSV_FIELDS)
    for t in trades:
        w.writerow(
            [
                t["txId"],
                t["politician"]["name"],
                t["politician"]["party"],
                t["politician"]["chamber"],
                t["politician"]["state"],
                t["issuer"]["name"],
                t["issuer"]["ticker"],
                t["issuer"]["sector"],
                t["transaction"]["type"],
                t["dates"]["trade"],
                t["dates"]["disclosure"],
                t["dates"]["reportingGapDays"],
                t["transaction"]["price"],
                t["transaction"]["value"],
                t["transaction"]["owner"],
            ]
        )
    return buf.getvalue()


# ---------------------------------------------------------------------------
# MCP tools
# ---------------------------------------------------------------------------

Days = Literal[30, 90, 180, 365]
TxType = Literal["BUY", "SELL", "RECEIVE", "EXCHANGE"]

mcp = FastMCP("mcp-capitol-trades-server")


# --- Core (original surface) ----------------------------------------------


@mcp.tool()
async def get_politician_trades(
    symbol: Optional[str] = None,
    politician: Optional[str] = None,
    party: Optional[Literal["DEMOCRAT", "REPUBLICAN"]] = None,
    type: Optional[list[TxType]] = None,
    days: Days = 90,
) -> dict:
    """Get politician trades with advanced filters.

    Filter by issuer/asset (symbol), politician name, party, transaction
    type(s) and look-back window. Any omitted filter is treated as ALL.
    """
    url, filters = await _resolve_trade_filters(symbol, politician, party, type, days)
    log.debug("Fetching politician trades: %s", url)
    trades = await _scrape_trades(url, 50)
    return {"filters": filters, "totalTrades": len(trades), "trades": trades}


@mcp.tool()
async def get_top_traded_assets(
    limit: Annotated[int, Field(ge=1, le=50)] = 10,
    days: Days = 90,
) -> dict:
    """Most-traded assets by politicians over the window, ranked by trade count."""
    trades = await _scrape_window(days)
    return _agg_top_traded(trades, limit, days)


@mcp.tool()
async def get_politician_stats(politician: str, days: Days = 90) -> dict:
    """Per-politician breakdown: totals, buy/sell ratio and most-traded assets."""
    pol_id = await _get_politician_id(politician)
    trades = await _scrape_trades(
        f"{TRADES_URL}?politician={pol_id}&txDate={days}d", STATS_CAP
    )
    return _agg_politician_stats(trades, politician, days)


@mcp.tool()
async def get_asset_stats(symbol: str, days: Days = 90) -> dict:
    """Per-asset breakdown: totals, buy/sell ratio and most-active traders."""
    issuer_id = await _get_issuer_id(symbol)
    trades = await _scrape_trades(
        f"{TRADES_URL}?issuer={issuer_id}&txDate={days}d", STATS_CAP
    )
    return _agg_asset_stats(trades, symbol, days)


@mcp.tool()
async def get_buy_momentum_assets(
    limit: Annotated[int, Field(ge=1, le=50)] = 10,
    days: Days = 90,
) -> dict:
    """Assets where politicians are net buyers, ranked by buy/sell ratio then volume."""
    trades = await _scrape_window(days)
    return _agg_buy_momentum(trades, limit, days)


@mcp.tool()
async def get_party_buy_momentum(
    limit: Annotated[int, Field(ge=1, le=20)] = 5,
    days: Days = 90,
) -> dict:
    """Net-buyer assets split into bipartisan consensus, Democrat and Republican favorites."""
    trades = await _scrape_window(days)
    return _agg_party_momentum(trades, limit, days)


# --- Feeds & lookups -------------------------------------------------------


@mcp.tool()
async def get_recent_trades(
    limit: Annotated[int, Field(ge=1, le=100)] = 20,
    days: Days = 30,
) -> dict:
    """Latest disclosed trades across all politicians, newest disclosure first."""
    trades = await _scrape_trades(f"{TRADES_URL}?txDate={days}d", limit)
    return {"days": days, "limit": limit, "totalTrades": len(trades), "trades": trades}


@mcp.tool()
async def search_issuers(
    query: str,
    limit: Annotated[int, Field(ge=1, le=50)] = 10,
) -> dict:
    """Search issuers/companies by name or ticker; returns ids, sector and trade stats."""
    html = await _fetch_html(f"{ISSUERS_URL}?search={quote(query)}")
    issuers = _parse_issuer_entities(html)[:limit]
    return {"query": query, "count": len(issuers), "issuers": issuers}


@mcp.tool()
async def search_politicians(
    query: str,
    limit: Annotated[int, Field(ge=1, le=50)] = 10,
) -> dict:
    """Search politicians by name; returns their Capitol Trades id plus best-effort
    party/state/trade counts parsed from the result cards."""
    html = await _fetch_html(f"{POLITICIANS_URL}?search={quote(query)}")
    pols = _parse_politician_cards(html)[:limit]
    return {"query": query, "count": len(pols), "politicians": pols}


@mcp.tool()
async def get_trade_detail(tx_id: int) -> dict:
    """Full record for a single transaction by its Capitol Trades transaction id."""
    html = await _fetch_html(f"{TRADES_URL}/{tx_id}")
    trades = _parse_trades_page(html)
    match = next((t for t in trades if t.get("txId") == tx_id), None)
    if match is None:
        return {"txId": tx_id, "found": False, "message": "No trade found for that id."}
    return {"txId": tx_id, "found": True, "trade": match}


# --- Filter dimensions (client-side filter over the recent window) ---------


@mcp.tool()
async def get_trades_by_sector(
    sector: str,
    days: Days = 90,
    limit: Annotated[int, Field(ge=1, le=200)] = 50,
) -> dict:
    """Trades in a given sector (e.g. 'information-technology', 'health-care').

    Filters the most-recent trades in the window client-side, so very rare
    sectors may be under-represented in long windows.
    """
    window = await _scrape_window(days)
    matched = _filter_trades(window, sector=sector)[:limit]
    return {
        "sector": sector,
        "days": days,
        "sampledFrom": len(window),
        "totalTrades": len(matched),
        "trades": matched,
    }


@mcp.tool()
async def get_trades_by_state(
    state: str,
    days: Days = 90,
    limit: Annotated[int, Field(ge=1, le=200)] = 50,
) -> dict:
    """Trades by politicians representing a given US state (2-letter code, e.g. 'CA')."""
    window = await _scrape_window(days)
    matched = _filter_trades(window, state=state)[:limit]
    return {
        "state": state.upper(),
        "days": days,
        "sampledFrom": len(window),
        "totalTrades": len(matched),
        "trades": matched,
    }


@mcp.tool()
async def get_trades_by_owner(
    owner: str,
    days: Days = 90,
    limit: Annotated[int, Field(ge=1, le=200)] = 50,
) -> dict:
    """Trades by the trade owner: 'self', 'spouse', 'child', 'joint' or 'not-disclosed'."""
    window = await _scrape_window(days)
    matched = _filter_trades(window, owner=owner)[:limit]
    return {
        "owner": owner,
        "days": days,
        "sampledFrom": len(window),
        "totalTrades": len(matched),
        "trades": matched,
    }


@mcp.tool()
async def get_trades_by_chamber(
    chamber: Literal["house", "senate"],
    days: Days = 90,
    limit: Annotated[int, Field(ge=1, le=200)] = 50,
) -> dict:
    """Trades filtered to one chamber of Congress ('house' or 'senate')."""
    window = await _scrape_window(days)
    matched = _filter_trades(window, chamber=chamber)[:limit]
    return {
        "chamber": chamber,
        "days": days,
        "sampledFrom": len(window),
        "totalTrades": len(matched),
        "trades": matched,
    }


# --- Rankings & analytics --------------------------------------------------


@mcp.tool()
async def get_largest_trades(
    days: Days = 90,
    limit: Annotated[int, Field(ge=1, le=100)] = 10,
) -> dict:
    """Largest disclosed trades by estimated dollar value over the window."""
    window = await _scrape_window(days)
    top = _largest_trades(window, limit)
    return {"days": days, "limit": limit, "sampledFrom": len(window), "trades": top}


@mcp.tool()
async def get_most_active_politicians(
    days: Days = 90,
    limit: Annotated[int, Field(ge=1, le=50)] = 10,
) -> dict:
    """Politicians ranked by number of disclosed trades (then total value) in the window."""
    window = await _scrape_window(days)
    return {**_agg_most_active_politicians(window, limit, days), "sampledFrom": len(window)}


@mcp.tool()
async def get_sector_momentum(
    days: Days = 90,
    limit: Annotated[int, Field(ge=1, le=30)] = 15,
) -> dict:
    """Net buy/sell flow aggregated by sector over the window."""
    window = await _scrape_window(days)
    return {**_agg_sector_momentum(window, limit, days), "sampledFrom": len(window)}


@mcp.tool()
async def get_politician_net_positions(politician: str, days: Days = 90) -> dict:
    """Per-asset net buying/selling (and net $ estimate) for one politician."""
    pid = await _get_politician_id(politician)
    trades = await _scrape_trades(
        f"{TRADES_URL}?politician={pid}&txDate={days}d", STATS_CAP
    )
    return _agg_net_positions(trades, politician, days)


# --- Compliance / disclosure quality ---------------------------------------


@mcp.tool()
async def get_late_filings(
    days: Days = 90,
    min_gap: Annotated[int, Field(ge=1, le=3650)] = STOCK_ACT_DAYS,
    limit: Annotated[int, Field(ge=1, le=100)] = 20,
) -> dict:
    """Trades disclosed slower than min_gap days (default 45 = STOCK Act window), worst first."""
    window = await _scrape_window(days)
    flagged = _late_filings(window, min_gap, limit)
    return {
        "days": days,
        "minGapDays": min_gap,
        "sampledFrom": len(window),
        "totalFlagged": len(flagged),
        "note": f"STOCK Act requires disclosure within {STOCK_ACT_DAYS} days of the transaction.",
        "trades": flagged,
    }


@mcp.tool()
async def get_disclosure_gap_leaderboard(
    days: Days = 90,
    limit: Annotated[int, Field(ge=1, le=50)] = 10,
) -> dict:
    """Politicians ranked by average reporting gap (slowest disclosers first)."""
    window = await _scrape_window(days)
    return {**_agg_gap_leaderboard(window, limit, days), "sampledFrom": len(window)}


# --- Cross-referencing -----------------------------------------------------


@mcp.tool()
async def get_congress_activity_for_tickers(tickers: list[str], days: Days = 90) -> dict:
    """Congressional trade summary for each ticker in a watchlist.

    Pass a list of tickers (e.g. your portfolio or watchlist); returns each
    one's buy/sell counts, ratio and top traders. Unresolvable tickers are
    reported per-symbol rather than failing the whole call.
    """
    results: dict[str, dict] = {}
    for raw in tickers:
        sym = (raw or "").strip().upper()
        if not sym:
            continue
        try:
            iid = await _get_issuer_id(sym)
            trades = await _scrape_trades(
                f"{TRADES_URL}?issuer={iid}&txDate={days}d", STATS_CAP
            )
            stats = _agg_asset_stats(trades, sym, days)
            results[sym] = {
                "resolved": True,
                "totalTrades": stats["totalTrades"],
                "buys": stats["buys"],
                "sells": stats["sells"],
                "buySellRatio": stats["buySellRatio"],
                "topTraders": [x["politician"] for x in stats["mostActiveTraders"][:5]],
            }
        except Exception as exc:  # noqa: BLE001
            results[sym] = {"resolved": False, "error": f"{type(exc).__name__}: {exc}"}
    return {"days": days, "tickerCount": len(results), "results": results}


# --- Output / convenience --------------------------------------------------


@mcp.tool()
async def export_trades_csv(
    symbol: Optional[str] = None,
    politician: Optional[str] = None,
    party: Optional[Literal["DEMOCRAT", "REPUBLICAN"]] = None,
    type: Optional[list[TxType]] = None,
    days: Days = 90,
    limit: Annotated[int, Field(ge=1, le=500)] = 100,
) -> dict:
    """Export filtered trades as CSV text (same filters as get_politician_trades)."""
    url, filters = await _resolve_trade_filters(symbol, politician, party, type, days)
    trades = await _scrape_trades(url, limit)
    return {"filters": filters, "rowCount": len(trades), "csv": _trades_to_csv(trades)}


@mcp.tool()
async def get_trades_in_date_range(
    start_date: str,
    end_date: str,
    limit: Annotated[int, Field(ge=1, le=500)] = 100,
) -> dict:
    """Trades whose transaction date falls within [start_date, end_date] (YYYY-MM-DD).

    The site only exposes fixed look-back windows, so this fetches the smallest
    standard window (30/90/180/365d) that covers the range and filters by txDate.
    """
    try:
        start = date.fromisoformat(start_date)
        end = date.fromisoformat(end_date)
    except ValueError:
        return {"error": "Dates must be ISO format YYYY-MM-DD."}
    if start > end:
        start, end = end, start
    age = (date.today() - start).days
    window = next((w for w in (30, 90, 180, 365) if age <= w), 365)
    cap = limit if window <= 90 else WINDOW_SAMPLE_CAP
    trades = await _scrape_window(window, cap)

    def in_range(t: dict) -> bool:
        d = t["dates"]["trade"]
        try:
            td = date.fromisoformat(d[:10]) if d else None
        except (ValueError, TypeError):
            td = None
        return td is not None and start <= td <= end

    matched = [t for t in trades if in_range(t)][:limit]
    return {
        "startDate": start.isoformat(),
        "endDate": end.isoformat(),
        "windowUsed": f"{window}d",
        "sampledFrom": len(trades),
        "totalTrades": len(matched),
        "trades": matched,
    }


# ---------------------------------------------------------------------------
# Entrypoint
# ---------------------------------------------------------------------------


# ---------------------------------------------------------------------------
# v0.2 additions: ticker normalization, consensus detection, committee
# lookup, performance attribution (Stooq EOD prices), trade alerting
# (local state), and a source-health probe.
# ---------------------------------------------------------------------------

COMMITTEE_BASE = "https://raw.githubusercontent.com/unitedstates/congress-legislators/main"
STOOQ_URL = "https://stooq.com/q/d/l/"
_STATE_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), ".state")


def _clean_symbol(ticker: Optional[str]) -> Optional[str]:
    """Strip Capitol Trades exchange suffix: 'GOOGL:US' -> 'GOOGL'. None for blanks/'N/A'."""
    if not ticker or ticker == "N/A":
        return None
    sym = ticker.split(":")[0].strip()
    return sym or None


async def _external_get(url: str, params: Optional[dict] = None) -> httpx.Response:
    """GET an arbitrary external URL with its own client (independent of the capitoltrades base client)."""
    async with httpx.AsyncClient(
        timeout=REQUEST_TIMEOUT, follow_redirects=True,
        headers={"User-Agent": "capitol-trades-mcp/1.0"},
    ) as client:
        resp = await client.get(url, params=params)
        resp.raise_for_status()
        return resp


async def _fetch_json_cached(url: str):
    cached = _cache_get(f"json:{url}")
    if cached is not None:
        return json.loads(cached)
    resp = await _external_get(url)
    _cache_set(f"json:{url}", resp.text)
    return resp.json()


async def _stooq_history(symbol: str) -> list:
    """Daily (date, close) pairs for a US ticker via Stooq, oldest first. Empty list on failure."""
    s = symbol.lower().split(":")[0]
    cached = _cache_get(f"stooq:{s}")
    if cached is not None:
        return [tuple(x) for x in json.loads(cached)]
    try:
        resp = await _external_get(STOOQ_URL, params={"s": f"{s}.us", "i": "d"})
        text = resp.text
    except Exception as exc:  # noqa: BLE001
        log.debug("stooq fetch failed for %s: %s", s, exc)
        return []
    rows = []
    for line in text.strip().splitlines()[1:]:
        parts = line.split(",")
        if len(parts) >= 5:
            try:
                rows.append((parts[0], float(parts[4])))
            except ValueError:
                continue
    if rows:
        _cache_set(f"stooq:{s}", json.dumps(rows))
    return rows


def _close_on_or_after(rows: list, dstr: str) -> Optional[float]:
    for d, c in rows:
        if d >= dstr:
            return c
    return None


_yaml_cache: dict = {}


async def _fetch_yaml_cached(url: str):
    """Fetch + parse a YAML document, caching the parsed object for CACHE_TTL_SECONDS."""
    import yaml
    now = time.monotonic()
    hit = _yaml_cache.get(url)
    if hit and (now - hit[1]) < CACHE_TTL_SECONDS:
        return hit[0]
    resp = await _external_get(url)
    obj = yaml.safe_load(resp.text)
    _yaml_cache[url] = (obj, now)
    return obj


_YAHOO_UA = ("Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
             "(KHTML, like Gecko) Chrome/124.0 Safari/537.36")


async def _yahoo_history(symbol: str) -> list:
    """Daily (date, close) via Yahoo chart API (query1 then query2). Empty list on failure/rate-limit."""
    from datetime import datetime, timezone
    s = symbol.upper().split(":")[0]
    async with httpx.AsyncClient(timeout=REQUEST_TIMEOUT, follow_redirects=True,
                                 headers={"User-Agent": _YAHOO_UA}) as client:
        for host in ("query1.finance.yahoo.com", "query2.finance.yahoo.com"):
            try:
                r = await client.get(f"https://{host}/v8/finance/chart/{s}",
                                     params={"range": "2y", "interval": "1d"})
                if "json" not in r.headers.get("content-type", ""):
                    continue
                res = r.json()["chart"]["result"][0]
                ts = res.get("timestamp") or []
                closes = (res.get("indicators", {}).get("quote", [{}])[0] or {}).get("close") or []
                rows = []
                for t, cpx in zip(ts, closes):
                    if cpx is None:
                        continue
                    d = datetime.fromtimestamp(t, tz=timezone.utc).strftime("%Y-%m-%d")
                    rows.append((d, float(cpx)))
                if rows:
                    return rows
            except Exception as exc:  # noqa: BLE001
                log.debug("yahoo %s failed for %s: %s", host, s, exc)
                continue
    return []


async def _alpaca_history(symbol: str) -> list:
    """Daily (date, close) via Alpaca market-data API when ALPACA_API_KEY/ALPACA_SECRET_KEY are set in env.

    Uses the IEX feed by default (works on free/paper keys); set ALPACA_DATA_FEED=sip if you have SIP data.
    Returns [] when keys are absent or the request fails, so the price chain falls through to Yahoo/Stooq.
    """
    key = os.environ.get("ALPACA_API_KEY") or os.environ.get("APCA_API_KEY_ID")
    sec = os.environ.get("ALPACA_SECRET_KEY") or os.environ.get("APCA_API_SECRET_KEY")
    if not key or not sec:
        return []
    from datetime import date, timedelta
    s = symbol.upper().split(":")[0]
    start = (date.today() - timedelta(days=800)).isoformat()
    url = f"https://data.alpaca.markets/v2/stocks/{s}/bars"
    headers = {"APCA-API-KEY-ID": key, "APCA-API-SECRET-KEY": sec}
    feed = os.environ.get("ALPACA_DATA_FEED", "iex")
    rows = []
    page_token = None
    try:
        async with httpx.AsyncClient(timeout=REQUEST_TIMEOUT, headers=headers) as client:
            for _ in range(6):
                params = {"timeframe": "1Day", "start": start, "limit": 1000,
                          "feed": feed, "adjustment": "all"}
                if page_token:
                    params["page_token"] = page_token
                r = await client.get(url, params=params)
                if r.status_code != 200:
                    log.debug("alpaca bars %s -> %s %s", s, r.status_code, r.text[:120])
                    break
                j = r.json()
                for b in (j.get("bars") or []):
                    rows.append((b["t"][:10], float(b["c"])))
                page_token = j.get("next_page_token")
                if not page_token:
                    break
    except Exception as exc:  # noqa: BLE001
        log.debug("alpaca history failed for %s: %s", s, exc)
        return []
    return rows


async def _price_history(symbol: str) -> list:
    """Daily (date, close) for a US ticker, trying Yahoo then Stooq. Cached briefly. [] if all fail."""
    s = symbol.lower().split(":")[0]
    cached = _cache_get(f"px:{s}")
    if cached is not None:
        return [tuple(x) for x in json.loads(cached)]
    rows = await _alpaca_history(symbol)
    if not rows:
        rows = await _yahoo_history(symbol)
    if not rows:
        rows = await _stooq_history(symbol)
    if rows:
        _cache_set(f"px:{s}", json.dumps(rows))
    return rows


@mcp.tool()
async def source_health() -> dict:
    """Check that capitoltrades.com flight-JSON structure is still parseable (early warning for site redesigns)."""
    url = f"{TRADES_URL}?txDate=30d"
    try:
        html = await _fetch_html(_with_page(url, 1))
    except Exception as exc:  # noqa: BLE001
        return {"ok": False, "stage": "fetch", "error": str(exc)[:200]}
    flight_ok = bool(_PUSH_RE.search(html))
    needle_ok = (_TRADE_NEEDLE in html) or (_TRADE_NEEDLE.replace(chr(34), chr(92) + chr(34)) in html)
    total_pages = _extract_total_pages(html)
    try:
        trades = _parse_trades_page(html)
    except Exception as exc:  # noqa: BLE001
        return {"ok": False, "stage": "parse", "flightChunksFound": flight_ok, "error": str(exc)[:200]}
    sample = trades[0] if trades else None
    ok = bool(trades) and needle_ok
    return {
        "ok": ok,
        "url": url,
        "flightChunksFound": flight_ok,
        "tradeNeedlePresent": needle_ok,
        "totalPagesDetected": total_pages,
        "tradesParsedFirstPage": len(trades),
        "sampleFields": sorted(sample.keys()) if sample else [],
        "note": "Structure looks healthy." if ok else "No trades parsed - site structure may have changed.",
    }


@mcp.tool()
async def get_consensus_buys(
    days: Days = 30,
    min_members: Annotated[int, Field(ge=2, le=50)] = 3,
    limit: Annotated[int, Field(ge=1, le=100)] = 50,
) -> dict:
    """Tickers bought by at least min_members DIFFERENT members of Congress in the window.

    A stronger signal than single-member momentum: surfaces names with broad cross-member buying.
    """
    trades = await _scrape_window(days)
    agg: dict = {}
    for t in trades:
        if _tx_type(t) != "buy":
            continue
        iss = t["issuer"]
        key = iss["name"] or "Unknown"
        e = agg.setdefault(key, {"ticker": iss["ticker"], "symbol": iss.get("symbol"),
                                 "members": set(), "buys": 0, "value": 0.0})
        e["members"].add(t["politician"]["name"])
        e["buys"] += 1
        e["value"] += _value_of(t)
    rows = []
    for name, d in agg.items():
        if len(d["members"]) >= min_members:
            rows.append({
                "issuer": name, "ticker": d["ticker"], "symbol": d["symbol"],
                "distinctMembers": len(d["members"]), "buys": d["buys"],
                "members": sorted(d["members"]), "estValue": round(d["value"], 2),
            })
    rows.sort(key=lambda x: (x["distinctMembers"], x["buys"]), reverse=True)
    return {"days": days, "minMembers": min_members, "totalAssets": len(rows), "assets": rows[:limit]}


@mcp.tool()
async def get_member_committees(member: str) -> dict:
    """Look up a member of Congress committee and subcommittee assignments.

    Accepts a Bioguide / Capitol Trades politician id (e.g. 'P000197') or a full name. Data comes from the
    open unitedstates/congress-legislators project (current Congress only).
    """
    bioguide = member.strip()
    resolved_name = None
    if not re.fullmatch(r"[A-Z]\d{6}", bioguide):
        try:
            legs = await _fetch_yaml_cached(f"{COMMITTEE_BASE}/legislators-current.yaml")
        except Exception as exc:  # noqa: BLE001
            return {"error": f"could not load legislator list: {exc}"}
        q = member.strip().lower()
        match = None
        for leg in legs:
            nm = leg.get("name", {})
            full = (nm.get("official_full") or f"{nm.get('first', '')} {nm.get('last', '')}").strip().lower()
            if q == full or q == (nm.get("last") or "").lower() or (len(q) > 3 and q in full):
                match = leg
                break
        if not match:
            return {"error": f"no current legislator matched '{member}'. Try the Bioguide id."}
        bioguide = match["id"]["bioguide"]
        resolved_name = match.get("name", {}).get("official_full")
    try:
        membership = await _fetch_yaml_cached(f"{COMMITTEE_BASE}/committee-membership-current.yaml")
        committees = await _fetch_yaml_cached(f"{COMMITTEE_BASE}/committees-current.yaml")
    except Exception as exc:  # noqa: BLE001
        return {"error": f"could not load committee data: {exc}"}
    cmt_name = {}
    for c in committees:
        tid = c.get("thomas_id")
        if not tid:
            continue
        cmt_name[tid] = c.get("name")
        for sc in c.get("subcommittees", []):
            cmt_name[tid + sc.get("thomas_id", "")] = f"{c.get('name')} - {sc.get('name')}"
    assignments = []
    for cid, members in membership.items():
        for m in members:
            if m.get("bioguide") == bioguide:
                assignments.append({
                    "committeeId": cid,
                    "committee": cmt_name.get(cid, cid),
                    "rank": m.get("rank"),
                    "title": m.get("title"),
                })
    assignments.sort(key=lambda x: (str(x["committee"]), x.get("rank") or 99))
    return {"bioguide": bioguide, "name": resolved_name,
            "committeeCount": len(assignments), "committees": assignments}


@mcp.tool()
async def estimate_trade_performance(
    symbol: Optional[str] = None,
    politician: Optional[str] = None,
    days: Days = 180,
    limit: Annotated[int, Field(ge=1, le=200)] = 50,
) -> dict:
    """Estimate hypothetical performance of disclosed trades by joining them with daily prices (Stooq, EOD).

    Provide a symbol (e.g. 'NVDA') and/or a politician name. For each trade, computes the percent price change
    from the trade-date close to the latest close. Buys read as return since purchase; sells as the move since
    the sale (positive means the stock rose after they sold). Prices are end-of-day and exclude dividends, so
    figures are approximate. Not investment advice.
    """
    if not symbol and not politician:
        return {"error": "Provide a symbol and/or a politician."}
    url, filters = await _resolve_trade_filters(symbol, politician, None, None, days)
    trades = await _scrape_trades(url, limit)
    price_cache: dict = {}
    rows = []
    wins = counted = 0
    ret_sum = 0.0
    for t in trades:
        sym = t["issuer"].get("symbol")
        tdate = (t["dates"].get("trade") or "")[:10]
        if not sym or not tdate:
            continue
        if sym not in price_cache:
            price_cache[sym] = await _price_history(sym)
        hist = price_cache[sym]
        if not hist:
            continue
        entry = _close_on_or_after(hist, tdate)
        latest = hist[-1][1]
        if not entry or not latest:
            continue
        pct = round((latest - entry) / entry * 100, 2)
        counted += 1
        ret_sum += pct
        if pct > 0:
            wins += 1
        rows.append({
            "politician": t["politician"]["name"], "symbol": sym, "type": _tx_type(t),
            "tradeDate": tdate, "priceAtTrade": round(entry, 2), "latestPrice": round(latest, 2),
            "pctChangeSinceTrade": pct, "estValue": _value_of(t),
        })
    rows.sort(key=lambda x: x["pctChangeSinceTrade"], reverse=True)
    summary = {
        "tradesPriced": counted,
        "tradesSkipped": len(trades) - counted,
        "avgPctChangeSinceTrade": round(ret_sum / counted, 2) if counted else None,
        "winRatePct": round(wins / counted * 100, 1) if counted else None,
    }
    return {"filters": filters, "priceSource": "Alpaca IEX > Yahoo > Stooq (first reachable; daily close)",
            "summary": summary, "trades": rows[:limit]}


@mcp.tool()
async def get_new_trades_since(
    watch_key: str = "default",
    symbol: Optional[str] = None,
    politician: Optional[str] = None,
    days: Days = 30,
    limit: Annotated[int, Field(ge=1, le=200)] = 100,
) -> dict:
    """Return congressional trades that are NEW since the last check for this watch_key (a simple monitor).

    State (transaction ids already seen, per watch_key) is stored in a local .state file beside the server.
    Optional symbol/politician scope the watch. The first call for a new watch_key seeds the baseline and
    reports everything currently in the window as new.
    """
    url, filters = await _resolve_trade_filters(symbol, politician, None, None, days)
    trades = await _scrape_trades(url, limit)
    path = os.path.join(_STATE_DIR, "seen_trades.json")
    try:
        os.makedirs(_STATE_DIR, exist_ok=True)
        state = json.loads(open(path).read()) if os.path.exists(path) else {}
    except Exception:  # noqa: BLE001
        state = {}
    seen = set(state.get(watch_key, []))
    new_trades = [t for t in trades if t.get("txId") not in seen]
    current_ids = {t.get("txId") for t in trades if t.get("txId") is not None}
    merged = list(seen | current_ids)
    state[watch_key] = merged[-5000:]
    try:
        with open(path, "w") as fh:
            fh.write(json.dumps(state))
    except Exception as exc:  # noqa: BLE001
        log.debug("could not persist watch state: %s", exc)
    return {
        "watchKey": watch_key, "filters": filters, "firstRun": not seen,
        "newCount": len(new_trades), "newTrades": new_trades,
    }


def main() -> None:
    log.info("MCP Capitol Trades Server (Python/FastMCP) starting on stdio")
    mcp.run()  # stdio transport by default


if __name__ == "__main__":
    main()
