"""Offline correctness tests for the Capitol Trades server (flight-JSON parser
plus the extended feed/filter/ranking/compliance/export helpers).

No network needed; live behavior is verified separately against capitoltrades.com.
"""

import json

import capital_trades_mcp as m

# === Trade-parse fixture: a Next.js __next_f push with two trade records =====
_T1 = {
    "_issuerId": 1, "_politicianId": "P000197", "_txId": 111,
    "chamber": "house", "comment": "",
    "issuer": {"_stateId": "ca", "country": "us", "issuerName": "NVIDIA Corp",
               "issuerTicker": "NVDA:US", "sector": "information-technology"},
    "owner": "not-disclosed",
    "politician": {"_stateId": "ca", "chamber": "house", "firstName": "Nancy",
                   "lastName": "Pelosi", "nickname": None, "party": "democrat"},
    "price": 875.5, "pubDate": "2026-06-17T13:05:06Z", "reportingGap": 3,
    "txDate": "2026-06-14", "txType": "buy", "txTypeExtended": None, "value": 1000000,
}
_T2 = {
    "_issuerId": 2, "_politicianId": "M001234", "_txId": 222,
    "chamber": "house", "comment": "Subholding Of: Schwab One Account",
    "issuer": {"_stateId": "wa", "country": "us", "issuerName": "Microsoft Corp",
               "issuerTicker": "MSFT:US", "sector": "information-technology"},
    "owner": "spouse",
    "politician": {"_stateId": "tx", "chamber": "house", "firstName": "Michael",
                   "lastName": "McCaul", "nickname": "Mike", "party": "republican"},
    "price": 461.0, "pubDate": "2026-06-10T09:00:00Z", "reportingGap": 12,
    "txDate": "2026-05-29", "txType": "sell", "txTypeExtended": None, "value": 50000,
}
_flight = ('1d:["$","div",null,{"columns":"$1e","data":'
           + json.dumps([_T1, _T2]) + ',"totalPages":7}]')
FIXTURE = ("<html><body><script>self.__next_f.push("
           + json.dumps([1, _flight]) + ")</script></body></html>")

# === Issuer-search fixture ===================================================
_ISSUER = {"_issuerId": 433770, "issuerName": "NVIDIA Corporation",
           "issuerTicker": "NVDA:US",
           "stats": {"countTrades": 310, "dateLastTraded": "2026-06-16",
                     "volume": 37081725, "countPoliticians": 46},
           "sector": "information-technology"}
_iflight = '20:["$","div",null,{"data":' + json.dumps([_ISSUER]) + '}]'
ISSUER_FIXTURE = ("<html><body><script>self.__next_f.push("
                  + json.dumps([1, _iflight]) + ")</script></body></html>")

# === Politician-card fixture =================================================
POL_FIXTURE = (
    '<html><body><a href="/politicians/K000389">'
    "<h2>Ro Khanna</h2><span>Democrat</span><span>California</span>"
    "<span>Trades</span><span>13,791</span><span>Issuers</span><span>853</span>"
    "</a></body></html>"
)


def test_parse():
    trades = m._parse_trades_page(FIXTURE)
    assert len(trades) == 2
    t0 = trades[0]
    assert t0["politician"]["name"] == "Nancy Pelosi"
    assert t0["politician"]["party"] == "Democrat" and t0["politician"]["state"] == "CA"
    assert t0["transaction"]["price"] == 875.5          # price fix
    assert t0["dates"]["reportingGapDays"] == 3         # reportingGap fix
    assert t0["transaction"]["size"] == "$1,000,000"
    assert trades[1]["politician"]["name"] == "Mike McCaul"
    print("  test_parse: OK")


def test_total_pages():
    assert m._extract_total_pages(FIXTURE) == 7
    assert m._extract_total_pages("<html></html>") is None
    print("  test_total_pages: OK")


def test_parse_issuer_entities():
    issuers = m._parse_issuer_entities(ISSUER_FIXTURE)
    assert len(issuers) == 1, issuers
    i = issuers[0]
    assert i["id"] == 433770 and i["ticker"] == "NVDA:US"
    assert i["sector"] == "information-technology"
    assert i["countTrades"] == 310 and i["countPoliticians"] == 46
    print("  test_parse_issuer_entities: OK")


def test_parse_politician_cards():
    pols = m._parse_politician_cards(POL_FIXTURE)
    assert len(pols) == 1, pols
    p = pols[0]
    assert p["id"] == "K000389"
    assert p["name"] == "Ro Khanna"
    assert p["party"] == "Democrat" and p["state"] == "California"
    assert p["trades"] == 13791 and p["issuers"] == 853
    assert p["profileUrl"].endswith("/politicians/K000389")
    print("  test_parse_politician_cards: OK")


def _mkfull(issuer, ticker, sector, party, chamber, state, tx, value, gap,
            owner="not-disclosed", txid=0):
    return {
        "index": 0, "txId": txid,
        "politician": {"name": f"{party} {state}", "firstName": party, "lastName": state,
                       "party": party, "chamber": chamber, "state": state,
                       "id": f"X{txid:06d}"},
        "issuer": {"name": issuer, "ticker": ticker, "sector": sector,
                   "country": "US", "id": txid},
        "dates": {"disclosure": "2026-06-17T00:00:00Z", "trade": "2026-06-14",
                  "reportingGap": f"{gap} days", "reportingGapDays": gap},
        "transaction": {"type": tx, "typeExtended": None, "price": 100.0,
                        "value": value, "size": f"${value:,}", "owner": owner,
                        "comment": ""},
    }


DS = [
    _mkfull("NVIDIA Corp", "NVDA", "information-technology", "Democrat", "House", "CA", "buy", 1000000, 3, txid=1),
    _mkfull("NVIDIA Corp", "NVDA", "information-technology", "Democrat", "House", "CA", "buy", 500000, 60, txid=2),
    _mkfull("Exxon", "XOM", "energy", "Republican", "Senate", "TX", "sell", 250000, 10, txid=3),
    _mkfull("Apple Inc", "AAPL", "information-technology", "Republican", "House", "TX", "buy", 2000000, 90, owner="spouse", txid=4),
]


def test_filter_trades():
    assert len(m._filter_trades(DS, sector="information-technology")) == 3
    assert len(m._filter_trades(DS, state="tx")) == 2          # case-insensitive
    assert len(m._filter_trades(DS, owner="spouse")) == 1
    assert len(m._filter_trades(DS, chamber="senate")) == 1
    print("  test_filter_trades: OK")


def test_largest_and_late():
    big = m._largest_trades(DS, 2)
    assert [t["txId"] for t in big] == [4, 1]                   # 2M then 1M
    late = m._late_filings(DS, 45, 10)
    assert [t["txId"] for t in late] == [4, 2]                  # gap 90 then 60
    print("  test_largest_and_late: OK")


def test_new_aggregations():
    active = m._agg_most_active_politicians(DS, 10, 90)
    assert active["totalPoliticians"] == 2
    assert active["politicians"][0]["politician"] == "Republican TX"  # tie broken by value

    sec = m._agg_sector_momentum(DS, 10, 90)
    assert sec["sectors"][0]["sector"] == "information-technology"
    assert sec["sectors"][0]["netBuys"] == 3

    net = m._agg_net_positions(DS, "x", 90)
    assert net["positions"][0]["issuer"] == "Apple Inc"        # |+2M| largest
    nvda = next(p for p in net["positions"] if p["issuer"] == "NVIDIA Corp")
    assert nvda["buys"] == 2 and nvda["netValueEstimate"] == 1500000

    gaps = m._agg_gap_leaderboard(DS, 10, 90)
    assert gaps["politicians"][0]["politician"] == "Republican TX"  # avg 50 > 31.5
    assert gaps["politicians"][0]["maxGapDays"] == 90
    print("  test_new_aggregations: OK")


def test_csv_export():
    csv_text = m._trades_to_csv(DS)
    lines = csv_text.strip().splitlines()
    assert lines[0].startswith("txId,politician,party")
    assert len(lines) == 1 + len(DS)
    print("  test_csv_export: OK")


def test_aggregations():
    def _mk(issuer, ticker, party, tx):
        return {"politician": {"name": f"{party}-pol", "party": party, "chamber": "House"},
                "issuer": {"name": issuer, "ticker": ticker}, "transaction": {"type": tx}}
    trades = [_mk("NVIDIA Corp", "NVDA", "Democrat", "buy"),
              _mk("NVIDIA Corp", "NVDA", "Republican", "buy"),
              _mk("NVIDIA Corp", "NVDA", "Republican", "buy"),
              _mk("NVIDIA Corp", "NVDA", "Democrat", "sell"),
              _mk("Apple Inc", "AAPL", "Democrat", "buy"),
              _mk("Tesla Inc", "TSLA", "Republican", "sell")]
    assert m._agg_top_traded(trades, 10, 90)["assets"][0]["tradeCount"] == 4
    mom = m._agg_buy_momentum(trades, 10, 90)
    assert any(a["issuer"] == "NVIDIA Corp" for a in mom["assets"])
    print("  test_aggregations: OK")


def test_clean_symbol():
    assert m._clean_symbol("GOOGL:US") == "GOOGL"
    assert m._clean_symbol("AAPL") == "AAPL"
    assert m._clean_symbol("N/A") is None
    assert m._clean_symbol("") is None and m._clean_symbol(None) is None
    print("  test_clean_symbol: OK")


def test_tools_registered():
    import asyncio
    tools = asyncio.run(_tool_names())
    expected = {
        "get_politician_trades", "get_top_traded_assets", "get_politician_stats",
        "get_asset_stats", "get_buy_momentum_assets", "get_party_buy_momentum",
        "get_recent_trades", "search_issuers", "search_politicians", "get_trade_detail",
        "get_trades_by_sector", "get_trades_by_state", "get_trades_by_owner",
        "get_trades_by_chamber", "get_largest_trades", "get_most_active_politicians",
        "get_sector_momentum", "get_politician_net_positions", "get_late_filings",
        "get_disclosure_gap_leaderboard", "get_congress_activity_for_tickers",
        "export_trades_csv", "get_trades_in_date_range",
        "source_health", "get_consensus_buys", "get_member_committees",
        "estimate_trade_performance", "get_new_trades_since",
    }
    missing = expected - tools
    assert not missing, f"missing tools: {missing}"
    print(f"  test_tools_registered: OK ({len(tools)} tools)")


async def _tool_names():
    return {t.name for t in await m.mcp.list_tools()}


if __name__ == "__main__":
    print("Running offline tests (flight parser + extended toolset)...")
    test_parse()
    test_total_pages()
    test_parse_issuer_entities()
    test_parse_politician_cards()
    test_filter_trades()
    test_largest_and_late()
    test_new_aggregations()
    test_csv_export()
    test_aggregations()
    test_clean_symbol()
    test_tools_registered()
    print("ALL TESTS PASSED")
