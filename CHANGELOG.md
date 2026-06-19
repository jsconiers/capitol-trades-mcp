# Changelog

All notable changes to this project are documented in this file. The format is
based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and this project
adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.2.0] - 2026-06-19

### Added
- `symbol` field on every issuer/trade and aggregation row — the ticker stripped of
  its ":US" suffix (e.g. `BDX:US` -> `BDX`) for easier cross-referencing.
- `source_health` — quick scrape-health check (site reachability + parser sentinel).
- `get_consensus_buys` — names bought by multiple distinct members over a window.
- `get_member_committees` — committee assignments for a member (by Bioguide ID or
  name), sourced from the unitedstates/congress-legislators dataset.
- `estimate_trade_performance` — rough post-disclosure performance for a member's
  trades in a symbol, pricing via Alpaca IEX -> Yahoo -> Stooq (first reachable).
- `get_new_trades_since` — incremental "what's new" cursor backed by a local
  `.state/` file, for polling without re-reporting the same trades.

### Changed
- 28 tools total (up from 23).
- Optional `ALPACA_API_KEY` / `ALPACA_SECRET_KEY` / `ALPACA_DATA_FEED` env vars now
  enable the Alpaca IEX price source used by `estimate_trade_performance`.
- `requirements.txt` now includes `pyyaml` (committee dataset is YAML).

## [0.1.0] - 2026-06-19

### Added
- Initial release of the Capitol Trades MCP server (Python / FastMCP).
- 23 tools across core queries, feeds & lookups, filter dimensions, rankings &
  analytics, disclosure-quality / compliance, cross-referencing, and CSV export.
- Resilient parser that reads capitoltrades.com's Next.js React Server Component
  flight stream (structured JSON) instead of presentational HTML, exposing richer
  fields (price, reporting gap, estimated value, owner, sector, comment).
- 60-second per-window cache so back-to-back analytics share a single fetch.
- Offline test suite (`test_port.py`) covering the flight-JSON parser, issuer and
  politician parsers, aggregation/filter helpers, CSV export, and tool registration.
