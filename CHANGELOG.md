# Changelog

All notable changes to this project are documented in this file. The format is
based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and this project
adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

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
