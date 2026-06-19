# Contributing

Thanks for your interest in improving the Capitol Trades MCP! Contributions of all
kinds are welcome — bug reports, fixes, new tools, docs, and tests.

## Getting started

```bash
git clone https://github.com/jsconiers/capitol-trades-mcp.git
cd capitol-trades-mcp
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

> On Apple Silicon, install with the virtual-env's own `pip` (not a Rosetta/x86_64
> `uv`), or native wheels such as `pydantic-core` may fail to load.

## Running the tests

```bash
python test_port.py
```

All offline tests should pass before you open a pull request. They cover the
flight-JSON parser, aggregation/filter helpers, CSV export, and tool registration —
no network required.

## Coding guidelines

- Target Python 3.10+ and keep the module importable without side effects.
- stdio MCP servers must log to **stderr only** — never print to stdout.
- Prefer parsing the site's embedded flight JSON over scraping presentational HTML.
- Add or update a test in `test_port.py` for any new tool or parser change.
- Keep tool docstrings short and action-oriented; MCP clients show them to users.

## Submitting changes

1. Fork the repo and create a feature branch (`git checkout -b feature/my-change`).
2. Make your change with a clear, focused commit history.
3. Ensure `python test_port.py` passes.
4. Open a pull request describing the change and its motivation.

## Reporting issues

Please include: what you ran, what you expected, what actually happened (with any
stderr output), and your OS / Python version. For data discrepancies, include the
ticker or politician and a link to the relevant capitoltrades.com page if possible.

## Disclaimer

This project reports publicly disclosed transactions for research and transparency.
It is not investment advice.
