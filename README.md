<p align="center">
  <a href="https://query.farm">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="https://query.farm/media-kit/logo/wordmark-dark.svg">
      <img src="https://query.farm/media-kit/logo/wordmark-light.svg" alt="Query.Farm" width="300">
    </picture>
  </a>
</p>

<h1 align="center">Query Crypto Exchange Prices, Order Books & Funding Rates in DuckDB</h1>

<p align="center">
  <a href="https://github.com/Query-farm/vgi-ccxt/actions/workflows/ci.yml"><img src="https://github.com/Query-farm/vgi-ccxt/actions/workflows/ci.yml/badge.svg?branch=main" alt="CI"></a>
  <a href="https://github.com/Query-farm/vgi-ccxt/releases/latest"><img src="https://img.shields.io/github/v/release/Query-farm/vgi-ccxt?sort=semver&color=45632F" alt="Latest release"></a>
  <a href="https://query.farm/products/orchard/connectors/ccxt/"><img src="https://img.shields.io/badge/docs-Orchard-D9A441" alt="Documentation on Orchard"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-MIT-blue" alt="License: MIT"></a>
  <a href="https://query.farm/vgi/"><img src="https://query.farm/media-kit/shields/vgi-worker.svg" alt="vgi worker: query.farm" height="20"></a>
</p>

<p align="center"><b>vgi-ccxt</b> · a <a href="https://query.farm/vgi/">VGI</a> worker by <a href="https://query.farm">Query.Farm</a></p>

Public market data from more than 100 centralized crypto exchanges as ordinary DuckDB
table functions: OHLCV candles with windowed backfill, cross-exchange tickers, order-book
depth, public trades, listed markets and capabilities, and perpetual-swap funding rates
and open interest. CCXT normalizes Binance, Coinbase, Kraken, OKX, Bybit and the rest into
one `symbol` / `timeframe` / `since` shape; this worker puts that shape behind SQL.

<p align="center">
  <a href="https://query.farm/products/orchard/connectors/ccxt/">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="https://query.farm/media-kit/products/orchard/orchard-banner-dark.png">
      <img src="https://query.farm/media-kit/products/orchard/orchard-banner-light.png" alt="Documentation and hosting on Orchard: every function and table with runnable examples; run it yourself or let Query.Farm host it" width="640">
    </picture>
  </a>
</p>

## Quick start

```sql
SET allow_extension_repositories = 'allowed';

CREATE EXTENSION REPOSITORY IF NOT EXISTS query_farm
    WITH PREFIX 'https://duckdb-extensions.query.farm';

INSTALL vgi FROM query_farm;
LOAD vgi FROM query_farm;

ATTACH 'ccxt' AS ccxt (
  TYPE vgi,
  LOCATION 'uvx --from git+https://github.com/Query-farm/vgi-ccxt@v0.2.0 vgi-ccxt-worker'
);

-- Daily BTC/USD candles on Coinbase for January 2025
SELECT ts, close, volume
FROM ccxt.main.ohlcv(
  'coinbase',
  'BTC/USD',
  '1d',
  since := TIMESTAMP '2025-01-01',
  until := TIMESTAMP '2025-02-01'
)
ORDER BY ts;

-- Buy versus sell volume in Kraken's most recent BTC/USD trades
SELECT side, count(*) AS trades, sum(amount) AS btc
FROM ccxt.main.trades('kraken', 'BTC/USD')
GROUP BY side
ORDER BY side;

-- Compare BTC/USD on two US exchanges
SELECT exchange, last, ask - bid AS spread, quote_volume
FROM ccxt.main.ticker(['kraken', 'coinbase'], 'BTC/USD')
WHERE error IS NULL
ORDER BY last;
```

## Documentation

- **[Orchard: Query Crypto Exchange Prices, Order Books & Funding Rates](https://query.farm/products/orchard/connectors/ccxt/)**: every function and table, with examples you can run, and setup for each way to run the worker (release binary, signed Docker image, or your own server).
- [Catalog reference](https://query.farm/products/orchard/connectors/ccxt/#catalog): the full list of functions and tables with their arguments and columns.
- [Executed notebooks](notebooks/README.md): worked analyses using the published worker.
- [What is VGI?](https://query.farm/vgi/): the protocol that connects workers like this one to DuckDB.

<p align="center">
  <a href="https://query.farm/vgi/"><img src="https://query.farm/media-kit/products/vgi/vgi-logo.png" alt="VGI: Vector Gateway Interface" width="160"></a>
</p>

## Development

```bash
make build        # install into .venv
make check        # everything CI runs: lint, unit tests, SQL tests over stdio/launch/http, vgi-lint
make live-check   # opt-in smoke test against Kraken, Coinbase and OKX (public GETs)
make lint-live    # vgi-lint against the real exchanges instead of the fixtures
```

## License

MIT, see [LICENSE](LICENSE). Written by [Query.Farm](https://query.farm).

Copyright 2026 Query Farm LLC - https://query.farm
