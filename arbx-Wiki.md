<head></head><h1 style="font-style: normal; font-variant-caps: normal; letter-spacing: normal; orphans: 2; text-align: start; text-indent: 0px; text-transform: none; white-space: normal; widows: 2; word-spacing: 0px; -webkit-text-stroke-width: 0px; text-decoration-line: none; text-decoration-thickness: auto; text-decoration-style: solid; caret-color: rgb(255, 255, 255); color: rgb(255, 255, 255);">arbx Wiki</h1><p style="font-style: normal; font-variant-caps: normal; font-weight: 400; letter-spacing: normal; orphans: 2; text-align: start; text-indent: 0px; text-transform: none; white-space: normal; widows: 2; word-spacing: 0px; -webkit-text-stroke-width: 0px; text-decoration-line: none; text-decoration-thickness: auto; text-decoration-style: solid; caret-color: rgb(255, 255, 255); color: rgb(255, 255, 255);"><strong>arbx</strong><span class="Apple-converted-space"> </span>extracts, aligns, and analyses arbitrage time series between Polymarket prediction markets and derivatives (options, futures). This wiki covers architecture, every module, data pipelines, and how to extend the library.</p><hr style="font-style: normal; font-variant-caps: normal; font-weight: 400; letter-spacing: normal; orphans: 2; text-align: start; text-indent: 0px; text-transform: none; white-space: normal; widows: 2; word-spacing: 0px; -webkit-text-stroke-width: 0px; text-decoration-line: none; text-decoration-thickness: auto; text-decoration-style: solid;"><h2 style="font-style: normal; font-variant-caps: normal; letter-spacing: normal; orphans: 2; text-align: start; text-indent: 0px; text-transform: none; white-space: normal; widows: 2; word-spacing: 0px; -webkit-text-stroke-width: 0px; text-decoration-line: none; text-decoration-thickness: auto; text-decoration-style: solid; caret-color: rgb(255, 255, 255); color: rgb(255, 255, 255);">Table of Contents</h2><ol style="font-style: normal; font-variant-caps: normal; font-weight: 400; letter-spacing: normal; orphans: 2; text-align: start; text-indent: 0px; text-transform: none; white-space: normal; widows: 2; word-spacing: 0px; -webkit-text-stroke-width: 0px; text-decoration-line: none; text-decoration-thickness: auto; text-decoration-style: solid; caret-color: rgb(255, 255, 255); color: rgb(255, 255, 255);"><li><a href="#1-architecture-overview">Architecture overview</a></li><li><a href="#2-core-abstractions">Core abstractions (<code>arbx/base.py</code>)</a></li><li><a href="#3-legs">Legs — price sources</a></li><li><a href="#4-converters">Converters — probability mapping</a></li><li><a href="#5-edge-model">Edge model</a></li><li><a href="#6-pre-built-pair-catalogs">Pre-built pair catalogs</a></li><li><a href="#7-research-sweeps">Research sweeps</a></li><li><a href="#8-llm-classifier">LLM Classifier</a></li><li><a href="#9-store">Store (SQLite)</a></li><li><a href="#10-ci-pipeline">CI pipeline</a></li><li><a href="#11-data-files-and-replication">Data files and replication</a></li><li><a href="#12-extending-arbx">Extending arbx</a></li><li><a href="#13-faq">FAQ</a></li></ol><hr style="font-style: normal; font-variant-caps: normal; font-weight: 400; letter-spacing: normal; orphans: 2; text-align: start; text-indent: 0px; text-transform: none; white-space: normal; widows: 2; word-spacing: 0px; -webkit-text-stroke-width: 0px; text-decoration-line: none; text-decoration-thickness: auto; text-decoration-style: solid;"><h2 style="font-style: normal; font-variant-caps: normal; letter-spacing: normal; orphans: 2; text-align: start; text-indent: 0px; text-transform: none; white-space: normal; widows: 2; word-spacing: 0px; -webkit-text-stroke-width: 0px; text-decoration-line: none; text-decoration-thickness: auto; text-decoration-style: solid; caret-color: rgb(255, 255, 255); color: rgb(255, 255, 255);">1. Architecture Overview</h2><pre style="font-style: normal; font-variant-caps: normal; font-weight: 400; letter-spacing: normal; orphans: 2; text-align: start; text-indent: 0px; text-transform: none; widows: 2; word-spacing: 0px; -webkit-text-stroke-width: 0px; text-decoration-line: none; text-decoration-thickness: auto; text-decoration-style: solid; caret-color: rgb(255, 255, 255); color: rgb(255, 255, 255);"><code>┌─────────────────────────────────┐
│        Classifier (optional)     │
│  make_classifier("claude"|...)   │
│  ClassifiedMarket → build pair   │
└───────────────┬─────────────────┘
                │
┌───────────────▼─────────────────┐
│          ArbitragePair           │
│  name, fee_a, fee_b, slippage,   │
│  edge_threshold                  │
└──────┬──────────────┬───────────┘
       │              │
┌──────▼───────┐    ┌──▼──────────────┐
│    Leg A     │    │     Leg B        │
│ (Polymarket) │    │ (Deribit / CME / │
│              │    │  OilFutures / …) │
└──────┬───────┘    └──────┬───────────┘
       │                   │
  PricePoint           PricePoint
       │                   │
┌──────▼───────┐    ┌──────▼───────────┐
│  Converter A │    │   Converter B     │
│  (Identity)  │    │ (BS Barrier/Dig.) │
└──────┬───────┘    └──────┬────────────┘
       │                   │
    prob_a              prob_b
       │                   │
    ┌──▼───────────────────▼──┐
    │      EdgeModel          │
    │   StandardEdgeModel     │
    └──────────┬─────────────┘
               │
          EdgeResult
    (signal, net_edge, …)
               │
    ┌──────────▼─────────────┐
    │     Store (SQLite)      │
    │   timeseries / trades   │
    └────────────────────────┘
</code></pre><p style="font-style: normal; font-variant-caps: normal; font-weight: 400; letter-spacing: normal; orphans: 2; text-align: start; text-indent: 0px; text-transform: none; white-space: normal; widows: 2; word-spacing: 0px; -webkit-text-stroke-width: 0px; text-decoration-line: none; text-decoration-thickness: auto; text-decoration-style: solid; caret-color: rgb(255, 255, 255); color: rgb(255, 255, 255);">The design is<span class="Apple-converted-space"> </span><strong>one abstraction per concern</strong>: adding a new venue means one<span class="Apple-converted-space"> </span><code>Leg</code><span class="Apple-converted-space"> </span>subclass; adding a new pricing model means one<span class="Apple-converted-space"> </span><code>ProbabilityConverter</code>. Nothing else changes.</p><hr style="font-style: normal; font-variant-caps: normal; font-weight: 400; letter-spacing: normal; orphans: 2; text-align: start; text-indent: 0px; text-transform: none; white-space: normal; widows: 2; word-spacing: 0px; -webkit-text-stroke-width: 0px; text-decoration-line: none; text-decoration-thickness: auto; text-decoration-style: solid;"><h2 style="font-style: normal; font-variant-caps: normal; letter-spacing: normal; orphans: 2; text-align: start; text-indent: 0px; text-transform: none; white-space: normal; widows: 2; word-spacing: 0px; -webkit-text-stroke-width: 0px; text-decoration-line: none; text-decoration-thickness: auto; text-decoration-style: solid; caret-color: rgb(255, 255, 255); color: rgb(255, 255, 255);">2. Core Abstractions</h2><p style="font-style: normal; font-variant-caps: normal; font-weight: 400; letter-spacing: normal; orphans: 2; text-align: start; text-indent: 0px; text-transform: none; white-space: normal; widows: 2; word-spacing: 0px; -webkit-text-stroke-width: 0px; text-decoration-line: none; text-decoration-thickness: auto; text-decoration-style: solid; caret-color: rgb(255, 255, 255); color: rgb(255, 255, 255);"><strong>File</strong>:<span class="Apple-converted-space"> </span><code>arbx/base.py</code></p>
Class | Role
-- | --
PricePoint | Raw output of a Leg.fetch_now() call: timestamp, scalar price, source label, metadata dict
Leg | Abstract: fetch_now() → PricePoint and optional fetch_range(start, end)
ProbabilityConverter | Abstract: to_prob(price: PricePoint) → float
ArbitragePair | Binds two legs + two converters + cost parameters
EdgeModel | Abstract: calculate(prob_a, prob_b, pair) → EdgeResult
EdgeResult | Dataclass: pair_name, timestamp, prob_a, prob_b, raw_edge, friction, net_edge, signal

<p style="font-style: normal; font-variant-caps: normal; font-weight: 400; letter-spacing: normal; orphans: 2; text-align: start; text-indent: 0px; text-transform: none; white-space: normal; widows: 2; word-spacing: 0px; -webkit-text-stroke-width: 0px; text-decoration-line: none; text-decoration-thickness: auto; text-decoration-style: solid; caret-color: rgb(255, 255, 255); color: rgb(255, 255, 255);">See<span class="Apple-converted-space"> </span><code>../blob/main/METHODOLOGY.md</code><span class="Apple-converted-space"> </span>for the full step-by-step replication guide, column dictionary, and known limitations.</p><p style="font-style: normal; font-variant-caps: normal; font-weight: 400; letter-spacing: normal; orphans: 2; text-align: start; text-indent: 0px; text-transform: none; white-space: normal; widows: 2; word-spacing: 0px; -webkit-text-stroke-width: 0px; text-decoration-line: none; text-decoration-thickness: auto; text-decoration-style: solid; caret-color: rgb(255, 255, 255); color: rgb(255, 255, 255);">The LaTeX source for the research note is<span class="Apple-converted-space"> </span><code>oil_arb_note.tex</code><span class="Apple-converted-space"> </span>(compile with<span class="Apple-converted-space"> </span><code>pdflatex oil_arb_note.tex</code>; compiled PDF is<span class="Apple-converted-space"> </span><code>oil_arb_note.pdf</code>).</p><hr style="font-style: normal; font-variant-caps: normal; font-weight: 400; letter-spacing: normal; orphans: 2; text-align: start; text-indent: 0px; text-transform: none; white-space: normal; widows: 2; word-spacing: 0px; -webkit-text-stroke-width: 0px; text-decoration-line: none; text-decoration-thickness: auto; text-decoration-style: solid;"><h2 style="font-style: normal; font-variant-caps: normal; letter-spacing: normal; orphans: 2; text-align: start; text-indent: 0px; text-transform: none; white-space: normal; widows: 2; word-spacing: 0px; -webkit-text-stroke-width: 0px; text-decoration-line: none; text-decoration-thickness: auto; text-decoration-style: solid; caret-color: rgb(255, 255, 255); color: rgb(255, 255, 255);">12. Extending arbx</h2><h3 style="font-style: normal; font-variant-caps: normal; letter-spacing: normal; orphans: 2; text-align: start; text-indent: 0px; text-transform: none; white-space: normal; widows: 2; word-spacing: 0px; -webkit-text-stroke-width: 0px; text-decoration-line: none; text-decoration-thickness: auto; text-decoration-style: solid; caret-color: rgb(255, 255, 255); color: rgb(255, 255, 255);">Add a new venue leg</h3><pre style="font-style: normal; font-variant-caps: normal; font-weight: 400; letter-spacing: normal; orphans: 2; text-align: start; text-indent: 0px; text-transform: none; widows: 2; word-spacing: 0px; -webkit-text-stroke-width: 0px; text-decoration-line: none; text-decoration-thickness: auto; text-decoration-style: solid; caret-color: rgb(255, 255, 255); color: rgb(255, 255, 255);"><code class="language-python"># arbx/legs/my_venue.py
from arbx.base import Leg, PricePoint
from datetime import datetime, timezone
from typing import Optional

class MyVenueLeg(Leg):
    def __init__(self, market_id: str):
        self.market_id = market_id

    def fetch_now(self) -&gt; Optional[PricePoint]:
        price = ...  # call your API
        return PricePoint(
            timestamp=datetime.now(timezone.utc),
            raw_price=price,
            source=f"my_venue:{self.market_id}",
            metadata={},
        )

    def fetch_range(self, start, end):
        raise NotImplementedError("accumulate via scan()")
</code></pre><p style="font-style: normal; font-variant-caps: normal; font-weight: 400; letter-spacing: normal; orphans: 2; text-align: start; text-indent: 0px; text-transform: none; white-space: normal; widows: 2; word-spacing: 0px; -webkit-text-stroke-width: 0px; text-decoration-line: none; text-decoration-thickness: auto; text-decoration-style: solid; caret-color: rgb(255, 255, 255); color: rgb(255, 255, 255);">Export from<span class="Apple-converted-space"> </span><code>arbx/legs/__init__.py</code><span class="Apple-converted-space"> </span>and add to the layer table in<span class="Apple-converted-space"> </span><code>README.md</code>.</p><h3 style="font-style: normal; font-variant-caps: normal; letter-spacing: normal; orphans: 2; text-align: start; text-indent: 0px; text-transform: none; white-space: normal; widows: 2; word-spacing: 0px; -webkit-text-stroke-width: 0px; text-decoration-line: none; text-decoration-thickness: auto; text-decoration-style: solid; caret-color: rgb(255, 255, 255); color: rgb(255, 255, 255);">Add a new LLM provider</h3><ol style="font-style: normal; font-variant-caps: normal; font-weight: 400; letter-spacing: normal; orphans: 2; text-align: start; text-indent: 0px; text-transform: none; white-space: normal; widows: 2; word-spacing: 0px; -webkit-text-stroke-width: 0px; text-decoration-line: none; text-decoration-thickness: auto; text-decoration-style: solid; caret-color: rgb(255, 255, 255); color: rgb(255, 255, 255);"><li>Subclass<span class="Apple-converted-space"> </span><code>Classifier</code><span class="Apple-converted-space"> </span>in<span class="Apple-converted-space"> </span><code>arbx/classifier.py</code></li><li>Add to<span class="Apple-converted-space"> </span><code>_PROVIDERS</code><span class="Apple-converted-space"> </span>dict</li><li>Add optional-dependency group in<span class="Apple-converted-space"> </span><code>pyproject.toml</code></li><li>Add row to the provider table in<span class="Apple-converted-space"> </span><code>README.md</code></li></ol><p style="font-style: normal; font-variant-caps: normal; font-weight: 400; letter-spacing: normal; orphans: 2; text-align: start; text-indent: 0px; text-transform: none; white-space: normal; widows: 2; word-spacing: 0px; -webkit-text-stroke-width: 0px; text-decoration-line: none; text-decoration-thickness: auto; text-decoration-style: solid; caret-color: rgb(255, 255, 255); color: rgb(255, 255, 255);">See<span class="Apple-converted-space"> </span><code>CONTRIBUTING.md</code><span class="Apple-converted-space"> </span>→<span class="Apple-converted-space"> </span><em>Adding a new LLM provider</em><span class="Apple-converted-space"> </span>for the full checklist.</p><h3 style="font-style: normal; font-variant-caps: normal; letter-spacing: normal; orphans: 2; text-align: start; text-indent: 0px; text-transform: none; white-space: normal; widows: 2; word-spacing: 0px; -webkit-text-stroke-width: 0px; text-decoration-line: none; text-decoration-thickness: auto; text-decoration-style: solid; caret-color: rgb(255, 255, 255); color: rgb(255, 255, 255);">Add a new research sweep</h3><p style="font-style: normal; font-variant-caps: normal; font-weight: 400; letter-spacing: normal; orphans: 2; text-align: start; text-indent: 0px; text-transform: none; white-space: normal; widows: 2; word-spacing: 0px; -webkit-text-stroke-width: 0px; text-decoration-line: none; text-decoration-thickness: auto; text-decoration-style: solid; caret-color: rgb(255, 255, 255); color: rgb(255, 255, 255);">Model it on<span class="Apple-converted-space"> </span><code>arbx/research/oil_sweep.py</code>:</p><ul style="font-style: normal; font-variant-caps: normal; font-weight: 400; letter-spacing: normal; orphans: 2; text-align: start; text-indent: 0px; text-transform: none; white-space: normal; widows: 2; word-spacing: 0px; -webkit-text-stroke-width: 0px; text-decoration-line: none; text-decoration-thickness: auto; text-decoration-style: solid; caret-color: rgb(255, 255, 255); color: rgb(255, 255, 255);"><li>Define a<span class="Apple-converted-space"> </span><code>CATALOG</code><span class="Apple-converted-space"> </span>list of dicts with market metadata and token IDs</li><li>Implement<span class="Apple-converted-space"> </span><code>sweep(catalog, start, end, verbose)</code><span class="Apple-converted-space"> </span>returning a<span class="Apple-converted-space"> </span><code>pd.DataFrame</code></li><li>Export from<span class="Apple-converted-space"> </span><code>arbx/research/__init__.py</code></li><li>Add a CLI example in<span class="Apple-converted-space"> </span><code>examples/</code></li></ul><hr style="font-style: normal; font-variant-caps: normal; font-weight: 400; letter-spacing: normal; orphans: 2; text-align: start; text-indent: 0px; text-transform: none; white-space: normal; widows: 2; word-spacing: 0px; -webkit-text-stroke-width: 0px; text-decoration-line: none; text-decoration-thickness: auto; text-decoration-style: solid;"><h2 style="font-style: normal; font-variant-caps: normal; letter-spacing: normal; orphans: 2; text-align: start; text-indent: 0px; text-transform: none; white-space: normal; widows: 2; word-spacing: 0px; -webkit-text-stroke-width: 0px; text-decoration-line: none; text-decoration-thickness: auto; text-decoration-style: solid; caret-color: rgb(255, 255, 255); color: rgb(255, 255, 255);">13. FAQ</h2><p style="font-style: normal; font-variant-caps: normal; font-weight: 400; letter-spacing: normal; orphans: 2; text-align: start; text-indent: 0px; text-transform: none; white-space: normal; widows: 2; word-spacing: 0px; -webkit-text-stroke-width: 0px; text-decoration-line: none; text-decoration-thickness: auto; text-decoration-style: solid; caret-color: rgb(255, 255, 255); color: rgb(255, 255, 255);"><strong>Q: Why do Polymarket prices before March 21, 2026 show no intraday movement?</strong></p><p style="font-style: normal; font-variant-caps: normal; font-weight: 400; letter-spacing: normal; orphans: 2; text-align: start; text-indent: 0px; text-transform: none; white-space: normal; widows: 2; word-spacing: 0px; -webkit-text-stroke-width: 0px; text-decoration-line: none; text-decoration-thickness: auto; text-decoration-style: solid; caret-color: rgb(255, 255, 255); color: rgb(255, 255, 255);">On-chain audit (Polygon RPC<span class="Apple-converted-space"> </span><code>eth_getLogs</code><span class="Apple-converted-space"> </span>on the CTF Exchange) confirmed zero settled fills before that date. Prices reflect order-book mid-price changes from limit-order repositioning, not executed trades.</p><p style="font-style: normal; font-variant-caps: normal; font-weight: 400; letter-spacing: normal; orphans: 2; text-align: start; text-indent: 0px; text-transform: none; white-space: normal; widows: 2; word-spacing: 0px; -webkit-text-stroke-width: 0px; text-decoration-line: none; text-decoration-thickness: auto; text-decoration-style: solid; caret-color: rgb(255, 255, 255); color: rgb(255, 255, 255);"><strong>Q: Why is<span class="Apple-converted-space"> </span><code>vol_30d</code><span class="Apple-converted-space"> </span>&gt; 80% in April 2026?</strong></p><p style="font-style: normal; font-variant-caps: normal; font-weight: 400; letter-spacing: normal; orphans: 2; text-align: start; text-indent: 0px; text-transform: none; white-space: normal; widows: 2; word-spacing: 0px; -webkit-text-stroke-width: 0px; text-decoration-line: none; text-decoration-thickness: auto; text-decoration-style: solid; caret-color: rgb(255, 255, 255); color: rgb(255, 255, 255);">The April 2026 tariff shock (Liberation Day, April 2) caused WTI to drop from ~$113 to ~$84 in ~5 trading days — a historically extreme move. The 30-day realised vol window captures this crash and spikes to &gt; 100%.</p><p style="font-style: normal; font-variant-caps: normal; font-weight: 400; letter-spacing: normal; orphans: 2; text-align: start; text-indent: 0px; text-transform: none; white-space: normal; widows: 2; word-spacing: 0px; -webkit-text-stroke-width: 0px; text-decoration-line: none; text-decoration-thickness: auto; text-decoration-style: solid; caret-color: rgb(255, 255, 255); color: rgb(255, 255, 255);"><strong>Q: Can I use implied vol instead of realised vol?</strong></p><p style="font-style: normal; font-variant-caps: normal; font-weight: 400; letter-spacing: normal; orphans: 2; text-align: start; text-indent: 0px; text-transform: none; white-space: normal; widows: 2; word-spacing: 0px; -webkit-text-stroke-width: 0px; text-decoration-line: none; text-decoration-thickness: auto; text-decoration-style: solid; caret-color: rgb(255, 255, 255); color: rgb(255, 255, 255);">CME crude oil options (LO contracts) trade on CME and have quoted IVs, but these are not available via free public APIs. Options are: (1) use a paid data provider (Quandl/NASDAQ Data Link, Interactive Brokers); (2) use the USO ETF options chain as a proxy (available via yfinance but not directly comparable to WTI futures); or (3) use a constant vol assumption (<code>sigma=0.35</code><span class="Apple-converted-space"> </span>for a normal regime).</p><p style="font-style: normal; font-variant-caps: normal; font-weight: 400; letter-spacing: normal; orphans: 2; text-align: start; text-indent: 0px; text-transform: none; white-space: normal; widows: 2; word-spacing: 0px; -webkit-text-stroke-width: 0px; text-decoration-line: none; text-decoration-thickness: auto; text-decoration-style: solid; caret-color: rgb(255, 255, 255); color: rgb(255, 255, 255);"><strong>Q: Why are condition IDs in<span class="Apple-converted-space"> </span><code>OIL_PAIRS</code><span class="Apple-converted-space"> </span>marked<span class="Apple-converted-space"> </span><code>PLACEHOLDER</code>?</strong></p><p style="font-style: normal; font-variant-caps: normal; font-weight: 400; letter-spacing: normal; orphans: 2; text-align: start; text-indent: 0px; text-transform: none; white-space: normal; widows: 2; word-spacing: 0px; -webkit-text-stroke-width: 0px; text-decoration-line: none; text-decoration-thickness: auto; text-decoration-style: solid; caret-color: rgb(255, 255, 255); color: rgb(255, 255, 255);">Polymarket condition IDs change when markets are relisted or replaced. The<span class="Apple-converted-space"> </span><code>PLACEHOLDER</code><span class="Apple-converted-space"> </span>values prevent silent wrong-market queries. Use<span class="Apple-converted-space"> </span><code>examples/classify_markets.py</code><span class="Apple-converted-space"> </span>or browse<span class="Apple-converted-space"> </span><code>https://polymarket.com/predictions/oil</code><span class="Apple-converted-space"> </span>to find current live condition IDs and update<span class="Apple-converted-space"> </span><code>arbx/pairs/oil_polymarket.py</code>.</p><p style="font-style: normal; font-variant-caps: normal; font-weight: 400; letter-spacing: normal; orphans: 2; text-align: start; text-indent: 0px; text-transform: none; white-space: normal; widows: 2; word-spacing: 0px; -webkit-text-stroke-width: 0px; text-decoration-line: none; text-decoration-thickness: auto; text-decoration-style: solid; caret-color: rgb(255, 255, 255); color: rgb(255, 255, 255);"><strong>Q: How do I find new Polymarket markets to add?</strong></p><p style="font-style: normal; font-variant-caps: normal; font-weight: 400; letter-spacing: normal; orphans: 2; text-align: start; text-indent: 0px; text-transform: none; white-space: normal; widows: 2; word-spacing: 0px; -webkit-text-stroke-width: 0px; text-decoration-line: none; text-decoration-thickness: auto; text-decoration-style: solid; caret-color: rgb(255, 255, 255); color: rgb(255, 255, 255);">Three ways: (1) run<span class="Apple-converted-space"> </span><code>make_classifier("ollama")</code><span class="Apple-converted-space"> </span>over a list of questions; (2) browse<span class="Apple-converted-space"> </span><code>https://polymarket.com/predictions/oil</code>; (3) query the gamma API:<span class="Apple-converted-space"> </span><code>GET https://gamma-api.polymarket.com/markets?q=crude+oil</code>.</p><p style="font-style: normal; font-variant-caps: normal; font-weight: 400; letter-spacing: normal; orphans: 2; text-align: start; text-indent: 0px; text-transform: none; white-space: normal; widows: 2; word-spacing: 0px; -webkit-text-stroke-width: 0px; text-decoration-line: none; text-decoration-thickness: auto; text-decoration-style: solid; caret-color: rgb(255, 255, 255); color: rgb(255, 255, 255);"><strong>Q: The<span class="Apple-converted-space"> </span><code>arbx.db</code><span class="Apple-converted-space"> </span>file keeps growing. How do I reset it?</strong></p><p style="font-style: normal; font-variant-caps: normal; font-weight: 400; letter-spacing: normal; orphans: 2; text-align: start; text-indent: 0px; text-transform: none; white-space: normal; widows: 2; word-spacing: 0px; -webkit-text-stroke-width: 0px; text-decoration-line: none; text-decoration-thickness: auto; text-decoration-style: solid; caret-color: rgb(255, 255, 255); color: rgb(255, 255, 255);">Delete<span class="Apple-converted-space"> </span><code>arbx.db</code><span class="Apple-converted-space"> </span>— it will be recreated with a fresh $10,000 paper portfolio on the next run. Or use<span class="Apple-converted-space"> </span><code>--db path/to/other.db</code><span class="Apple-converted-space"> </span>to separate runs.</p># arbx Wiki

**arbx** extracts, aligns, and analyses arbitrage time series between
Polymarket prediction markets and derivatives (options, futures).
This wiki covers architecture, every module, data pipelines, and how to
extend the library.

---

## Table of Contents

1. [[Architecture overview](https://github.com/RickyJ99/arbx/wiki/_new#1-architecture-overview)](#1-architecture-overview)
2. [Core abstractions (`arbx/base.py`)](#2-core-abstractions)
3. [[Legs — price sources](https://github.com/RickyJ99/arbx/wiki/_new#3-legs)](#3-legs)
4. [[Converters — probability mapping](https://github.com/RickyJ99/arbx/wiki/_new#4-converters)](#4-converters)
5. [[Edge model](https://github.com/RickyJ99/arbx/wiki/_new#5-edge-model)](#5-edge-model)
6. [[Pre-built pair catalogs](https://github.com/RickyJ99/arbx/wiki/_new#6-pre-built-pair-catalogs)](#6-pre-built-pair-catalogs)
7. [[Research sweeps](https://github.com/RickyJ99/arbx/wiki/_new#7-research-sweeps)](#7-research-sweeps)
8. [[LLM Classifier](https://github.com/RickyJ99/arbx/wiki/_new#8-llm-classifier)](#8-llm-classifier)
9. [[Store (SQLite)](https://github.com/RickyJ99/arbx/wiki/_new#9-store)](#9-store)
10. [[CI pipeline](https://github.com/RickyJ99/arbx/wiki/_new#10-ci-pipeline)](#10-ci-pipeline)
11. [[Data files and replication](https://github.com/RickyJ99/arbx/wiki/_new#11-data-files-and-replication)](#11-data-files-and-replication)
12. [[Extending arbx](https://github.com/RickyJ99/arbx/wiki/_new#12-extending-arbx)](#12-extending-arbx)
13. [[FAQ](https://github.com/RickyJ99/arbx/wiki/_new#13-faq)](#13-faq)

---

## 1. Architecture Overview

```
┌─────────────────────────────────┐
│        Classifier (optional)     │
│  make_classifier("claude"|...)   │
│  ClassifiedMarket → build pair   │
└───────────────┬─────────────────┘
                │
┌───────────────▼─────────────────┐
│          ArbitragePair           │
│  name, fee_a, fee_b, slippage,   │
│  edge_threshold                  │
└──────┬──────────────┬───────────┘
       │              │
┌──────▼───────┐    ┌──▼──────────────┐
│    Leg A     │    │     Leg B        │
│ (Polymarket) │    │ (Deribit / CME / │
│              │    │  OilFutures / …) │
└──────┬───────┘    └──────┬───────────┘
       │                   │
  PricePoint           PricePoint
       │                   │
┌──────▼───────┐    ┌──────▼───────────┐
│  Converter A │    │   Converter B     │
│  (Identity)  │    │ (BS Barrier/Dig.) │
└──────┬───────┘    └──────┬────────────┘
       │                   │
    prob_a              prob_b
       │                   │
    ┌──▼───────────────────▼──┐
    │      EdgeModel          │
    │   StandardEdgeModel     │
    └──────────┬─────────────┘
               │
          EdgeResult
    (signal, net_edge, …)
               │
    ┌──────────▼─────────────┐
    │     Store (SQLite)      │
    │   timeseries / trades   │
    └────────────────────────┘
```

The design is **one abstraction per concern**: adding a new venue means
one `Leg` subclass; adding a new pricing model means one
`ProbabilityConverter`. Nothing else changes.

---

## 2. Core Abstractions

**File**: `arbx/base.py`

| Class | Role |
|---|---|
| `PricePoint` | Raw output of a `Leg.fetch_now()` call: timestamp, scalar price, source label, metadata dict |
| `Leg` | Abstract: `fetch_now() → PricePoint` and optional `fetch_range(start, end)` |
| `ProbabilityConverter` | Abstract: `to_prob(price: PricePoint) → float` |
| `ArbitragePair` | Binds two legs + two converters + cost parameters |
| `EdgeModel` | Abstract: `calculate(prob_a, prob_b, pair) → EdgeResult` |
| `EdgeResult` | Dataclass: `pair_name, timestamp, prob_a, prob_b, raw_edge, friction, net_edge, signal` |

All public entry-points (`snapshot`, `scan`, `timeseries`) accept an
`ArbitragePair` and return `EdgeResult` or `pd.DataFrame`.

---

## 3. Legs

### `PolymarketLeg` (`arbx/legs/polymarket.py`)

Fetches the YES token price from the Polymarket CLOB REST API.
`raw_price` is the YES price in [0, 1]. Use with `IdentityConverter`.

`fetch_range` is supported: resolves the YES `token_id` then calls
`/prices-history?market=<token_id>&interval=max`.

### `DeribitLeg` (`arbx/legs/deribit.py`)

Fetches order-book mark price and implied vol for a Deribit option
(`/public/get_order_book`). Populates `metadata` with
`spot, strike, T, iv, bid, ask, mark`. Use with `BarrierCallConverter`,
`BarrierPutConverter`, or `DigitalCallConverter`.

Returns `None` if IV is zero or > 200% (fake mark guard).

### `FedFuturesLeg` (`arbx/legs/fed_futures.py`)

Derives the implied probability of a specific Fed Funds rate change from
two CME ZQ contract prices via yfinance.

```
P(change) = (rate_before − rate_after) / |change_bps / 100|
```

`fetch_range` is supported with daily yfinance history.

### `CMEFedWatchLeg` (`arbx/legs/cme.py`)

Fetches the CME FedWatch live implied probability for a specific FOMC
meeting and rate change. No `fetch_range` — accumulate via scan.

### `OilFuturesLeg` (`arbx/legs/oil_futures.py`)

Fetches WTI front-month futures price from yfinance (`CL=F`). Computes
30-day rolling annualised realised vol as IV proxy. Populates the same
`spot/strike/T/iv` metadata as `DeribitLeg`, so `BarrierCallConverter`
and `BarrierPutConverter` work without modification.

`sigma` override: pass a fixed annual vol if you have a better estimate
(e.g. from CME LO options or a vol surface model).

`fetch_range` is supported with rolling-vol history.

```python
from arbx.legs.oil_futures import OilFuturesLeg
from datetime import datetime

leg = OilFuturesLeg(
    strike=80.0,
    expiry=datetime(2026, 12, 31),
    option_type="american",   # one-touch call
    ticker="CL=F",
    sigma=None,               # auto: 30d realised vol
)
pp = leg.fetch_now()
# pp.metadata = {spot, strike, T, iv (%), option_type, ticker}
```

---

## 4. Converters

**File**: `arbx/converters/`

| Class | Formula | Use for |
|---|---|---|
| `IdentityConverter` | `to_prob(p) = p.raw_price` | Polymarket YES price (already a probability) |
| `BarrierCallConverter` | One-touch call: `2·Φ(−\|ln(K/S)\|/(σ√T))` | "Will price REACH $X?" (upside touch) |
| `BarrierPutConverter` | One-touch put: `2·Φ(−\|ln(S/K)\|/(σ√T))` | "Will price DIP TO $X?" (downside touch) |
| `DigitalCallConverter` | `Φ(d₂)` | "Will price CLOSE ABOVE $X at expiry?" |

`converter_for(option_type)` returns the right converter for a type string
(`"european"`, `"american"`, `"american_p"`).

---

## 5. Edge Model

**File**: `arbx/edges/standard.py`

```
raw_edge  = prob_b − prob_a
friction  = fee_a × prob_a + fee_b × prob_b + slippage
net_edge  = raw_edge − friction
```

Signal logic:

- `net_edge > +threshold` → `BUY_A_SELL_B` (B overprices the event)
- `net_edge < −threshold` → `BUY_B_SELL_A` (A overprices the event)
- otherwise → `NO_EDGE`

Default per-pair parameters set in `ArbitragePair`:

- `fee_a = 0.02` (Polymarket 2% taker fee)
- `fee_b = 0.0005` to `0.001` (venue-specific)
- `slippage = 0.008`
- `edge_threshold = 0.06`

---

## 6. Pre-built Pair Catalogs

### `BTC_PAIRS` (`arbx/pairs/btc_deribit.py`)

11 pairs: Polymarket "Will BTC reach/dip $X by date?" vs Deribit one-touch
options. Spot ~$75k as of April 2026. Strikes: $80k–$250k calls, $55k put.

### `FED_PAIRS` (`arbx/pairs/fed_rates.py`)

3 pairs for the June 2026 FOMC meeting: `cut_25`, `no_change`, `cut_50+`.
Polymarket vs CME Fed Funds Futures spread.

### `OIL_PAIRS` (`arbx/pairs/oil_polymarket.py`)

6 pairs: WTI $80/$90/$100 calls and $50/$40 puts, Jun/Dec 2026 expiries.
Condition IDs are PLACEHOLDER — use `examples/classify_markets.py` to
find live markets and update.

---

## 7. Research Sweeps

### FOMC sweep (`arbx/research/fed_sweep.py`)

Builds a research panel from Polymarket FOMC binary markets (2022–2026)
aligned with CME Fed Funds Futures implied probabilities and FRED outcomes.

```python
from arbx.research import fed_sweep
df = fed_sweep()
df.to_csv('fomc_arb.csv')
```

CLI: `python examples/research_fed.py --out fomc_arb.csv`

### Oil sweep (`arbx/research/oil_sweep.py`)

Builds a panel for 9 WTI/crude oil Polymarket markets (Dec 2025 – present).
Aligns with WTI daily closes + 30-day realised vol. Computes BS probability,
edge, and signal at daily resolution.

```python
from arbx.research import oil_sweep
df = oil_sweep()
df.to_csv('oil_arb.csv')
```

CLI: `python examples/research_oil.py --out oil_arb.csv --plot`

For the intraday (5-minute) panel with information-lag analysis, see
`../blob/main/METHODOLOGY.md`.

---

## 8. LLM Classifier

**File**: `arbx/classifier.py`

Given a raw Polymarket question text, classifies whether it can be hedged
with derivatives and identifies venue, option type, strike, and expiry.

```python
from arbx.classifier import make_classifier

clf = make_classifier("ollama", model="llama3.2")  # local, free
r   = clf.classify("Will WTI crude reach $80 by June 2026?")
# r.hedgeable    → True
# r.hedge_venue  → "deribit"
# r.option_type  → "american"
# r.strike       → 80.0
# r.expiry_hint  → "2026-06-30"
```

| Provider | Default model | Install | Env var |
|---|---|---|---|
| `claude` | `claude-haiku-4-5` | `pip install "arbx[classify]"` | `ANTHROPIC_API_KEY` |
| `gemini` | `gemini-2.0-flash` | `pip install "arbx[classify-gemini]"` | `GOOGLE_API_KEY` |
| `grok` | `grok-3-mini` | `pip install "arbx[classify-grok]"` | `XAI_API_KEY` |
| `ollama` | `llama3.2` | `pip install "arbx[classify-ollama]"` | (none) |

API keys are loaded automatically from `.env` (copy `.env.example` → `.env`).

---

## 9. Store

**File**: `arbx/store.py`

SQLite-backed time series store. Three tables:

| Table | Purpose |
|---|---|
| `timeseries` | One row per `EdgeResult` snapshot (`record_edge`) |
| `trades` | Paper trades flagged from signals (`record_trade`) |
| `portfolio` | Single-row capital tracker (starts at $10,000) |

```python
import arbx
from arbx import store

conn = store.connect("arbx.db")
result = arbx.snapshot(pair)
store.record_edge(conn, result)

df = store.load_timeseries(conn, pair_name="BTC reach $100k Dec26")
p  = store.get_portfolio(conn)
print(f"Capital: ${p['cash_usd']:,.0f}")
```

---

## 10. CI Pipeline

**File**: `.github/workflows/ci.yml`

Runs on every push and PR to `main`.

| Step | Tool | What it checks |
|---|---|---|
| Lint | ruff | Style, unused imports, f-string issues |
| Tests | pytest | 62 tests across pricing, edge, legs, classifier, oil leg |

Matrix: Python 3.10, 3.11, 3.12. All external API calls are mocked —
no live network access required in CI.

Dummy env vars (`ANTHROPIC_API_KEY=sk-ant-dummy` etc.) are passed to
prevent `KeyError` before mocks are in place.

---

## 11. Data Files and Replication

Research CSV files are tracked in the repository. All parquet files are
gitignored and generated locally.

| File | Generated by | Description |
|---|---|---|
| `oil_arb.csv` | `python examples/research_oil.py` | Daily panel, Dec 2025 – present |
| `oil_intraday_bs.csv` | intraday pipeline (see `METHODOLOGY.md`) | 5-min panel, Feb – Apr 2026 |
| `oil_daily_panel.csv` | intraday pipeline | Daily OHLC aggregates |
| `oil_march2_intraday.csv` | intraday pipeline | March 2, 2026 (Iran shock) |
| `fomc_arb.csv` | `python examples/research_fed.py` | FOMC daily panel, 2022–2026 |
| `arbx.db` | any scan/snapshot call | SQLite real-time accumulation store |

See `../blob/main/METHODOLOGY.md` for the full step-by-step
replication guide, column dictionary, and known limitations.

The LaTeX source for the research note is `oil_arb_note.tex`
(compile with `pdflatex oil_arb_note.tex`; compiled PDF is `oil_arb_note.pdf`).

---

## 12. Extending arbx

### Add a new venue leg

```python
# arbx/legs/my_venue.py
from arbx.base import Leg, PricePoint
from datetime import datetime, timezone
from typing import Optional

class MyVenueLeg(Leg):
    def __init__(self, market_id: str):
        self.market_id = market_id

    def fetch_now(self) -> Optional[PricePoint]:
        price = ...  # call your API
        return PricePoint(
            timestamp=datetime.now(timezone.utc),
            raw_price=price,
            source=f"my_venue:{self.market_id}",
            metadata={},
        )

    def fetch_range(self, start, end):
        raise NotImplementedError("accumulate via scan()")
```

Export from `arbx/legs/__init__.py` and add to the layer table in `README.md`.

### Add a new LLM provider

1. Subclass `Classifier` in `arbx/classifier.py`
2. Add to `_PROVIDERS` dict
3. Add optional-dependency group in `pyproject.toml`
4. Add row to the provider table in `README.md`

See `CONTRIBUTING.md` → *Adding a new LLM provider* for the full checklist.

### Add a new research sweep

Model it on `arbx/research/oil_sweep.py`:

- Define a `CATALOG` list of dicts with market metadata and token IDs
- Implement `sweep(catalog, start, end, verbose)` returning a `pd.DataFrame`
- Export from `arbx/research/__init__.py`
- Add a CLI example in `examples/`

---

## 13. FAQ

**Q: Why do Polymarket prices before March 21, 2026 show no intraday movement?**

On-chain audit (Polygon RPC `eth_getLogs` on the CTF Exchange) confirmed
zero settled fills before that date. Prices reflect order-book mid-price
changes from limit-order repositioning, not executed trades.

**Q: Why is `vol_30d` > 80% in April 2026?**

The April 2026 tariff shock (Liberation Day, April 2) caused WTI to drop
from ~$113 to ~$84 in ~5 trading days — a historically extreme move.
The 30-day realised vol window captures this crash and spikes to > 100%.

**Q: Can I use implied vol instead of realised vol?**

CME crude oil options (LO contracts) trade on CME and have quoted IVs,
but these are not available via free public APIs. Options are: (1) use a paid
data provider (Quandl/NASDAQ Data Link, Interactive Brokers); (2) use the
USO ETF options chain as a proxy (available via yfinance but not directly
comparable to WTI futures); or (3) use a constant vol assumption
(`sigma=0.35` for a normal regime).

**Q: Why are condition IDs in `OIL_PAIRS` marked `PLACEHOLDER`?**

Polymarket condition IDs change when markets are relisted or replaced.
The `PLACEHOLDER` values prevent silent wrong-market queries. Use
`examples/classify_markets.py` or browse `https://polymarket.com/predictions/oil`
to find current live condition IDs and update `arbx/pairs/oil_polymarket.py`.

**Q: How do I find new Polymarket markets to add?**

Three ways: (1) run `make_classifier("ollama")` over a list of questions;
(2) browse `https://polymarket.com/predictions/oil`; (3) query the gamma API:
`GET https://gamma-api.polymarket.com/markets?q=crude+oil`.

**Q: The `arbx.db` file keeps growing. How do I reset it?**

Delete `arbx.db` — it will be recreated with a fresh $10,000 paper
portfolio on the next run. Or use `--db path/to/other.db` to separate runs.