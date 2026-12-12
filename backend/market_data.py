"""Multi-timeframe Forex OHLCV, Fundamental Progression, and Cross-Platform feed loader/generator."""

from __future__ import annotations

import csv
import json
import math
from dataclasses import dataclass, asdict
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any


TIMEFRAME_MINUTES = {
    "H4": 240,
    "H1": 60,
    "M15": 15,
    "M5": 5,
}

TIMEFRAME_RANK = {
    "H4": 4,
    "H1": 3,
    "M15": 2,
    "M5": 1,
}


@dataclass
class Candle:
    pair: str
    timeframe: str
    ts: str
    epoch_sec: int
    open: float
    high: float
    low: float
    close: float
    volume: float


@dataclass
class FundamentalRelease:
    id: str
    currency: str
    pair: str
    title: str
    category: str
    ts: str
    epoch_sec: int
    time_bucket: str
    timeframe_scope: str
    impact_score: float  # 0..1
    strength: float      # 0..1 evolving strength
    stage: str           # weak | building | strong
    bias: str            # bullish | bearish | neutral
    actual: str
    forecast: str
    previous: str
    chain_id: str
    sequence: int
    summary: str


def _iso(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _bucket(dt: datetime) -> str:
    # 4-hour macro/time header alignment key
    h4_hour = (dt.hour // 4) * 4
    return dt.astimezone(timezone.utc).strftime(f"%Y-%m-%dT{h4_hour:02d}:00Z")


def load_csv_candles(csv_path: str | Path, pair: str, timeframe: str) -> list[Candle]:
    """Load OHLCV candles from a CSV file (ts,open,high,low,close,volume)."""
    candles: list[Candle] = []
    with open(csv_path, newline="", encoding="utf-8") as fh:
        reader = csv.DictReader(fh)
        for row in reader:
            raw_ts = row["ts"].strip()
            dt = datetime.fromisoformat(raw_ts.replace("Z", "+00:00"))
            candles.append(
                Candle(
                    pair=pair,
                    timeframe=timeframe,
                    ts=_iso(dt),
                    epoch_sec=int(dt.timestamp()),
                    open=round(float(row["open"]), 5),
                    high=round(float(row["high"]), 5),
                    low=round(float(row["low"]), 5),
                    close=round(float(row["close"]), 5),
                    volume=float(row.get("volume", 1000.0)),
                )
            )
    return candles


def generate_eurusd_candles(
    start_dt: datetime | None = None,
    hours: int = 96,
) -> dict[str, list[Candle]]:
    """Generate coherent multi-timeframe EUR/USD candles embedding SMC, FVG, Trendline & Rising Star patterns."""
    if start_dt is None:
        start_dt = datetime(2026, 11, 24, 0, 0, tzinfo=timezone.utc)

    # Generate base M5 series with structured price action so H4/H1/M15/M5 all align mathematically.
    total_m5 = (hours * 60) // 5
    m5_candles: list[Candle] = []
    price = 1.0840

    for i in range(total_m5):
        dt = start_dt + timedelta(minutes=5 * i)
        progress = i / max(1, total_m5 - 1)

        # Regime waves:
        # 0.00 - 0.22: drift down into H4 Demand / Order Block around 1.0805
        # 0.22 - 0.30: liquidity sweep to 1.0792 + Rising Star reversal
        # 0.30 - 0.62: impulsive rally (BOS + FVG creation) to 1.0895 (H1 trigger)
        # 0.62 - 0.72: brief M5/M15 pullback clash around 1.0872
        # 0.72 - 1.00: continuation rally breaking H1 & hitting H4 target 1.0942
        if progress < 0.22:
            drift = -0.000018 + 0.00004 * math.sin(i * 0.35)
        elif progress < 0.28:
            # Liquidity sweep below 1.0795
            drift = -0.00004 if progress < 0.25 else 0.00008
        elif progress < 0.58:
            # Strong bullish expansion -> creates bullish FVGs and BOS
            impulse = 0.00009 if (i % 11 in (2, 3, 4)) else 0.00002
            drift = impulse + 0.00003 * math.cos(i * 0.25)
        elif progress < 0.70:
            # Short-lived counter-trend pullback (triggers M5 clash warning)
            drift = -0.00004 + 0.00003 * math.sin(i * 0.5)
        else:
            # H1 -> H4 continuation into 1.0942 target
            impulse = 0.00008 if (i % 9 in (1, 2)) else 0.000025
            drift = impulse + 0.00003 * math.sin(i * 0.3)

        open_p = price
        close_p = round(open_p + drift, 5)
        wick_up = abs(math.sin(i * 1.13)) * 0.00035 + 0.00008
        wick_dn = abs(math.cos(i * 0.87)) * 0.00032 + 0.00008
        high_p = round(max(open_p, close_p) + wick_up, 5)
        low_p = round(min(open_p, close_p) - wick_dn, 5)
        vol = round(900 + 600 * abs(math.sin(i * 0.21)) + (1200 if abs(drift) > 0.0003 else 0), 1)

        m5_candles.append(
            Candle(
                pair="EUR/USD",
                timeframe="M5",
                ts=_iso(dt),
                epoch_sec=int(dt.timestamp()),
                open=round(open_p, 5),
                high=high_p,
                low=low_p,
                close=close_p,
                volume=vol,
            )
        )
        price = close_p

    # Inject clean textbook Rising Star (Morning Star) around M5 index 312 (near reversal bottom)
    if len(m5_candles) > 320:
        c0, c1, c2 = m5_candles[310], m5_candles[311], m5_candles[312]
        base = c0.open
        c0.close = round(base - 0.0014, 5)
        c0.high = round(base + 0.0002, 5)
        c0.low = round(c0.close - 0.0002, 5)

        c1.open = round(c0.close - 0.0003, 5)
        c1.close = round(c1.open + 0.0001, 5)  # small star body
        c1.low = round(c1.open - 0.0005, 5)
        c1.high = round(c1.close + 0.0003, 5)

        c2.open = round(c1.close + 0.0002, 5)
        c2.close = round(base + 0.0004, 5)  # strong bullish third candle
        c2.high = round(c2.close + 0.0003, 5)
        c2.low = round(c2.open - 0.0001, 5)

    def aggregate(tf: str, step: int) -> list[Candle]:
        out: list[Candle] = []
        for idx in range(0, len(m5_candles), step):
            chunk = m5_candles[idx : idx + step]
            if len(chunk) < step:
                continue
            out.append(
                Candle(
                    pair="EUR/USD",
                    timeframe=tf,
                    ts=chunk[0].ts,
                    epoch_sec=chunk[0].epoch_sec,
                    open=chunk[0].open,
                    high=max(c.high for c in chunk),
                    low=min(c.low for c in chunk),
                    close=chunk[-1].close,
                    volume=round(sum(c.volume for c in chunk), 1),
                )
            )
        return out

    return {
        "H4": aggregate("H4", 48),
        "H1": aggregate("H1", 12),
        "M15": aggregate("M15", 3),
        "M5": m5_candles,
    }


def generate_fundamental_releases(
    start_dt: datetime | None = None,
) -> list[FundamentalRelease]:
    """Generate interconnected fundamental events showing weak -> building -> strong progression."""
    if start_dt is None:
        start_dt = datetime(2026, 11, 24, 0, 0, tzinfo=timezone.utc)

    specs = [
        # Chain 1: USD Disinflation -> Fed Dovish -> EUR/USD Bullish macro wave
        dict(
            id="fund_usd_01",
            currency="USD",
            pair="EUR/USD",
            title="US Regional Mfg Prices Paid Dip",
            category="inflation_leading",
            offset_h=4,
            tf="H4",
            impact=0.35,
            strength=0.25,
            stage="weak",
            bias="bullish",
            actual="51.2",
            forecast="53.0",
            previous="53.4",
            chain_id="chain_usd_disinflation",
            seq=1,
            summary="Early weak disinflation hint; insufficient alone to drive HTF breakout.",
        ),
        dict(
            id="fund_usd_02",
            currency="USD",
            pair="EUR/USD",
            title="US Initial Jobless Claims Tick Higher",
            category="labor",
            offset_h=24,
            tf="H4",
            impact=0.58,
            strength=0.52,
            stage="building",
            bias="bullish",
            actual="238K",
            forecast="224K",
            previous="221K",
            chain_id="chain_usd_disinflation",
            seq=2,
            summary="Labor cooling reinforces earlier price dip; institutional USD shorts build.",
        ),
        dict(
            id="fund_usd_03",
            currency="USD",
            pair="EUR/USD",
            title="US Core PCE Cooler Than Consensus",
            category="inflation_core",
            offset_h=52,
            tf="H4",
            impact=0.92,
            strength=0.86,
            stage="strong",
            bias="bullish",
            actual="2.4%",
            forecast="2.7%",
            previous="2.8%",
            chain_id="chain_usd_disinflation",
            seq=3,
            summary="Strong fundamental confirmation; aligns with H4 bullish order block expansion.",
        ),
        # Chain 2: Eurozone Yield & ECB Tone Progression
        dict(
            id="fund_eur_01",
            currency="EUR",
            pair="EUR/USD",
            title="German ZEW Expectations Stabilize",
            category="sentiment",
            offset_h=12,
            tf="H1",
            impact=0.32,
            strength=0.28,
            stage="weak",
            bias="bullish",
            actual="11.4",
            forecast="10.8",
            previous="9.9",
            chain_id="chain_ecb_support",
            seq=1,
            summary="Weak initial stabilization in Eurozone sentiment.",
        ),
        dict(
            id="fund_eur_02",
            currency="EUR",
            pair="EUR/USD",
            title="Eurozone Services PMI Beats 51.5",
            category="growth",
            offset_h=36,
            tf="H1",
            impact=0.64,
            strength=0.61,
            stage="building",
            bias="bullish",
            actual="51.8",
            forecast="50.6",
            previous="50.2",
            chain_id="chain_ecb_support",
            seq=2,
            summary="Services expansion strengthens EUR yield differential.",
        ),
        dict(
            id="fund_eur_03",
            currency="EUR",
            pair="EUR/USD",
            title="ECB Minute Hawks Signal Hold Above Neutral",
            category="central_bank",
            offset_h=72,
            tf="H4",
            impact=0.88,
            strength=0.89,
            stage="strong",
            bias="bullish",
            actual="Hawkish 7-2",
            forecast="Balanced",
            previous="Dovish tilt",
            chain_id="chain_ecb_support",
            seq=3,
            summary="Strong central bank divergence locks in H4 bullish target 1.0940.",
        ),
        # Chain 3: Short-lived M5/M15 noise counter-fundamental (creates realistic clash!)
        dict(
            id="fund_noise_01",
            currency="USD",
            pair="EUR/USD",
            title="US Flash Wholesale Inventory Spike",
            category="noise_macro",
            offset_h=62,
            tf="M15",
            impact=0.41,
            strength=0.34,
            stage="weak",
            bias="bearish",
            actual="+0.7%",
            forecast="+0.2%",
            previous="+0.1%",
            chain_id="chain_intraday_noise",
            seq=1,
            summary="Intraday USD bounce triggers M5/M15 pullback against H4 bullish trend.",
        ),
    ]

    releases: list[FundamentalRelease] = []
    for s in specs:
        dt = start_dt + timedelta(hours=s["offset_h"])
        releases.append(
            FundamentalRelease(
                id=s["id"],
                currency=s["currency"],
                pair=s["pair"],
                title=s["title"],
                category=s["category"],
                ts=_iso(dt),
                epoch_sec=int(dt.timestamp()),
                time_bucket=_bucket(dt),
                timeframe_scope=s["tf"],
                impact_score=s["impact"],
                strength=s["strength"],
                stage=s["stage"],
                bias=s["bias"],
                actual=s["actual"],
                forecast=s["forecast"],
                previous=s["previous"],
                chain_id=s["chain_id"],
                sequence=s["seq"],
                summary=s["summary"],
            )
        )
    return releases


def save_feed_snapshot(feeds_dir: str | Path, candles_by_tf: dict[str, list[Candle]], fundamentals: list[FundamentalRelease]) -> None:
    """Persist generated/imported feeds as JSON & CSV under data/feeds for inspection/reuse."""
    out = Path(feeds_dir)
    out.mkdir(parents=True, exist_ok=True)
    for tf, candles in candles_by_tf.items():
        csv_file = out / f"EURUSD_{tf}.csv"
        with open(csv_file, "w", newline="", encoding="utf-8") as fh:
            writer = csv.DictWriter(
                fh,
                fieldnames=["pair", "timeframe", "ts", "epoch_sec", "open", "high", "low", "close", "volume"],
            )
            writer.writeheader()
            for c in candles:
                writer.writerow(asdict(c))
    fund_file = out / "fundamentals.json"
    with open(fund_file, "w", encoding="utf-8") as fh:
        json.dump([asdict(f) for f in fundamentals], fh, indent=2)
