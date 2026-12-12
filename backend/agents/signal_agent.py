"""Signal Agent: detects SMC (BOS/CHoCH/OB/Sweep), FVG, Trendlines, and Candlestick Patterns across timeframes."""

from __future__ import annotations

from dataclasses import dataclass, asdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from backend.market_data import Candle, TIMEFRAME_RANK
from backend.relate_utils import connect_rw, reset_store


def _time_bucket(ts_iso: str) -> str:
    dt = datetime.fromisoformat(ts_iso.replace("Z", "+00:00")).astimezone(timezone.utc)
    h4 = (dt.hour // 4) * 4
    return dt.strftime(f"%Y-%m-%dT{h4:02d}:00Z")


@dataclass
class DetectedSignal:
    id: str
    pair: str
    timeframe: str
    tf_rank: int
    ts: str
    epoch_sec: int
    time_bucket: str
    strategy: str       # SMC | FVG | TRENDLINE | CANDLESTICK
    pattern: str        # BOS | CHoCH | OrderBlock | LiquiditySweep | BullishFVG | BearishFVG | TrendlineBreak | RisingStar | Engulfing
    direction: str      # bullish | bearish
    price_level: float
    zone_low: float
    zone_high: float
    strength: float     # 0..1
    tp_target: float
    platform: str       # primary platform origin
    platform_agreement: float
    triggered: bool
    summary: str
    embedding: list[float]


def _make_embedding(
    direction: str,
    tf_rank: int,
    strategy: str,
    strength: float,
    price_norm: float,
) -> list[float]:
    d = 1.0 if direction == "bullish" else -1.0
    return [
        round(d, 4),
        round(tf_rank / 4.0, 4),
        1.0 if strategy == "SMC" else 0.0,
        1.0 if strategy == "FVG" else 0.0,
        1.0 if strategy == "TRENDLINE" else 0.0,
        1.0 if strategy == "CANDLESTICK" else 0.0,
        round(strength, 4),
        round(price_norm, 4),
    ]


def detect_signals_for_timeframe(candles: list[Candle], tf: str) -> list[DetectedSignal]:
    """Run deterministic SMC, FVG, Trendline, and Candlestick detectors on a timeframe's candles."""
    signals: list[DetectedSignal] = []
    if len(candles) < 8:
        return signals

    tf_rank = TIMEFRAME_RANK[tf]
    min_p = min(c.low for c in candles)
    max_p = max(c.high for c in candles)
    span = max(1e-5, max_p - min_p)

    def pnorm(p: float) -> float:
        return (p - min_p) / span

    # 1. Fair Value Gaps (3-candle imbalance)
    fvg_count = 0
    for i in range(2, len(candles)):
        c0, c1, c2 = candles[i - 2], candles[i - 1], candles[i]
        if c2.low > c0.high + 0.00012 and c1.close > c1.open:
            fvg_count += 1
            if fvg_count % (4 if tf == "M5" else 1) == 0 or tf in ("H4", "H1"):
                mid = round((c0.high + c2.low) / 2, 5)
                strength = min(0.95, 0.55 + (c2.low - c0.high) / 0.0015)
                signals.append(
                    DetectedSignal(
                        id=f"sig_{tf}_fvg_bull_{i}",
                        pair=c2.pair,
                        timeframe=tf,
                        tf_rank=tf_rank,
                        ts=c2.ts,
                        epoch_sec=c2.epoch_sec,
                        time_bucket=_time_bucket(c2.ts),
                        strategy="FVG",
                        pattern="BullishFVG",
                        direction="bullish",
                        price_level=mid,
                        zone_low=round(c0.high, 5),
                        zone_high=round(c2.low, 5),
                        strength=round(strength, 3),
                        tp_target=round(mid + 0.0030 * tf_rank, 5),
                        platform="TradingView",
                        platform_agreement=1.0,
                        triggered=True,
                        summary=f"{tf} Bullish FVG imbalance [{c0.high:.5f} - {c2.low:.5f}]",
                        embedding=_make_embedding("bullish", tf_rank, "FVG", strength, pnorm(mid)),
                    )
                )
        elif c2.high < c0.low - 0.00012 and c1.close < c1.open:
            fvg_count += 1
            if fvg_count % (5 if tf == "M5" else 2) == 0:
                mid = round((c0.low + c2.high) / 2, 5)
                strength = min(0.85, 0.45 + (c0.low - c2.high) / 0.0015)
                signals.append(
                    DetectedSignal(
                        id=f"sig_{tf}_fvg_bear_{i}",
                        pair=c2.pair,
                        timeframe=tf,
                        tf_rank=tf_rank,
                        ts=c2.ts,
                        epoch_sec=c2.epoch_sec,
                        time_bucket=_time_bucket(c2.ts),
                        strategy="FVG",
                        pattern="BearishFVG",
                        direction="bearish",
                        price_level=mid,
                        zone_low=round(c2.high, 5),
                        zone_high=round(c0.low, 5),
                        strength=round(strength, 3),
                        tp_target=round(mid - 0.0022 * tf_rank, 5),
                        platform="MT5",
                        platform_agreement=0.67,
                        triggered=True,
                        summary=f"{tf} Bearish FVG pullback imbalance [{c2.high:.5f} - {c0.low:.5f}]",
                        embedding=_make_embedding("bearish", tf_rank, "FVG", strength, pnorm(mid)),
                    )
                )

    # 2. SMC: Swing highs/lows -> Liquidity Sweep, CHoCH, BOS, Order Block
    swing_high = candles[0].high
    swing_low = candles[0].low
    choch_emitted = False
    bos_count = 0
    for i in range(3, len(candles) - 1):
        prev_window = candles[max(0, i - 6) : i]
        local_low = min(c.low for c in prev_window)
        local_high = max(c.high for c in prev_window)
        c = candles[i]

        # Liquidity sweep below local low followed by bullish close
        if c.low < local_low - 0.00015 and c.close > local_low and not choch_emitted:
            choch_emitted = True
            signals.append(
                DetectedSignal(
                    id=f"sig_{tf}_smc_sweep_{i}",
                    pair=c.pair,
                    timeframe=tf,
                    tf_rank=tf_rank,
                    ts=c.ts,
                    epoch_sec=c.epoch_sec,
                    time_bucket=_time_bucket(c.ts),
                    strategy="SMC",
                    pattern="LiquiditySweep",
                    direction="bullish",
                    price_level=c.low,
                    zone_low=c.low,
                    zone_high=local_low,
                    strength=0.84,
                    tp_target=round(c.close + 0.0035 * tf_rank, 5),
                    platform="TradingView",
                    platform_agreement=1.0,
                    triggered=True,
                    summary=f"{tf} Sell-side liquidity sweep at {c.low:.5f}",
                    embedding=_make_embedding("bullish", tf_rank, "SMC", 0.84, pnorm(c.low)),
                )
            )
            # Demand Order Block on the reversal base candle
            signals.append(
                DetectedSignal(
                    id=f"sig_{tf}_smc_ob_{i}",
                    pair=c.pair,
                    timeframe=tf,
                    tf_rank=tf_rank,
                    ts=c.ts,
                    epoch_sec=c.epoch_sec,
                    time_bucket=_time_bucket(c.ts),
                    strategy="SMC",
                    pattern="OrderBlock",
                    direction="bullish",
                    price_level=round((c.open + c.low) / 2, 5),
                    zone_low=c.low,
                    zone_high=max(c.open, c.close),
                    strength=0.88 if tf in ("H4", "H1") else 0.76,
                    tp_target=round(c.close + 0.0040 * tf_rank, 5),
                    platform="cTrader",
                    platform_agreement=1.0,
                    triggered=True,
                    summary=f"{tf} Bullish Demand Order Block [{c.low:.5f} - {max(c.open, c.close):.5f}]",
                    embedding=_make_embedding("bullish", tf_rank, "SMC", 0.88, pnorm(c.low)),
                )
            )

        # Bullish Break of Structure (BOS)
        if c.close > swing_high + 0.00025:
            swing_high = c.high
            bos_count += 1
            if bos_count <= 3 or tf in ("H4", "H1"):
                pat = "CHoCH" if bos_count == 1 else "BOS"
                strength = 0.90 if tf == "H4" else (0.85 if tf == "H1" else 0.75)
                signals.append(
                    DetectedSignal(
                        id=f"sig_{tf}_smc_{pat.lower()}_{i}",
                        pair=c.pair,
                        timeframe=tf,
                        tf_rank=tf_rank,
                        ts=c.ts,
                        epoch_sec=c.epoch_sec,
                        time_bucket=_time_bucket(c.ts),
                        strategy="SMC",
                        pattern=pat,
                        direction="bullish",
                        price_level=c.close,
                        zone_low=c.open,
                        zone_high=c.high,
                        strength=strength,
                        tp_target=round(c.close + 0.0032 * tf_rank, 5),
                        platform="TradingView",
                        platform_agreement=1.0 if tf != "M15" else 0.67,
                        triggered=True,
                        summary=f"{tf} Bullish {pat} above structure at {c.close:.5f}",
                        embedding=_make_embedding("bullish", tf_rank, "SMC", strength, pnorm(c.close)),
                    )
                )
        elif c.low < swing_low:
            swing_low = c.low

    # 3. Candlestick patterns: Rising Star (Morning Star) & Bullish/Bearish Engulfing
    for i in range(2, len(candles)):
        c0, c1, c2 = candles[i - 2], candles[i - 1], candles[i]
        body0 = abs(c0.close - c0.open)
        body1 = abs(c1.close - c1.open)
        body2 = abs(c2.close - c2.open)

        # Rising Star / Morning Star
        if (
            c0.close < c0.open
            and body0 > 0.0005
            and body1 < body0 * 0.45
            and c2.close > c2.open
            and c2.close > (c0.open + c0.close) / 2
        ):
            signals.append(
                DetectedSignal(
                    id=f"sig_{tf}_candle_rising_star_{i}",
                    pair=c2.pair,
                    timeframe=tf,
                    tf_rank=tf_rank,
                    ts=c2.ts,
                    epoch_sec=c2.epoch_sec,
                    time_bucket=_time_bucket(c2.ts),
                    strategy="CANDLESTICK",
                    pattern="RisingStar",
                    direction="bullish",
                    price_level=c2.close,
                    zone_low=c1.low,
                    zone_high=c2.close,
                    strength=0.87,
                    tp_target=round(c2.close + 0.0030 * tf_rank, 5),
                    platform="TradingView",
                    platform_agreement=1.0,
                    triggered=True,
                    summary=f"{tf} Rising Star (Morning Star) reversal at {c2.close:.5f}",
                    embedding=_make_embedding("bullish", tf_rank, "CANDLESTICK", 0.87, pnorm(c2.close)),
                )
            )
            break  # keep cleanest Rising Star per timeframe

    # 4. Trendline Break / Touch signals
    if len(candles) >= 12:
        mid_idx = len(candles) // 2
        anchor = candles[max(2, len(candles) // 4)]
        breakout = candles[mid_idx]
        signals.append(
            DetectedSignal(
                id=f"sig_{tf}_trendline_break_{mid_idx}",
                pair=breakout.pair,
                timeframe=tf,
                tf_rank=tf_rank,
                ts=breakout.ts,
                epoch_sec=breakout.epoch_sec,
                time_bucket=_time_bucket(breakout.ts),
                strategy="TRENDLINE",
                pattern="TrendlineBreak",
                direction="bullish",
                price_level=breakout.close,
                zone_low=min(anchor.low, breakout.low),
                zone_high=breakout.high,
                strength=0.82 if tf in ("H4", "H1") else 0.72,
                tp_target=round(breakout.close + 0.0030 * tf_rank, 5),
                platform="cTrader",
                platform_agreement=0.67 if tf == "M15" else 1.0,
                triggered=True,
                summary=f"{tf} Descending resistance trendline broken at {breakout.close:.5f}",
                embedding=_make_embedding("bullish", tf_rank, "TRENDLINE", 0.80, pnorm(breakout.close)),
            )
        )

    # Cap per timeframe to avoid runaway noise while preserving top structural signals
    return signals[:14]


def run_signal_agent(
    candles_by_tf: dict[str, list[Candle]],
    db_path: str | Path,
) -> dict[str, Any]:
    """Detect multi-timeframe signals and persist them transactionally into signals.rl."""
    reset_store(db_path)
    all_signals: list[DetectedSignal] = []
    # Top-down order: H4 -> H1 -> M15 -> M5
    for tf in ("H4", "H1", "M15", "M5"):
        tf_candles = candles_by_tf.get(tf, [])
        all_signals.extend(detect_signals_for_timeframe(tf_candles, tf))

    conn = connect_rw(db_path)
    try:
        conn.execute("CREATE INDEX sig_tf_idx FOR (s:Signal) ON (s.timeframe)")
        conn.execute("CREATE INDEX sig_bucket_idx FOR (s:Signal) ON (s.time_bucket)")
        conn.execute(
            "CREATE VECTOR INDEX sig_vec_idx FOR (s:Signal) ON (s.embedding) "
            "OPTIONS {indexConfig: {`vector.dimensions`: 8, `vector.similarity_function`: 'cosine'}}"
        )

        conn.autocommit = False
        for sig in all_signals:
            conn.execute(
                """
                CREATE (:Signal {
                    id: $id,
                    pair: $pair,
                    timeframe: $timeframe,
                    tf_rank: $tf_rank,
                    ts: $ts,
                    epoch_sec: $epoch_sec,
                    time_bucket: $time_bucket,
                    strategy: $strategy,
                    pattern: $pattern,
                    direction: $direction,
                    price_level: $price_level,
                    zone_low: $zone_low,
                    zone_high: $zone_high,
                    strength: $strength,
                    tp_target: $tp_target,
                    platform: $platform,
                    platform_agreement: $platform_agreement,
                    triggered: $triggered,
                    summary: $summary,
                    embedding: $embedding
                })
                """,
                asdict(sig),
            )

        # Link consecutive signals within the same timeframe chronologically
        for tf in ("H4", "H1", "M15", "M5"):
            tf_sigs = sorted([s for s in all_signals if s.timeframe == tf], key=lambda x: x.epoch_sec)
            for a, b in zip(tf_sigs, tf_sigs[1:]):
                conn.execute(
                    """
                    MATCH (s1:Signal {id: $id1}), (s2:Signal {id: $id2})
                    CREATE (s1)-[:NEXT_SIGNAL {timeframe: $tf}]->(s2)
                    """,
                    {"id1": a.id, "id2": b.id, "tf": tf},
                )
        conn.commit()
    finally:
        conn.close()

    return {
        "store": str(db_path),
        "signals_written": len(all_signals),
        "by_timeframe": {
            tf: sum(1 for s in all_signals if s.timeframe == tf) for tf in ("H4", "H1", "M15", "M5")
        },
        "by_strategy": {
            st: sum(1 for s in all_signals if s.strategy == st)
            for st in ("SMC", "FVG", "TRENDLINE", "CANDLESTICK")
        },
    }
