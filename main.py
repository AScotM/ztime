#!/usr/bin/env python3

from __future__ import annotations

import argparse
import json
import math
import random
import sys
import time
from collections import defaultdict, deque
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from typing import Any, Deque, Dict, Iterator, List, Optional, Tuple


APP_NAME = "ztime"
APP_VERSION = "0.2.0"


@dataclass(slots=True)
class Sample:
    ts: float
    value: float
    source: str


@dataclass(slots=True)
class BucketStats:
    count: int = 0
    mean: float = 0.0
    m2: float = 0.0
    minimum: Optional[float] = None
    maximum: Optional[float] = None

    def push(self, value: float) -> None:
        if self.count == 0:
            self.count = 1
            self.mean = value
            self.m2 = 0.0
            self.minimum = value
            self.maximum = value
            return

        self.count += 1
        delta = value - self.mean
        self.mean += delta / self.count
        delta2 = value - self.mean
        self.m2 += delta * delta2

        if self.minimum is None or value < self.minimum:
            self.minimum = value

        if self.maximum is None or value > self.maximum:
            self.maximum = value

    @classmethod
    def from_values(cls, values: Iterator[float]) -> BucketStats:
        stats = cls()

        for value in values:
            stats.push(value)

        return stats

    @property
    def variance(self) -> float:
        if self.count < 2:
            return 0.0

        return self.m2 / (self.count - 1)

    @property
    def stdev(self) -> float:
        return math.sqrt(max(self.variance, 0.0))

    def to_dict(self) -> Dict[str, Any]:
        result: Dict[str, Any] = {
            "count": self.count,
            "mean": self.mean,
            "stdev": self.stdev,
        }

        if self.minimum is not None:
            result["minimum"] = self.minimum

        if self.maximum is not None:
            result["maximum"] = self.maximum

        return result


@dataclass(slots=True)
class EWMABaseline:
    alpha: float
    count: int = 0
    mean: float = 0.0
    variance: float = 0.0

    @property
    def initialized(self) -> bool:
        return self.count > 0

    def push(self, value: float) -> None:
        if not self.initialized:
            self.count = 1
            self.mean = value
            self.variance = 0.0
            return

        delta = value - self.mean

        self.mean = (
            self.alpha * value
            + (1.0 - self.alpha) * self.mean
        )

        self.variance = (
            self.alpha * (delta * delta)
            + (1.0 - self.alpha) * self.variance
        )

        self.count += 1

    @property
    def stdev(self) -> float:
        return math.sqrt(max(self.variance, 0.0))

    def zscore(self, value: float) -> float:
        if not self.initialized:
            return 0.0

        sd = self.stdev

        if sd == 0.0:
            return 0.0

        return (value - self.mean) / sd

    def to_dict(self) -> Dict[str, Any]:
        return {
            "count": self.count,
            "initialized": self.initialized,
            "mean": self.mean,
            "stdev": self.stdev,
            "variance": self.variance,
        }


@dataclass(slots=True)
class Detection:
    ts: float
    source: str
    value: float
    bucket: str
    bucket_mean: float
    bucket_stdev: float
    bucket_samples: int
    ewma_mean: float
    ewma_stdev: float
    ewma_samples: int
    zscore_bucket: float
    zscore_ewma: float
    severity: str
    reason: str

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


@dataclass(slots=True)
class EngineConfig:
    min_bucket_samples: int = 5
    history_size: int = 168
    zscore_warn: float = 2.5
    zscore_crit: float = 4.0
    ewma_alpha: float = 0.25
    freeze_on_critical: bool = True


BucketKey = Tuple[str, str]


class TimeBucketZScore:
    def __init__(self, config: EngineConfig) -> None:
        self.config = config

        self.history_by_bucket: Dict[BucketKey, Deque[float]] = defaultdict(
            lambda: deque(maxlen=self.config.history_size)
        )

        self.ewma_by_bucket: Dict[BucketKey, EWMABaseline] = defaultdict(
            lambda: EWMABaseline(
                alpha=self.config.ewma_alpha
            )
        )

        self.last_detection: Optional[Detection] = None

    def bucket_key(self, ts: float) -> str:
        dt = datetime.fromtimestamp(
            ts,
            tz=timezone.utc,
        )

        return f"{dt.weekday()}-{dt.hour:02d}"

    def classify(
        self,
        sample: Sample,
    ) -> Optional[Detection]:
        bucket = self.bucket_key(sample.ts)
        key = (sample.source, bucket)

        history = self.history_by_bucket[key]
        stats = BucketStats.from_values(iter(history))
        ewma = self.ewma_by_bucket[key]

        value = sample.value

        bucket_z = 0.0
        ewma_z = 0.0

        bucket_ready = (
            stats.count >= self.config.min_bucket_samples
            and stats.stdev > 0.0
        )

        ewma_ready = (
            ewma.count >= self.config.min_bucket_samples
            and ewma.stdev > 0.0
        )

        if bucket_ready:
            bucket_z = (
                value - stats.mean
            ) / stats.stdev

        if ewma_ready:
            ewma_z = ewma.zscore(value)

        bucket_score = abs(bucket_z)
        ewma_score = abs(ewma_z)

        score = max(
            bucket_score,
            ewma_score,
        )

        severity = "healthy"
        reason = "normal"

        if score >= self.config.zscore_crit:
            severity = "critical"
        elif score >= self.config.zscore_warn:
            severity = "warning"

        if severity != "healthy":
            bucket_alert = (
                bucket_score >= self.config.zscore_warn
            )

            ewma_alert = (
                ewma_score >= self.config.zscore_warn
            )

            if bucket_alert and ewma_alert:
                reason = (
                    "rolling time-bucket and EWMA deviation"
                )
            elif bucket_score >= ewma_score:
                reason = (
                    "rolling time-bucket deviation"
                )
            else:
                reason = (
                    "time-bucket EWMA deviation"
                )

        detection = None

        if severity != "healthy":
            detection = Detection(
                ts=sample.ts,
                source=sample.source,
                value=value,
                bucket=bucket,
                bucket_mean=stats.mean,
                bucket_stdev=stats.stdev,
                bucket_samples=stats.count,
                ewma_mean=ewma.mean,
                ewma_stdev=ewma.stdev,
                ewma_samples=ewma.count,
                zscore_bucket=bucket_z,
                zscore_ewma=ewma_z,
                severity=severity,
                reason=reason,
            )

            self.last_detection = detection

        should_push = not (
            severity == "critical"
            and self.config.freeze_on_critical
        )

        if should_push:
            history.append(value)
            ewma.push(value)

        return detection

    def bucket_snapshot(
        self,
        source: str,
        bucket: str,
    ) -> Dict[str, Any]:
        key = (
            source,
            bucket,
        )

        history = self.history_by_bucket.get(key)
        ewma = self.ewma_by_bucket.get(key)

        if history is None:
            stats = BucketStats()
            recent: List[float] = []
        else:
            stats = BucketStats.from_values(
                iter(history)
            )

            recent = list(history)[-10:]

        if ewma is None:
            ewma_snapshot = EWMABaseline(
                alpha=self.config.ewma_alpha
            ).to_dict()
        else:
            ewma_snapshot = ewma.to_dict()

        return {
            "source": source,
            "bucket": bucket,
            "stats": stats.to_dict(),
            "history_size": (
                0
                if history is None
                else len(history)
            ),
            "recent": recent,
            "ewma": ewma_snapshot,
        }

    def debug_state(self) -> Dict[str, Any]:
        sources = sorted(
            {
                source
                for source, _ in self.history_by_bucket
            }
        )

        return {
            "config": asdict(self.config),
            "bucket_count": len(
                self.history_by_bucket
            ),
            "sources": sources,
            "last_detection": (
                self.last_detection.to_dict()
                if self.last_detection
                else None
            ),
        }


class InputReader:
    @staticmethod
    def from_json_lines(
        stream: Iterator[str],
        source: str,
    ) -> Iterator[Sample]:
        for raw in stream:
            line = raw.strip()

            if not line:
                continue

            try:
                obj = json.loads(line)
            except json.JSONDecodeError as e:
                sys.stderr.write(
                    f"Warning: Invalid JSON line: {e}\n"
                )
                continue

            if not isinstance(obj, dict):
                sys.stderr.write(
                    "Warning: JSON line must be an object\n"
                )
                continue

            try:
                ts = float(
                    obj.get(
                        "ts",
                        time.time(),
                    )
                )
            except (
                TypeError,
                ValueError,
                OverflowError,
            ) as e:
                sys.stderr.write(
                    f"Warning: Invalid timestamp field: {e}\n"
                )
                continue

            if not math.isfinite(ts):
                sys.stderr.write(
                    "Warning: Timestamp must be finite\n"
                )
                continue

            try:
                datetime.fromtimestamp(
                    ts,
                    tz=timezone.utc,
                )
            except (
                OverflowError,
                OSError,
                ValueError,
            ) as e:
                sys.stderr.write(
                    f"Warning: Timestamp out of range: {e}\n"
                )
                continue

            try:
                value = float(
                    obj["value"]
                )
            except (
                KeyError,
                TypeError,
                ValueError,
                OverflowError,
            ) as e:
                sys.stderr.write(
                    f"Warning: Invalid value field: {e}\n"
                )
                continue

            if not math.isfinite(value):
                sys.stderr.write(
                    "Warning: Value must be finite\n"
                )
                continue

            src = str(
                obj.get(
                    "source",
                    source,
                )
            ).strip()

            if not src:
                sys.stderr.write(
                    "Warning: Source must not be empty\n"
                )
                continue

            yield Sample(
                ts=ts,
                value=value,
                source=src,
            )


class DemoGenerator:
    def __init__(
        self,
        source: str,
        seed: int = 1337,
    ) -> None:
        self.source = source
        self.rng = random.Random(seed)

    def generate(
        self,
        points: int,
        start_ts: Optional[float] = None,
    ) -> Iterator[Sample]:
        ts = (
            start_ts
            if start_ts is not None
            else time.time() - points * 3600
        )

        spike_points = {
            int(points * 0.35),
            int(points * 0.70),
            int(points * 0.85),
        }

        for i in range(points):
            dt = datetime.fromtimestamp(
                ts,
                tz=timezone.utc,
            )

            hour = dt.hour

            if 0 <= hour < 6:
                base = 15.0
            elif 6 <= hour < 9:
                base = 55.0
            elif 9 <= hour < 17:
                base = 95.0
            elif 17 <= hour < 21:
                base = 70.0
            else:
                base = 30.0

            noise = self.rng.uniform(
                -6.0,
                6.0,
            )

            spike = 0.0

            if i in spike_points:
                spike = self.rng.uniform(
                    80.0,
                    160.0,
                )

            value = max(
                0.0,
                base + noise + spike,
            )

            yield Sample(
                ts=ts,
                value=value,
                source=self.source,
            )

            ts += 3600


class Renderer:
    @staticmethod
    def render_text(
        sample: Sample,
        detection: Optional[Detection],
    ) -> str:
        dt = datetime.fromtimestamp(
            sample.ts,
            tz=timezone.utc,
        ).strftime(
            "%Y-%m-%d %H:%M:%S UTC"
        )

        if detection is None:
            return (
                f"{dt} "
                f"source={sample.source} "
                f"value={sample.value:.3f} "
                f"status=healthy"
            )

        return (
            f"{dt} "
            f"source={sample.source} "
            f"value={sample.value:.3f} "
            f"status={detection.severity} "
            f"bucket={detection.bucket} "
            f"z_bucket={detection.zscore_bucket:.3f} "
            f"z_ewma={detection.zscore_ewma:.3f} "
            f"bucket_mean={detection.bucket_mean:.3f} "
            f"bucket_stdev={detection.bucket_stdev:.3f} "
            f"reason={json.dumps(detection.reason)}"
        )

    @staticmethod
    def render_json(
        sample: Sample,
        detection: Optional[Detection],
        compact: bool,
    ) -> str:
        payload = {
            "app": APP_NAME,
            "version": APP_VERSION,
            "sample": asdict(sample),
            "detection": (
                detection.to_dict()
                if detection
                else None
            ),
        }

        if compact:
            return json.dumps(
                payload,
                ensure_ascii=False,
                separators=(",", ":"),
            )

        return json.dumps(
            payload,
            ensure_ascii=False,
            indent=2,
        )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog=APP_NAME,
        description=(
            "Time-aware Z-score engine "
            "with UTC hour-of-week buckets"
        ),
    )

    parser.add_argument(
        "--demo",
        action="store_true",
    )

    parser.add_argument(
        "--points",
        type=int,
        default=1008,
    )

    parser.add_argument(
        "--source",
        default="signal",
    )

    parser.add_argument(
        "--min-bucket-samples",
        type=int,
        default=5,
    )

    parser.add_argument(
        "--history-size",
        type=int,
        default=168,
    )

    parser.add_argument(
        "--zscore-warn",
        type=float,
        default=2.5,
    )

    parser.add_argument(
        "--zscore-crit",
        type=float,
        default=4.0,
    )

    parser.add_argument(
        "--ewma-alpha",
        type=float,
        default=0.25,
    )

    parser.add_argument(
        "--freeze-on-critical",
        action=argparse.BooleanOptionalAction,
        default=True,
    )

    parser.add_argument(
        "--json",
        action="store_true",
    )

    parser.add_argument(
        "--compact-json",
        action="store_true",
    )

    parser.add_argument(
        "--summary",
        action="store_true",
    )

    parser.add_argument(
        "--bucket",
    )

    parser.add_argument(
        "--bucket-source",
    )

    return parser


def validate_args(
    args: argparse.Namespace,
) -> None:
    if args.points < 1:
        raise ValueError(
            "points must be greater than zero"
        )

    if args.min_bucket_samples < 1:
        raise ValueError(
            "min-bucket-samples must be at least 1"
        )

    if args.history_size < 1:
        raise ValueError(
            "history-size must be at least 1"
        )

    if (
        args.min_bucket_samples
        > args.history_size
    ):
        raise ValueError(
            "min-bucket-samples must not exceed history-size"
        )

    if (
        args.zscore_warn <= 0
        or args.zscore_crit <= 0
    ):
        raise ValueError(
            "zscore thresholds must be greater than zero"
        )

    if (
        args.zscore_crit
        < args.zscore_warn
    ):
        raise ValueError(
            "zscore-crit must be greater than "
            "or equal to zscore-warn"
        )

    if not (
        0.0
        < args.ewma_alpha
        <= 1.0
    ):
        raise ValueError(
            "ewma-alpha must be between 0 and 1"
        )

    if args.bucket and not args.summary:
        raise ValueError(
            "--bucket can only be used with --summary"
        )

    if (
        args.bucket_source
        and not args.bucket
    ):
        raise ValueError(
            "--bucket-source requires --bucket"
        )

    if args.compact_json:
        args.json = True


def main(
    argv: Optional[List[str]] = None,
) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    try:
        validate_args(args)
    except ValueError as e:
        sys.stderr.write(
            f"Error: {e}\n"
        )
        return 1

    config = EngineConfig(
        min_bucket_samples=args.min_bucket_samples,
        history_size=args.history_size,
        zscore_warn=args.zscore_warn,
        zscore_crit=args.zscore_crit,
        ewma_alpha=args.ewma_alpha,
        freeze_on_critical=args.freeze_on_critical,
    )

    engine = TimeBucketZScore(
        config
    )

    if args.demo:
        samples = DemoGenerator(
            args.source
        ).generate(
            args.points
        )
    else:
        samples = InputReader.from_json_lines(
            sys.stdin,
            args.source,
        )

    detections: List[Detection] = []

    for sample in samples:
        detection = engine.classify(
            sample
        )

        if detection is not None:
            detections.append(
                detection
            )

        if not args.summary:
            if args.json:
                line = Renderer.render_json(
                    sample,
                    detection,
                    args.compact_json,
                )
            else:
                line = Renderer.render_text(
                    sample,
                    detection,
                )

            sys.stdout.write(
                line + "\n"
            )

            sys.stdout.flush()

    if args.summary:
        payload: Dict[str, Any] = {
            "app": APP_NAME,
            "version": APP_VERSION,
            "detections": [
                detection.to_dict()
                for detection in detections
            ],
            "engine": engine.debug_state(),
        }

        if args.bucket:
            bucket_source = (
                args.bucket_source
                or args.source
            )

            payload["bucket"] = (
                engine.bucket_snapshot(
                    bucket_source,
                    args.bucket,
                )
            )

        if args.json:
            if args.compact_json:
                sys.stdout.write(
                    json.dumps(
                        payload,
                        ensure_ascii=False,
                        separators=(",", ":"),
                    )
                    + "\n"
                )
            else:
                sys.stdout.write(
                    json.dumps(
                        payload,
                        ensure_ascii=False,
                        indent=2,
                    )
                    + "\n"
                )
        else:
            sys.stdout.write(
                f"{APP_NAME} {APP_VERSION}\n"
            )

            sys.stdout.write(
                f"detections={len(detections)}\n"
            )

            if args.bucket:
                bucket_source = (
                    args.bucket_source
                    or args.source
                )

                bucket = engine.bucket_snapshot(
                    bucket_source,
                    args.bucket,
                )

                stats = bucket["stats"]

                sys.stdout.write(
                    f"source={bucket['source']} "
                    f"bucket={bucket['bucket']}\n"
                )

                if (
                    stats.get("minimum")
                    is not None
                    and stats.get("maximum")
                    is not None
                ):
                    sys.stdout.write(
                        f"count={stats['count']} "
                        f"mean={stats['mean']:.3f} "
                        f"stdev={stats['stdev']:.3f} "
                        f"min={stats['minimum']:.3f} "
                        f"max={stats['maximum']:.3f}\n"
                    )
                else:
                    sys.stdout.write(
                        f"count={stats['count']} "
                        f"mean={stats['mean']:.3f} "
                        f"stdev={stats['stdev']:.3f}\n"
                    )

            for item in detections:
                dt = datetime.fromtimestamp(
                    item.ts,
                    tz=timezone.utc,
                ).strftime(
                    "%Y-%m-%d %H:%M:%S UTC"
                )

                sys.stdout.write(
                    f"{dt} "
                    f"{item.severity} "
                    f"{item.source} "
                    f"value={item.value:.3f} "
                    f"z_bucket={item.zscore_bucket:.3f} "
                    f"z_ewma={item.zscore_ewma:.3f} "
                    f"reason={json.dumps(item.reason)}\n"
                )

        sys.stdout.flush()

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
