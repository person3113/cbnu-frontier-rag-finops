"""Vegeta의 유한 결과 스트림을 응답 분류·원본 집계·유입 검증으로 바꿉니다 (#485).

상위: 별도 발생기 작업 서비스. 하위: Vegeta JSON 결과와 로컬 결과 디렉터리.
단계: 원본 해석 -> 주기 heartbeat/누계 -> 최종 초별 전수·지연·실제 유입률 검증.
발생기 호스트의 Python 표준 라이브러리만 사용합니다. 응답 대기로 다음 요청을 제한하지 않습니다.
"""

from __future__ import annotations

import base64
import csv
import json
import math
import os
import re
import threading
import time
from array import array
from collections import Counter, defaultdict
from datetime import datetime
from pathlib import Path

SOURCE_ERRORS = (
    "too many open files",
    "cannot assign requested address",
    # 발생기 로컬 포트가 바닥났을 때 Go가 내는 문구다(#502 예비 1차).
    "bind: address already in use",
    "no buffer space available",
)


def timestamp_ns(value: str) -> int:
    """RFC3339 UTC 시각을 나노초 정수로 읽습니다. Python3.9에서도 정밀도를 보존합니다."""
    match = re.fullmatch(
        r"(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d)(?:\.(\d{1,9}))?(Z|[+-]\d\d:\d\d)", value
    )
    if not match:
        raise ValueError("RFC3339 나노초 시각 형식이 아니다")
    seconds, fraction, zone = match.groups()
    epoch = int(datetime.fromisoformat(seconds + ("+00:00" if zone == "Z" else zone)).timestamp())
    return epoch * 1_000_000_000 + int((fraction or "0").ljust(9, "0"))


def classification(record: dict) -> str:
    if record.get("error"):
        return "TRANSPORT_ERROR"
    if record.get("code") != 200:
        return f"HTTP_{record.get('code', 0)}"
    try:
        body = json.loads(base64.b64decode(record.get("body", ""), validate=True))
    except (ValueError, TypeError):
        return "MALFORMED_BODY"
    if not isinstance(body, dict):
        return "MALFORMED_BODY"
    if body.get("outcome") == "ANSWERED":
        return "ANSWERED"
    if body.get("outcome") == "DEGRADED":
        return "DEGRADED_" + str(body.get("degradedReason", "UNKNOWN"))
    return "MALFORMED_BODY"


def atomic_json(path: Path, data: dict) -> None:
    temporary = path.with_suffix(".pending")
    temporary.write_text(
        json.dumps(data, ensure_ascii=False, separators=(",", ":")), encoding="utf8"
    )
    os.replace(temporary, path)


def nearest(values: list[int], percentile: float) -> float | None:
    if not values:
        return None
    return sorted(values)[max(0, math.ceil(len(values) * percentile) - 1)] / 1_000_000


class Aggregate:
    """결과는 고정폭 정수로 유지하고 응답 본문은 압축 원본에만 보존합니다."""

    def __init__(self, config: dict, out: Path):
        self.config, self.out = config, out
        self.rows = array("q")
        self.labels: dict[str, int] = {}
        self.counts: Counter = Counter()
        self.failures: list[str] = []
        self.source_errors: Counter = Counter()
        self.malformed = 0
        self.lock = threading.Lock()

    def add(self, record: dict) -> None:
        label = classification(record)
        start = timestamp_ns(record["timestamp"])
        elapsed = int(record["latency"])
        seq = int(record["seq"])
        if start <= 0 or elapsed < 0 or seq < 0:
            raise ValueError("발생기 결과 수치가 유효하지 않다")
        with self.lock:
            label_id = self.labels.setdefault(label, len(self.labels))
            self.rows.extend((seq, start, start + elapsed, elapsed, label_id, int(record["code"])))
            self.counts[label] += 1
            error = str(record.get("error", ""))
            for marker in SOURCE_ERRORS:
                if marker in error.lower():
                    self.source_errors[marker] += 1
            if error and len(self.failures) < 100:
                self.failures.append(error[:500])

    def heartbeat(self) -> dict:
        with self.lock:
            return {
                "epoch": time.time(),
                "completed": sum(self.counts.values()),
                "counts": dict(self.counts),
                "decodeErrors": self.malformed,
                "sourceErrors": dict(self.source_errors),
            }

    def finish(self) -> dict:
        rows = list(zip(*(iter(self.rows),) * 6))  # noqa: B905 -- AL2023 Python3.9 호환
        labels = {v: k for k, v in self.labels.items()}
        counts = Counter(labels[r[4]] for r in rows)
        epoch = min((r[1] for r in rows), default=0)
        window_start = epoch + int(self.config.get("windowStartSec", 0) * 1e9)
        window_end = epoch + int(self.config.get("windowEndSec", self.config["durationSec"]) * 1e9)
        selected = [r for r in rows if window_start <= r[2] < window_end]
        starts = [r for r in rows if window_start <= r[1] < window_end]
        seconds = (window_end - window_start) / 1e9
        expected_rate = self.config["rate"]
        offsets = [r[1] - r[0] * 1_000_000_000 // expected_rate for r in rows]
        origin = min(offsets, default=epoch)
        scheduled = [
            r
            for r in rows
            if self.config.get("windowStartSec", 0)
            <= r[0] / expected_rate
            < self.config.get("windowEndSec", self.config["durationSec"])
        ]
        max_lag_ms = (
            max(
                (r[1] - r[0] * 1_000_000_000 // expected_rate - origin for r in scheduled),
                default=0,
            )
            / 1e6
        )
        sequences = [r[0] for r in rows]
        complete = len(sequences) == len(set(sequences)) and sorted(sequences) == list(
            range(len(rows))
        )
        actual_rate = len(starts) / seconds if seconds > 0 else 0
        valid = (
            bool(rows)
            and complete
            and not self.malformed
            and not self.heartbeat()["sourceErrors"]
            and len(rows) <= self.config["maxRequests"]
            and actual_rate >= expected_rate * 0.99
            and max_lag_ms <= 250
        )
        all_latencies = [r[3] for r in rows]
        answered_latencies = [r[3] for r in selected if labels[r[4]] == "ANSWERED"]
        selected_counts = Counter(labels[r[4]] for r in selected)
        exact = defaultdict(lambda: [0, 0])
        arrivals = Counter()
        for row in rows:
            value = exact[(row[2] // 1_000_000_000, labels[row[4]])]
            value[0] += 1
            value[1] += row[3]
            arrivals[row[1] // 1_000_000_000] += 1
        with (self.out / "exact.csv").open("w", newline="", encoding="utf8") as stream:
            writer = csv.writer(stream)
            writer.writerow(("completion_epoch_sec", "label", "count", "latency_sum_ns"))
            for (second, label), value in sorted(exact.items()):
                writer.writerow((second, label, *value))
        with (self.out / "arrivals.csv").open("w", newline="", encoding="utf8") as stream:
            writer = csv.writer(stream)
            writer.writerow(("start_epoch_sec", "count"))
            writer.writerows(sorted(arrivals.items()))
        result = {
            **self.heartbeat(),
            "sourceValid": valid,
            "actualRate": actual_rate,
            "maxScheduleLagMs": max_lag_ms,
            "sequenceComplete": complete,
            "admissionOriginNs": epoch,
            "windowStartNs": window_start,
            "windowEndNs": window_end,
            "allCounts": dict(counts),
            "allP95Ms": nearest(all_latencies, 0.95),
            "allMeanMs": sum(all_latencies) / len(all_latencies) / 1e6 if all_latencies else None,
            "allAnsweredRate": counts.get("ANSWERED", 0) / len(rows) if rows else 0,
            "windowCounts": dict(selected_counts),
            "windowMeanMs": sum(r[3] for r in selected) / len(selected) / 1e6 if selected else None,
            "windowP95Ms": nearest([r[3] for r in selected], 0.95),
            "windowAnsweredRate": selected_counts.get("ANSWERED", 0) / len(selected)
            if selected
            else None,
            "windowSeconds": seconds,
            "answeredPerSec": selected_counts.get("ANSWERED", 0) / seconds if seconds else 0,
            "completedPerSec": len(selected) / seconds if seconds else 0,
            "answeredMeanMs": sum(answered_latencies) / len(answered_latencies) / 1e6
            if answered_latencies
            else None,
            "answeredP95Ms": nearest(answered_latencies, 0.95),
            "errors": self.failures,
        }
        atomic_json(self.out / "summary.json", result)
        return result


def consume(source, config: dict, out: Path) -> dict:
    out.mkdir(parents=True, exist_ok=True)
    aggregate = Aggregate(config, out)
    stopped = threading.Event()

    def pulse():
        while not stopped.wait(3):
            atomic_json(out / "metrics.json", aggregate.heartbeat())

    atomic_json(out / "metrics.json", aggregate.heartbeat())
    thread = threading.Thread(target=pulse, daemon=True)
    thread.start()
    try:
        for line in source:
            try:
                aggregate.add(json.loads(line))
            except (ValueError, TypeError, KeyError):
                aggregate.malformed += 1
    finally:
        stopped.set()
        thread.join()
    result = aggregate.finish()
    atomic_json(out / "metrics.json", aggregate.heartbeat())
    return result
