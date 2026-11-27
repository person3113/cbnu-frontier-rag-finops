"""#38 보고서의 여섯 점을 #290 검증 결과에서 그림과 표로 만든다.

보존 원본을 검사하는 Node 감사 코드를 먼저 실행한다. 외부 호출은 없다.
보고서 작성자가 실행하며, 표본 분모와 히스토그램 경계를 그림에도 남긴다.
기존 원본은 읽기만 하고 #38 전용 산출물만 갱신한다.
"""

import csv
import json
import subprocess
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

ROOT = Path(__file__).resolve().parents[2]
REPORTS = ROOT / "_docs/reports"
OUT = REPORTS / "figures/261025-queue-comparison"


def main():
    """원본 무결성을 확인한 뒤 재사용 가능한 PNG·SVG와 CSV를 만든다."""
    subprocess.run(
        ["node", str(REPORTS / "raw/261024-second-round-audit.cjs"), "--check"],
        check=True,
        cwd=ROOT,
    )
    audit = json.loads((REPORTS / "raw/261024-second-round-audit.json").read_text())
    rounds = audit["rounds"][2:]
    assert len(rounds) == 6
    OUT.mkdir(parents=True, exist_ok=True)
    plt.rcParams.update(
        {"font.family": "Malgun Gothic", "font.size": 10, "axes.unicode_minus": False}
    )
    rows = []
    for r in rounds:
        n = r["classificationCount"]
        a = r["windowOutcomes"].get("ANSWERED", 0)
        h = r["nonDegradedHistogram"]
        rows.append(
            dict(
                date=r["date"],
                key=r["key"],
                http_tps=r["tps"],
                error_pct=r["errorRate"] * 100,
                mean_all_ms=r["meanIncludingDegradedMs"],
                sample_n=n,
                answered_n=a,
                answered_sample_pct=a / n * 100,
                observed_answers_per_480s=a / 480,
                nondegraded_lower_ms=h["lowerMs"],
                nondegraded_upper_ms=h["upperMs"],
            )
        )
    with (OUT / "comparison.csv").open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=rows[0].keys())
        writer.writeheader()
        writer.writerows(rows)

    def save(fig, name, note):
        fig.text(0.02, 0.015, note, fontsize=9)
        fig.tight_layout(rect=(0, 0.09, 1, 0.95))
        for ext in ("png", "svg"):
            fig.savefig(OUT / f"{name}.{ext}", dpi=180, facecolor="white")
        # Matplotlib의 SVG path 줄 끝 공백은 저장소 공백 검사에 걸리므로 정규화한다.
        svg = OUT / f"{name}.svg"
        svg.write_text(
            "\n".join(line.rstrip() for line in svg.read_text(encoding="utf-8").splitlines())
            + "\n",
            encoding="utf-8",
        )
        plt.close(fig)

    colors = ["#0072B2", "#D55E00"]
    labels = ["자체 큐", "Kafka"]
    x = [3, 6, 12]
    fig, axes = plt.subplots(2, 2, figsize=(12, 8))
    metrics = [
        ("http_tps", "전체 HTTP 완료 (건/초)"),
        ("answered_sample_pct", "답변 비율 (분류 표본, %)"),
        ("observed_answers_per_480s", "관측된 답변 / 480초 (건/초, 전수 아님)"),
        ("mean_all_ms", "저하 포함 평균 (ms)"),
    ]
    for ax, (key, title) in zip(axes.flat, metrics, strict=True):
        for i in range(2):
            values = [r[key] for r in rows[i * 3 : i * 3 + 3]]
            ax.plot(x, values, "o-", color=colors[i], label=labels[i])
            for px, y in zip(x, values, strict=True):
                ax.annotate(
                    f"{y:.4g}",
                    (px, y),
                    xytext=(0, 8),
                    textcoords="offset points",
                    ha="center",
                    fontsize=9,
                )
        ax.set(title=title, xlabel="parallelism", xticks=x)
        ax.set_ylim(bottom=0, top=ax.get_ylim()[1] * 1.15)
        ax.grid(alpha=0.2)
        ax.legend()
    fig.suptitle("같은 여섯 회차: 응답 완료와 실제 답변은 다르다")
    save(
        fig,
        "throughput",
        "10-23~24 arm C · VUser 1,000 · HTTP 집계 480초. 분류는 30초 버킷 표본.\n"
        "답변 관측량은 표본 건수/480이며 전수 TPS 추정값이 아니다. "
        "점마다 1회 측정; 선은 점 연결이다.",
    )

    fig, ax = plt.subplots(figsize=(10, 6))
    for i in range(2):
        group = rows[i * 3 : i * 3 + 3]
        lower = [r["nondegraded_lower_ms"] for r in group]
        upper = [r["nondegraded_upper_ms"] for r in group]
        ax.plot(x, lower, "o--", color=colors[i], label=f"{labels[i]} 하한")
        ax.plot(x, upper, "o-", color=colors[i], label=f"{labels[i]} 상한")
        ax.fill_between(x, lower, upper, color=colors[i], alpha=0.12)
    ax.axhline(2000, color="#555555", linestyle=":", label="K-3 기준 2초")
    ax.set(
        title="저하 제외 표본 평균의 히스토그램 경계",
        xlabel="parallelism",
        ylabel="지연 (ms)",
        xticks=x,
        ylim=(0, 7000),
    )
    ax.legend(ncol=3)
    ax.grid(alpha=0.2)
    save(
        fig,
        "latency-bounds",
        "음영은 히스토그램 경계로 계산한 평균 범위이며 신뢰구간이 아니다. "
        "정확한 전수 평균은 계산 불가.\n"
        "표본 n: 자체 큐 1,132 / 2,531 / 5,171 · Kafka 1 / 14 / 184. #290 감사 결과 사용.",
    )

    fig, ax = plt.subplots(figsize=(11, 6))
    bottom = [0.0] * 6
    names = ["자체 p3", "자체 p6", "자체 p12", "Kafka p3", "Kafka p6", "Kafka p12"]
    for key, label, color in [
        ("DEGRADED:QUEUE_SATURATED", "QUEUE_SATURATED", "#0072B2"),
        ("DEGRADED:WAIT_TIMEOUT", "WAIT_TIMEOUT", "#D55E00"),
        ("ANSWERED", "ANSWERED", "#009E73"),
        ("DEGRADED:AI_PATH_FAILED", "AI_PATH_FAILED (전 점 0)", "#CC79A7"),
    ]:
        values = [r["windowOutcomes"].get(key, 0) / r["classificationCount"] * 100 for r in rounds]
        ax.bar(names, values, bottom=bottom, label=label, color=color)
        bottom = [b + v for b, v in zip(bottom, values, strict=True)]
    ax.set(
        title="즉시 거절에서 대기 초과로: 선택된 분류 표본", ylabel="표본 비율 (%)", ylim=(0, 125)
    )
    ax.legend(loc="upper center", ncol=2, bbox_to_anchor=(0.5, 1.0), fontsize=9)
    save(
        fig,
        "outcomes",
        "분모 n: 149,354 / 153,371 / 155,516 / 56,027 / 55,544 / 55,009. 전수 비율 아님.\n"
        "작은 ANSWERED 비율은 throughput 그림에서 별도 확대. "
        "NO_EVIDENCE 표본 0, HTTP 에러율은 모두 0%.",
    )
    print(f"Wrote {OUT}")


if __name__ == "__main__":
    main()
