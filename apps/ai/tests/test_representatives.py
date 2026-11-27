"""#406 대표군 집계가 서로 다른 manifest의 회차를 섞어 오해하지 않는지 검증합니다.

대상: scripts/measure/representatives.py. 외부 서비스 없이 작은 정규화 입력만 씁니다.
단계: 회차 수신 -> [대표군 정규화] -> 보고서 표.
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[3] / "scripts/measure"))
import representatives as rep  # noqa: E402


def test_groups_list_each_round_key_once():
    keys = [key for _, _, _, keys in rep.GROUPS for key in keys]
    assert len(keys) == len(set(keys))


def test_manifest_label_reads_the_tail_of_the_manifest_name():
    assert rep.manifest_label({"manifest": "261110-diag-manifest-m3.json"}) == "m3"
    assert rep.manifest_label({"manifest": ""}) == "?"


def test_virtual_thread_busy_sentinel_is_not_averaged():
    result = {
        "virtual": True,
        "observed": {"answeredRate": 0.1, "byReason": {"ANSWERED": {"count": 1}}},
        "prometheus": {"tomcat_threads_busy": {"mean": -1.0}},
    }
    assert rep.blocking_row(result)["tomcatBusyMean"] is None
    result["virtual"] = False
    assert rep.blocking_row(result)["tomcatBusyMean"] == -1.0


def test_worker_row_uses_effective_answer_speed_not_log_sample():
    row = rep.worker_row(
        {
            "effectiveAnsweredTPS": 83.8,
            "observedAnsweredPerSecond": 5.3,
            "observed": {"observedCompletionCount": 4800},
        }
    )
    assert row["answeredPerSec"] == 83.8
    assert row["completionPerSec"] == 10
