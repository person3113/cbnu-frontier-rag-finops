"""
이 모듈은 회차 스냅샷의 **Kafka 확장**(CLI 파싱 · 회차 가드)을 테스트로 고정합니다 (#286).

대상: scripts/measure/round_snapshot.py (Kafka 회차 확장 절)
워크플로우 단계: [Kafka 가드 검증] -> 부하 전 스냅샷 -> nGrinder 회차 -> 부하 후 스냅샷

BUSINESS: **가드가 실제로 멈추는지를 테스트가 본다.** `__consumer_offsets` 누락은 발행도 헬스도
          정상이라 부하 8분 뒤에야 드러난다(#196). 사람이 콘솔 출력을 훑는 절차로 두면 회차를
          자동화했을 때 실패가 조용히 지나가므로, "가드를 넣었다"가 아니라 "그 입력에서 멈춘다"를
          여기서 고정한다 — `test_round_snapshot.py`와 같은 이유다.

NOTE: **아래 CLI 출력은 Kafka 4.3 브로커(`apache/kafka:4.3.0`)에서 실제로 받은 것이다.** 추정으로
      쓰면 안 된다 — 첫 구현이 추정한 형식은 틀렸다(배정이 `토픽(0)`이 아니라 `토픽:0`, 커밋이 없는
      파티션의 `LAG`이 숫자가 아니라 `-`, 토픽 `--describe`의 빈 값 `Elr:` 뒤 탭). 스택을 띄우지
      않으므로 브로커가 실제로 같은 형식을 내는지는 로컬 스모크(scripts/measure/README.md)가 답한다.
"""

import importlib.util
import json
import sys
from pathlib import Path

import pytest

_REPO_ROOT = Path(__file__).resolve().parents[3]
_SCRIPT_PATH = _REPO_ROOT / "scripts" / "measure" / "round_snapshot.py"


def _load_script():
    """측정 스크립트를 모듈로 올립니다 — `scripts/`는 패키지가 아니라 import 경로가 없습니다."""
    spec = importlib.util.spec_from_file_location("round_snapshot_kafka_under_test", _SCRIPT_PATH)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


@pytest.fixture(scope="module")
def script():
    return _load_script()


# ---- 실측 CLI 출력 (Kafka 4.3) -----------------------------------------------------------------
#
# NOTE: 표 출력은 줄을 접을 수 없다 — 열 정렬이 실측 그대로여야 파서를 시험하는 의미가 있어
#       그 문자열에만 E501을 끈다.

TOPICS_LIST = (
    "__consumer_offsets\nrecommendation-command\nrecommendation-dlq\nrecommendation-result"
)


def _describe(
    partitions: int,
    *,
    topics=("recommendation-command", "recommendation-result", "recommendation-dlq"),
):
    """`kafka-topics.sh --describe` 출력. 탭으로 나뉘고 `Elr:`는 값이 비어 있다."""
    lines = []
    for topic in topics:
        lines.append(
            f"Topic: {topic}\tTopicId: abc\tPartitionCount: {partitions}\t"
            "ReplicationFactor: 1\tConfigs: min.insync.replicas=1"
        )
        for partition in range(partitions):
            lines.append(
                f"\tTopic: {topic}\tPartition: {partition}\tLeader: 1\tReplicas: 1\tIsr: 1\t"
                "Elr: \tLastKnownElr: "
            )
    lines.append(
        "Topic: __consumer_offsets\tTopicId: xyz\tPartitionCount: 50\tReplicationFactor: 1\t"
        "Configs: compression.type=producer,cleanup.policy=compact"
    )
    lines.append(
        "\tTopic: __consumer_offsets\tPartition: 0\tLeader: 1\tReplicas: 1\tIsr: 1\t"
        "Elr: \tLastKnownElr: "
    )
    return "\n".join(lines)


OFFSETS_UNCOMMITTED = """
GROUP              TOPIC                  PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID                                                        HOST            CLIENT-ID
recommendation-api recommendation-command 0          -               0               -               consumer-recommendation-api-1-9ba29e99 /172.19.0.6     consumer-recommendation-api-1
recommendation-api recommendation-command 2          -               0               -               consumer-recommendation-api-3-caf437a4 /172.19.0.6     consumer-recommendation-api-3
recommendation-api recommendation-command 1          -               0               -               consumer-recommendation-api-2-d239dac0 /172.19.0.6     consumer-recommendation-api-2
"""  # noqa: E501

OFFSETS_DRAINED = """
GROUP              TOPIC                  PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID                                                        HOST            CLIENT-ID
recommendation-api recommendation-command 0          4               4               0               consumer-recommendation-api-1-9ba29e99 /172.19.0.6     consumer-recommendation-api-1
recommendation-api recommendation-command 2          -               0               -               consumer-recommendation-api-3-caf437a4 /172.19.0.6     consumer-recommendation-api-3
recommendation-api recommendation-command 1          3               3               0               consumer-recommendation-api-2-d239dac0 /172.19.0.6     consumer-recommendation-api-2
"""  # noqa: E501

OFFSETS_BEHIND = """
GROUP              TOPIC                  PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID                                                        HOST            CLIENT-ID
recommendation-api recommendation-command 0          4               9               5               consumer-recommendation-api-1-9ba29e99 /172.19.0.6     consumer-recommendation-api-1
recommendation-api recommendation-command 1          3               3               0               consumer-recommendation-api-2-d239dac0 /172.19.0.6     consumer-recommendation-api-2
recommendation-api recommendation-command 2          -               7               -               consumer-recommendation-api-3-caf437a4 /172.19.0.6     consumer-recommendation-api-3
"""  # noqa: E501

MEMBERS = """
GROUP              CONSUMER-ID                                                        HOST            CLIENT-ID                     #PARTITIONS     CURRENT-EPOCH   CURRENT-ASSIGNMENT       TARGET-EPOCH    TARGET-ASSIGNMENT
recommendation-api consumer-recommendation-api-1-9ba29e99 /172.19.0.6     consumer-recommendation-api-1 1               -               recommendation-command:0 -               -
recommendation-api consumer-recommendation-api-3-caf437a4 /172.19.0.6     consumer-recommendation-api-3 1               -               recommendation-command:2 -               -
recommendation-api consumer-recommendation-api-2-d239dac0 /172.19.0.6     consumer-recommendation-api-2 1               -               recommendation-command:1 -               -
"""  # noqa: E501

MEMBERS_ONE_OF_THREE = """
GROUP              CONSUMER-ID                                                        HOST            CLIENT-ID                     #PARTITIONS     CURRENT-EPOCH   CURRENT-ASSIGNMENT       TARGET-EPOCH    TARGET-ASSIGNMENT
recommendation-api consumer-recommendation-api-1-9ba29e99 /172.19.0.6     consumer-recommendation-api-1 1               -               recommendation-command:0 -               -
"""  # noqa: E501

STATE_STABLE = """
GROUP              COORDINATOR (ID)          ASSIGNMENT-STRATEGY  STATE                #MEMBERS
recommendation-api kafka:9092  (1)           range                Stable               3
"""

GROUP_NOT_FOUND = (
    "\nError: Executing consumer group command failed due to "
    "org.apache.kafka.common.errors.GroupIdNotFoundException: Group nope not found.\n"
    "java.util.concurrent.ExecutionException: ..."
)

REPLY_OFFSETS = OFFSETS_DRAINED.replace("recommendation-command", "recommendation-result").replace(
    "recommendation-api ", "recommendation-api-reply "
)
REPLY_MEMBERS = MEMBERS.replace("recommendation-command", "recommendation-result").replace(
    "recommendation-api ", "recommendation-api-reply "
)
REPLY_STATE = STATE_STABLE.replace("recommendation-api ", "recommendation-api-reply ")


def _sections(
    *,
    topics_list=TOPICS_LIST,
    describe=None,
    offsets=OFFSETS_DRAINED,
    members=MEMBERS,
    state=STATE_STABLE,
):
    """수집 결과 구간 사전. 요청 그룹은 인자로 바꿀 수 있고 reply 그룹은 건강한 상태로 고정이다."""
    return {
        "topics-list": topics_list,
        "topics-describe": describe if describe is not None else _describe(3),
        "group:recommendation-api:offsets": offsets,
        "group:recommendation-api:members": members,
        "group:recommendation-api:state": state,
        "group:recommendation-api-reply:offsets": REPLY_OFFSETS,
        "group:recommendation-api-reply:members": REPLY_MEMBERS,
        "group:recommendation-api-reply:state": REPLY_STATE,
    }


_DISPATCH_KAFKA = {
    "impl": "kafka",
    "parallelism": "3",
    "capacity": "",
    "dlq_capacity": "",
    "retry": "1",
    "wait_timeout": "PT5S",
    "ai_request_timeout": "PT4S",
}


def _record(script, sections, *, key="kafka-c-vu1000", phase="before"):
    return script.build_kafka_record(
        sections,
        groups=script.kafka_groups("recommendation-api"),
        dispatch=_DISPATCH_KAFKA,
        source="test",
        round_key=script.parse_round_key(key),
        phase=phase,
    )


def _snapshot(script, *, process: float, depth: float = 0.0):
    api = (
        'recommendation_dispatch_config_info{impl="kafka",parallelism="3",capacity="",'
        'retry="1",dlq_capacity="",wait_timeout="PT5S",ai_request_timeout="PT4S"} 1.0\n'
        f'recommendation_queue_process_seconds_count{{impl="kafka"}} {process}\n'
        f'recommendation_queue_depth{{impl="kafka"}} {depth}\n'
    )
    return script.Snapshot(
        api_text=api, ai_text="", source="test", api=script.parse_metrics(api), ai={}
    )


GUARD_OK = {"sent": 3, "processCountBeforeGuard": 0.0, "processCountAfterGuard": 3.0}


def _evaluate(
    script,
    record,
    *,
    key="kafka-c-vu1000",
    phase="before",
    guard=GUARD_OK,
    enabled=True,
    before_record=None,
    process=3.0,
):
    return script.evaluate_kafka_preflight(
        record,
        script.parse_round_key(key),
        _snapshot(script, process=process),
        phase=phase,
        guard=guard,
        guard_enabled=enabled,
        before_record=before_record,
    )


def _fatal_failures(checks) -> list[str]:
    return [check.name for check in checks if check.fatal and not check.ok]


# ---- 파싱 --------------------------------------------------------------------------------------


class TestParsing:
    def test_topic_list_keeps_only_topic_names(self, script):
        noisy = "WARNING: something\n" + TOPICS_LIST + "\n"
        assert script.parse_topic_list(noisy) == [
            "__consumer_offsets",
            "recommendation-command",
            "recommendation-dlq",
            "recommendation-result",
        ]

    def test_topic_describe_reads_partition_count_leader_and_isr(self, script):
        described = script.parse_topic_describe(_describe(3))
        command = described["recommendation-command"]
        assert command["partitionCount"] == 3
        assert command["replicationFactor"] == 1
        assert [p["partition"] for p in command["partitions"]] == [0, 1, 2]
        assert command["partitions"][0] == {
            "partition": 0,
            "leader": 1,
            "replicas": [1],
            "isr": [1],
        }

    def test_topic_describe_survives_empty_values_before_a_tab(self, script):
        """실측: `Elr: ` 뒤의 탭을 공백 정규식이 삼키면 다음 키가 밀려 파티션 줄이 깨진다."""
        described = script.parse_topic_describe(_describe(2))
        assert len(described["recommendation-dlq"]["partitions"]) == 2

    def test_offsets_without_a_commit_keep_unknown_lag_with_an_effective_zero(self, script):
        """커밋 없이 로그가 비어 있으면 읽을 것이 없다 — `-`로 두면 `after`가 안 끝난다."""
        rows = script.parse_group_offsets(OFFSETS_UNCOMMITTED)
        assert [row["lag"] for row in rows] == [None, None, None]
        assert [row["lagEffective"] for row in rows] == [0, 0, 0]
        assert all(row["consumerId"] for row in rows)

    def test_offsets_without_a_commit_but_with_a_log_count_the_whole_log_as_lag(self, script):
        rows = {r["partition"]: r for r in script.parse_group_offsets(OFFSETS_BEHIND)}
        assert rows[0]["lagEffective"] == 5
        assert rows[2]["lag"] is None and rows[2]["lagEffective"] == 7

    def test_members_read_the_current_assignment_column(self, script):
        members = script.parse_group_members(MEMBERS)
        assert len(members) == 3
        assert sorted(p for m in members for p in m["assignment"]["recommendation-command"]) == [
            0,
            1,
            2,
        ]

    @pytest.mark.parametrize(
        ("raw", "expected"),
        [
            ("recommendation-command:0", {"recommendation-command": [0]}),
            ("a:0,a:1,b:2", {"a": [0, 1], "b": [2]}),
            ("a:0,1", {"a": [0, 1]}),
            ("a(0,1,2)", {"a": [0, 1, 2]}),  # 옛 버전 형식
            ("-", {}),
        ],
    )
    def test_assignment_formats(self, script, raw, expected):
        assert script.parse_assignment(raw) == expected

    def test_state_counts_from_the_end_because_the_coordinator_cell_has_spaces(self, script):
        assert script.parse_group_state(STATE_STABLE) == {"state": "Stable", "members": 3}

    def test_a_missing_group_reads_as_no_state_not_as_zero_members(self, script):
        assert script.parse_group_state(GROUP_NOT_FOUND) == {"state": None, "members": None}
        assert script.parse_group_offsets(GROUP_NOT_FOUND) == []
        assert script.parse_group_members(GROUP_NOT_FOUND) == []

    def test_sections_split_on_their_headers(self, script):
        text = "===== topics-list =====\na\nb\n\n===== group:g:state =====\nx\n"
        assert script.split_sections(text) == {"topics-list": "a\nb", "group:g:state": "x"}


class TestConsumerValues:
    """`max.poll.records`는 계산값이다 — `DispatchConfig.maxPollRecordsFor`와 같은 식이어야 한다."""

    @pytest.mark.parametrize(
        ("timeout", "retry", "expected"),
        [
            ("PT4S", "1", 37),  # 300,000 / 8,000 — 계약 queue.md 6절의 값
            ("PT4S", "0", 75),
            ("PT8S", "1", 18),
            ("PT1M", "1", 2),
            ("PT400S", "1", 1),  # 식이 0이 되어도 최소 1
        ],
    )
    def test_formula(self, script, timeout, retry, expected):
        values = script.kafka_consumer_values({"ai_request_timeout": timeout, "retry": retry})
        assert values["maxPollRecords"] == expected
        assert values["origin"] == "computed"

    def test_unreadable_inputs_are_recorded_as_unknown_not_guessed(self, script):
        assert script.kafka_consumer_values({})["maxPollRecords"] is None
        assert (
            script.kafka_consumer_values({"ai_request_timeout": "4s", "retry": "1"})[
                "maxPollRecords"
            ]
            is None
        )

    @pytest.mark.parametrize(
        ("text", "ms"),
        [
            ("PT4S", 4000),
            ("PT0.5S", 500),
            ("PT1M30S", 90000),
            ("PT1H", 3_600_000),
            ("PT", None),
            ("4", None),
        ],
    )
    def test_iso_duration(self, script, text, ms):
        assert script.parse_iso_duration_ms(text) == ms


# ---- 가드 --------------------------------------------------------------------------------------


class TestKafkaGuards:
    def test_a_healthy_round_passes_every_line(self, script):
        checks = _evaluate(script, _record(script, _sections()))
        assert _fatal_failures(checks) == []
        assert all(check.ok for check in checks)

    def test_stops_when_consumer_offsets_is_missing(self, script):
        """조용한 실패 모드의 첫 줄(#196) — 없으면 어떤 그룹도 조인하지 못한다."""
        listing = TOPICS_LIST.replace("__consumer_offsets\n", "")
        checks = _evaluate(script, _record(script, _sections(topics_list=listing)))
        assert "kafka __consumer_offsets 토픽" in _fatal_failures(checks)

    def test_stops_when_the_actual_partitions_differ_from_this_points_parallelism(self, script):
        """이름은 `-p6`인데 값은 `p3`인 회차가 되는 경로다 — 앞 점의 브로커가 남았을 때."""
        record = _record(script, _sections(), key="kafka-c-vu1000-p6")
        failures = _fatal_failures(_evaluate(script, record, key="kafka-c-vu1000-p6"))
        assert "kafka 토픽 파티션 수 recommendation-command" in failures
        assert "kafka 토픽 파티션 수 recommendation-result" in failures
        assert "kafka 토픽 파티션 수 recommendation-dlq" in failures
        # 앱이 적용한 값(3)도 키(6)와 다르다 — 앱 인스턴스가 앞 점의 값으로 떠 있다는 뜻이다.
        assert "recommendation_dispatch_config_info{parallelism}" in failures

    def test_one_topic_off_is_enough_to_stop(self, script):
        describe = (
            _describe(3, topics=("recommendation-command", "recommendation-result"))
            + "\n"
            + _describe(6, topics=("recommendation-dlq",))
        )
        failures = _fatal_failures(_evaluate(script, _record(script, _sections(describe=describe))))
        assert failures == ["kafka 토픽 파티션 수 recommendation-dlq"]

    def test_stops_when_the_group_has_no_members(self, script):
        """토픽이 멀쩡해도 앱이 그룹에 붙지 못했으면(주소 · 그룹 이름 불일치) 멈춘다."""
        sections = _sections(
            offsets=GROUP_NOT_FOUND, members=GROUP_NOT_FOUND, state=GROUP_NOT_FOUND
        )
        assert "kafka 컨슈머 그룹 recommendation-api" in _fatal_failures(
            _evaluate(script, _record(script, sections))
        )

    def test_stops_when_only_some_partitions_are_assigned(self, script):
        """멤버가 있어도 전 파티션이 배정돼야 한다 — 리밸런스 미완료나 동시성 불일치다."""
        sections = _sections(offsets="", members=MEMBERS_ONE_OF_THREE)
        record = _record(script, sections)
        assert record["groups"]["recommendation-api"]["unassignedPartitions"] == [1, 2]
        assert "kafka 컨슈머 그룹 recommendation-api" in _fatal_failures(_evaluate(script, record))

    def test_stops_when_process_never_moved_after_the_guard_requests(self, script):
        """`depth`만 오르고 `process`가 안 찍히는 상태 — 앞의 세 줄이 놓친 것을 잡는다."""
        stuck = {"sent": 3, "processCountBeforeGuard": 0.0, "processCountAfterGuard": 0.0}
        checks = _evaluate(script, _record(script, _sections()), guard=stuck, process=0.0)
        assert _fatal_failures(checks) == ["recommendation.queue.process{impl=kafka}"]

    def test_leftover_process_count_from_an_earlier_round_does_not_pass_the_guard(self, script):
        """`process`는 누적이다 — 컨슈머가 죽어 있어도 앞 회차의 값 때문에 통과하면 안 된다."""
        stale = {"sent": 3, "processCountBeforeGuard": 12.0, "processCountAfterGuard": 12.0}
        checks = _evaluate(script, _record(script, _sections()), guard=stale, process=12.0)
        assert "recommendation.queue.process{impl=kafka}" in _fatal_failures(checks)

    def test_no_guard_request_sent_cannot_pass_the_process_line(self, script):
        checks = _evaluate(script, _record(script, _sections()), guard=None)
        assert "recommendation.queue.process{impl=kafka}" in _fatal_failures(checks)

    def test_disabling_the_guard_requests_downgrades_only_that_line_to_a_warning(self, script):
        checks = _evaluate(script, _record(script, _sections()), guard=None, enabled=False)
        assert _fatal_failures(checks) == []
        process_line = next(c for c in checks if c.name.startswith("recommendation.queue.process"))
        assert not process_line.ok and not process_line.fatal

    def test_after_phase_never_stops_the_round(self, script):
        """이미 부하가 끝났다 — 랙이 남았거나 그룹이 흔들렸어도 기록해서 리포트가 해석할 값이다."""
        sections = _sections(offsets=OFFSETS_BEHIND, members=MEMBERS_ONE_OF_THREE)
        record = _record(script, sections, phase="after")
        checks = _evaluate(script, record, phase="after", guard=None)
        assert _fatal_failures(checks) == []
        lag_line = next(c for c in checks if c.name.startswith("kafka 컨슈머 랙"))
        assert not lag_line.ok

    def test_after_phase_reports_members_that_changed_during_the_round(self, script):
        before = _record(script, _sections(), phase="before")
        after = _record(
            script, _sections(members=MEMBERS_ONE_OF_THREE, offsets=OFFSETS_DRAINED), phase="after"
        )
        checks = _evaluate(script, after, phase="after", guard=None, before_record=before)
        changed = next(c for c in checks if "멤버 변화" in c.name)
        assert not changed.ok and "recommendation-api" in changed.actual


class TestQueueKnobLabelsForKafka:
    """기존 `큐 노브 라벨` 가드가 Kafka에서 거짓 경고를 내지 않는지 — 빈 `capacity`가 정상이다."""

    def _checks(self, script, labels: str):
        api = f'recommendation_dispatch_config_info{{impl="kafka",{labels}}} 1.0\n'
        ai = (
            'recommendation_llm_config_info{provider="stub"} 1.0\n'
            'recommendation_embedding_config_info{backend="stub"} 1.0\n'
        )
        return script.evaluate_preflight(
            script.Snapshot(
                api_text=api,
                ai_text=ai,
                source="test",
                api=script.parse_metrics(api),
                ai=script.parse_metrics(ai),
            ),
            script.parse_round_key("kafka-c-vu1000"),
            phase="before",
            allow_live=False,
        )

    def test_blank_capacity_and_dlq_capacity_is_the_normal_state(self, script):
        checks = self._checks(script, 'parallelism="3",capacity="",retry="1",dlq_capacity=""')
        knob = next(c for c in checks if c.name == "큐 노브 라벨")
        assert knob.ok

    def test_a_filled_capacity_means_in_memory_settings_leaked_in(self, script):
        checks = self._checks(script, 'parallelism="3",capacity="10",retry="1",dlq_capacity="100"')
        knob = next(c for c in checks if c.name == "큐 노브 라벨")
        assert not knob.ok and "capacity" in knob.actual


# ---- 안정화 대기 -------------------------------------------------------------------------------


class _FakeClock:
    """대기를 실제로 하지 않는 시계. `sleep`이 시간을 앞으로 보낸다."""

    def __init__(self):
        self.now = 0.0
        self.sleeps = 0

    def clock(self):
        return self.now

    def sleep(self, seconds):
        self.sleeps += 1
        self.now += seconds


def _to_text(sections: dict[str, str]) -> str:
    """구간 사전을 에이전트가 올리는 텍스트 형식(`===== 라벨 =====`)으로 되돌립니다."""
    return "".join(f"===== {label} =====\n{body}\n\n" for label, body in sections.items())


def _settle(script, texts, *, phase, key="kafka-c-vu1000", settle=60, lag_wait=120):
    """`texts`를 시도 순서대로 돌려주는 수집기로 안정화 루프를 돕니다. 마지막 값이 반복된다."""
    fake = _FakeClock()
    attempts = [_to_text(sections) for sections in texts]
    calls = {"n": 0}

    def capture():
        n = calls["n"]
        calls["n"] += 1
        return attempts[min(n, len(attempts) - 1)], "test"

    record, info = script.capture_until_settled(
        capture,
        build=lambda sections, source: _record(script, sections, key=key, phase=phase),
        phase=phase,
        round_key=script.parse_round_key(key),
        settle_seconds=settle,
        lag_wait_seconds=lag_wait,
        poll_interval=10,
        sleep=fake.sleep,
        clock=fake.clock,
    )
    return record, info, fake


class TestSettling:
    def test_before_waits_out_a_rebalance_instead_of_calling_it_a_join_failure(self, script):
        """리밸런스 중이면 그룹 조회가 비어 보인다 — 정상 회차를 막으면 안 된다."""
        rebalancing = _sections(offsets="", members=GROUP_NOT_FOUND, state=GROUP_NOT_FOUND)
        record, info, fake = _settle(
            script, [rebalancing, rebalancing, _sections()], phase="before"
        )
        assert info["attempts"] == 3
        assert script.kafka_groups_ready(record)
        assert fake.sleeps == 2

    def test_before_gives_up_after_the_settle_limit_and_lets_the_guard_decide(self, script):
        rebalancing = _sections(offsets="", members=GROUP_NOT_FOUND, state=GROUP_NOT_FOUND)
        record, info, _ = _settle(script, [rebalancing], phase="before", settle=30)
        assert not script.kafka_groups_ready(record)
        assert info["waitedSeconds"] >= 30

    def test_before_does_not_wait_for_problems_that_time_cannot_fix(self, script):
        """`__consumer_offsets` 누락은 기다려도 안 풀린다 — 60초를 허비하지 않고 바로 판정한다."""
        missing = _sections(
            topics_list=TOPICS_LIST.replace("__consumer_offsets\n", ""), members=GROUP_NOT_FOUND
        )
        _, info, fake = _settle(script, [missing], phase="before")
        assert info["attempts"] == 1
        assert fake.sleeps == 0

    def test_after_waits_until_the_lag_reaches_zero(self, script):
        behind = _sections(offsets=OFFSETS_BEHIND)
        record, info, _ = _settle(script, [behind, behind, _sections()], phase="after")
        assert info["lagDrained"] is True
        assert info["attempts"] == 3
        assert record["groups"]["recommendation-api"]["lagTotal"] == 0

    def test_after_records_an_undrained_lag_instead_of_failing(self, script):
        """부하는 이미 끝났다 — 상한에 닿으면 멈추지 않고 `lagDrained=false`로 남긴다."""
        _, info, _ = _settle(
            script, [_sections(offsets=OFFSETS_BEHIND)], phase="after", lag_wait=40
        )
        assert info["lagDrained"] is False

    def test_lag_total_is_unknown_when_a_partition_has_no_log_end(self, script):
        """알 수 없는 랙을 0으로 합치면 "다 처리했다"로 읽힌다."""
        unknown = OFFSETS_BEHIND.replace(
            "recommendation-command 2          -               7",
            "recommendation-command 2          -               -",
        )
        record = _record(script, _sections(offsets=unknown), phase="after")
        assert record["groups"]["recommendation-api"]["lagTotal"] is None
        assert not script.kafka_lag_drained(record)


# ---- 끝에서 끝까지 -----------------------------------------------------------------------------


class TestMain:
    def test_a_non_kafka_round_skips_the_extension_and_still_runs(
        self, script, tmp_path, monkeypatch
    ):
        """같은 스크립트가 양쪽 회차를 돈다 — 자체 큐 회차에서 확장이 실패하면 형식이 갈린다."""
        api = (
            'recommendation_dispatch_config_info{impl="inmemory",parallelism="3",capacity="10",'
            'retry="1",dlq_capacity="100",wait_timeout="PT5S",ai_request_timeout="PT4S"} 1.0\n'
            'recommendation_cache_config_info{lookup_enabled="false"} 1.0\n'
            "tomcat_threads_config_max_threads 200.0\n"
            "recommendation_pending 0.0\n"
        )
        ai = (
            'recommendation_llm_config_info{provider="stub"} 1.0\n'
            'recommendation_embedding_config_info{backend="stub"} 1.0\n'
            'recommendation_retrieval_config_info{max_distance="2.0"} 1.0\n'
            'recommendation_cache_write_config_info{enabled="false"} 1.0\n'
        )
        monkeypatch.setattr(
            script,
            "collect_local",
            lambda *_: script.Snapshot(
                api_text=api,
                ai_text=ai,
                source="test",
                api=script.parse_metrics(api),
                ai=script.parse_metrics(ai),
            ),
        )

        def forbidden(*_a, **_k):
            raise AssertionError("자체 큐 회차에서 Kafka 수집이 호출됐다")

        monkeypatch.setattr(script, "capture_kafka_local", forbidden)
        monkeypatch.setattr(script, "capture_kafka_deploy", forbidden)

        code = script.main(
            [
                "--round-key",
                "inmemory-c-vu1000",
                "--phase",
                "before",
                "--out-dir",
                str(tmp_path),
                "--date",
                "261101",
                "--skip-cloudwatch",
            ]
        )

        assert code == 0
        assert not list(tmp_path.glob("*-kafka-*"))
        config = json.loads(
            (tmp_path / "261101-config-inmemory-c-vu1000.json").read_text(encoding="utf-8")
        )
        # 스킵도 원본에 적힌다 — 빈칸이면 "재지 않았다"와 "해당 없었다"가 구분되지 않는다.
        assert config["before"]["kafka"] == {"status": "skipped", "reason": "impl=inmemory"}

    def test_a_kafka_round_stops_with_code_3_when_the_topology_guard_fails(
        self, script, tmp_path, monkeypatch
    ):
        api = (
            'recommendation_dispatch_config_info{impl="kafka",parallelism="3",capacity="",retry="1",'
            'dlq_capacity="",wait_timeout="PT5S",ai_request_timeout="PT4S"} 1.0\n'
            'recommendation_cache_config_info{lookup_enabled="false"} 1.0\n'
            "tomcat_threads_config_max_threads 200.0\n"
            "recommendation_pending 0.0\n"
        )
        ai = (
            'recommendation_llm_config_info{provider="stub"} 1.0\n'
            'recommendation_embedding_config_info{backend="stub"} 1.0\n'
            'recommendation_retrieval_config_info{max_distance="2.0"} 1.0\n'
            'recommendation_cache_write_config_info{enabled="false"} 1.0\n'
        )
        snapshot = script.Snapshot(
            api_text=api,
            ai_text=ai,
            source="test",
            api=script.parse_metrics(api),
            ai=script.parse_metrics(ai),
        )
        monkeypatch.setattr(script, "collect_local", lambda *_: snapshot)

        # `__consumer_offsets`가 없는 브로커.
        missing = _sections(topics_list=TOPICS_LIST.replace("__consumer_offsets\n", ""))
        text = "".join(f"===== {label} =====\n{body}\n\n" for label, body in missing.items())
        monkeypatch.setattr(script, "capture_kafka_local", lambda groups: (text, "test"))

        def no_requests(*_a, **_k):
            raise AssertionError("토폴로지가 틀린 브로커에 가드 요청을 보냈다")

        monkeypatch.setattr(script, "send_guard_requests", no_requests)

        code = script.main(
            [
                "--round-key",
                "kafka-c-vu1000",
                "--phase",
                "before",
                "--out-dir",
                str(tmp_path),
                "--date",
                "261101",
                "--skip-cloudwatch",
            ]
        )

        assert code == 3
        # 원본은 멈춘 회차에서도 남는다 — 왜 멈췄는지를 사후에 볼 수 있어야 한다.
        assert (tmp_path / "261101-kafka-kafka-c-vu1000-before.json").exists()
