"""
이 모듈은 진단·튜닝 회차의 **실행 상한 · manifest 대조**를 테스트로 고정합니다 (#458).

대상: scripts/measure/diag_manifest.py · scripts/measure/ngrinder_round.py(진단 프로파일 검사)
워크플로우 단계: [build · budget 검증] -> 기동 · 가드 -> nGrinder -> [check 검증] -> 탐색
리포트(#459 · #460)

BUSINESS: **상한은 "적어 두었다"가 아니라 "그 입력에서 멈춘다"로만 지켜진다.** 실패한 회차도 상한에
          들어가고(#458), 같은 키를 다시 돌리면 원본이 겹친다 — 둘 다 러너가 부하를 걸기 전에
          막아야 한다.

NOTE: AWS를 부르지 않는다. manifest는 `--skip-aws`로 만들고 digest 대조는 직접 채운 값으로 본다.
"""

import argparse
import importlib.util
import json
import sys
from pathlib import Path

import pytest

_REPO_ROOT = Path(__file__).resolve().parents[3]
_MEASURE = _REPO_ROOT / "scripts" / "measure"


def _load(name: str):
    spec = importlib.util.spec_from_file_location(name, _MEASURE / f"{name}.py")
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


@pytest.fixture(scope="module")
def dm():
    return _load("diag_manifest")


class TestProfileBounds:
    def test_the_contract_profile_cannot_reach_the_request_cap(self, dm):
        """계약 4절 프로파일의 요청 경계는 348,000건이라 회차당 50만 건 상한 안이다."""
        assert dm.max_requests(1000, 870) == 348_000
        assert dm.profile_problems(vusers=1000, duration_sec=870, smoke=False) == []

    def test_refuses_a_round_longer_than_twenty_minutes(self, dm):
        assert dm.profile_problems(vusers=1000, duration_sec=1500, smoke=False)

    def test_refuses_a_smoke_with_too_many_vusers(self, dm):
        assert dm.profile_problems(vusers=50, duration_sec=120, smoke=True)

    def test_accepts_the_runner_smoke(self, dm):
        assert dm.profile_problems(vusers=10, duration_sec=120, smoke=True) == []


class TestBudget:
    def _entries(self, issue: int, count: int) -> list[dict]:
        return [
            {
                "issue": issue,
                "roundKey": f"dx-blocking-t{200 + i}-vu1000-obs1-imp0-r1",
                "smoke": False,
                "maxRequests": 348_000,
            }
            for i in range(count)
        ]

    def test_stops_at_the_issue_cap_including_failed_rounds(self, dm):
        entries = self._entries(459, 8)
        problems = dm.budget_problems(
            entries, issue=459, smoke=False, round_key="dx-blocking-t900-vu1000-obs1-imp0-r1"
        )
        assert any("#459" in problem for problem in problems)

    def test_stops_at_the_total_cap(self, dm):
        entries = (
            self._entries(460, 10)
            + self._entries(459, 8)
            + self._entries(406, 6)
            + self._entries(474, 17)
            + self._entries(475, 4)
            + self._entries(416, 4)
            + self._entries(502, 14)
        )
        problems = dm.budget_problems(
            entries, issue=475, smoke=False, round_key="dx-inmemory-t200-p40-vu1000-obs1-imp0-r9"
        )
        assert any("총 상한" in problem for problem in problems)

    def test_refuses_a_repeated_key(self, dm):
        entries = self._entries(459, 1)
        problems = dm.budget_problems(
            entries, issue=459, smoke=False, round_key=entries[0]["roundKey"]
        )
        assert any("-r<N>" in problem for problem in problems)

    def test_refuses_an_issue_outside_the_table(self, dm):
        assert dm.budget_problems(
            [], issue=999, smoke=False, round_key="dx-blocking-t200-vu1000-obs1-imp0-r1"
        )

    def test_smoke_has_its_own_cap(self, dm):
        smokes = [{"issue": 416, "roundKey": f"k{i}", "smoke": True} for i in range(12)]
        assert dm.budget_problems(smokes, issue=416, smoke=True, round_key="dx-new")
        assert dm.budget_problems(smokes, issue=416, smoke=False, round_key="dx-new") == []

    def test_record_appends_one_line(self, dm, tmp_path):
        ledger = tmp_path / "ledger.jsonl"
        argv = [
            "budget",
            "--issue",
            "416",
            "--round-key",
            "dx-blocking-t200-vu1000-obs1-imp0-r1",
            "--ledger",
            str(ledger),
        ]
        assert dm.main(argv + ["--record"]) == 0
        assert len(dm.read_ledger(ledger)) == 1
        # 같은 키를 다시 기록하려 하면 멈춘다 — 원본이 겹친다.
        assert dm.main(argv + ["--record"]) == 3


class TestManifest:
    @pytest.fixture()
    def manifest(self, dm, tmp_path):
        chunks = tmp_path / "chunks"
        chunks.mkdir()
        (chunks / "a.jsonl").write_text('{"id": 1}\n{"id": 2}\n', encoding="utf-8")
        (chunks / "b.jsonl").write_text('{"id": 3}\n', encoding="utf-8")
        out = tmp_path / "manifest.json"
        assert (
            dm.main(
                [
                    "build",
                    "--out",
                    str(out),
                    "--image-tag",
                    "abc1234",
                    "--chunk-dir",
                    str(chunks),
                    "--skip-aws",
                ]
            )
            == 0
        )
        return out

    def test_build_records_the_fixed_inputs(self, manifest):
        data = json.loads(manifest.read_text(encoding="utf-8"))
        assert data["inputs"]["chunks"]["expectedDocuments"] == 3
        assert data["stub"]["LLM_STUB_LATENCY_MS"] == "1100"
        assert data["stub"]["aiFixedDelay"] == {"enabled": "false", "latency_ms": "1100"}
        assert data["profile"]["vusers"] == 1000 and data["profile"]["windowSec"] == [390, 870]
        assert (
            data["hosts"]["app"]
            and data["hosts"]["ai"]
            and data["runtime"]["apiMemLimit"] == "2048m"
        )
        assert data["runtime"]["waitTimeout"] == "PT5S" and data["runtime"]["retry"] == "1"
        assert data["observability"]["scrapeInterval"] == "5s"
        assert data["observability"]["dockerStatsIntervalSec"] == 3

    @pytest.mark.parametrize(
        "enabled,latency,circuit",
        [("false", "1100", "false"), ("true", "1200", "false"), ("true", "1100", "true")],
    )
    def test_fixed_delay_mismatch_is_rejected(self, dm, manifest, enabled, latency, circuit):
        data = json.loads(manifest.read_text(encoding="utf-8"))
        data["stub"]["aiFixedDelay"] = {"enabled": "true", "latency_ms": "1100"}
        config = {
            "before": {
                "applied": {
                    "aiFixedDelay": {"enabled": enabled, "latency_ms": latency},
                    "aiCircuit": {"enabled": circuit},
                }
            }
        }
        problems = dm.check_problems(data, config, None)
        assert any("고정 지연" in problem for problem in problems)

    def test_fixed_delay_build_and_matching_round(self, dm, manifest, tmp_path):
        args = dm.parse_args(
            [
                "build",
                "--out",
                str(tmp_path / "fixed.json"),
                "--image-tag",
                "abc1234",
                "--chunk-dir",
                str(tmp_path / "chunks"),
                "--skip-aws",
                "--ai-fixed-delay",
                "--ai-fixed-delay-ms",
                "1200",
            ]
        )
        data = dm.build_manifest(args)
        assert data["stub"]["aiFixedDelay"] == {"enabled": "true", "latency_ms": "1200"}
        config, host = self._round(dm, manifest, tmp_path, api_digest="sha256:aaa", documents=3)
        data = json.loads(manifest.read_text(encoding="utf-8"))
        data["stub"]["aiFixedDelay"]["enabled"] = "true"
        record = json.loads(config.read_text(encoding="utf-8"))
        record["before"]["applied"] = {
            "aiFixedDelay": data["stub"]["aiFixedDelay"],
            "aiCircuit": {"enabled": "false"},
        }
        record["after"] = record["before"]
        assert dm.check_problems(data, record, host) == []
        record["after"] = {"applied": {}}
        assert any("after:" in p for p in dm.check_problems(data, record, host))

    def test_build_records_management_port_only_when_requested(self, dm, tmp_path):
        """분리 관측 포트는 요청했을 때만 manifest에 고정된다(#474, ADR-048)."""
        (tmp_path / "chunks").mkdir()
        (tmp_path / "chunks" / "a.jsonl").write_text('{"id": 1}' + chr(10), encoding="utf-8")
        base = [
            "build",
            "--out",
            str(tmp_path / "m.json"),
            "--image-tag",
            "abc1234",
            "--chunk-dir",
            str(tmp_path / "chunks"),
            "--skip-aws",
        ]
        plain = dm.build_manifest(dm.parse_args(base))
        split = dm.build_manifest(dm.parse_args([*base, "--management-port", "8081"]))
        assert "managementPort" not in plain["observability"]
        assert split["observability"]["managementPort"] == 8081

    def test_build_never_overwrites(self, dm, manifest, tmp_path):
        assert (
            dm.main(
                [
                    "build",
                    "--out",
                    str(manifest),
                    "--image-tag",
                    "abc1234",
                    "--chunk-dir",
                    str(tmp_path / "chunks"),
                    "--skip-aws",
                ]
            )
            == 2
        )

    def test_build_refuses_the_moving_latest_tag(self, dm, tmp_path):
        with pytest.raises(SystemExit):
            dm.parse_args(
                [
                    "build",
                    "--out",
                    str(tmp_path / "m.json"),
                    "--image-tag",
                    "latest",
                    "--chunk-dir",
                    str(tmp_path),
                ]
            )

    def _round(self, dm, manifest: Path, tmp_path: Path, *, api_digest: str, documents: int):
        data = json.loads(manifest.read_text(encoding="utf-8"))
        data["images"]["api"]["digest"] = "sha256:aaa"
        data["images"]["ai"]["digest"] = "sha256:bbb"
        data["images"]["ai"]["packages"] = dm.package_record("numpy==2.5.3\ntorch==2.14.0+cpu\n")
        manifest.write_text(json.dumps(data), encoding="utf-8")
        config = tmp_path / "config.json"
        config.write_text(
            json.dumps(
                {
                    "before": {
                        "applied": {"aiFixedDelay": data["stub"]["aiFixedDelay"]},
                        "queriesSha256": data["inputs"]["queries"]["sha256"],
                        "runtime": {"jvm": {"version": "25.0.4+7-LTS"}},
                    }
                }
            ),
            encoding="utf-8",
        )
        host = tmp_path / "host"
        (host / "ai").mkdir(parents=True)
        (host / "x-host-before.txt").write_text(
            f"digest=app-api-1 cbnu-frontier-api@{api_digest}\n", encoding="utf-8"
        )
        (host / "ai" / "x-ai-host-before.txt").write_text(
            "digest=app-ai-1 cbnu-frontier-ai@sha256:bbb\n", encoding="utf-8"
        )
        (host / "ai" / "x-ai-packages-before.txt").write_text(
            "torch==2.14.0+cpu\nnumpy==2.5.3\n", encoding="utf-8"
        )
        files = data["inputs"]["chunks"]["files"]
        (host / "ai" / "x-ai-chunks.sha256").write_text(
            "".join(f"{digest}  /opt/assets/chunks/{name}\n" for name, digest in files.items()),
            encoding="utf-8",
        )
        (host / "ai" / "x-ai-corpus.txt").write_text(
            f"rag_documents_before=0\nrag_documents_after={documents}\n", encoding="utf-8"
        )
        return config, host

    def test_check_passes_and_pins_the_jvm_once(self, dm, manifest, tmp_path):
        config, host = self._round(dm, manifest, tmp_path, api_digest="sha256:aaa", documents=3)
        argv = [
            "check",
            "--manifest",
            str(manifest),
            "--config",
            str(config),
            "--host-dir",
            str(host),
        ]
        assert dm.main(argv + ["--pin-jvm"]) == 0
        assert (
            json.loads(manifest.read_text(encoding="utf-8"))["runtime"]["jvmVersion"]
            == "25.0.4+7-LTS"
        )
        assert dm.main(argv + ["--pin-jvm"]) == 2
        assert dm.main(argv) == 0

    def test_check_flags_a_different_running_image(self, dm, manifest, tmp_path):
        config, host = self._round(dm, manifest, tmp_path, api_digest="sha256:zzz", documents=3)
        manifest_data = json.loads(manifest.read_text(encoding="utf-8"))
        problems = dm.check_problems(
            manifest_data, json.loads(config.read_text(encoding="utf-8")), host
        )
        assert any("api 실제 digest" in problem for problem in problems)

    def test_check_flags_a_partial_load(self, dm, manifest, tmp_path):
        config, host = self._round(dm, manifest, tmp_path, api_digest="sha256:aaa", documents=2)
        manifest_data = json.loads(manifest.read_text(encoding="utf-8"))
        problems = dm.check_problems(
            manifest_data, json.loads(config.read_text(encoding="utf-8")), host
        )
        assert problems == ["rag_documents 2 != 청크 줄 수 3"]

    @pytest.mark.parametrize("actual", [None, "numpy==2.5.4\n", ""])
    def test_missing_or_different_packages_are_rejected(self, dm, manifest, tmp_path, actual):
        config, host = self._round(dm, manifest, tmp_path, api_digest="sha256:aaa", documents=3)
        path = host / "ai" / "x-ai-packages-before.txt"
        if actual is None:
            path.unlink()
        else:
            path.write_text(actual, encoding="utf-8")
        data = json.loads(manifest.read_text(encoding="utf-8"))
        problems = dm.check_problems(data, json.loads(config.read_text(encoding="utf-8")), host)
        assert any("패키지" in problem for problem in problems)

    def test_legacy_manifest_remains_readable(self, dm, manifest, tmp_path):
        config, host = self._round(dm, manifest, tmp_path, api_digest="sha256:aaa", documents=3)
        data = json.loads(manifest.read_text(encoding="utf-8"))
        data["manifestVersion"] = 1
        del data["images"]["ai"]["packages"]
        (host / "ai" / "x-ai-packages-before.txt").unlink()
        assert dm.check_problems(data, json.loads(config.read_text(encoding="utf-8")), host) == []


class TestImageEvidence:
    def record(self, dm):
        return {
            "imageTag": "abc1234",
            "images": {
                role: {
                    "repository": repo,
                    "tag": "abc1234",
                    "digest": "sha256:" + role,
                    "preservationTag": "measure-" + role,
                }
                for role, repo in dm.ECR_REPOSITORIES.items()
            },
        }

    def test_package_hash_ignores_order_and_line_endings(self, dm):
        assert dm.package_record("b==2\r\na==1\r\n") == dm.package_record("a==1\nb==2\n")
        assert dm.package_record("a==1\n") != dm.package_record("a==2\n")
        with pytest.raises(ValueError):
            dm.package_record("")

    @pytest.mark.parametrize("failure", [None, "tag", "policy", "hash", "commit"])
    def test_build_requires_verified_preservation(self, dm, monkeypatch, failure):
        from types import SimpleNamespace

        record = self.record(dm)
        record["images"]["ai"]["packages"] = dm.package_record("numpy==2.5.3\n")
        if failure == "hash":
            record["images"]["ai"]["packages"]["sha256"] = "bad"
        if failure == "commit":
            record["imageTag"] = "def5678"
        monkeypatch.setattr(
            dm,
            "ecr_digest",
            lambda repo, tag: None if failure == "tag" else "sha256:" + repo.rsplit("-", 1)[1],
        )
        selection = {
            "tagStatus": "tagged",
            "tagPrefixList": ["measure-"],
            "countType": "imageCountMoreThan",
            "countNumber": 1000000,
        }
        if failure == "policy":
            selection["tagPrefixList"] = ["wrong-"]
        policy = {"rules": [{"rulePriority": 1, "selection": selection}]}
        monkeypatch.setattr(
            dm.subprocess,
            "run",
            lambda *args, **kwargs: SimpleNamespace(
                stdout=json.dumps({"lifecyclePolicyText": json.dumps(policy)})
            ),
        )
        if failure:
            with pytest.raises(ValueError):
                dm.protected_images(record, "abc1234")
        else:
            assert dm.protected_images(record, "abc1234") == record["images"]

    def test_storage_bound_counts_shared_digests_only_once(self):
        preserve = _load("preserve_images")
        candidate = {
            "imageDigest": "sha256:one",
            "imageSizeInBytes": 100,
            "imageTags": ["measure-one", "abc1234"],
        }
        assert preserve.storage_bound({"ai": [candidate]}, {"ai": candidate}) == 400

    def test_budget_refuses_before_pulling_or_tagging(self, dm, monkeypatch, tmp_path):
        preserve = _load("preserve_images")
        calls = []
        image = {
            "imageDigest": "sha256:one",
            "imageSizeInBytes": preserve.MAX_STORAGE_BYTES,
            "imageTags": ["abc1234"],
        }

        def aws(*args):
            calls.append(args[0])
            return {"imageDetails": [image]}

        monkeypatch.setattr(preserve, "aws", aws)
        with pytest.raises(ValueError, match="20 GiB"):
            preserve.preserve("abc1234", tmp_path / "record.json")
        assert calls == ["describe-images", "describe-images"]

    @pytest.mark.parametrize("already_protected", [False, True])
    def test_preserve_writes_digest_bound_evidence(
        self, dm, monkeypatch, tmp_path, already_protected
    ):
        from types import SimpleNamespace

        preserve = _load("preserve_images")
        writes = []

        def aws(command, *args):
            if command == "describe-images":
                role = args[1].rsplit("-", 1)[1]
                return {
                    "imageDetails": [
                        {
                            "imageDigest": "sha256:" + role,
                            "imageSizeInBytes": 100,
                            "imageTags": ["abc1234"]
                            + (["measure-" + role] if already_protected else []),
                        }
                    ]
                }
            if command == "describe-repositories":
                return {"repositories": [{"repositoryUri": "registry/ai"}]}
            if command == "batch-get-image":
                return {"images": [{"imageManifest": "{}", "imageManifestMediaType": "test"}]}
            if command == "put-image":
                writes.append(args)
                return {"image": {"imageId": {"imageDigest": args[5]}}}
            raise AssertionError(command)

        commands = []

        def run(command, **kwargs):
            commands.append(command)
            return SimpleNamespace(stdout="numpy==2.5.3\n")

        monkeypatch.setattr(preserve, "aws", aws)
        monkeypatch.setattr(preserve.subprocess, "run", run)
        out = tmp_path / "record.json"
        record = preserve.preserve("abc1234", out)
        assert json.loads(out.read_text(encoding="utf-8")) == record
        assert record["images"]["ai"]["packages"] == dm.package_record("numpy==2.5.3\n")
        assert len(writes) == (0 if already_protected else 2)
        assert commands[0] == ["docker", "pull", "registry/ai@sha256:ai"]
        assert "--network" in commands[1] and "none" in commands[1]


class TestNgrinderDiagProfile:
    def test_only_diagnostic_keys_are_bounded(self):
        ngrinder = _load("ngrinder_round")
        long_run = argparse.Namespace(round_key="blocking-a-vu1000", vusers=1000, duration_sec=3000)
        assert ngrinder.diag_profile_problems(long_run) == []
        long_run.round_key = "dx-blocking-t300-vu1000-obs1-imp0-r1"
        assert ngrinder.diag_profile_problems(long_run)
