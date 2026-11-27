"""측정에 쓸 ECR 이미지에 보존 태그를 붙이고 실제 AI 패키지 목록을 수집합니다.

상위: preserve-measurement GitHub Actions(기존 ECR push 역할).
하위: AWS CLI · Docker · diag_manifest. IAM 권한을 추가하지 않습니다.
흐름: 비용 확인 -> digest로 AI 패키지 수집 -> 보존 태그 -> manifest용 이미지 기록.
"""

from __future__ import annotations

import argparse
import json
import re
import subprocess
from pathlib import Path

from diag_manifest import ECR_REPOSITORIES, REGION, package_record

# BUSINESS: 정상 3세대까지 중복 제거 없이 계산한 상한이다. 20 GiB × $0.10/GB × 1,500원 ≈ 3,221원/월.
MAX_STORAGE_BYTES = 20 * 1024**3


def aws(*args: str) -> dict:
    result = subprocess.run(
        ["aws", "ecr", *args, "--region", REGION, "--output", "json"],
        capture_output=True,
        text=True,
        check=True,
    )
    return json.loads(result.stdout)


def storage_bound(details: dict[str, list[dict]], selected: dict[str, dict]) -> int:
    """보존 이미지 전부와 이후 일반 3세대의 보수적 저장량을 계산합니다(레이어 공유 무시)."""
    total = 0
    for role, images in details.items():
        protected = {
            image["imageDigest"]: image["imageSizeInBytes"]
            for image in images
            if any(tag.startswith("measure-") for tag in image.get("imageTags", []))
        }
        candidate = selected[role]
        protected[candidate["imageDigest"]] = candidate["imageSizeInBytes"]
        total += sum(protected.values()) + 3 * max(i["imageSizeInBytes"] for i in images)
    return total


def preserve(image_tag: str, out: Path) -> dict:
    """기존 SHA 태그의 digest를 보호하고 manifest가 읽을 실제 패키지 기록을 씁니다."""
    if not re.fullmatch(r"[0-9a-f]{7,40}", image_tag):
        raise ValueError("image-tag는 커밋 SHA여야 한다")
    details = {
        role: aws("describe-images", "--repository-name", repo)["imageDetails"]
        for role, repo in ECR_REPOSITORIES.items()
    }
    selected = {}
    for role, images in details.items():
        selected[role] = next(i for i in images if image_tag in i.get("imageTags", []))
    bound = storage_bound(details, selected)
    print(f"보존 후 상한: {bound / 1024**3:.2f} GiB, ${bound / 1e9 * 0.10:.2f}/월")
    if bound > MAX_STORAGE_BYTES:
        raise ValueError("측정 이미지 보존이 20 GiB 예산 가드를 넘는다 — 태그를 붙이지 않았다")

    record = {"imageTag": image_tag, "images": {}}
    # NOTE: 태그 변경 전에 AI 이미지를 digest로 읽는다. 모델과 앱은 실행하지 않는다.
    repo = ECR_REPOSITORIES["ai"]
    uri = aws("describe-repositories", "--repository-names", repo)["repositories"][0][
        "repositoryUri"
    ]
    ref = f"{uri}@{selected['ai']['imageDigest']}"
    subprocess.run(["docker", "pull", ref], check=True, stdout=subprocess.DEVNULL)
    frozen = subprocess.run(
        [
            "docker",
            "run",
            "--rm",
            "--network",
            "none",
            "--entrypoint",
            "python",
            ref,
            "-m",
            "pip",
            "freeze",
            "--all",
        ],
        capture_output=True,
        text=True,
        check=True,
    ).stdout
    packages = package_record(frozen)
    for role, repo in ECR_REPOSITORIES.items():
        digest = selected[role]["imageDigest"]
        tag = "measure-" + digest.removeprefix("sha256:")
        # NOTE: 원래 SHA 태그를 재빌드해도 측정 태그는 digest마다 따로 남는다.
        existing = next((i for i in details[role] if tag in i.get("imageTags", [])), None)
        if existing and existing["imageDigest"] != digest:
            raise ValueError(f"보존 태그의 digest가 다르다: {role}")
        if not existing:
            image = aws(
                "batch-get-image", "--repository-name", repo, "--image-ids", f"imageDigest={digest}"
            )
            payload = image["images"][0]
            result = aws(
                "put-image",
                "--repository-name",
                repo,
                "--image-tag",
                tag,
                "--image-digest",
                digest,
                "--image-manifest",
                payload["imageManifest"],
                "--image-manifest-media-type",
                payload["imageManifestMediaType"],
            )
            if result["image"]["imageId"]["imageDigest"] != digest:
                raise ValueError(f"보존 태그 digest 불일치: {role}")
        record["images"][role] = {
            "repository": repo,
            "tag": image_tag,
            "digest": digest,
            "preservationTag": tag,
        }
    record["images"]["ai"]["packages"] = packages
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(record, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    return record


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--image-tag", required=True)
    parser.add_argument("--out", type=Path, default=Path("measurement-images.json"))
    args = parser.parse_args()
    preserve(args.image_tag, args.out)
