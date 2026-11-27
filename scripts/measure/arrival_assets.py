"""고정 유입률 발생기의 공식 배포물과 체크섬을 준비합니다 (#485).

상위: 준비 실행자/발생기 배포. 하위: Vegeta 공식 GitHub 릴리스와 작업 디렉터리.
단계: 다운로드 -> archive SHA 검증 -> 명시한 실행 파일만 추출 -> binary SHA 기록.
전역 설치나 IAM 변경은 하지 않습니다.
"""

from __future__ import annotations

import argparse
import hashlib
import io
import json
import tarfile
import urllib.request
import zipfile
from pathlib import Path

VERSION = "12.13.0"
LINUX_BINARY_SHA = "c54d905541485153542dfcb850f9ab8ef801e7ab1a652d2cfc69cafdd4a5363f"
WINDOWS_BINARY_SHA = "947256b90632280a2d13edfc5eaf516a2bd67d74b127ff55e0acf0dcde50c686"
BASE = f"https://github.com/tsenart/vegeta/releases/download/v{VERSION}"


def digest(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def fetch(name: str) -> bytes:
    with urllib.request.urlopen(f"{BASE}/{name}", timeout=60) as response:
        return response.read()


def unpack(data: bytes, windows: bool) -> bytes:
    """경로를 풀지 않고 지정한 일반 파일 하나만 읽습니다."""
    if windows:
        with zipfile.ZipFile(io.BytesIO(data)) as archive:
            names = [n for n in archive.namelist() if Path(n).name == "vegeta.exe"]
            if len(names) != 1:
                raise ValueError("공식 archive에 고유 vegeta.exe가 없다")
            return archive.read(names[0])
    with tarfile.open(fileobj=io.BytesIO(data), mode="r:gz") as archive:
        members = [m for m in archive.getmembers() if m.isfile() and Path(m.name).name == "vegeta"]
        if len(members) != 1:
            raise ValueError("공식 archive에 고유 vegeta가 없다")
        return archive.extractfile(members[0]).read()


def prepare(destination: Path) -> dict:
    checksum_name = f"vegeta_{VERSION}_checksums.txt"
    checksum_bytes = fetch(checksum_name)
    checksums = {}
    for line in checksum_bytes.decode().splitlines():
        value, name = line.split(maxsplit=1)
        checksums[name.strip().lstrip("*")] = value
    record = {
        "version": VERSION,
        "checksumSource": f"{BASE}/{checksum_name}",
        "checksumFileSha256": digest(checksum_bytes),
        "binaries": {},
    }
    destination.mkdir(parents=True, exist_ok=True)
    for platform, suffix in (("linux", "tar.gz"), ("windows", "zip")):
        name = f"vegeta_{VERSION}_{platform}_amd64.{suffix}"
        data = fetch(name)
        if digest(data) != checksums.get(name):
            raise ValueError(f"공식 archive 체크섬 불일치: {name}")
        binary = unpack(data, platform == "windows")
        if digest(binary) != (WINDOWS_BINARY_SHA if platform == "windows" else LINUX_BINARY_SHA):
            raise ValueError("고정한 공식 실행 파일 SHA와 다르다")
        folder = destination / platform
        folder.mkdir(exist_ok=True)
        path = folder / ("vegeta.exe" if platform == "windows" else "vegeta")
        path.write_bytes(binary)
        path.chmod(0o755)
        record["binaries"][platform] = {
            "path": str(path),
            "sha256": digest(binary),
            "archiveSha256": digest(data),
            "source": f"{BASE}/{name}",
        }
    (destination / "assets.json").write_text(json.dumps(record, indent=2) + "\n", encoding="utf8")
    return record


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--destination", type=Path, default=Path("data/arrival/vegeta-12.13.0"))
    args = parser.parse_args()
    record = prepare(args.destination)
    print(json.dumps(record))


if __name__ == "__main__":
    main()
