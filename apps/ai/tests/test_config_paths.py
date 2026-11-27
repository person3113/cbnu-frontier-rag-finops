"""
이 모듈은 Config 레이어의 저장소 루트 탐색이 **실행 위치의 경로 깊이와 무관하게**
끝나는지 확인하는 테스트입니다.

대상: app.config._find_repo_root · Settings.tour_api_output_path · culture_api_output_path
워크플로우 단계: 컨테이너 기동 -> [설정 로드] -> 라우터 등록 -> 요청 처리

NOTE: 이 파일이 있는 이유는 #111입니다. 호스트(`apps/ai/app/config.py`, 4단계)에서만
      돌리면 통과하고 컨테이너(`/app/app/config.py`, 2단계)에서만 `IndexError`로 죽는
      버그였습니다. 호스트 pytest는 컨테이너 깊이를 밟지 않으므로, 그 깊이를 임시
      디렉터리로 재현해 여기서 고정합니다.
"""

from pathlib import Path

from app.config import Settings, _find_repo_root


def test_finds_repo_root_by_marker(tmp_path: Path) -> None:
    """표식(`.git`)이 있으면 몇 단계 위든 그 디렉터리를 루트로 본다."""
    repo_root = tmp_path / "repo"
    (repo_root / ".git").mkdir(parents=True)
    module_file = repo_root / "apps" / "ai" / "app" / "config.py"
    module_file.parent.mkdir(parents=True)

    assert _find_repo_root(module_file) == repo_root


def test_container_depth_does_not_raise(tmp_path: Path) -> None:
    """컨테이너 배치(`<WORKDIR>/app/config.py`)에서도 경로 계산이 죽지 않는다.

    Dockerfile이 `COPY app ./app`으로 두 단계만 만들기 때문에, 깊이를 상수로 박으면
    여기서 `IndexError`가 난다 (#111). 표식이 없는 것도 컨테이너와 같은 조건이다.
    """
    workdir = tmp_path / "app"
    module_file = workdir / "app" / "config.py"
    module_file.parent.mkdir(parents=True)

    assert _find_repo_root(module_file) == workdir


def test_output_paths_are_absolute() -> None:
    """수집 출력 경로는 실행 위치와 무관하게 절대 경로로 풀린다."""
    settings = Settings(_env_file=None)

    assert settings.tour_api_output_path.is_absolute()
    assert settings.culture_api_output_path.is_absolute()
    assert settings.tour_api_output_path != settings.culture_api_output_path
