# AI 서버(FastAPI) 이미지. compose는 build context로 이 파일을 참조만 한다
# (ARCHITECTURE.md 2절 — Dockerfile은 앱과 함께 바뀌므로 앱 옆에 둔다).
#
# 베이스를 slim으로 두는 이유는 기동 시간이다. 앱 인스턴스는 온디맨드라
# 회차마다 새로 뜨고(ADR-003), 이미지 크기가 그대로 기동 시간에 붙는다.

FROM python:3.12-slim

# PYTHONUNBUFFERED: 컨테이너 로그가 버퍼에 갇히면 기동 실패 원인을 못 본다.
ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

WORKDIR /app

# NOTE: batch/와 tests/는 넣지 않는다. 온라인 경로 이미지에 오프라인 적재 코드가 섞이면
#       ARCHITECTURE.md 7절의 상주 메모리 산정 대상이 흐려진다.
COPY pyproject.toml requirements.lock ./
COPY app ./app

# torch를 **CPU 전용 인덱스에서 먼저** 받는다. PyPI 기본 wheel은 리눅스에서 CUDA 런타임
# (nvidia-* 패키지 수 GB)을 딸려 오는데, 이 과제의 인스턴스는 전부 GPU가 없는 t3다
# (ADR-003). 그대로 두면 이미지가 몇 배로 불고 그건 온디맨드 기동 시간에 그대로 붙는다.
# 아래 `pip install .`이 sentence-transformers를 받을 때 이미 충족된 torch를 다시 받지 않는다.
RUN pip install --no-cache-dir --no-deps --index-url https://download.pytorch.org/whl/cpu "torch==2.14.0+cpu" \
    && pip install --no-cache-dir --no-deps -r requirements.lock \
    && pip install --no-cache-dir --no-deps --no-build-isolation . \
    && pip check

EXPOSE 8000

CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]
