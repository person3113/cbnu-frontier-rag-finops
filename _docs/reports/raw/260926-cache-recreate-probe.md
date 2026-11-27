# `semantic_cache` 무효화를 컬렉션 재생성으로 바꾼 뒤의 재현 — 원문 유실 0건 (#363)

- 날짜: 2026-09-26 (KST) · 기준 `spec-version`: `v0.24-wait-timeout-confirmed` · 사용자 동작 변화 없음(무효화 구현 방식)
- 근거: #360 [`260925-cache-index-probe.md`](260925-cache-index-probe.md) 2 · 3 · 6절
- 도구: [`cache_index_probe.py`](../../../scripts/measure/cache_index_probe.py) `--scenarios recreate` (이번에 더한 시나리오)
- 환경: 로컬 compose Chroma `chromadb/chroma:1.5.9`(`localhost:8001`) · 클라이언트 `chromadb` 1.5.9 ·
  임베딩 `dragonkue/multilingual-e5-small-ko-v2`(로컬)
- 원본: [`260926-c363-recreate-probe/`](260926-c363-recreate-probe/) — `probe-recreate.json` · `probe-tombstone-control.json`

---

## 1. 무엇을 쟀나

#360의 `tombstone`과 **같은 양을 같은 순서로 넣고**(원문 24 + `s0` 5,234건 = 5,258건), 비우는 방법만 바꿨다.

| 시나리오 | 비우는 방법 | 그 뒤 |
| --- | --- | --- |
| `recreate` | **`recreate_collection`** — 지금의 `invalidate_all()`이 부르는 함수 그대로(`delete_collection` → `get_or_create_collection`, `cosine`) | 원문 24 → `s50` 순서 300건을 한 건씩 넣으며 변형 15종 조회 + 동시 조회 스레드 4개 |
| `tombstone` (대조군) | #363 이전 방식 — `get` → 1,000개씩 `delete(ids=...)` | 같음 |

판정은 #360과 같다 — **변형의 top-1 거리가 자기 원문까지 거리보다 크면 인덱스가 원문을 놓친 것**이다.
대조군은 **같은 서버 · 같은 날에 결함이 여전히 재현되는지** 확인하려고 1회 돌렸다. 재현되지 않으면 `recreate`의 0건은 근거가 되지 못한다.

## 2. 결과

| 시나리오 | 회 | 앞서 지운 수 | 조회 수 | 원문보다 먼 top-1 | 처음 난 삽입 | 최종 엔트리 |
| --- | --- | --- | --- | --- | --- | --- |
| `recreate` | 1 · 2 · 3 | 5,258 | 23,910 · 23,947 · 23,938 | **0 · 0 · 0** | — | 324 |
| `tombstone` (대조군) | 1 | 5,258 | 23,925 | **1,339** | **76번째** (엔트리 100) | 324 |

- **`recreate`는 엔트리 100을 지나 324개까지 한 번도 원문을 놓치지 않았다.** 3회 · 동시 조회 포함 7만여 건이다.
  #360의 `fresh`(빈 컬렉션)와 같은 결과다 — 재생성한 컬렉션은 삭제 이력이 없는 빈 컬렉션과 구분되지 않는다.
- **대조군은 여전히 깨졌다** — 76번째 삽입(엔트리 100)부터 `i01` 변형 2종(`청주 관광지 추천` · `청주에서 가볼만한곳`)이 원문을 놓쳤고
  300번째까지 돌아오지 않았다. #360 `tombstone` 3회(1,337 · 1,338 · 1,336건, 76번째, `i01` 2종)와 같은 모양이다.
  **같은 서버에서 결함은 그대로 있고, 비우는 방법만 바꾼 쪽이 0건이다.**

## 3. 온라인 경로의 한 번 실패 — 서버로 확인

재생성하면 컬렉션 id가 바뀐다. AI 프로세스의 `CollectionHandle`은 옛 id를 들고 있으므로, **옛 id가 조용히 성공하면**
핸들이 버려지지 않고 지워진 컬렉션에 계속 쓰게 된다. 그래서 대역이 아니라 서버로 봤다(`tests/test_store_server.py`, `RUN_CHROMA=1`).

| 옛 컬렉션 객체로 한 호출 | chromadb 1.5.9 응답 |
| --- | --- |
| `query` (L1 조회) | `NotFoundError: Collection [<옛 id>] does not exist.` |
| `upsert` (miss 경로 저장) | 같음 |
| `count` (상한 축출 확인) | 같음 |

셋 다 실패하므로 조회 · 저장 · 축출 어느 경로든 **첫 호출 한 건에서 핸들이 버려지고 다음 호출이 새 컬렉션을 연다.**
그 한 건은 조회면 fail-open miss, 저장이면 엔트리 하나가 안 심긴다 — 무효화 직후라 비어 있는 캐시와 결과가 같다.

## 4. 남은 것

- **상한 축출(한 번에 1,000건 `delete`) · `rag_documents` `prune_stale`은 여전히 id 삭제다.** 이 Issue의 범위 밖이고,
  노출 크기부터 재는 일은 #364다.
- 재생성은 `delete_collection`과 `get_or_create_collection` 사이에 컬렉션이 없는 순간이 있다. 그 사이에 AI 프로세스가 핸들을
  다시 열면 `get_or_create`가 같은 설정(`cosine`)으로 먼저 만들 뿐이고, 무효화 쪽 `get_or_create`는 그것을 그대로 받는다 —
  컬렉션을 만드는 코드가 `app/store/chroma.py` 하나라 설정이 갈릴 수 없다.

## 5. 비용

로컬만 · **0원.**
