# `generated/` — 코드에서 자동으로 떨어지는 산출물

**사람이 손으로 고치지 않는다.** 여기 있는 파일의 원본은 코드이고, 이 폴더는 그 결과물을
저장소에 남겨 두는 자리다.

| 파일 | 무엇 | 생성기 | 사람이 쓰는 원본 계약 |
| --- | --- | --- | --- |
| [`openapi.json`](openapi.json) | 메인 서버의 대외 API 명세 (OpenAPI) | `apps/api` springdoc + `config/OpenApiConfig` | [`../contracts/recommend-public-api.md`](../contracts/recommend-public-api.md) · [`../contracts/auth-api.md`](../contracts/auth-api.md) |

---

## 왜 `updatable/` 안인가

`_docs/README.md`의 폴더 기준은 한 줄이다 — **"코드가 바뀌면 같이 바꿔야 하나?"** 이 파일은
코드가 바뀌면 반드시 같이 바뀌어야 하므로 `updatable/`이 맞다.

다만 옆의 `contracts/`와는 성격이 반대다.

| | `contracts/` | `generated/` |
| --- | --- | --- |
| 누가 쓰나 | 사람 | 코드 |
| 언제 쓰나 | 구현 **전** | 구현 **후** |
| 어긋나면 | — | **계약을 먼저 고치고 구현을 맞춘다** |

`reports/`에 두지 않은 이유는 그쪽이 "작성 후 고정"이기 때문이다. 매번 다시 뜨는 파일은
그 규칙과 맞지 않는다.

---

## 왜 저장소에 두나

배포가 **온디맨드**라([ADR-003](../../decisions/ADR-003-on-demand-deployment.md)) 제출·평가
시점에 서버가 떠 있지 않을 수 있다. 산출물의 근거를 "떠 있는 서버"에 두면, 그때 보여 줄 것이
없다. 이수계획서 5~8주차가 약속한 "Swagger(OpenAPI) 명세 자동 생성"의 증빙이 이 파일이다.

---

## 어떻게 갱신하나

```bash
cd apps/api && ./gradlew check      # Docker 필요 (Testcontainers)
```

**손으로 복사하는 절차가 아니다.** `OpenApiSnapshotTest`가 앱을 띄워 `/v3/api-docs`를 받아
이 파일에 쓴다. 검증 명령([`../CONVENTIONS.md`](../CONVENTIONS.md) 6절)에 붙어 있으므로,
PR 전 검증을 돌리면 자동으로 최신이 된다.

> `./gradlew check` 뒤에 이 파일이 변했다면, 그건 **문서가 낡아 있었다**는 뜻이다.
> 같은 PR에 담아 커밋한다.

같은 테스트가 내용까지 본다 — 두 API가 다 나오는가, 추천 API에 인증 요구사항이 없는가,
오류 코드 어휘가 계약과 같은가. 스냅샷만 뜨고 내용을 안 보면 빈 문서도 통과하기 때문이다.

---

## 운영 환경에서는 꺼져 있다

`/swagger-ui`와 `/v3/api-docs`는 **`prod` 프로파일에서 꺼진다**
(`apps/api/src/main/resources/application-prod.yml`). 근거는 그 파일에 적혀 있다 — 요약하면
셋이다.

1. 제출·평가에 필요한 것은 이미 이 파일이다. 문서 때문에 서버를 켜 둘 이유가 없다.
2. 문서 경로는 `SecurityFilterChain` 밖이라 인증 없이 열린다
   ([ADR-008](../../decisions/ADR-008-minimal-auth-scope.md)).
3. Spring 몫 메모리 예산이 2.0 GiB다 ([`../ARCHITECTURE.md`](../ARCHITECTURE.md) 7절).

로컬과 시연(#41)에서는 켜져 있다. compose의 `SPRING_PROFILES_ACTIVE` 기본값이 `local`이다.
