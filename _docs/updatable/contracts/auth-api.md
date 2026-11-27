# 인증 API 계약 — `POST /api/auth/signup` · `POST /api/auth/login` · `GET /api/auth/me`

- 근거: [ADR-008](../../decisions/ADR-008-minimal-auth-scope.md)(최소 인증 범위 · 추천 경로는 인증 밖) ·
  [ADR-018](../../decisions/ADR-018-rdb-for-member-domain.md)(회원 영속화)
- 기준 `spec-version`: `v0.13-culture-event-source`
- 명세: `SPEC.md` "회원 인증 — 최소 범위" 절 · `S-06`(경계 조건으로서)
- 구현: #106(엔티티·영속화) · **#107(가입 · 로그인 · JWT · 필터체인)**

> **이 계약의 요점은 무엇을 지키느냐가 아니라 어디를 안 지나가느냐다.**
> 인증은 이수계획서 5~8주차 "회원 도메인" 문구를 이행하는 산출물이고, 이 과제의 평가 지표
> (`K-1`~`K-7`)에는 **어디에도 기여하지 않는다.** 그래서 이 문서가 고정해야 할 가장 중요한 것은
> 요청·응답 스키마가 아니라 **필터체인의 적용 범위**다 (4절).

---

## 1. 경계 — 이 계약이 덮는 자리

```
사용자 → Nginx → Spring  POST /api/auth/signup      ← 여기
                         POST /api/auth/login       ← 여기
                         GET  /api/auth/me          ← 여기
                            └ PostgreSQL users (ADR-018)

         (같은 서버, 다른 경로)
         Nginx → Spring  POST /api/v1/recommendations  ← 필터체인 밖. recommend-public-api.md
```

| 무엇 | 어디 |
| --- | --- |
| **인증 경로 스키마** | **이 문서** |
| 추천 경로 스키마 | [`recommend-public-api.md`](recommend-public-api.md) |
| `users` 표 정의 | `apps/api/src/main/resources/db/migration/V1__create_users_table.sql` |

- **부하 시나리오는 이 경로들을 호출하지 않는다.** 로그인 단계도, 사전 발급 토큰도 없다.
- **이 경로의 성능은 측정하지 않는다.** BCrypt는 의도적으로 느리고 DB를 지나간다.
  `K-1`~`K-3`·`K-7` 어디에도 이 경로의 수치를 넣지 않는다.

## 2. 엔드포인트

| 메서드 · 경로 | 인증 | 성공 | 용도 |
| --- | --- | --- | --- |
| `POST /api/auth/signup` | 불필요 | `201` | 가입 |
| `POST /api/auth/login` | 불필요 | `200` | 토큰 발급 |
| `GET /api/auth/me` | **필요** | `200` | 토큰이 실제로 검증되는지 확인 |

**경로에 `/v1`이 없다.** 버전을 붙인 것은 외부 공개 계약인 추천 API 쪽이고
([`recommend-public-api.md`](recommend-public-api.md) 1절), 인증 경로는 ADR-008이 적어 둔
`/api/auth/**` 표기를 그대로 쓴다. 이 경로는 클라이언트와 버전 협상을 할 대상이 아니라
시연과 계획서 이행을 위한 산출물이다.

### `GET /api/auth/me`는 마이페이지가 아니다

`SPEC.md`의 "안 만드는 것"에 마이페이지가 있다. 이 엔드포인트는 그것이 아니다.
**토큰이 가리키는 이메일 하나만** 돌려주고, 프로필·설정·**사용자별 추천 이력**을 싣지 않는다.
존재 이유는 하나다 — 필터체인이 `/api/auth/**`에만 걸려 있고 토큰 검증이 실제로 돈다는 사실을
테스트가 HTTP로 확인할 대상이 필요하기 때문이다.

**여기에 필드가 붙기 시작하면 `S-06`이 위험해진다.** 확장 경로는 #61에 있다.

## 3. 요청

### `POST /api/auth/signup`

```json
{ "email": "member@example.com", "password": "password-1234" }
```

| 필드 | 타입 | 제약 | 왜 |
| --- | --- | --- | --- |
| `email` | string | 필수 · 이메일 형식 · 255자 이하 | `users.email` 컬럼 길이와 같다. 넘치면 DB가 아니라 경계에서 걸러야 `400`이 나온다 |
| `password` | string | 필수 · 8자 이상 **72바이트 이하** | 상한은 BCrypt 제약이다. BCrypt는 72바이트를 넘는 입력을 잘라서 해싱하므로, 막지 않으면 73번째 글자부터는 무엇을 넣어도 같은 비밀번호가 된다 |

### `POST /api/auth/login`

```json
{ "email": "member@example.com", "password": "password-1234" }
```

**형식·길이 제약을 걸지 않는다.** 값이 비었는지만 본다. 여기서 형식으로 `400`을 내면
"이 형식은 가입될 수 없다"는 정보가 로그인 응답으로 새어 나간다.

### `GET /api/auth/me`

```
Authorization: Bearer <accessToken>
```

## 4. 필터체인의 적용 범위 ★

**`SecurityFilterChain`은 `securityMatcher("/api/auth/**")`로 걸린다. 그 밖의 경로에는 체인이 없다.**

| 경로 | 보안 필터 |
| --- | --- |
| `/api/auth/**` | 있다 |
| `/api/v1/recommendations` | **없다** |
| `/actuator/**` | **없다** |

- `permitAll`은 "필터를 안 지나간다"는 뜻이 아니다. 체인을 **통과시키는 결정**이라, 추천 경로를
  `permitAll`로 두면 VUser 1,000명의 요청이 전부 인증 필터·세션·CSRF 처리를 밟는다 —
  측정 대상이 아닌 코드가 측정 경로에 들어가 있는 상태다 ([`../ARCHITECTURE.md`](../ARCHITECTURE.md) 1절).
- 어느 체인에도 걸리지 않는 요청에 대해 `FilterChainProxy`는 보안 필터를 **하나도 실행하지 않고**
  다음 서블릿 필터로 넘긴다. 매칭되는 체인이 없을 때 필터 목록은 `null`이다.
- **이 조건은 설정이 아니라 테스트가 지킨다.** `apps/api/src/test/java/kr/ac/cbnu/frontier/config/AuthBoundaryTest.java`가
  `FilterChainProxy`에게 실제 필터 목록을 물어보고, 추천 응답이 **토큰이 있든 없든 위조됐든 같은지**까지 본다.
- 토큰이 실려 와도 추천 입력으로 쓰지 않는다 (`S-06`). 추천 요청 DTO에 사용자 식별자 필드가
  없는 것이 그 조건의 코드 쪽 표현이다 ([`recommend-public-api.md`](recommend-public-api.md) 3절).

## 5. 토큰

| 항목 | 값 | 왜 이 값인가 |
| --- | --- | --- |
| 알고리즘 | **HS256** (대칭키) | 발급자와 검증자가 같은 프로세스 하나다. 비대칭은 둘이 갈릴 때 의미가 있다 |
| 클레임 | `sub`(이메일) · `iat` · `exp` | 역할·권한을 넣지 않는다. RBAC은 만들지 않는다 (ADR-008) |
| 만료 | **1시간** (`app.auth.jwt.expiry: PT1H`) | 리프레시 토큰이 없으므로 만료는 곧 재로그인이다. 더 짧으면 #41 시연 중에 만료되고, 더 길면 유출 시 유효 창이 길어진다. **측정 대상이 아니라 이 값은 어떤 지표에도 영향을 주지 않는다** |
| 서명 키 | `JWT_SECRET` 환경변수 | 코드·저장소에 두지 않는다. 32바이트 미만이면 **기동을 막는다** |

**서버가 들고 있는 상태가 없다.** 리프레시 토큰 회전·블랙리스트·세션 저장소를 만들지 않는다.
따라서 **발급된 토큰은 만료 전에 취소할 수 없다.** 취소가 필요하면 `JWT_SECRET`을 바꾸고 재기동하면
전부 무효가 된다 — 이 범위에서는 그것으로 충분하다.

## 6. 응답

### 성공

| 대상 | 상태 | 본문 |
| --- | --- | --- |
| 가입 | `201` | `{ "email": "member@example.com" }` |
| 로그인 | `200` | `{ "accessToken": "eyJ...", "tokenType": "Bearer", "expiresInSeconds": 3600 }` |
| 토큰 확인 | `200` | `{ "email": "member@example.com" }` |

### 실패

```json
{ "error": { "code": "INVALID_CREDENTIALS", "message": "email or password is not correct" } }
```

| 상태 | `code` | 언제 |
| --- | --- | --- |
| `400` | `INVALID_REQUEST` | 이메일 형식 · 비밀번호 길이 · 빈 값 |
| `401` | `INVALID_CREDENTIALS` | 로그인 실패 |
| `401` | (본문 없음) | 토큰이 없거나 서명이 틀렸거나 만료됐을 때 — Spring Security가 낸다 |
| `409` | `EMAIL_ALREADY_USED` | 이미 가입된 이메일 |

- **없는 이메일과 틀린 비밀번호를 구분하지 않는다.** 구분하면 이 API가 "이 이메일이 가입돼 있는지"
  확인해 주는 도구가 된다. 두 경우 모두 같은 `401` · 같은 `code` · 같은 문구다.
- **오류 본문에 상관 ID가 없다.** 추천 경로는 사용자가 신고한 실패를 서버 로그에서 찾아야 하지만
  ([`recommend-public-api.md`](recommend-public-api.md) 9절), 인증 실패는 원인이 요청 자체에 있고
  측정·리포트 대상도 아니다.
- **추천 경로의 오류 본문과 모양이 닮은 것은 우연이다.** 두 계약은 따로 바뀐다.
  코드에서도 `auth`는 `recommendation`의 오류 DTO를 재사용하지 않는다 — 재사용하면
  ADR-008이 그은 패키지 경계가 깨진다.

## 7. 이 계약이 덮지 않는 것

`SPEC.md` "안 만드는 것" 그대로다. **없어서 못 적은 게 아니라 안 만들기로 한 것이다.**

- 역할·권한(RBAC) · 소셜 로그인 · 비밀번호 재발급 · 이메일 인증 · 마이페이지
- **사용자별 추천 이력.** 이력이 추천 입력이 되면 캐시 키에 사용자 식별자가 들어가고
  `K-5` 절감의 1계층이 무력해진다. 확장 경로는 #61에 있다
- 리프레시 토큰 회전 · 블랙리스트 · 세션 저장소 · 로그아웃 엔드포인트
