-- 이 파일은 회원 도메인의 최초 스키마를 만드는 Flyway 마이그레이션입니다.
--
-- 상위(호출자): Spring Boot 기동 시 Flyway (application.yml: spring.flyway)
-- 하위(협력 모듈): kr.ac.cbnu.frontier.auth.User 가 이 표를 매핑한다
-- 워크플로우 단계: [스키마 생성] -> Hibernate ddl-auto=validate 검사 -> 앱 기동
--
-- 온디맨드 배포(ADR-003)에서 인스턴스는 매번 새로 뜬다. 그때마다 같은 스키마가 나와야 하므로
-- 스키마를 만드는 자리는 여기 하나다 (ADR-018).
-- 한 번 적용된 마이그레이션은 고치지 않는다. 바꿀 게 생기면 V2를 추가한다.

-- NOTE: 표 이름이 users 인 것은 user 가 PostgreSQL 예약어라 인용부호 없이는 못 쓰기 때문이다.
create table users (
    id            bigserial    primary key,
    email         varchar(255) not null,
    -- BUSINESS: BCrypt 해시만 들어간다. 평문·가역 암호화를 쓰지 않는다(#106).
    --           BCrypt 출력은 알고리즘·비용·솔트를 포함해 항상 60자다.
    password_hash varchar(60)  not null,
    created_at    timestamptz  not null default now()
);

-- 로그인은 이메일로 회원을 찾는다. 유일성 제약이 그 조회의 인덱스를 겸한다 —
-- 애플리케이션의 중복 검사만으로는 동시 가입 두 건을 막지 못하므로 DB에도 건다.
create unique index ux_users_email on users (email);
