/**
 * 이 파일은 {@code POST /internal/cache/lookup}의 <b>응답 본문</b>입니다
 * (contracts/cache-lookup.md 4절).
 *
 * <p>상위(호출자): CacheLookupClient
 * <p>하위(협력 모듈): 없음 (값만 보유)
 * <p>워크플로우 단계: cache/lookup 호출 -&gt; [판정 역직렬화] -&gt; 히트면 본문 조회 · 미스면 큐 발행
 *
 * <p>BUSINESS: <b>응답 본문이 여기 실려 오지 않습니다.</b> {@code responseKey}까지이고 본문은
 * Spring이 Redis에서 일관된 해싱으로 가져옵니다 — 실어 보내면 이수계획서 산출물인 클라이언트
 * 사이드 해싱이 경로에서 사라집니다 (ADR-012 결정 2번, 계약 4절).
 *
 * <p>NOTE: {@code cacheResult}가 enum이 아니라 문자열입니다. 계약이 고정한 값은
 * {@code l0-hit} · {@code l1-hit} · {@code miss} 셋이지만, <b>모르는 값이 오면 실패가 아니라
 * 미스여야</b> 합니다(fail-open) — enum으로 두면 역직렬화가 깨져 그 요청이 예외 경로로 갑니다.
 * 판정은 {@link #hitKey()} 한 곳에서 합니다.
 *
 * <p>NOTE: 측정 필드는 쓰지 않아도 받습니다. {@code cosineDistance}는 미스여도 실려 오고
 * (코사인 거리 임계값 {@code 0.15}를 확정한 근거다 — #32), {@code lookupTimedOut}은 히트율
 * 하락이 질의 분포 탓인지 포화 탓인지를 가르는 값입니다 (계약 4·5절). 로그로 흘리는 자리는
 * CacheLookupClient입니다.
 *
 * <p>NOTE: 없는 값은 필드를 빼지 않고 {@code null}로 실려 옵니다. 그래서 박싱 타입입니다 —
 * {@code int}로 두면 누락과 {@code 0}이 구분되지 않습니다 (계약 4절).
 */
package kr.ac.cbnu.frontier.recommendation.cache;

public record CacheLookupResponse(
        String correlationId,
        String cacheResult,
        String responseKey,
        Integer embeddingLatencyMs,
        Integer lookupLatencyMs,
        Double cosineDistance,
        boolean lookupTimedOut) {

    /** 계약 4절이 고정한 판정 값입니다. 메트릭 태그로도 그대로 나갑니다. */
    public static final String L0_HIT = "l0-hit";

    public static final String L1_HIT = "l1-hit";
    public static final String MISS = "miss";

    /**
     * 호출자 쪽 타임아웃·실패를 <b>미스로 흡수한</b> 판정을 만듭니다 (계약 5절).
     *
     * <p><b>호출자의 HTTP 타임아웃이 먼저 끊기면 응답 본문이 없습니다.</b> 그 경우
     * {@code lookupTimedOut}을 호출자가 직접 기록한다고 계약이 정했고, 이 팩터리가 그 자리입니다.
     *
     * @param timedOut 끊긴 것이 타임아웃이면 {@code true}. 연결 실패 · {@code 5xx}는 {@code false}
     */
    public static CacheLookupResponse absorbedAsMiss(String correlationId, boolean timedOut) {
        return new CacheLookupResponse(correlationId, MISS, null, null, null, null, timedOut);
    }

    /**
     * 히트로 내보낼 수 있는 응답 키를 돌려줍니다. 미스이거나 키가 없으면 비어 있습니다.
     *
     * <p>BUSINESS: <b>판정 문자열과 키의 존재를 둘 다 봅니다.</b> 계약이 "히트면 non-null,
     * 미스면 {@code null}"로 정해 두었지만, 둘이 어긋난 응답이 왔을 때 큐로 보내는 편이
     * {@code NullPointerException}으로 요청을 죽이는 것보다 낫습니다 — 캐시는 비용 절감
     * 수단이지 가용성 경로가 아닙니다 (ADR-012 결정 5번).
     */
    public String hitKey() {
        boolean hit = L0_HIT.equals(cacheResult) || L1_HIT.equals(cacheResult);
        if (!hit || responseKey == null || responseKey.isBlank()) {
            return null;
        }
        return responseKey;
    }

    /**
     * 메트릭 태그로 쓸 판정 값입니다. <b>계약에 없는 값은 {@code miss}로 접습니다</b> — 접지
     * 않으면 AI 서버가 오타 하나를 낸 날 태그 카디널리티가 열립니다.
     */
    public String resultTag() {
        if (L0_HIT.equals(cacheResult) || L1_HIT.equals(cacheResult)) {
            return cacheResult;
        }
        return MISS;
    }
}
