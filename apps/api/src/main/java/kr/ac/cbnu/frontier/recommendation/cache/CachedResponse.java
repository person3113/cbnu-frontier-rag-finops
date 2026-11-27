/**
 * 이 파일은 Redis에 저장되는 <b>응답 본문</b>의 값 스키마입니다.
 *
 * <p>상위(호출자): recommendation.cache의 ResponseBodyCache
 * <p>하위(협력 모듈): assembly의 RecommendationItem
 * <p>워크플로우 단계: 캐시 조회(히트) -&gt; [본문 역직렬화] -&gt; 응답 조립
 *
 * <p>BUSINESS: <b>{@code answer}와 {@code items}가 한 단위입니다.</b> 둘을 따로 캐시하면
 * 임계값 근처에서 다른 질문의 답변과 이 질문의 근거가 조합되고, 시연에서 한 번 나오면 RAG
 * 신뢰성 논지가 통째로 무너집니다 (ADR-006, contracts/embedding.md 6절).
 *
 * <p>NOTE: 필드는 계약(contracts/embedding.md 6절)이 적은 일곱 개 그대로입니다.
 * {@code outcome} · {@code degradedReason}은 <b>여기 없습니다</b> — 저장 대상이 {@code ANSWERED}
 * 하나라서입니다. 저하 응답은 저장되지 않고(ADR-007), {@code NO_EVIDENCE}도 저장하지 않습니다
 * (#141, contracts/cache-lookup.md 7절). 그래서 히트 경로가 결과를 {@code ANSWERED}로 조립하는
 * 것이 성립합니다.
 *
 * <p>NOTE: 쓰는 주체는 Python(#141)이고 읽는 주체는 여기(Java)입니다. 모르는 필드가 와도
 * 실패하지 않게 두는 이유가 그것입니다 — Spring Boot 기본값
 * ({@code FAIL_ON_UNKNOWN_PROPERTIES=false})을 그대로 씁니다.
 */
package kr.ac.cbnu.frontier.recommendation.cache;

import java.time.Instant;
import java.util.List;
import kr.ac.cbnu.frontier.recommendation.assembly.RecommendationItem;

public record CachedResponse(
        String answer,
        List<RecommendationItem> items,
        String model,
        String promptVersion,
        String cacheSchemaVersion,
        Instant createdAt,
        Instant expiresAt) {}
