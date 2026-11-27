/**
 * 이 파일은 답변의 근거가 된 항목 하나를 나타내는 외부 응답 DTO입니다.
 *
 * <p>상위(호출자): recommendation.assembly의 RecommendationResponse
 * <p>하위(협력 모듈): ContentType · EventPeriod
 * <p>워크플로우 단계: 결과 수신 -> [항목 포장] -> HTTP 응답
 *
 * <p>NOTE: {@code description}은 검색된 청크 <b>원문 그대로</b>입니다. Spring이 요약하거나
 * 다듬으면 사용자가 본 항목과 LLM이 근거로 받은 항목이 갈려, "답변에 나온 이름이
 * {@code items}에 있는지 본다"는 {@code S-02}의 검증 방법이 성립하지 않습니다
 * (contracts/recommend-public-api.md 6절).
 *
 * <p>NOTE: 이미지 URL · 좌표 · 전화번호 같은 확장 필드는 지금 넣지 않습니다. 근거 판단에
 * 쓰이지 않으면서 응답 크기를 키우고, 그 크기가 K-3(평균 2초)에 걸립니다. 필요해지면
 * 내부 계약(contracts/recommend-api.md 6절)을 먼저 고치고 여기를 맞춥니다 (#55).
 */
package kr.ac.cbnu.frontier.recommendation.assembly;

public record RecommendationItem(
        String contentId,
        ContentType contentType,
        String title,
        String description,
        String address,
        EventPeriod eventPeriod) {}
