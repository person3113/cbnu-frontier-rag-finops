/**
 * 이 파일은 문화행사 항목의 기간을 나타내는 외부 응답 DTO입니다.
 *
 * <p>상위(호출자): recommendation.assembly의 RecommendationItem
 * <p>하위(협력 모듈): 없음
 * <p>워크플로우 단계: 결과 수신 -> [항목 포장] -> HTTP 응답
 *
 * <p>NOTE: 날짜를 {@code LocalDate}가 아니라 문자열로 두는 이유는 계약이 표기 형식
 * ({@code YYYY-MM-DD})까지 고정하고 있어서입니다 — 타입으로 두면 직렬화 설정이 계약을
 * 바꿀 수 있습니다 (contracts/recommend-public-api.md 6절).
 */
package kr.ac.cbnu.frontier.recommendation.assembly;

public record EventPeriod(String startDate, String endDate) {}
