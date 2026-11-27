/**
 * 이 파일은 <b>추천 경로가 인증 필터체인 밖에 있다는 사실</b>을 고정하는 경계 테스트입니다.
 *
 * <p>상위(호출자): ./gradlew check (CONVENTIONS.md 6절의 백엔드 검증 명령)
 * <p>하위(협력 모듈): SecurityConfig · FilterChainProxy · RecommendationController
 * <p>워크플로우 단계: [필터 적용 범위 검증 · 응답 동일성 검증] -&gt; 부하 측정(#35)
 *
 * <p>BUSINESS: 이 테스트가 깨지면 <b>K-1~K-3이 무엇을 잰 값인지 설명할 수 없게 됩니다.</b>
 * VUser 1,000명의 추천 요청이 인증 필터·세션·CSRF 처리를 밟기 시작하고, 측정 대상이 아닌
 * 코드가 측정 경로에 들어갑니다 (ARCHITECTURE.md 1절, ADR-008).
 *
 * <p>NOTE: 설정 파일을 읽어서가 아니라 {@code FilterChainProxy}에게 <b>실제 필터 목록</b>을
 * 물어봅니다. Issue #107이 적어 둔 "설정만 보고 판단하지 말라"가 이 방식의 이유입니다 —
 * {@code securityMatcher}를 넣어 두고도 다른 체인이 하나 더 생기면 설정은 그대로인 채 조건만
 * 깨집니다.
 *
 * <p>NOTE: 패키지 의존성 자체(auth ↔ recommendation)는 #110의 {@code ArchitectureBoundaryTest}가
 * ArchUnit으로 막습니다. 여기서 보는 것은 <b>런타임에 실제로 어떤 필터가 도는가</b>입니다.
 */
package kr.ac.cbnu.frontier.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.nio.charset.StandardCharsets;
import kr.ac.cbnu.frontier.auth.JwtTokenService;
import kr.ac.cbnu.frontier.support.PostgresTestContainer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.context.annotation.Import;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.security.web.FilterChainProxy;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;

@SpringBootTest
@AutoConfigureMockMvc
@Import(PostgresTestContainer.class)
class AuthBoundaryTest {

    private static final String RECOMMENDATION_PATH = "/api/v1/recommendations";
    private static final String BODY = "{\"query\": \"가족이랑 주말에 갈 만한 대전 실내 여행지\"}";

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private FilterChainProxy springSecurityFilterChain;

    @Autowired
    private JwtTokenService jwtTokenService;

    @Test
    void appliesNoSecurityFilterToTheMeasuredPath() {
        // NOTE: 매칭되는 체인이 하나도 없으면 FilterChainProxy는 빈 목록이 아니라 null을 준다.
        //       둘 다 "이 경로에서 도는 보안 필터가 없다"는 같은 뜻이라 함께 허용한다.
        assertThat(springSecurityFilterChain.getFilters(RECOMMENDATION_PATH))
                .as("추천 경로에는 어떤 보안 필터도 걸리지 않아야 한다")
                .isNullOrEmpty();
        assertThat(springSecurityFilterChain.getFilters("/actuator/health"))
                .as("측정 지점 노출 경로도 같은 이유로 체인 밖이다")
                .isNullOrEmpty();
    }

    @Test
    void appliesTheSecurityFilterChainToTheAuthPathOnly() {
        assertThat(springSecurityFilterChain.getFilters("/api/auth/login"))
                .as("인증 경로에만 체인이 걸린다")
                .isNotEmpty();
    }

    @Test
    void answersTheRecommendationWithoutAnyToken() throws Exception {
        mockMvc.perform(recommend(null)).andExpect(status().isOk());
    }

    @Test
    void answersTheSameBodyWhetherATokenIsAttachedOrNot() throws Exception {
        String valid = "Bearer " + jwtTokenService.issue("member@example.com");

        String anonymous = bodyOf(null);
        String withValidToken = bodyOf(valid);
        // 위조 토큰까지 같은 응답이어야 "체인 밖"이 참이다. 검증이 돌고 있다면 여기서 401이 난다.
        String withGarbageToken = bodyOf("Bearer not-a-token");

        assertThat(withValidToken).isEqualTo(anonymous);
        assertThat(withGarbageToken).isEqualTo(anonymous);
    }

    private String bodyOf(String authorization) throws Exception {
        return mockMvc.perform(recommend(authorization))
                .andExpect(status().isOk())
                .andReturn()
                .getResponse()
                .getContentAsString();
    }

    private static MockHttpServletRequestBuilder recommend(String authorization) {
        MockHttpServletRequestBuilder request = post(RECOMMENDATION_PATH)
                .contentType(MediaType.APPLICATION_JSON)
                .content(BODY.getBytes(StandardCharsets.UTF_8));
        return authorization == null ? request : request.header(HttpHeaders.AUTHORIZATION, authorization);
    }
}
