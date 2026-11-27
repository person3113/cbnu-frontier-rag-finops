/**
 * 이 파일은 가입 · 로그인 · 토큰 검증의 HTTP 계약을 고정하는 인증 API 테스트입니다.
 *
 * <p>상위(호출자): ./gradlew check (CONVENTIONS.md 6절의 백엔드 검증 명령)
 * <p>하위(협력 모듈): AuthController · AuthService · JwtAuthenticationFilter · SecurityConfig
 * <p>워크플로우 단계: [가입 -&gt; 로그인 -&gt; 토큰으로 재확인] 전 구간 검증
 *
 * <p>NOTE: 실패 경로가 성공 경로보다 많은 것이 의도입니다. 인증에서 중요한 것은 통과시키는
 * 능력이 아니라 <b>막아야 할 것을 막는가</b>이고, 그건 성공 경로만 봐서는 확인되지 않습니다.
 *
 * <p>NOTE: 테스트마다 이메일을 다르게 씁니다. 컨텍스트가 캐시되면 같은 컨테이너·같은 DB를
 * 이어 쓰기 때문에, 이메일을 공유하면 실행 순서에 따라 결과가 달라집니다.
 */
package kr.ac.cbnu.frontier.auth;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.jayway.jsonpath.JsonPath;
import java.nio.charset.StandardCharsets;
import kr.ac.cbnu.frontier.support.PostgresTestContainer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.context.annotation.Import;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;

@SpringBootTest
@AutoConfigureMockMvc
@Import(PostgresTestContainer.class)
class AuthApiTest {

    private static final String SIGNUP = "/api/auth/signup";
    private static final String LOGIN = "/api/auth/login";
    private static final String ME = "/api/auth/me";
    private static final String PASSWORD = "password-1234";

    @Autowired
    private MockMvc mockMvc;

    @Test
    void signsUpAndThenLogsInAndThenIdentifiesItselfWithTheToken() throws Exception {
        String email = "flow@example.com";
        signUp(email)
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.email").value(email));

        String token = logIn(email);

        mockMvc.perform(get(ME).header(HttpHeaders.AUTHORIZATION, "Bearer " + token))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.email").value(email));
    }

    @Test
    void answersLoginWithATokenThatSaysHowLongItLives() throws Exception {
        String email = "expiry@example.com";
        signUp(email).andExpect(status().isCreated());

        mockMvc.perform(login(email, PASSWORD))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.accessToken").isNotEmpty())
                .andExpect(jsonPath("$.tokenType").value("Bearer"))
                .andExpect(jsonPath("$.expiresInSeconds").value(3600));
    }

    @Test
    void rejectsASecondSignupWithTheSameEmail() throws Exception {
        String email = "dup@example.com";
        signUp(email).andExpect(status().isCreated());

        signUp(email)
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.error.code").value("EMAIL_ALREADY_USED"));
    }

    @Test
    void rejectsASignupThatIsNotAnEmail() throws Exception {
        mockMvc.perform(json(SIGNUP, "{\"email\": \"not-an-email\", \"password\": \"" + PASSWORD + "\"}"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.error.code").value("INVALID_REQUEST"));
    }

    @Test
    void rejectsASignupWithATooShortPassword() throws Exception {
        mockMvc.perform(json(SIGNUP, "{\"email\": \"short@example.com\", \"password\": \"1234\"}"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.error.code").value("INVALID_REQUEST"));
    }

    @Test
    void answersTheSame401ForAWrongPasswordAndForAnUnknownEmail() throws Exception {
        String email = "wrong@example.com";
        signUp(email).andExpect(status().isCreated());

        // 두 실패가 같은 코드로 나가야 이 API가 "가입 여부 조회 도구"가 되지 않는다.
        mockMvc.perform(login(email, "another-password"))
                .andExpect(status().isUnauthorized())
                .andExpect(jsonPath("$.error.code").value("INVALID_CREDENTIALS"));
        mockMvc.perform(login("absent@example.com", PASSWORD))
                .andExpect(status().isUnauthorized())
                .andExpect(jsonPath("$.error.code").value("INVALID_CREDENTIALS"));
    }

    @Test
    void refusesTheTokenProtectedPathWithoutAToken() throws Exception {
        mockMvc.perform(get(ME)).andExpect(status().isUnauthorized());
    }

    @Test
    void refusesTheTokenProtectedPathWithATamperedToken() throws Exception {
        String email = "tampered@example.com";
        signUp(email).andExpect(status().isCreated());
        String token = logIn(email);

        // 서명 부분만 망가뜨린다 — 형식은 JWT 그대로라 파싱은 되고 검증에서 걸려야 한다.
        String tampered = token.substring(0, token.lastIndexOf('.') + 1) + "AAAA";

        mockMvc.perform(get(ME).header(HttpHeaders.AUTHORIZATION, "Bearer " + tampered))
                .andExpect(status().isUnauthorized());
    }

    private org.springframework.test.web.servlet.ResultActions signUp(String email) throws Exception {
        return mockMvc.perform(json(SIGNUP, "{\"email\": \"" + email + "\", \"password\": \"" + PASSWORD + "\"}"));
    }

    private String logIn(String email) throws Exception {
        String body = mockMvc.perform(login(email, PASSWORD))
                .andExpect(status().isOk())
                .andReturn()
                .getResponse()
                .getContentAsString();
        return JsonPath.read(body, "$.accessToken");
    }

    private static MockHttpServletRequestBuilder login(String email, String password) {
        return json(LOGIN, "{\"email\": \"" + email + "\", \"password\": \"" + password + "\"}");
    }

    private static MockHttpServletRequestBuilder json(String path, String body) {
        return post(path).contentType(MediaType.APPLICATION_JSON).content(body.getBytes(StandardCharsets.UTF_8));
    }
}
