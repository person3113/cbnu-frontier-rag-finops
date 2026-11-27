/**
 * 이 파일은 <b>패키지 경계</b>를 컴파일된 바이트코드에서 검사하는 아키텍처 테스트입니다.
 * {@code ARCHITECTURE.md} 2절이 "#110이 ArchUnit으로 붙인다"고 적어 둔 검사가 여기입니다.
 *
 * <p>상위(호출자): ./gradlew check (CONVENTIONS.md 6절의 백엔드 검증 명령)
 * <p>하위(협력 모듈): recommendation.dispatch · recommendation.web · recommendation.cache ·
 * auth (검사 대상 패키지)
 * <p>워크플로우 단계: [패키지 참조 · 블로킹 호출 검사] -&gt; 큐 구현체 교체(#27 · #29) · 부하 측정(#35)
 *
 * <p>BUSINESS: 여기서 막는 위반은 전부 <b>리뷰로 잡히지 않습니다.</b> 어느 쪽이든 컴파일도 되고
 * 테스트도 통과하며, 드러나는 건 큐 구현체를 갈아 끼우는 날(#29)이나 캐시 히트율이 갈리는
 * 날(#31)입니다. 그때는 이미 두 회차 수치를 같은 표에 놓을 수 없습니다.
 *
 * <p>NOTE: 런타임에 어떤 보안 필터가 도는지는 {@code config/AuthBoundaryTest}가 봅니다.
 * 여기서 보는 것은 <b>참조 관계 자체</b>이고, 둘은 같은 경계의 다른 면입니다 (ADR-008).
 */
package kr.ac.cbnu.frontier;

import static com.tngtech.archunit.core.domain.JavaClass.Predicates.equivalentTo;
import static com.tngtech.archunit.core.domain.JavaClass.Predicates.resideInAnyPackage;
import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noClasses;

import com.tngtech.archunit.base.DescribedPredicate;
import com.tngtech.archunit.core.domain.JavaCall;
import com.tngtech.archunit.core.domain.JavaClass;
import com.tngtech.archunit.core.importer.ImportOption;
import com.tngtech.archunit.junit.AnalyzeClasses;
import com.tngtech.archunit.junit.ArchTest;
import com.tngtech.archunit.lang.ArchRule;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Future;
import org.springframework.http.ResponseEntity;

@AnalyzeClasses(packages = "kr.ac.cbnu.frontier", importOptions = ImportOption.DoNotIncludeTests.class)
class ArchitectureBoundaryTest {

    private static final String DISPATCH = "kr.ac.cbnu.frontier.recommendation.dispatch..";
    private static final String AUTH = "kr.ac.cbnu.frontier.auth..";
    private static final String RECOMMENDATION = "kr.ac.cbnu.frontier.recommendation..";
    private static final String CACHE = "kr.ac.cbnu.frontier.recommendation.cache..";
    private static final String WEB = "kr.ac.cbnu.frontier.recommendation.web..";

    /** 결과를 기다리느라 스레드를 붙잡는 호출들입니다. 이름이 아니라 소유 타입으로 봅니다. */
    private static final List<String> WAITING_ON_A_FUTURE = List.of("get", "join", "getNow");

    private static final DescribedPredicate<JavaCall<?>> BLOCKING_WAIT = DescribedPredicate.describe(
            "결과를 기다리는 블로킹 호출 (Future.get · CompletableFuture.join · CountDownLatch.await)", call -> {
                JavaClass owner = call.getTargetOwner();
                if (owner.isAssignableTo(Future.class)) {
                    return WAITING_ON_A_FUTURE.contains(call.getName());
                }
                return owner.isAssignableTo(CountDownLatch.class) && "await".equals(call.getName());
            });

    private static final DescribedPredicate<JavaClass> SERVLET_TYPES = resideInAnyPackage(
                    "jakarta.servlet..", "org.springframework.web.context.request..")
            .or(equivalentTo(ResponseEntity.class))
            .as("서블릿 타입 (DeferredResult · HttpServletRequest · ResponseEntity)");

    /**
     * {@code dispatch/}가 서블릿 타입을 알면 두 큐 구현체가 웹 프레임워크에 묶여 {@code K-7} 비교가
     * 성립하지 않습니다 (contracts/queue.md 8절, ADR-011).
     *
     * <p>NOTE: {@code DeferredResult}는 {@code org.springframework.web.context.request.async}에,
     * {@code HttpServletRequest}는 {@code jakarta.servlet.http}에 있습니다. 이름 세 개가 아니라
     * 패키지로 막는 이유는 같은 층의 다른 타입({@code WebRequest} 등)이 들어와도 결과가 같기
     * 때문입니다.
     *
     * <p>NOTE: {@code allowEmptyShould}를 걷어냈습니다. #128이 계약 타입(인터페이스 · 메시지 ·
     * 대기 레지스트리 · 설정)을 넣어 <b>이 규칙이 실제로 검사할 코드가 생겼습니다.</b> 구현체
     * 셋(#27 · #29 · #35)이 들어올 때는 규칙이 이미 비어 있지 않은 상태입니다.
     */
    @ArchTest
    static final ArchRule dispatchDoesNotKnowTheServlet = noClasses()
            .that()
            .resideInAPackage(DISPATCH)
            .should()
            .dependOnClassesThat(SERVLET_TYPES)
            .because("dispatch가 서블릿 타입을 알면 K-7 비교가 성립하지 않는다 (queue.md 8절, ADR-011)");

    /**
     * 캐시 계층과 HTTP 경계가 <b>결과를 기다리느라 스레드를 붙잡지 않는지</b> 봅니다
     * (contracts/queue.md 8절, contracts/cache-lookup.md 1절, ADR-011 · ADR-012 결정 5번).
     *
     * <p>BUSINESS: <b>캐시를 넣느라 방금 반납한 스레드를 다시 잡으면 아무것도 얻지 못합니다.</b>
     * 조회가 큐 앞이라 요청 100%가 지나는 자리인데, 여기서 {@code get()} 한 줄이면 겉모양만
     * 비동기이고 점유는 그대로입니다 — #35의 arm C가 arm A와 같은 수치를 냅니다.
     *
     * <p>NOTE: {@code dispatch/}는 대상이 아닙니다. {@code blocking} 기준선이 <b>일부러</b>
     * 붙잡는 구현이고(#35 arm A·B가 재려는 대상이 그것 자체입니다), 그 예외가 한 곳뿐이라는
     * 사실은 계약 8절이 문장으로 들고 있습니다.
     *
     * <p>NOTE: 메서드 이름이 아니라 <b>소유 타입</b>으로 봅니다. {@code Optional.get()} ·
     * {@code AtomicInteger.get()} · {@code Map.get()}까지 막으면 규칙이 금방 무력화됩니다.
     */
    @ArchTest
    static final ArchRule cacheLookupDoesNotBlockOnTheResult = noClasses()
            .that()
            .resideInAnyPackage(CACHE, WEB)
            .should()
            .callMethodWhere(BLOCKING_WAIT)
            .because("캐시 조회가 요청 스레드를 다시 잡으면 비동기 경로가 무의미하다 " + "(cache-lookup.md 1절, ADR-011 · ADR-012)");

    /**
     * 추천 API가 인증 컨텍스트를 입력으로 받지 않는다는 {@code S-06}의 조건입니다.
     * 깨지면 캐시 키가 사용자별로 갈라져 {@code K-5} 절감의 1계층이 무력해집니다 (ADR-008).
     */
    @ArchTest
    static final ArchRule authDoesNotKnowRecommendation = noClasses()
            .that()
            .resideInAPackage(AUTH)
            .should()
            .dependOnClassesThat()
            .resideInAPackage(RECOMMENDATION)
            .because("auth와 recommendation은 서로를 참조하지 않는다 (SPEC.md S-06, ADR-008)");

    /** 반대 방향입니다. 추천 경로가 토큰·회원을 읽는 순간 같은 전제가 깨집니다. */
    @ArchTest
    static final ArchRule recommendationDoesNotKnowAuth = noClasses()
            .that()
            .resideInAPackage(RECOMMENDATION)
            .should()
            .dependOnClassesThat()
            .resideInAPackage(AUTH)
            .because("추천 응답은 질문만의 함수다 (SPEC.md S-06, ADR-008)");
}
