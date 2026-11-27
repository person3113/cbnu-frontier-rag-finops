/**
 * 이 파일은 Thread Pool · 커넥션 풀 지표의 이름을 한 곳에 고정합니다.
 *
 * <p>상위(호출자): 노출 검증(observability/MetricsExposureTest) · 측정 회차의 수집 절차(#119 · #35)
 * <p>하위(협력 모듈): 없음 (상수만 보유). 값을 채우는 것은 Micrometer의 Tomcat · HikariCP 바인더다
 * <p>워크플로우 단계: 런타임이 계측 -&gt; [이름 고정] -&gt; {@code /actuator/prometheus} 노출 -&gt;
 * 측정 회차 스냅샷 -&gt; 성능 튜닝 리포트
 *
 * <p>BUSINESS: 여기 있는 이름은 우리가 정한 것이 아니라 <b>런타임이 이미 쓰는 이름</b>이다.
 * 그런데도 상수로 옮겨 적는 이유는 {@code contracts/queue.md} 7절이 큐 이름을 미리 고정한 것과
 * 같다 — 리포트가 참조할 이름이 코드 어딘가에 흩어져 있으면 ARCHITECTURE.md 8절의 표가 한 장으로
 * 안 나온다. 이 목록이 곧 "회차마다 무엇을 뜨는가"의 정의다.
 *
 * <p>NOTE: 이 지표들은 설정 두 개에 의존한다. {@code server.tomcat.mbeanregistry.enabled} 가
 * 꺼져 있으면 {@code tomcat.*} 이 <b>조용히 하나도 안 나오고</b>, {@code hikaricp.*} 는 DataSource가
 * 있어야 나온다. 그래서 존재 여부를 사람이 눈으로 보지 않고 테스트가 확인한다.
 *
 * <p>NOTE: 추천 경로가 직접 내보내는 지표(저하 응답 · 큐 · 대기 레지스트리)는 여기가 아니라
 * {@link RecommendationMetricNames} 다. 런타임이 주는 것과 우리가 만드는 것을 섞지 않는다.
 */
package kr.ac.cbnu.frontier.observability;

import java.util.List;

public final class PoolMetricNames {

    /**
     * 요청을 처리 중인 Tomcat 스레드 수. 스레드 반납 전/후 비교(#35 arm A·C)의 핵심 지표다
     * (ADR-011). arm A는 이 값이 상한에 붙은 채로 지연이 늘고, arm C는 붙지 않아야 한다.
     */
    public static final String TOMCAT_THREADS_BUSY = "tomcat.threads.busy";

    /** 생성된 Tomcat 스레드 수. busy와 같이 봐야 "상한에 붙었다"와 "아직 안 늘렸다"를 나눌 수 있다. */
    public static final String TOMCAT_THREADS_CURRENT = "tomcat.threads.current";

    /**
     * {@code server.tomcat.threads.max} 가 실제로 몇으로 떴는지. <b>arm B만 이 값을 움직이고
     * arm A와 C는 같아야 한다</b>는 조건을, 설정 파일이 아니라 측정 스냅샷에서 확인하는 자리다.
     */
    public static final String TOMCAT_THREADS_CONFIG_MAX = "tomcat.threads.config.max";

    /** 열린 커넥션 수. 스레드가 남아 있어도 여기서 먼저 막히면 한계점의 위치가 다르다(#119). */
    public static final String TOMCAT_CONNECTIONS_CURRENT = "tomcat.connections.current";

    /** 커넥션 상한. {@code server.tomcat.max-connections} 의 실측값이다. */
    public static final String TOMCAT_CONNECTIONS_CONFIG_MAX = "tomcat.connections.config.max";

    /** 사용 중인 DB 커넥션 수. 풀 크기 전후 비교(#39)의 대상이다. */
    public static final String HIKARI_CONNECTIONS_ACTIVE = "hikaricp.connections.active";

    /** 놀고 있는 DB 커넥션 수. */
    public static final String HIKARI_CONNECTIONS_IDLE = "hikaricp.connections.idle";

    /**
     * 커넥션을 기다리는 스레드 수. <b>추천 경로는 DB를 지나가지 않으므로 부하 중에도 0이어야
     * 정상이다</b>(ARCHITECTURE.md 1절, ADR-018). 0이 아니면 측정 경로에 DB가 끼어든 것이다.
     */
    public static final String HIKARI_CONNECTIONS_PENDING = "hikaricp.connections.pending";

    /** 풀 크기 상한. {@code spring.datasource.hikari.maximum-pool-size} 의 실측값이다. */
    public static final String HIKARI_CONNECTIONS_MAX = "hikaricp.connections.max";

    /**
     * 회차마다 스냅샷에 들어 있어야 하는 이름 전부.
     *
     * <p>수집 절차와 노출 검증이 같은 목록을 본다. 하나를 추가하면서 다른 쪽을 잊는 자리를 없애려는
     * 것이고, 이 목록이 비면 "쟀는데 아무것도 안 나왔다"가 회차가 끝난 뒤에야 드러난다.
     */
    public static final List<String> ALL = List.of(
            TOMCAT_THREADS_BUSY,
            TOMCAT_THREADS_CURRENT,
            TOMCAT_THREADS_CONFIG_MAX,
            TOMCAT_CONNECTIONS_CURRENT,
            TOMCAT_CONNECTIONS_CONFIG_MAX,
            HIKARI_CONNECTIONS_ACTIVE,
            HIKARI_CONNECTIONS_IDLE,
            HIKARI_CONNECTIONS_PENDING,
            HIKARI_CONNECTIONS_MAX);

    private PoolMetricNames() {}
}
