/**
 * 이 파일은 추천 경로가 내보내는 메트릭 이름 문자열을 한 곳에 모아 둡니다.
 *
 * <p>상위(호출자): recommendation의 각 계층(계측 지점)
 * <p>하위(협력 모듈): 없음 (상수만 보유)
 * <p>워크플로우 단계: 각 계층이 계측 -> [이름 고정] -> Actuator 노출(#109) -> 측정 스냅샷
 *
 * <p>NOTE: 이름 문자열이 흩어지면 큐 구현체가 각자 다른 이름으로 지표를 내고, 그러면
 * ARCHITECTURE.md 8절의 비교표가 만들어지지 않습니다. 이름 자체는
 * contracts/queue.md 7절이 이미 고정해 뒀으므로 여기서 새로 정하지 않습니다.
 *
 * <p>NOTE: <b>계측은 각 계층이 자기 코드가 생길 때 붙입니다.</b> 자체 큐(#131 · #132)까지
 * 붙어 이제 값을 내지 않는 이름은 없고, Kafka 구현체(#29)가 <b>같은 이름에 맞추는</b> 일만
 * 남았습니다 — 구현체가 생긴 뒤에 이름을 맞추면 늦습니다.
 *
 * <p>NOTE: 런타임이 주는 Thread Pool · 커넥션 풀 지표는 여기가 아니라 {@link PoolMetricNames}
 * 입니다. 우리가 만드는 지표와 런타임이 주는 지표를 한 목록에 섞지 않습니다.
 */
package kr.ac.cbnu.frontier.observability;

public final class RecommendationMetricNames {

    /** 큐 대기 길이. 자체 큐는 큐 원소 수, Kafka는 컨슈머 랙 합입니다 (Gauge). */
    public static final String QUEUE_DEPTH = "recommendation.queue.depth";

    /** 발행에서 컨슈머 수신까지 (Timer). {@code K-7}이 보려는 것이 이 대기 쪽입니다. */
    public static final String QUEUE_WAIT = "recommendation.queue.wait";

    /**
     * 컨슈머 수신에서 결과 발행까지 (Timer). {@link #QUEUE_WAIT}과 합치지 않습니다 — 합치면
     * 파티션을 늘렸을 때 줄어든 것이 대기인지 처리인지 나눌 수 없습니다.
     */
    public static final String QUEUE_PROCESS = "recommendation.queue.process";

    /** 발행 시도 수 (Counter). 태그 {@code outcome}은 {@code accepted} · {@code rejected}입니다. */
    public static final String DISPATCH = "recommendation.dispatch";

    /**
     * 대기 레지스트리 크기 (Gauge). <b>누수 지표라 부하가 끝나면 0으로 돌아와야 합니다</b>
     * (ADR-011의 남은 위험).
     */
    public static final String PENDING = "recommendation.pending";

    /** 대기 시간 초과 수 (Counter). {@code Q-8} 초기값이 맞았는지의 근거입니다. */
    public static final String WAIT_TIMEOUT = "recommendation.wait.timeout";

    /**
     * 대기 객체가 없어 폐기한 결과 수 (Counter). 늦게 온 결과가 <b>조용히 사라지지 않게</b>
     * 하는 자리입니다 (contracts/queue.md 4·7절).
     */
    public static final String RESULT_ORPHANED = "recommendation.result.orphaned";

    /** 저하 응답 수. 태그 {@code reason}은 contracts/queue.md 4절의 사유 값입니다. */
    public static final String DEGRADED = "recommendation.degraded";

    /** 재시도 수 (Counter). 재시도는 1회이고 같은 {@code correlationId}로 합니다. */
    public static final String RETRY = "recommendation.retry";

    /**
     * DLQ 적재 수 (Counter). <b>{@code K-1} 에러율이 아닙니다</b> — 그 요청은 이미 저하 응답으로
     * 끝났습니다 (contracts/queue.md 5절).
     */
    public static final String DLQ = "recommendation.dlq";

    /**
     * 컨슈머가 꺼내 처리 중인 작업 수 (Gauge). 자체 큐는 ack 전 작업, Kafka는 리스너 안의 작업입니다.
     *
     * <p>BUSINESS: <b>워커 탐색(#460)에서 "워커가 다 찼나"를 읽는 지표입니다</b>(#458). depth만으로는
     * 큐가 비어 있는 이유가 워커가 남아서인지 유입이 적어서인지 갈리지 않습니다.
     */
    public static final String QUEUE_ACTIVE = "recommendation.queue.active";

    /**
     * 컨슈머가 만료로 버린 작업 수 (Counter). 태그 {@link #TAG_STAGE}가 어디서 버렸는지를 나눕니다(#458).
     *
     * <p>NOTE: 사용자 쪽 {@link #WAIT_TIMEOUT}과 다른 자리입니다 — 그쪽은 응답이 나간 수, 이쪽은 이미
     * 응답이 나간 작업을 컨슈머가 뒤늦게 만나 버린 수입니다. 워커를 늘렸을 때 줄어든 것이 어느 쪽인지 나눕니다.
     */
    public static final String QUEUE_EXPIRED = "recommendation.queue.expired";

    /**
     * Redis 응답 본문 조회 (Timer). 태그 {@link #TAG_RESULT}로 {@code hit} · {@code missing} ·
     * {@code stale} · {@code failed}로 나눕니다 (#139).
     *
     * <p>BUSINESS: <b>{@code missing}과 {@code stale}은 히트로 세지 않습니다.</b>
     * {@code semantic_cache} 엔트리와 응답 본문의 TTL이 정확히 같은 시각에 끊기지 않아 실제로
     * 일어나는 상태이고, 히트로 세면 히트율이 부풀고 실패로 끝내면 TTL 경계에서 요청이 죽습니다
     * (contracts/cache-lookup.md 5절).
     *
     * <p>BUSINESS: <b>{@code failed}는 K-1 에러율이 아닙니다.</b> fail-open이 정상 동작한
     * 것이고(ADR-012 5절), 이 값이 없으면 히트율 하락이 질의 분포 탓인지 Redis 장애 탓인지
     * 구분할 수 없습니다 (contracts/embedding.md 7절).
     */
    public static final String CACHE_RESPONSE = "recommendation.cache.response";

    /**
     * 큐 앞 {@code cache/lookup} 조회 (Timer). 태그 {@link #TAG_RESULT}로 {@code l0-hit} ·
     * {@code l1-hit} · {@code miss}로 나눕니다 (#142, contracts/cache-lookup.md 4절).
     *
     * <p>BUSINESS: <b>{@code l0-hit}과 {@code l1-hit}을 합치지 않습니다.</b> 합치면 시맨틱
     * 캐시의 기여분이 정확 일치 히트에 가려지고, 그 기여분이 곧 {@code K-5} 절감 논지입니다
     * (ADR-013, contracts/embedding.md 7절).
     *
     * <p>NOTE: 여기 실리는 값은 <b>AI 서버의 판정 그대로</b>입니다. 히트로 판정됐지만 응답
     * 본문이 없어 큐로 내려간 경우는 {@link #CACHE_FALLBACK}이 따로 셉니다 — 그 재분류를 이
     * 지표에 반영하면 "AI 서버가 뭐라고 답했나"를 되짚을 원본이 사라집니다.
     */
    public static final String CACHE_LOOKUP = "recommendation.cache.lookup";

    /**
     * 판정을 못 받아 <b>미스로 흡수하고 큐로 보낸</b> 수 (Counter). 태그 {@link #TAG_REASON}은
     * {@code timeout} · {@code contract} · {@code server-error} · {@code transport} ·
     * {@code rejected} · {@code body-missing}입니다 (contracts/cache-lookup.md 5절).
     *
     * <p>BUSINESS: <b>{@code miss} 판정은 여기 들어오지 않습니다.</b> 미스는 정상적인 판정
     * 결과이고, 이 카운터가 세는 것은 <b>판정을 못 냈거나 히트를 못 내보낸</b> 경우입니다.
     * 섞으면 "히트율이 낮다"와 "캐시가 꺼져 있었다"가 한 줄이 됩니다.
     *
     * <p>BUSINESS: <b>{@code contract}({@code 400})를 조용히 삼키지 않는 자리입니다.</b> 길이
     * 상한을 Spring 경계와 AI 서버 두 곳에서 거는 구조라, 여기서 {@code 400}이 나온다는 것은
     * 두 경계의 값이 갈렸다는 신고입니다 (contracts/cache-lookup.md 3·5절).
     *
     * <p>BUSINESS: <b>{@code K-1} 에러율이 아닙니다.</b> fail-open이 정상 동작한 것이고
     * (ADR-012 결정 5번), 이 값이 없으면 히트율 하락이 질의 분포 탓인지 포화 탓인지 구분할 수
     * 없습니다 — 포화하면 캐시가 조용히 꺼집니다 (contracts/embedding.md 7절).
     */
    public static final String CACHE_FALLBACK = "recommendation.cache.fallback";

    /**
     * 히트로 <b>큐 발행이 일어나지 않은</b> 수 (Counter). 이 계층의 절감분입니다 (#142).
     *
     * <p>BUSINESS: <b>절감된 LLM 호출 수와 다른 값입니다.</b> 조회가 큐 <b>앞</b>이라 히트는
     * 큐 발행 · 브로커 저장 · 컨슈머 폴 · 워커 슬롯을 통째로 건너뜁니다 — 큐 뒤에 뒀다면
     * {@code K-5}만 아끼고 대기와 지연({@code K-3})은 못 아꼈을 몫이 이 숫자입니다
     * (ADR-012, ARCHITECTURE.md 5·8절).
     */
    public static final String CACHE_QUEUE_SKIPPED = "recommendation.cache.queue.skipped";

    /**
     * 캐시 계층이 본 <b>요청 전체 소요</b> (Timer). 태그 {@link #TAG_RESULT}로 {@code hit} ·
     * {@code miss}를 나눕니다 — 접수부터 결과 확정까지입니다 (#142).
     *
     * <p>BUSINESS: <b>{@link #CACHE_LOOKUP}과 다른 것을 잽니다.</b> 저쪽은 조회 호출 하나의
     * 소요이고, 이쪽은 그 뒤의 본문 조회나 큐 왕복까지 포함한 값입니다. 둘을 나눠 두지 않으면
     * "캐시가 있어서 빨라졌다"({@code K-3})를 히트/미스로 갈라 보일 수 없습니다
     * (ARCHITECTURE.md 8절).
     *
     * <p>NOTE: 태그 값이 {@code l0-hit}/{@code l1-hit}이 아니라 {@code hit}인 이유는, 여기서
     * 나누는 축이 판정 종류가 아니라 <b>큐를 탔는가</b>이기 때문입니다.
     */
    public static final String CACHE_PATH = "recommendation.cache.path";

    /**
     * 기동에 적용된 큐 설정을 라벨로 싣는 Gauge. <b>값은 항상 {@code 1}이고 정보는 라벨에 있습니다</b>
     * — AI 서버의 {@code recommendation_llm_config_info}(#175) ·
     * {@code recommendation_embedding_config_info}(#177)와 같은 모양입니다.
     *
     * <p>BUSINESS: <b>회차 스냅샷의 입력이라 설정 파일이 아니라 측정 원본에서 확인돼야 합니다</b>
     * (contracts/load-test.md 7절). {@code env} · {@code configprops}를 닫아 뒀으므로(#109)
     * 적용값을 원본에서 되짚을 수단이 이것뿐이고, 없으면 {@code K-7}이 비교하는 두 회차가 같은
     * 노브로 돌았다는 근거가 남지 않습니다.
     */
    public static final String DISPATCH_CONFIG_INFO = "recommendation.dispatch.config.info";

    /**
     * 기동에 적용된 캐시 설정을 라벨로 싣는 Gauge. <b>값은 항상 {@code 1}이고 정보는 라벨에
     * 있습니다</b> — {@link #DISPATCH_CONFIG_INFO}와 같은 모양입니다 (#321).
     *
     * <p>BUSINESS: <b>캐시 on/off가 회차를 가르는 축이라 측정 원본에 남아야 합니다.</b>
     * {@code K-5}(LLM 호출 절감)와 {@code K-3}(지연)이 "캐시 없는 회차"와 "있는 회차"의
     * 대조인데, 어느 쪽이었는지가 산출물에 없으면 비교 자체가 성립하지 않습니다
     * (contracts/load-test.md 2·7절).
     *
     * <p>BUSINESS: <b>{@link #CACHE_PATH}의 미스 카운트로 대신하지 않습니다.</b> "미스가 0이면
     * 꺼진 것"은 miss 경로 쓰기(#141)가 없어 전 요청이 미스인 지금만 성립하는 정황이고,
     * 그 Issue가 닫히는 순간 조용히 거짓이 됩니다.
     *
     * <p>NOTE: {@code recommendation.cache.*}는 큐 노브와 접두사부터 다르므로
     * {@link #DISPATCH_CONFIG_INFO} 라벨에 얹지 않습니다 — {@link #AI_CIRCUIT_CONFIG_INFO}를
     * 따로 둔 것과 같은 이유입니다 (contracts/queue.md 11.6).
     */
    public static final String CACHE_CONFIG_INFO = "recommendation.cache.config.info";

    /**
     * AI 호출 서킷의 현재 상태 (Gauge). {@code 0} closed · {@code 1} half-open · {@code 2} open입니다.
     *
     * <p>BUSINESS: <b>게이지와 카운터를 둘 다 둡니다.</b> 게이지만 두면 스크레이프 간격 사이에
     * 열렸다 닫힌 구간이 통째로 사라지고, 카운터만 두면 스냅샷을 뜬 그 순간 열려 있었는지를
     * 모릅니다 — #37은 둘 다 봅니다 (contracts/queue.md 11.7).
     *
     * <p>NOTE: {@code impl} 태그를 붙이지 않습니다. 서킷은 세 구현이 공유하는 한 계층이고
     * (contracts/queue.md 11.5), 회차의 {@code impl}은 {@link #DISPATCH_CONFIG_INFO}가 이미 싣습니다.
     */
    public static final String AI_CIRCUIT_STATE = "recommendation.ai.circuit.state";

    /** 서킷 상태 전이 수 (Counter). 태그 {@link #TAG_TO}로 무엇으로 갔는지를 나눕니다. */
    public static final String AI_CIRCUIT_TRANSITION = "recommendation.ai.circuit.transition";

    /**
     * 서킷이 본 AI 호출 수 (Counter). 태그 {@link #TAG_OUTCOME}은 {@code success} ·
     * {@code failure} · {@code short_circuited}입니다.
     *
     * <p>BUSINESS: <b>{@link #DEGRADED}를 대신하지 않습니다.</b> {@code short_circuited} 한 건이
     * {@code AI_PATH_FAILED} 저하 한 건이지만, 저하 총계는 사유별로 {@link #DEGRADED}가 셉니다 —
     * 두 이름이 같은 사건을 다른 축으로 자릅니다 (contracts/queue.md 11.7).
     */
    public static final String AI_CALL = "recommendation.ai.call";

    /**
     * 기동에 적용된 서킷 설정을 라벨로 싣는 Gauge. <b>값은 항상 {@code 1}이고 정보는 라벨에
     * 있습니다</b> — {@link #DISPATCH_CONFIG_INFO}와 같은 모양입니다.
     *
     * <p>BUSINESS: <b>서킷 설정은 {@link #DISPATCH_CONFIG_INFO} 라벨에 들어가지 않습니다.</b>
     * 그 라벨은 큐 노브 7개로 고정돼 있고(contracts/queue.md 11.6), 서킷 키는 접두사부터
     * {@code recommendation.ai.*}로 다릅니다. 그래서 같은 모양의 <b>별도</b> info 지표를 둡니다.
     *
     * <p>BUSINESS: <b>{@code enabled=false}로 돌아도 이 이름은 나옵니다.</b> #37의 대조군이
     * "서킷 없이 돈 회차"인데, 스냅샷에 그 사실이 남지 않으면 두 회차를 구분할 근거가 없습니다.
     * 초기값이 전부 잠정치라(contracts/queue.md 10절) 무슨 값으로 돌았는지가 결과 해석의 입력입니다.
     */
    public static final String AI_CIRCUIT_CONFIG_INFO = "recommendation.ai.circuit.config.info";

    /** 구현체 태그 키. 값은 {@code inmemory} · {@code kafka} · {@code blocking}입니다. */
    public static final String TAG_IMPL = "impl";

    /**
     * {@link #DISPATCH_CONFIG_INFO}의 설정 라벨 키. 문자열은 {@code recommendation.dispatch.*}의
     * 설정 키와 같게 둡니다 — 스냅샷을 읽는 쪽(#210)이 라벨과 설정 키를 대조하는 일이 없도록.
     *
     * <p>NOTE: Prometheus 라벨 이름에 {@code -}를 쓸 수 없어 노출 시점에 {@code _}로 바뀝니다
     * ({@code wait-timeout} -&gt; {@code wait_timeout}). 메트릭 이름의 점과 같은 종류의 변환이라
     * 여기서는 계약(contracts/queue.md 7절)의 문자열을 그대로 둡니다.
     */
    public static final String TAG_PARALLELISM = "parallelism";

    /** {@link #TAG_PARALLELISM}과 같은 묶음. 자체 큐의 대기 슬롯 수입니다. */
    public static final String TAG_CAPACITY = "capacity";

    /** {@link #TAG_PARALLELISM}과 같은 묶음. 응답 대기 예산({@code Q-8})입니다. */
    public static final String TAG_WAIT_TIMEOUT = "wait-timeout";

    /** {@link #TAG_PARALLELISM}과 같은 묶음. 위 예산의 하위 예산인 AI 호출 타임아웃입니다. */
    public static final String TAG_AI_REQUEST_TIMEOUT = "ai-request-timeout";

    /** {@link #TAG_PARALLELISM}과 같은 묶음. 재시도 횟수입니다. */
    public static final String TAG_RETRY = "retry";

    /** {@link #TAG_PARALLELISM}과 같은 묶음. 격리 목록(DLQ)의 상한입니다. */
    public static final String TAG_DLQ_CAPACITY = "dlq-capacity";

    /** 발행 결과 태그 키. {@link #DISPATCH}를 {@code accepted} · {@code rejected}로 나눕니다. */
    public static final String TAG_OUTCOME = "outcome";

    /** 저하 사유 태그 키. K-1 에러율과 섞지 않고 사유별로 나누는 축입니다 (ADR-007). */
    public static final String TAG_REASON = "reason";

    /**
     * {@link #QUEUE_EXPIRED}의 폐기 자리입니다 — {@code queue}(AI 호출 전) · {@code ai}(AI 서버 204) ·
     * {@code retry}(실패 뒤 재시도 판정 시점).
     */
    public static final String TAG_STAGE = "stage";

    /** {@link #TAG_STAGE}의 값들입니다. 두 구현체가 같은 값을 써야 한 표에 놓입니다. */
    public static final String STAGE_QUEUE = "queue";

    public static final String STAGE_AI = "ai";

    public static final String STAGE_RETRY = "retry";

    /**
     * 전이 대상 태그 키. {@link #AI_CIRCUIT_TRANSITION}의 값은 {@code open} · {@code half_open} ·
     * {@code closed}입니다.
     *
     * <p>NOTE: {@code half_open}이 하이픈이 아니라 밑줄인 이유는 계약이 그렇게 적었기 때문입니다
     * (contracts/queue.md 11.7). 라벨 <b>값</b>은 Prometheus가 변환해 주지 않습니다.
     */
    public static final String TAG_TO = "to";

    /** {@link #AI_CIRCUIT_CONFIG_INFO}의 설정 라벨 키. 문자열은 설정 키와 같게 둡니다. */
    public static final String TAG_CIRCUIT_ENABLED = "enabled";

    /** {@link #TAG_CIRCUIT_ENABLED}와 같은 묶음. 윈도 안 실패율(%) 임계값입니다. */
    public static final String TAG_FAILURE_RATE_THRESHOLD = "failure-rate-threshold";

    /** {@link #TAG_CIRCUIT_ENABLED}와 같은 묶음. 판정을 시작하는 최소 호출 수입니다. */
    public static final String TAG_MINIMUM_NUMBER_OF_CALLS = "minimum-number-of-calls";

    /** {@link #TAG_CIRCUIT_ENABLED}와 같은 묶음. 실패율을 재는 최근 호출 수입니다. */
    public static final String TAG_SLIDING_WINDOW_SIZE = "sliding-window-size";

    /** {@link #TAG_CIRCUIT_ENABLED}와 같은 묶음. 오픈 유지 시간입니다. */
    public static final String TAG_WAIT_DURATION_IN_OPEN_STATE = "wait-duration-in-open-state";

    /** {@link #TAG_CIRCUIT_ENABLED}와 같은 묶음. half-open에서 허용할 프로브 수입니다. */
    public static final String TAG_PERMITTED_CALLS_IN_HALF_OPEN = "permitted-calls-in-half-open";

    /**
     * {@link #CACHE_CONFIG_INFO}의 설정 라벨 키. 문자열은 설정 키와 같게 둡니다 —
     * {@code recommendation.cache.lookup.enabled}가 노출 시점에 {@code lookup_enabled}로 나옵니다.
     *
     * <p>NOTE: 이름에 {@code lookup} 접두를 살리는 이유는, 같은 지표에 {@link #TAG_TTL}처럼
     * {@code lookup} 밖의 키도 같이 실리기 때문입니다. 떼면 라벨만 보고 어느 키의 값인지
     * 되짚을 수 없습니다.
     */
    public static final String TAG_LOOKUP_ENABLED = "lookup-enabled";

    /** {@link #TAG_LOOKUP_ENABLED}와 같은 묶음. 조회 호출의 HTTP 타임아웃입니다. */
    public static final String TAG_LOOKUP_TIMEOUT = "lookup-timeout";

    /** {@link #TAG_LOOKUP_ENABLED}와 같은 묶음. 동시에 조회 중일 수 있는 요청 수입니다. */
    public static final String TAG_LOOKUP_PARALLELISM = "lookup-parallelism";

    /** {@link #TAG_LOOKUP_ENABLED}와 같은 묶음. 응답 본문과 L0 엔트리의 수명입니다. */
    public static final String TAG_TTL = "ttl";

    /**
     * 캐시 조회 결과 태그 키. {@link #CACHE_RESPONSE} · {@link #CACHE_LOOKUP} ·
     * {@link #CACHE_PATH}를 판정별로 나누는 축입니다.
     *
     * <p>NOTE: 셋의 <b>값 어휘가 다릅니다.</b> 본문 조회는 {@code hit}/{@code missing}/
     * {@code stale}/{@code failed}, 큐 앞 조회는 {@code l0-hit}/{@code l1-hit}/{@code miss},
     * 요청 전체는 {@code hit}/{@code miss}입니다. 같은 키를 쓰는 이유는 셋이 같은 축(무엇으로
     * 판정됐나)이기 때문이고, 어휘를 통일하지 않는 이유는 각 계약이 각자 고정했기 때문입니다.
     */
    public static final String TAG_RESULT = "result";

    /**
     * 캐시 Redis 노드 태그 키. {@link #CACHE_RESPONSE}를 노드별로 나눕니다 (#143).
     *
     * <p>BUSINESS: 노드 하나만 죽으면 그 노드 몫(약 1/N)만 미스가 되어, 전체 히트율로는 "좀
     * 낮다"로만 보입니다. 노드별 {@code failed}가 있어야 원인을 그 노드로 좁힐 수 있습니다.
     */
    public static final String TAG_NODE = "node";

    private RecommendationMetricNames() {}
}
