/*
 * 부하 회차의 시나리오 스크립트(#209) — nGrinder Agent의 VUser가 추천 엔드포인트 하나만 때린다.
 *
 * 레이어/역할: 측정 하네스(발생기 쪽). 애플리케이션 코드가 아니다.
 * 상위(실행자): nGrinder Controller — VUser 수 · ramp-up · 지속시간은 콘솔이 준다
 * 하위(협력 대상): 앞단 Nginx → Spring `POST /api/v1/recommendations`
 * 워크플로우 단계: [부하 발생] -> 회차 스냅샷 수집(#210) -> 원본 CSV -> 판정 리포트(#212)
 *
 * BUSINESS: **이 파일은 회차 사이에 고치지 않는다.** 1차(#35)와 2차(#36)가 같은 스크립트를
 *           같은 질의 세트로 돌았다는 것이 `K-7`의 성립 조건이다
 *           (`_docs/updatable/contracts/load-test.md` 10절). 회차마다 달라지는 값 — 대상 주소 ·
 *           think time · 질의 세트 경로 · 회차 키 — 는 전부 nGrinder 콘솔의 `param` 필드로 받는다.
 *
 * BUSINESS: **저하 응답(`outcome=DEGRADED`)을 에러로 세지 않는다**(ADR-007). 저하는 답변만
 *           포기하고 `200`으로 나가는 정상 응답이라, 에러로 집계하면 장애 격리가 동작한 사실이
 *           `K-1`(에러율 <1%)에서 실패로 뒤집힌다. 그래서 HTTP 코드와 본문 `outcome`을 따로 센다.
 */
import static net.grinder.script.Grinder.grinder

import java.security.MessageDigest
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.Executors
import java.util.concurrent.ScheduledExecutorService
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicLong

import net.grinder.plugin.http.HTTPRequest
import net.grinder.script.GTest
import net.grinder.scriptengine.groovy.junit.GrinderRunner
import net.grinder.scriptengine.groovy.junit.annotation.AfterProcess
import net.grinder.scriptengine.groovy.junit.annotation.BeforeProcess
import net.grinder.scriptengine.groovy.junit.annotation.BeforeThread

import org.junit.After
import org.junit.Before
import org.junit.Test
import org.junit.runner.RunWith

import HTTPClient.NVPair

@RunWith(GrinderRunner)
class RecommendationLoad {

    /** 회차마다 바뀌는 값의 기본값. 콘솔 `param` 필드가 덮어쓴다 — README 2절. */
    static final Map<String, String> DEFAULT_PARAMS = [
        'targetUrl'     : 'http://127.0.0.1/api/v1/recommendations',
        'thinkTimeMs'   : '3000',
        'thinkJitterMs' : '500',
        'queryFile'     : 'load-queries.txt',
        'bucketSeconds' : '30',
        'runKey'        : 'unset',
        'parallelism'   : 'unset',
        'outDir'        : '.',
    ]

    static GTest test
    static HTTPRequest request
    static NVPair[] headers
    static List<String> queries
    static Map<String, String> params
    static String queriesSha256

    /** `<집계 버킷 시작 epoch 초>|<분류 라벨>` -> 건수. 프로세스 안의 모든 VUser가 공유한다. */
    static ConcurrentHashMap<String, AtomicLong> counters

    /**
     * `<집계 버킷>|<분류 라벨>|<지연 상한 ms>` -> 건수. 발생기 쪽 왕복 지연의 히스토그램이다(#211).
     *
     * BUSINESS: **p50 · p95 · p99를 낼 곳이 여기뿐이다.** nGrinder 집계는 평균 · 표준편차만 주고,
     *           서버 지표(`http.server.requests`)는 히스토그램이 꺼져 있을 뿐 아니라 **Tomcat accept
     *           대기를 못 본다** — arm A에서 지연이 쌓이는 자리가 바로 거기다. 버킷을 시각으로도 나누는
     *           이유는 집계 구간(계약 4절의 8분)만 잘라 백분위를 내야 하기 때문이다.
     */
    static ConcurrentHashMap<String, AtomicLong> latencies

    // count와 sum을 같은 잠금으로 복사해 종료·주기 덤프의 찢어진 쌍을 방지한다(#450).
    static final Object exactLock = new Object()
    static Map<String, long[]> exact = new HashMap<String, long[]>()

    static void recordExact(String label, long completedMs, long elapsedNanos) {
        synchronized (exactLock) {
            String key = "${Math.floorDiv(completedMs, 1000L)}|${label}".toString()
            long[] value = exact.get(key)
            if (value == null) {
                value = [0L, 0L] as long[]
                exact.put(key, value)
            }
            value[0]++
            value[1] += elapsedNanos
        }
    }

    static List<String> exactRows() {
        synchronized (exactLock) {
            return exact.keySet().sort().collect { String key ->
                "${key.replace('|', ',')},${exact.get(key)[0]},${exact.get(key)[1]}".toString()
            }
        }
    }

    /**
     * 버킷이 닫힐 때마다 누적 분류 · 지연을 로그에 찍는 데몬 스레드다(#428).
     *
     * BUSINESS: **`@AfterProcess` 한 번에만 기대면 응답이 긴 회차에서 원본이 통째로 빠진다.**
     *           지속시간이 끝나면 Controller가 약 5초 안에 워커를 내리는데, 응답이 5~6초인 회차는
     *           스레드가 늦게 끝나 `@AfterProcess`가 로그를 찍기 전에 프로세스가 죽었다(#288, 10개 중
     *           4개). 주기 스냅샷이 있으면 마지막 덤프가 잘려도 직전 버킷까지는 남는다.
     *           VUser 스레드가 아니라 별도 스레드가 찍으므로 요청 · think time에는 손대지 않는다 —
     *           부하 패턴이 그대로라는 것이 입력 동일성(계약 10절)의 조건이다.
     */
    static ScheduledExecutorService snapshotter

    // NOTE: 초별 누적 전수 덤프를 매번 찍으면 870초 고TPS 회차에서 워커 로그가 회전한다(#466).
    //       분류·히스토그램은 30초 복구 주기를 유지하고, 전수 덤프는 마지막 1분과 종료에 남긴다.
    static final long EXACT_SNAPSHOT_FROM_MS = 810_000L
    static long processStartedNanos

    /** 히스토그램 상한(ms). 스텁 지연 1,100ms 부근은 촘촘하게, 포화 뒤 수십 초 꼬리까지 덮는다. */
    static final long[] LATENCY_BUCKETS_MS = [50, 100, 200, 300, 500, 750, 1000, 1100, 1150, 1200,
                                              1300, 1500, 1750, 2000, 2500, 3000, 4000, 5000, 6000,
                                              8000, 10000, 15000, 20000, 30000, 60000]

    /** 이 VUser가 이번 회차에 쓸 질의 인덱스. 난수를 쓰지 않는다 — 계약 5절. */
    int queryIndex

    /** 전역 VUser 번호와 이 VUser의 반복 번호. think time 수열의 입력이다 — 계약 4절. */
    int globalVUser
    long iteration

    /** 첫 요청 전에 한 번 잘 시간(ms). 한 계단에 같이 들어온 VUser를 흩는다 — 계약 4절. */
    long startDelayMs

    @BeforeProcess
    static void beforeProcess() {
        processStartedNanos = System.nanoTime()
        params = resolveParams()
        counters = new ConcurrentHashMap<String, AtomicLong>()
        latencies = new ConcurrentHashMap<String, AtomicLong>()

        File queryFile = locateQueryFile(params.queryFile)
        byte[] rawBytes = queryFile.bytes
        queriesSha256 = MessageDigest.getInstance('SHA-256').digest(rawBytes).encodeHex().toString()
        queries = new String(rawBytes, 'UTF-8').split('\n').collect { it.trim() }.findAll { it }

        if (queries.isEmpty()) {
            throw new IllegalStateException("질의 세트가 비어 있다: ${queryFile.absolutePath}")
        }

        test = new GTest(1, 'POST /api/v1/recommendations')
        request = new HTTPRequest()
        headers = [new NVPair('Content-Type', 'application/json; charset=UTF-8')] as NVPair[]

        // 계약 5절 "파일의 SHA-256을 회차 원본에 기록한다" · 7절 "스크립트가 계산해 적는다".
        // 콘솔 로그가 그 기록의 원본이므로, 회차가 끝나면 로그를 받아 원본 옆에 남긴다.
        grinder.logger.info('RUN_PARAM runKey={} targetUrl={} thinkTimeMs={} thinkJitterMs={} parallelism={}',
            params.runKey, params.targetUrl, params.thinkTimeMs, params.thinkJitterMs, params.parallelism)
        grinder.logger.info('RUN_PARAM queryFile={} queryCount={} sha256={}',
            queryFile.absolutePath, queries.size(), queriesSha256)

        // 버킷 경계 1초 뒤에 맞춰 찍는다 — 방금 닫힌 버킷까지 온전히 들어간다.
        long bucketMs = 1000L * Long.parseLong(params.bucketSeconds)
        long firstDelayMs = bucketMs - Math.floorMod(System.currentTimeMillis(), bucketMs) + 1000L
        snapshotter = Executors.newSingleThreadScheduledExecutor { Runnable r ->
            Thread t = new Thread(r, 'csv-snapshot')
            t.daemon = true
            return t
        }
        AtomicLong seq = new AtomicLong()
        snapshotter.scheduleAtFixedRate({
            // 예외가 새면 ScheduledExecutor가 다음 실행을 조용히 취소한다.
            try {
                logCsvSnapshot(String.valueOf(seq.incrementAndGet()))
            } catch (Throwable t) {
                grinder.logger.warn('CSV 스냅샷 실패: {}', t.toString())
            }
        } as Runnable, firstDelayMs, bucketMs, TimeUnit.MILLISECONDS)
    }

    @BeforeThread
    void beforeThread() {
        test.record(this, 'test')
        grinder.statistics.delayReports = true

        // VUser `i`는 인덱스 `i mod <질의 수>`부터 순차 순환한다(계약 5절). 전역 VUser 번호를
        // agent · process · thread 로 합성하는 이유는, 에이전트가 2대여도 같은 규칙으로 흩어져야
        // 회차를 다시 돌렸을 때 같은 질의가 같은 순서로 나가기 때문이다.
        int processes = grinder.properties.getInt('grinder.processes', 1)
        int threads = grinder.properties.getInt('grinder.threads', 1)
        int agent = Math.max(0, grinder.agentNumber)
        globalVUser = (agent * processes + grinder.processNumber) * threads + grinder.threadNumber
        queryIndex = globalVUser % queries.size()
        iteration = 0L
        startDelayMs = startOffsetMs(globalVUser, Long.parseLong(params.thinkTimeMs))
    }

    @Before
    void before() {
        request.setHeaders(headers)
        // `@Before`는 GTest에 기록되지 않으므로 여기서 자도 응답 시간에 섞이지 않는다.
        if (startDelayMs > 0L) {
            grinder.sleep(startDelayMs, 0L)
            startDelayMs = 0L
        }
    }

    @Test
    void test() {
        String query = queries.get(queryIndex)
        queryIndex = (queryIndex + 1) % queries.size()

        // 질의에 `"`와 `\`가 없다는 것을 `apps/ai/tests/test_load_queries.py`가 고정하므로
        // JSON 라이브러리를 쓰지 않는다. 발생기 CPU가 곧 회차의 상한이라(발생기가 포화하면 그
        // 회차는 대상이 아니라 발생기를 잰 값이다) 요청마다 도는 코드는 최대한 가볍게 둔다.
        byte[] body = ('{"query":"' + query + '"}').getBytes('UTF-8')

        def response
        long started = System.nanoTime()
        try {
            response = request.POST(params.targetUrl, body)
        } catch (Throwable t) {
            // 연결 실패 · 읽기 타임아웃은 계약 9절이 에러로 세는 항목이다. 다시 던져야 nGrinder가
            // 에러로 집계한다 — 여기서 삼키면 그 요청이 성공으로 기록된다.
            count('TRANSPORT_ERROR', started)
            throw t
        }

        int statusCode = response.statusCode
        if (statusCode != 200) {
            grinder.statistics.forCurrentTest.setSuccess(false)
            count('HTTP_' + statusCode, started)
            return
        }

        // `200`은 전부 성공으로 둔다. 분류는 본문의 `outcome`이 한다 — HTTP 코드만 보면
        // `ANSWERED` · `NO_EVIDENCE` · `DEGRADED` 세 줄이 하나로 뭉친다(계약 9절).
        String text = response.getText()
        String outcome = extractJsonString(text, 'outcome')
        if (outcome == null) {
            count('UNPARSED', started)
        } else if (outcome == 'DEGRADED') {
            String reason = extractJsonString(text, 'degradedReason')
            count('DEGRADED:' + (reason ?: 'UNKNOWN'), started)
        } else {
            count(outcome, started)
        }
    }

    @After
    void after() {
        // think time은 **응답 시간에 섞이면 안 된다.** `@Test`만 GTest에 기록되므로 여기서 잔다.
        // `sleep(mean, sigma)`의 sigma를 0으로 줘서 Grinder 기본 변동(난수 정규분포)을 끄고,
        // 분산은 `thinkMs`의 결정적 수열로 준다 — 평균 3초가 요청률 산식(`1000 / (3 + R)`)의
        // 전제이고, 난수는 회차 간 입력 동일성을 깨기 때문이다(계약 4절 · 10절, #342).
        long mean = Long.parseLong(params.thinkTimeMs)
        long jitter = Long.parseLong(params.thinkJitterMs)
        grinder.sleep(thinkMs(globalVUser, iteration, mean, jitter), 0L)
        iteration++
    }

    @AfterProcess
    static void afterProcess() {
        // 마지막 덤프와 주기 덤프가 로그에서 섞이지 않게 먼저 멈춘다.
        snapshotter.shutdownNow()
        snapshotter.awaitTermination(5L, TimeUnit.SECONDS)
        List<String> lines = logCsvSnapshot('final')

        try {
            File out = new File(params.outDir as String,
                "outcome-${params.runKey}-a${Math.max(0, grinder.agentNumber)}-p${grinder.processNumber}.csv")
            out.setText(lines.join('\n') + '\n', 'UTF-8')
            grinder.logger.info('OUTCOME_FILE {}', out.absolutePath)
        } catch (Throwable t) {
            grinder.logger.warn('OUTCOME_FILE 쓰기 실패 — 로그의 OUTCOME_CSV 줄을 쓴다: {}', t.toString())
        }
    }

    /**
     * 지금까지의 누적 분류 · 지연을 `CSV_SNAPSHOT_BEGIN` · `CSV_SNAPSHOT_END`로 감싸 로그에 찍습니다.
     *
     * 누적이라 **한 프로세스 로그에서 끝까지 찍힌 마지막 덤프 하나만 쓴다** — 받는 쪽
     * (`ngrinder_round.py fetch`)이 그렇게 고른다. 덤프를 모두 합치면 같은 요청이 여러 번 세진다.
     * 초별 전수 덤프는 실행 810초 이후와 `final`에만 넣는다. 그 전에는 분류·지연만 복구한다.
     *
     * Returns:
     *     `OUTCOME_CSV` 줄(머리글 포함). 결과 파일에도 같은 내용을 쓴다.
     */
    static synchronized List<String> logCsvSnapshot(String seq,
            long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - processStartedNanos)) {
        // 집계 구간(계약 4절의 8분)을 뒤에서 잘라낼 수 있어야 하므로 버킷별로 남긴다.
        // 버킷 키가 절대 시각(epoch 초)이라 에이전트 · 프로세스가 여럿이어도 그대로 합산된다.
        List<String> lines = ['bucket_epoch_sec,label,count']
        counters.keySet().sort().each { String key ->
            String[] parts = key.split('\\|', 2)
            lines << "${parts[0]},${parts[1]},${counters.get(key).get()}".toString()
        }
        List<String> latencyLines = ['bucket_epoch_sec,label,le_ms,count']
        latencies.keySet().sort().each { String key ->
            String[] parts = key.split('\\|', 3)
            latencyLines << "${parts[0]},${parts[1]},${parts[2]},${latencies.get(key).get()}".toString()
        }

        // 로그가 정본이다. 결과 파일은 발생기 인스턴스와 함께 사라지지만(온디맨드 · Spot),
        // 로그는 회차 중에 콘솔에서 받아 둘 수 있다.
        grinder.logger.info('CSV_SNAPSHOT_BEGIN {}', seq)
        if (seq == 'final' || elapsedMs >= EXACT_SNAPSHOT_FROM_MS) {
            grinder.logger.info('EXACT_META v1,{},{},{}', params.runKey,
                Math.max(0, grinder.agentNumber), grinder.processNumber)
            exactRows().each { grinder.logger.info('EXACT_CSV {}', it) }
        }
        lines.each { grinder.logger.info('OUTCOME_CSV {}', it) }
        latencyLines.each { grinder.logger.info('LATENCY_CSV {}', it) }
        grinder.logger.info('CSV_SNAPSHOT_END {}', seq)
        return lines
    }

    /**
     * VUser `vuser`의 `iteration`번째 think time(ms)을 돌려줍니다 — `[mean-jitter, mean+jitter]` 균등.
     *
     * 곱수 둘이 소수라 반폭 500(주기 1,001 = 7·11·13)과 서로소다. 한 주기를 돌면 모든 값을 한 번씩
     * 거쳐 평균이 정확히 `mean`이 된다. `preliminary_load.py`의 `think_ms`와 같은 식이고, 같은
     * 값이 나오는지는 `parse-check.groovy`가 확인한다.
     */
    static long thinkMs(long vuser, long iteration, long mean, long jitter) {
        long span = 2L * jitter + 1L
        return mean - jitter + Math.floorMod(vuser * 7919L + iteration * 104729L, span)
    }

    /** VUser가 투입된 뒤 첫 요청까지 기다릴 시간(ms) — `[0, mean)`. `start_offset_ms`와 같은 식이다. */
    static long startOffsetMs(long vuser, long mean) {
        return mean > 0L ? Math.floorMod(vuser * 619L, mean) : 0L
    }

    /** 분류 라벨 하나를 지금 시각이 속한 버킷에 더하고, `startedNanos`부터의 지연을 히스토그램에 넣습니다. */
    static void count(String label, long startedNanos) {
        long elapsedNanos = System.nanoTime() - startedNanos
        long completedMs = System.currentTimeMillis()
        recordExact(label, completedMs, elapsedNanos)
        long elapsedMs = Math.floorDiv(elapsedNanos, 1_000_000L)
        long bucket = Long.parseLong(params.bucketSeconds)
        // Groovy의 `/`는 long끼리도 BigDecimal을 낸다 — `intdiv`가 거기서 터졌다(#211 첫 실행).
        long key = Math.floorDiv(System.currentTimeMillis(), 1000L * bucket) * bucket
        counters.computeIfAbsent("${key}|${label}".toString(), { new AtomicLong() }).incrementAndGet()
        latencies.computeIfAbsent("${key}|${label}|${latencyBound(elapsedMs)}".toString(), { new AtomicLong() })
            .incrementAndGet()
    }

    /** 지연(ms)이 들어갈 히스토그램 칸의 상한을 문자열로 돌려줍니다. 마지막 칸은 `+Inf`다. */
    static String latencyBound(long elapsedMs) {
        for (long bound : LATENCY_BUCKETS_MS) {
            if (elapsedMs <= bound) {
                return String.valueOf(bound)
            }
        }
        return '+Inf'
    }

    /**
     * 콘솔의 `param` 필드(`key=value,key=value`)를 기본값 위에 덮어씁니다.
     *
     * 시스템 프로퍼티(`-Dngrinder.<key>`)도 같이 보는 이유는, 콘솔을 거치지 않고 에이전트에서
     * 직접 돌려 볼 때(스모크 · 스크립트 문법 확인) `param`이 비어 있기 때문입니다.
     */
    static Map<String, String> resolveParams() {
        Map<String, String> resolved = new LinkedHashMap<String, String>(DEFAULT_PARAMS)
        // nGrinder는 콘솔 `param`을 워커 JVM의 시스템 프로퍼티 `param`으로 넘긴다. `grinder.properties`만
        // 보던 동안에는 값이 조용히 버려지고 기본값(127.0.0.1)으로 돌았다(#211 첫 실행).
        String raw = System.getProperty('param') ?:
            grinder.properties.getProperty('grinder.param', grinder.properties.getProperty('param', ''))
        raw.split(',').each { String pair ->
            int eq = pair.indexOf('=')
            if (eq > 0) {
                resolved.put(pair.substring(0, eq).trim(), pair.substring(eq + 1).trim())
            }
        }
        resolved.keySet().each { String key ->
            String override = System.getProperty('ngrinder.' + key)
            if (override) {
                resolved.put(key, override)
            }
        }
        return resolved
    }

    /**
     * 질의 세트 파일을 찾습니다. nGrinder가 스크립트와 리소스를 어느 디렉터리로 푸는지가
     * 버전·업로드 방식(단일 파일 / 프로젝트)에 따라 갈려서, 후보를 순서대로 본 뒤 없으면
     * **바로 멈춥니다.** 파일이 없는 채로 도는 회차는 입력이 다른 회차다.
     */
    static File locateQueryFile(String configured) {
        List<String> candidates = [configured, "./resources/${configured}", "./${configured}"]
        for (String candidate : candidates) {
            File file = new File(candidate as String)
            if (file.isFile()) {
                return file
            }
        }
        throw new IllegalStateException(
            "질의 세트를 못 찾았다. 확인한 경로: ${candidates} (작업 디렉터리 ${new File('.').absolutePath})")
    }

    /**
     * JSON 본문에서 문자열 필드 하나를 꺼냅니다. 값이 `null`이면 `null`을 돌려줍니다.
     *
     * 파서를 쓰지 않는 이유는 요청마다 도는 코드라서입니다. `outcome`은 응답의 첫 필드이고
     * `degradedReason`은 마지막 필드라(`recommend-public-api.md` 5절) 앞에서부터 찾아도
     * 항목 본문의 글자에 먼저 걸리지 않습니다.
     */
    static String extractJsonString(String text, String field) {
        if (text == null) {
            return null
        }
        String needle = '"' + field + '"'
        int start = text.indexOf(needle)
        if (start < 0) {
            return null
        }
        int colon = text.indexOf(':', start + needle.length())
        if (colon < 0) {
            return null
        }
        int quote = text.indexOf('"', colon + 1)
        if (quote < 0) {
            return null
        }
        // 값이 `null`이면 콜론과 따옴표 사이에 `null,` 같은 글자가 남는다 — 그때는 필드가 없는 것과
        // 같이 다룬다(`degradedReason`이 `DEGRADED`가 아닐 때 항상 `null`이다).
        if (!text.substring(colon + 1, quote).trim().isEmpty()) {
            return null
        }
        int end = text.indexOf('"', quote + 1)
        return end < 0 ? null : text.substring(quote + 1, end)
    }
}
