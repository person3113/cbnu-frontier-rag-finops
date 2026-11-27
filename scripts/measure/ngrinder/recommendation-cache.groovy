/*
 * 캐시 효과 회차의 시나리오 스크립트(#145) — 유사 질의 비율을 고정한 채 추천 엔드포인트를 때린다.
 *
 * 레이어/역할: 측정 하네스(발생기 쪽). 애플리케이션 코드가 아니다.
 * 상위(실행자): nGrinder Controller — VUser 수 · 지속시간은 콘솔이, 비율은 `param`이 준다
 * 하위(협력 대상): 앞단 Nginx → Spring `POST /api/v1/recommendations`
 * 워크플로우 단계: 워밍업(`cache_effect.py warmup`) -> [부하 발생] -> 부하 후 스냅샷 ->
 *                  `cache_effect.py report`
 *
 * BUSINESS: **`recommendation-load.groovy`(#209)와 다른 파일이다.** 그 스크립트는 1차·2차 큐
 *           회차의 입력 동일성 증빙이라 고치지 않는다(계약 10절). 캐시 회차는 질의 세트도
 *           섞는 규칙도 달라서, 한 파일에 분기를 넣으면 큐 회차의 SHA가 캐시 요구로 바뀐다.
 *
 * BUSINESS: **요청마다 무엇을 보냈는지(`l0` · `l1` · `miss`)를 발생기가 센다.** 공개 응답에는
 *           캐시 결과가 없어서(`recommend-public-api.md`) 서버 지표만으로는 "보낸 것 대비
 *           몇 개가 히트했나"를 못 낸다. 보낸 몫과 서버의 `l0-hit` · `l1-hit` · `miss`를 대조해야
 *           **설계보다 많이 나온 `l1-hit` = 오히트**를 셀 수 있다(`cache_query_pool.py`의 거리 필터).
 *
 * BUSINESS: **고유 풀 질의는 회차 안에서 한 번씩만 쓴다.** 다시 쓰면 L0 히트가 되어 미스 몫이
 *           히트로 바뀐다. 풀이 바닥나면 그 VUser를 멈추고 `POOL_EXHAUSTED`를 센다 — 조용히
 *           처음으로 돌아가면 회차 뒷부분이 다른 비율로 돈 값이 된다.
 *
 * NOTE: **`recyclePool=true`는 임베딩 스텁 arm(`-embstub`)에서만 허용한다.** 스텁 벡터는 글자
 *       해시라 한 글자만 달라도 서로 멀어서, 풀 질의 뒤에 바퀴 번호를 붙이면 다시 미스가 된다.
 *       실제 모델에서는 그 둘이 L1 히트라(거리가 거의 0) 같은 방법이 오히트를 만든다.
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
class RecommendationCache {

    /** 회차마다 바뀌는 값의 기본값. 콘솔 `param` 필드가 덮어쓴다 — README 8절. */
    static final Map<String, String> DEFAULT_PARAMS = [
        'targetUrl'     : 'http://127.0.0.1/api/v1/recommendations',
        'thinkTimeMs'   : '3000',
        'thinkJitterMs' : '500',
        'similarFile'   : 'cache-similar.tsv',
        'poolFile'      : 'cache-unique-pool.txt',
        'similarPct'    : 'unset',
        'vusersTotal'   : 'unset',
        'poolOffset'    : '0',
        'recyclePool'   : 'false',
        'bucketSeconds' : '30',
        'runKey'        : 'unset',
        'outDir'        : '.',
    ]

    /** 계약에서 허용하는 유사 질의 비율(%). 이 밖의 값이면 시작하지 않는다. */
    static final List<Integer> ALLOWED_PCT = [0, 25, 50, 75]

    /** 응답 시간 분포의 버킷 상한(ms). 마지막은 그 위 전부다. p50 · p95를 버킷 경계로 읽는다. */
    static final long[] LATENCY_BUCKETS_MS = [5, 10, 20, 30, 50, 75, 100, 150, 200, 300, 500, 750,
                                              1000, 1500, 2000, 3000, 5000, 7500, 10000] as long[]

    static GTest test
    static HTTPRequest request
    static NVPair[] headers
    static List<String> similarKinds
    static List<String> similarQueries
    static List<String> pool
    static Map<String, String> params
    static int similarPct
    static int vusersTotal
    static int poolOffset
    static boolean recyclePool

    /** `<버킷 epoch 초>|<보낸 몫>:<분류 라벨>` -> 건수. 프로세스 안의 모든 VUser가 공유한다. */
    static ConcurrentHashMap<String, AtomicLong> counters
    /** `<보낸 몫>|<버킷 상한 ms 또는 +Inf>` -> 건수. */
    static ConcurrentHashMap<String, AtomicLong> latencies

    /**
     * 버킷이 닫힐 때마다 누적 분류 · 지연을 로그에 찍는 데몬 스레드다(#431).
     *
     * BUSINESS: **`recommendation-load.groovy`(#428)와 같은 이유다.** 지속시간이 끝나면 Controller가
     *           약 5초 안에 워커를 내려, 응답이 그보다 긴 회차는 `@AfterProcess`가 로그를 찍기 전에
     *           프로세스가 죽는다. 주기 스냅샷이 있으면 마지막 덤프가 잘려도 직전 버킷까지는 남는다.
     *           VUser 스레드가 아니라 별도 스레드가 찍으므로 요청 배정 · think time은 그대로다.
     */
    static ScheduledExecutorService snapshotter

    int globalVUser
    /** 이 VUser가 보낸 요청 수. 유사/미스 배정의 입력이다 — 난수를 쓰지 않는다. */
    long runIndex
    /** 이 VUser가 쓴 고유 풀 질의 수. 풀 인덱스의 입력이다. */
    long missCount
    int similarIndex
    /** 첫 요청 전에 한 번 잘 시간(ms). `@Before`가 쓰고 0으로 비운다. */
    long startDelayMs

    @BeforeProcess
    static void beforeProcess() {
        params = resolveParams()
        counters = new ConcurrentHashMap<String, AtomicLong>()
        latencies = new ConcurrentHashMap<String, AtomicLong>()

        similarPct = Integer.parseInt(params.similarPct)
        if (!ALLOWED_PCT.contains(similarPct)) {
            throw new IllegalStateException("similarPct는 ${ALLOWED_PCT} 중 하나다: ${params.similarPct}")
        }
        vusersTotal = Integer.parseInt(params.vusersTotal)
        poolOffset = Integer.parseInt(params.poolOffset)
        recyclePool = Boolean.parseBoolean(params.recyclePool)
        if (recyclePool && !params.runKey.endsWith('-embstub')) {
            throw new IllegalStateException("recyclePool은 임베딩 스텁 arm에서만 쓴다: runKey=${params.runKey}")
        }

        File similarFile = locateFile(params.similarFile)
        File poolFile = locateFile(params.poolFile)
        similarKinds = []
        similarQueries = []
        // 첫 줄은 머리글(`kind\tintent\tquery`)이다.
        readLines(similarFile).drop(1).each { String line ->
            String[] cols = line.split('\t', 3)
            similarKinds << cols[0]
            similarQueries << cols[2]
        }
        pool = readLines(poolFile)
        if (similarQueries.isEmpty() || pool.isEmpty()) {
            throw new IllegalStateException('질의 세트가 비어 있다')
        }

        test = new GTest(1, 'POST /api/v1/recommendations (cache)')
        request = new HTTPRequest()
        headers = [new NVPair('Content-Type', 'application/json; charset=UTF-8')] as NVPair[]

        grinder.logger.info('RUN_PARAM runKey={} targetUrl={} thinkTimeMs={} thinkJitterMs={} similarPct={} vusersTotal={} poolOffset={} recyclePool={}',
            params.runKey, params.targetUrl, params.thinkTimeMs, params.thinkJitterMs, similarPct, vusersTotal,
            poolOffset, recyclePool)
        grinder.logger.info('RUN_PARAM similarFile={} count={} sha256={}',
            similarFile.absolutePath, similarQueries.size(), sha256(similarFile))
        grinder.logger.info('RUN_PARAM poolFile={} count={} sha256={}',
            poolFile.absolutePath, pool.size(), sha256(poolFile))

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

        int processes = grinder.properties.getInt('grinder.processes', 1)
        int threads = grinder.properties.getInt('grinder.threads', 1)
        int agent = Math.max(0, grinder.agentNumber)
        globalVUser = (agent * processes + grinder.processNumber) * threads + grinder.threadNumber
        // 풀을 VUser 수 간격으로 나눠 쓰므로, 콘솔의 VUser가 `vusersTotal`보다 많으면 두 VUser가
        // 같은 풀 질의를 보낸다. 그 회차는 미스 몫 일부가 L0 히트가 되므로 시작하지 않는다.
        if (globalVUser >= vusersTotal) {
            throw new IllegalStateException("VUser 번호 ${globalVUser}가 vusersTotal ${vusersTotal} 이상이다")
        }
        similarIndex = globalVUser % similarQueries.size()
        startDelayMs = startOffsetMs(globalVUser, Long.parseLong(params.thinkTimeMs))
    }

    @Before
    void before() {
        request.setHeaders(headers)
        // ramp-up 없이 모든 VUser가 같은 순간에 들어오므로 첫 요청을 `[0, think)`에 흩는다(#342).
        // `@Before`는 GTest에 기록되지 않아 응답 시간에 섞이지 않는다.
        if (startDelayMs > 0L) {
            grinder.sleep(startDelayMs, 0L)
            startDelayMs = 0L
        }
    }

    @Test
    void test() {
        String kind
        String query
        if (isSimilarTurn(runIndex + globalVUser, similarPct)) {
            kind = similarKinds.get(similarIndex)
            query = similarQueries.get(similarIndex)
            similarIndex = (similarIndex + 1) % similarQueries.size()
        } else {
            long poolIndex = poolOffset + globalVUser + (long) vusersTotal * missCount
            if (poolIndex >= pool.size() && !recyclePool) {
                count('miss', 'POOL_EXHAUSTED')
                grinder.logger.warn('POOL_EXHAUSTED vuser={} missCount={}', globalVUser, missCount)
                grinder.stopThisWorkerThread()
                return
            }
            kind = 'miss'
            long cycle = poolIndex.intdiv(pool.size())
            query = pool.get((int) (poolIndex % pool.size())) + (cycle > 0 ? ' ' + cycle : '')
            missCount++
        }
        runIndex++

        byte[] body = ('{"query":"' + query + '"}').getBytes('UTF-8')

        long started = System.nanoTime()
        def response
        try {
            response = request.POST(params.targetUrl, body)
        } catch (Throwable t) {
            count(kind, 'TRANSPORT_ERROR')
            throw t
        }
        recordLatency(kind, (System.nanoTime() - started).intdiv(1_000_000L))

        int statusCode = response.statusCode
        if (statusCode != 200) {
            grinder.statistics.forCurrentTest.setSuccess(false)
            count(kind, 'HTTP_' + statusCode)
            return
        }
        String text = response.getText()
        String outcome = extractJsonString(text, 'outcome')
        if (outcome == null) {
            count(kind, 'UNPARSED')
        } else if (outcome == 'DEGRADED') {
            count(kind, 'DEGRADED:' + (extractJsonString(text, 'degradedReason') ?: 'UNKNOWN'))
        } else {
            count(kind, outcome)
        }
    }

    @After
    void after() {
        // BUSINESS: **고정 3초로 자면 VUser 전부가 같은 박자로 몰려 들어온다**(#145 첫 회차들). 캐시
        //           조회 격벽(`parallelism` 16)과 임베딩 세마포어(2)가 파도 앞에서만 넘쳐 `rejected` ·
        //           조회 타임아웃이 평균 유입으로는 안 날 수준으로 찍혔다. 부하 스크립트와 같은 결정적
        //           수열로 흩는다 — 평균은 정확히 `thinkTimeMs`라 요청률 산식은 그대로다.
        long mean = Long.parseLong(params.thinkTimeMs)
        long jitter = Long.parseLong(params.thinkJitterMs)
        grinder.sleep(thinkMs(globalVUser, runIndex, mean, jitter), 0L)
    }

    @AfterProcess
    static void afterProcess() {
        // 마지막 덤프와 주기 덤프가 로그에서 섞이지 않게 먼저 멈춘다.
        snapshotter.shutdownNow()
        snapshotter.awaitTermination(5L, TimeUnit.SECONDS)
        List<List<String>> dumped = logCsvSnapshot('final')
        List<String> outcomeLines = dumped[0]
        List<String> latencyLines = dumped[1]

        String suffix = "${params.runKey}-a${Math.max(0, grinder.agentNumber)}-p${grinder.processNumber}"
        try {
            new File(params.outDir as String, "outcome-${suffix}.csv").setText(outcomeLines.join('\n') + '\n', 'UTF-8')
            new File(params.outDir as String, "latency-${suffix}.csv").setText(latencyLines.join('\n') + '\n', 'UTF-8')
        } catch (Throwable t) {
            grinder.logger.warn('결과 파일 쓰기 실패 — 로그의 OUTCOME_CSV · LATENCY_CSV 줄을 쓴다: {}', t.toString())
        }
    }

    /**
     * 지금까지의 누적 분류 · 지연을 `CSV_SNAPSHOT_BEGIN` · `CSV_SNAPSHOT_END`로 감싸 로그에 찍습니다.
     *
     * 누적이라 **한 프로세스 로그에서 끝까지 찍힌 마지막 덤프 하나만 쓴다** — 받는 쪽
     * (`ngrinder_round.py fetch`)이 그렇게 고른다. 덤프를 모두 합치면 같은 요청이 여러 번 세진다.
     *
     * Returns:
     *     `[OUTCOME_CSV 줄, LATENCY_CSV 줄]`(각각 머리글 포함). 결과 파일에도 같은 내용을 쓴다.
     */
    static List<List<String>> logCsvSnapshot(String seq) {
        List<String> outcomeLines = ['bucket_epoch_sec,label,count']
        counters.keySet().sort().each { String key ->
            String[] parts = key.split('\\|', 2)
            outcomeLines << "${parts[0]},${parts[1]},${counters.get(key).get()}".toString()
        }
        List<String> latencyLines = ['kind,le_ms,count']
        latencies.keySet().sort().each { String key ->
            String[] parts = key.split('\\|', 2)
            latencyLines << "${parts[0]},${parts[1]},${latencies.get(key).get()}".toString()
        }
        // 로그가 정본이다 — 발생기는 회차가 끝나면 terminate라 파일이 같이 사라진다.
        grinder.logger.info('CSV_SNAPSHOT_BEGIN {}', seq)
        outcomeLines.each { grinder.logger.info('OUTCOME_CSV {}', it) }
        latencyLines.each { grinder.logger.info('LATENCY_CSV {}', it) }
        grinder.logger.info('CSV_SNAPSHOT_END {}', seq)
        return [outcomeLines, latencyLines]
    }

    /**
     * 이번 요청이 유사 몫인지 정합니다. `floor((n+1)p) > floor(np)`라 **어느 구간을 잘라도
     * 비율이 p에 붙는다** — 난수로 뽑으면 VUser 수가 적은 회차에서 비율이 흔들린다.
     */
    static boolean isSimilarTurn(long n, int pct) {
        return ((n + 1) * pct).intdiv(100) > (n * pct).intdiv(100)
    }

    /** `recommendation-load.groovy`의 같은 이름 메서드와 같은 식이다 — `[mean-jitter, mean+jitter]` 균등. */
    static long thinkMs(long vuser, long iteration, long mean, long jitter) {
        long span = 2L * jitter + 1L
        return mean - jitter + Math.floorMod(vuser * 7919L + iteration * 104729L, span)
    }

    /** VUser가 투입된 뒤 첫 요청까지 기다릴 시간(ms) — `[0, mean)`. 부하 스크립트와 같은 식이다. */
    static long startOffsetMs(long vuser, long mean) {
        return mean > 0L ? Math.floorMod(vuser * 619L, mean) : 0L
    }

    static void count(String kind, String label) {
        long bucket = Long.parseLong(params.bucketSeconds)
        // Groovy의 `/`는 long끼리도 BigDecimal을 낸다 — 부하 스크립트가 같은 줄에서 터졌다(#211).
        long key = Math.floorDiv(System.currentTimeMillis(), 1000L * bucket) * bucket
        counters.computeIfAbsent("${key}|${kind}:${label}".toString(), { new AtomicLong() }).incrementAndGet()
    }

    static void recordLatency(String kind, long elapsedMs) {
        String le = '+Inf'
        for (long bound : LATENCY_BUCKETS_MS) {
            if (elapsedMs <= bound) {
                le = String.valueOf(bound)
                break
            }
        }
        latencies.computeIfAbsent("${kind}|${le}".toString(), { new AtomicLong() }).incrementAndGet()
    }

    static List<String> readLines(File file) {
        return new String(file.bytes, 'UTF-8').split('\n').collect { it.trim() }.findAll { it }
    }

    static String sha256(File file) {
        return MessageDigest.getInstance('SHA-256').digest(file.bytes).encodeHex().toString()
    }

    /** `recommendation-load.groovy`와 같은 규칙이다 — `param` 위에 `-Dngrinder.<key>`. */
    static Map<String, String> resolveParams() {
        Map<String, String> resolved = new LinkedHashMap<String, String>(DEFAULT_PARAMS)
        // 콘솔 `param`은 워커 JVM의 시스템 프로퍼티로 온다. `grinder.properties`만 보면 값이 버려져
        // `similarPct=unset`으로 시작도 못 한다 — 부하 스크립트가 같은 자리에서 걸렸다(#211).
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

    /** 파일이 없는 채로 도는 회차는 입력이 다른 회차다 — 못 찾으면 바로 멈춘다. */
    static File locateFile(String configured) {
        List<String> candidates = [configured, "./resources/${configured}", "./${configured}"]
        for (String candidate : candidates) {
            File file = new File(candidate as String)
            if (file.isFile()) {
                return file
            }
        }
        throw new IllegalStateException(
            "질의 파일을 못 찾았다. 확인한 경로: ${candidates} (작업 디렉터리 ${new File('.').absolutePath})")
    }

    /** `recommendation-load.groovy`의 같은 이름 메서드와 같은 구현이다 — `parse-check.groovy`가 둘 다 본다. */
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
        if (!text.substring(colon + 1, quote).trim().isEmpty()) {
            return null
        }
        int end = text.indexOf('"', quote + 1)
        return end < 0 ? null : text.substring(quote + 1, end)
    }
}
