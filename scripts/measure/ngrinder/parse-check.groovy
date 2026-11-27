/*
 * 시나리오 스크립트(#209)의 응답 분류 로직을 nGrinder 없이 확인하는 검사기다.
 *
 * 레이어/역할: 측정 하네스의 자체 검증. 회차에는 실려 가지 않는다
 * 상위(실행자): 사람 — 회차 전, 또는 `recommendation-load.groovy`를 손댄 뒤
 * 워크플로우 단계: [문법 · 분류 · think time · 로그 크기와 전수 덤프 확인] -> 스모크 -> 본 측정
 *
 * BUSINESS: **저하를 에러로 세지 않는다**(ADR-007)가 성립하려면 본문의 `outcome`을 실제로
 *           읽어 내야 한다. 그 파싱이 틀리면 회차가 끝난 뒤에야 드러나고, 그때는 부하를 다시
 *           걸어야 한다. nGrinder 클래스에 기대지 않고 정적 헬퍼만 소스에서 떼어 내 돌리는
 *           이유는, 로컬에 nGrinder 런타임이 없어도 이 확인은 할 수 있어야 해서다.
 */
import org.codehaus.groovy.control.CompilationUnit
import org.codehaus.groovy.control.Phases

File src = new File(args[0])
List<String> lines = src.readLines('UTF-8')

def cu = new CompilationUnit()
cu.addSource(src)
cu.compile(Phases.CONVERSION)
def classNode = cu.getAST().getClasses()[0]
def method = classNode.getMethods('extractJsonString')[0]
String body = lines[(method.lineNumber - 1)..(method.lastLineNumber - 1)].join('\n')

def shell = new GroovyShell()
def extract = shell.evaluate("""
${body}
return this.&extractJsonString
""")

def cases = [
  ['{"outcome":"ANSWERED","answer":"대전 실내라면 ...","items":[{"contentId":"126508","title":"국립중앙과학관"}],"degradedReason":null}', 'ANSWERED', null],
  ['{"outcome":"NO_EVIDENCE","answer":null,"items":[],"degradedReason":null}', 'NO_EVIDENCE', null],
  ['{"outcome":"DEGRADED","answer":null,"items":[],"degradedReason":"QUEUE_SATURATED"}', 'DEGRADED', 'QUEUE_SATURATED'],
  ['{"outcome":"DEGRADED","answer":null,"items":[],"degradedReason":"WAIT_TIMEOUT"}', 'DEGRADED', 'WAIT_TIMEOUT'],
  ['{"outcome" : "DEGRADED" , "degradedReason" : "AI_PATH_FAILED"}', 'DEGRADED', 'AI_PATH_FAILED'],
  ['{"timestamp":"2026-09-16T00:00:00Z","code":"QUERY_TOO_LONG"}', null, null],
  ['', null, null],
]

int failed = 0
cases.each { c ->
  def outcome = extract(c[0], 'outcome')
  def reason = extract(c[0], 'degradedReason')
  boolean ok = (outcome == c[1] && reason == c[2])
  if (!ok) { failed++ }
  println "${ok ? 'ok  ' : 'FAIL'} outcome=${outcome} reason=${reason}  <- ${c[0].take(60)}"
}
// think time 수열(#342) — `apps/ai/tests/test_preliminary_load.py`의 기대값과 같아야 한다.
// 예비 회차(Python)와 본 측정(nGrinder)이 같은 박자로 요청해야 두 원본을 나란히 읽을 수 있다.
def helper = { String name ->
  def m = classNode.getMethods(name)[0]
  lines[(m.lineNumber - 1)..(m.lastLineNumber - 1)].join('\n')
}
def timing = shell.evaluate("""
${helper('thinkMs')}
${helper('startOffsetMs')}
return [this.&thinkMs, this.&startOffsetMs]
""")
def thinkCases = [[0, 0, 2500], [7, 3, 2751], [999, 1000, 3054], [123456, 77, 2970]]
thinkCases.each { c ->
  long got = timing[0](c[0] as long, c[1] as long, 3000L, 500L)
  boolean ok = got == c[2]
  if (!ok) { failed++ }
  println "${ok ? 'ok  ' : 'FAIL'} thinkMs(${c[0]}, ${c[1]}) = ${got} (기대 ${c[2]})"
}
[[0, 0], [1, 619], [150, 2850], [999, 381]].each { c ->
  long got = timing[1](c[0] as long, 3000L)
  boolean ok = got == c[1]
  if (!ok) { failed++ }
  println "${ok ? 'ok  ' : 'FAIL'} startOffsetMs(${c[0]}) = ${got} (기대 ${c[1]})"
}

// 실제 기록·복사 함수를 동시에 돌려 count/sum 원자성과 초 경계를 검증한다(#450).
def exactClass = shell.classLoader.parseClass("""
class ExactProbe {
    static final Object exactLock = new Object()
    static Map<String, long[]> exact = new HashMap<String, long[]>()
    ${helper('recordExact')}
    ${helper('exactRows')}
}
""")
exactClass.recordExact('ANSWERED', 389999L, 7L)
exactClass.recordExact('ANSWERED', 390000L, 11L)
exactClass.recordExact('ANSWERED', 869999L, 13L)
exactClass.recordExact('ANSWERED', 870000L, 17L)
assert exactClass.exactRows() == ['389,ANSWERED,1,7', '390,ANSWERED,1,11',
                                '869,ANSWERED,1,13', '870,ANSWERED,1,17']
def writers = (1..8).collect {
    Thread.start { (1..2000).each { exactClass.recordExact('NO_EVIDENCE', 400000L, 123L) } }
}
while (writers.any { it.alive }) {
    exactClass.exactRows().findAll { it.contains('NO_EVIDENCE') }.each {
        def parts = it.split(',')
        assert parts[3].toLong() == parts[2].toLong() * 123L
    }
}
writers.each { it.join() }
assert exactClass.exactRows().contains('400,NO_EVIDENCE,16000,1968000')
println 'ok   exact completion boundaries and concurrent snapshot count/sum'

// 870초·325 TPS/10프로세스를 압축 재생한다. HTTP·대기·Controller 없이 실제 덤프 함수를 쓴다.
// 로그 접두사도 바이트에 포함해 기존 1MB 회전을 재현하고, 종료 전/후 전수 행을 비교한다(#466).
def snapshotClass = shell.classLoader.parseClass("""
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicLong
import java.util.concurrent.TimeUnit
class SnapshotProbe {
    static final Object exactLock = new Object()
    static Map<String, long[]> exact = new HashMap<String, long[]>()
    static counters = new ConcurrentHashMap<String, AtomicLong>()
    static latencies = new ConcurrentHashMap<String, AtomicLong>()
    static final long EXACT_SNAPSHOT_FROM_MS = ${classNode.getField('EXACT_SNAPSHOT_FROM_MS').initialExpression.text}L
    static long processStartedNanos = System.nanoTime()
    static params = [runKey: 'dx-inmemory-t200-p12-vu1000-obs1-imp0-r1']
    static grinder = [agentNumber: 0, processNumber: 0, logger: new CapturedLogger()]
    ${helper('recordExact')}
    ${helper('exactRows')}
    ${helper('logCsvSnapshot')}
}
class CapturedLogger {
    List<String> lines = []
    void info(String format, Object... values) {
        values.each { format = format.replaceFirst('\\\\{\\\\}', java.util.regex.Matcher.quoteReplacement(it.toString())) }
        lines << '2026-11-12 01:00:00,000 INFO  [csv-snapshot] ' + format
    }
}
""")
def logger = snapshotClass.grinder.logger
snapshotClass.logCsvSnapshot('boundary-before', 809_999L)
assert !logger.lines.any { it.contains('EXACT_META ') }
logger.lines.clear()
snapshotClass.logCsvSnapshot('boundary-at', 810_000L)
assert logger.lines.any { it.contains('EXACT_META ') }
logger.lines.clear()
long startSec = 1794412800L
long total = 0L
long legacyBytes = 0L
int periodicExact = 0
List<String> beforeFinal = []
(0..<870).each { int second ->
    // 한 워커 평균 32.5 TPS: 정상 응답과 빠른 포화 거절이 섞인 고TPS 회차.
    int rejected = 22 + second % 2
    long sec = startSec + second
    (1..10).each { snapshotClass.recordExact('ANSWERED', sec * 1000L, 1_100_000_000L) }
    (1..rejected).each { snapshotClass.recordExact('DEGRADED:QUEUE_SATURATED', sec * 1000L, 50_000_000L) }
    total += 10 + rejected
    long bucket = Math.floorDiv(sec, 30L) * 30L
    [ANSWERED: 10, 'DEGRADED:QUEUE_SATURATED': rejected].each { label, n ->
        snapshotClass.counters.computeIfAbsent("${bucket}|${label}".toString(), { new java.util.concurrent.atomic.AtomicLong() }).addAndGet(n)
    }
    ['ANSWERED|1150': 5, 'ANSWERED|1200': 5, 'DEGRADED:QUEUE_SATURATED|50': rejected].each { label, n ->
        snapshotClass.latencies.computeIfAbsent("${bucket}|${label}".toString(), { new java.util.concurrent.atomic.AtomicLong() }).addAndGet(n)
    }
    if ((second + 1) % 30 == 0) {
        int offset = logger.lines.size()
        snapshotClass.logCsvSnapshot(String.valueOf((second + 1).intdiv(30)), (second + 1) * 1000L)
        List<String> dumped = new ArrayList<String>(logger.lines.subList(offset, logger.lines.size()))
        boolean hasExact = dumped.any { it.contains('EXACT_META ') }
        assert hasExact == (second + 1 >= 810)
        assert dumped.any { it.contains('OUTCOME_CSV ') }
        assert dumped.any { it.contains('LATENCY_CSV ') }
        if (hasExact) { periodicExact++; beforeFinal = dumped }
        legacyBytes += (dumped.join('\n') + '\n').getBytes('UTF-8').length
        if (!hasExact) {
            legacyBytes += snapshotClass.exactRows().sum { row ->
                ('2026-11-12 01:00:00,000 INFO  [csv-snapshot] EXACT_CSV ' + row + '\n').getBytes('UTF-8').length
            }
        }
    }
}
int finalOffset = logger.lines.size()
snapshotClass.logCsvSnapshot('final', 870_000L)
List<String> finalLines = logger.lines.subList(finalOffset, logger.lines.size())
assert finalLines.findAll { it.contains('EXACT_CSV ') } == beforeFinal.findAll { it.contains('EXACT_CSV ') }
assert finalLines.last().endsWith('CSV_SNAPSHOT_END final')
assert periodicExact == 3
long logBytes = (logger.lines.join('\n') + '\n').getBytes('UTF-8').length
assert legacyBytes > 1_000_000L
assert logBytes < 1_000_000L
println "ok   870s / 325 TPS: worker log ${logBytes} B < 1MB (old periodic dumps > ${legacyBytes} B), ${total} completions"
if (args.length > 1) {
    new File(args[1]).setText(logger.lines.join('\n') + '\n', 'UTF-8')
}
logger.lines.clear()
snapshotClass.logCsvSnapshot('final', 1000L)
assert logger.lines.any { it.contains('EXACT_META ') }
assert logger.lines.any { it.contains('EXACT_CSV ') }
println 'ok   short rounds still emit final exact dump'

println failed == 0 ? 'ALL OK' : "FAILED ${failed}"
System.exit(failed == 0 ? 0 : 1)
