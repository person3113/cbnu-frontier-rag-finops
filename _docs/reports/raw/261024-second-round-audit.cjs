/**
 * #290 판정 보고서의 수치를 보존된 CSV·스냅샷에서 다시 계산한다.
 * 저장소 루트에서 Node로 실행하며 네트워크나 측정 스택을 사용하지 않는다.
 * #289 요약과 독립 계산을 대조하고, 표본·전수·회차 전체의 분모를 분리해 JSON으로 출력한다.
 */
const fs = require('node:fs');
const path = require('node:path');
const crypto = require('node:crypto');
const assert = require('node:assert/strict');
const root = __dirname;
const hashes = {};
function read(name) {
  const text = fs.readFileSync(path.join(root, name), 'utf8').replace(/\r\n/g, '\n');
  hashes[name] = crypto.createHash('sha256').update(text).digest('hex');
  return text;
}
const json = name => JSON.parse(read(name));
function csv(name) {
  const lines = read(name).trim().split('\n');
  const header = lines.shift().split(',');
  return lines.filter(line => line && !line.startsWith(header[0])).map(line =>
    Object.fromEntries(line.split(',').map((value, i) => [header[i], value])));
}
const sum = values => values.reduce((a, b) => a + b, 0);
const total = values => sum(Object.values(values || {}));
const bins = [0, 50, 100, 200, 300, 500, 750, 1000, 1100, 1150, 1200,
  1300, 1500, 1750, 2000, 2500, 3000, 4000, 5000, 6000, 8000, 10000,
  15000, 20000, 30000, 60000];
const summary = json('261024-parallelism-sweep-summary.json');
const rounds = [
  { date: '260924', roundKey: 'inmemory-c-vu1000' },
  { date: '261007', roundKey: 'kafka-c-vu1000' },
  ...summary.points,
];
const fixed = [];
const results = rounds.map((round, index) => {
  const { date, roundKey: key } = round;
  const name = kind => `${date}-${kind}-${key}`;
  const meta = json(`${name('ngrinder')}.json`);
  const start = Math.floor(meta.result.startTime / 1000) + 390;
  const end = start + 480;
  const inWindow = t => t >= start && t < end;
  const rows = csv(`${name('queue')}.csv`).filter(row =>
    inWindow(Date.parse(row.DateTime.replace(' ', 'T') + 'Z') / 1000));
  assert.equal(rows.length, 240, `${date}/${key}: sample count`);
  assert(rows.every(row => Number(row.vuser) === 1000), `${key}: VUser`);
  assert.equal(meta.result.status.name, 'FINISHED');
  const tests = sum(rows.map(row => Number(row.Tests)));
  const errors = sum(rows.map(row => Number(row.Errors)));
  const mean = sum(rows.map(row => Number(row.Tests) * Number(row['Mean_Test_Time_(ms)']))) / tests;
  const outcomeRows = csv(`${name('outcome')}.csv`);
  const windowOutcomes = {};
  const allOutcomes = {};
  for (const row of outcomeRows) {
    allOutcomes[row.label] = (allOutcomes[row.label] || 0) + Number(row.count);
    if (inWindow(Number(row.bucket_epoch_sec))) {
      windowOutcomes[row.label] = (windowOutcomes[row.label] || 0) + Number(row.count);
    }
  }
  const hist = csv(`${name('latency')}.csv`).filter(row =>
    inWindow(Number(row.bucket_epoch_sec)) && ['ANSWERED', 'NO_EVIDENCE'].includes(row.label));
  const n = sum(hist.map(row => Number(row.count)));
  assert.equal(n, (windowOutcomes.ANSWERED || 0) + (windowOutcomes.NO_EVIDENCE || 0));
  function meanBound(lower) {
    if (!n) return null;
    return sum(hist.map(row => {
      const upper = Number(row.le_ms);
      assert(bins.includes(upper), `${key}: unknown latency bin`);
      return Number(row.count) * (lower ? bins[bins.indexOf(upper) - 1] : upper);
    })) / n;
  }
  const config = json(`${name('config')}.json`);
  const delta = fn => total(fn(config.after)) - total(fn(config.before));
  const metricText = read(`${name('metrics-api')}-before.txt`);
  const runtime = metricText.match(/jvm_info\{[^\n]*version="([^"]+)"/)[1];
  const heap = Number(metricText.match(/jvm_memory_max_bytes\{area="heap",id="G1 Old Gen"\} ([^\n]+)/)[1]);
  const applied = structuredClone(config.before.applied);
  for (const knob of ['impl', 'parallelism', 'capacity', 'dlq_capacity']) delete applied.dispatch[knob];
  assert.deepEqual(config.before.applied, config.after.applied, `${key}: setting drift`);
  const request = structuredClone(meta.request);
  const load = Object.fromEntries(['agentCount', 'vuserPerAgent', 'processes', 'threads', 'duration',
    'samplingInterval', 'useRampUp', 'rampUpType', 'rampUpInitCount', 'rampUpInitSleepTime',
    'rampUpStep', 'rampUpIncrementInterval'].map(k => [k, request[k]]));
  const params = read(`${name('runparam')}.txt`);
  const scriptSha = params.match(/recommendation-load.groovy=([0-9a-f]{64})/)[1];
  if (index >= 2) {
    fixed.push({ applied, load, runtime, heap, scriptSha, queriesSha256: config.before.queriesSha256 });
    assert.equal(tests, round.successfulRequests);
    assert.equal(errors, round.errors);
    assert(Math.abs(mean - round.meanIncludingDegradedMs) < 0.000001);
    assert.deepEqual(windowOutcomes, round.generatorClassification.outcome.window);
    assert.equal(n, round.nonDegradedHistogramMean.n);
    assert(Math.abs(meanBound(true) - round.nonDegradedHistogramMean.mean_lower_ms) < 0.000001);
    const folderKey = [
      'q289-r2-inmemory-p3', 'q289-r2-inmemory-p6', 'q289-r5-inmemory-p12',
      'q289-r5-kafka-p3', 'q289-r5-kafka-p6', 'q289-r5-kafka-p12',
    ][index - 2];
    const folder = `${date}-ai-capacity-${folderKey}`;
    const host = read(`${folder}/${folderKey}-host-before.txt`);
    assert(host.includes('instanceType=m7i-flex.large'));
    assert(host.includes(`cbnu-frontier-api:${summary.imageTag}`));
    const preflight = read(`${folder}/${folderKey}-preflight-remote.txt`);
    assert(preflight.includes(`Digest: ${summary.images.ai}`));
    const chunks = read(`${folder}/ai/${folderKey}-ai-chunks.sha256`);
    for (const input of summary.inputs.slice(0, 2)) assert(chunks.includes(input.sha256));
    const corpus = read(`${folder}/ai/${folderKey}-ai-corpus.txt`);
    assert(corpus.includes('rag_documents_before=0'));
    assert(corpus.includes('collection_count=25991'));
    assert(corpus.includes('backend=stub completed=True'));
  }
  const dispatch = delta(v => v.queue.dispatch);
  const degraded = Object.fromEntries(['QUEUE_SATURATED', 'WAIT_TIMEOUT', 'AI_PATH_FAILED'].map(reason =>
    [reason, (config.after.degraded?.[`reason=${reason}`] || 0) - (config.before.degraded?.[`reason=${reason}`] || 0)]));
  const server = {
    dispatchAttempts: dispatch, degraded,
    nonDegraded: dispatch - total(degraded),
    process: delta(v => v.queue.processCount), aiOutcomes: delta(v => v.aiServer.outcome),
    orphaned: delta(v => v.waiting.resultOrphaned),
    queueWaitMeanMs: 1000 * delta(v => v.queue.waitSeconds) / delta(v => v.queue.waitCount),
    pendingAfter: config.after.waiting.pending,
  };
  let kafka = null;
  if (key.startsWith('kafka')) {
    const before = json(`${name('kafka')}-before.json`);
    const after = json(`${name('kafka')}-after.json`);
    // #289 원본 요약의 그룹 구조를 별도로 검증한다. 과거 회차도 같은 스냅샷 키를 쓴다.
    const groupsBefore = before.groups;
    const groupsAfter = after.groups;
    assert(groupsBefore && groupsAfter, `${key}: missing groups`);
    {
      kafka = Object.fromEntries(Object.keys(groupsBefore).map(group => [group, {
        memberIdsUnchanged: JSON.stringify(groupsBefore[group].members.map(x => x.consumerId).sort()) ===
          JSON.stringify(groupsAfter[group].members.map(x => x.consumerId).sort()),
        lagAfter: groupsAfter[group].lagTotal,
        logEndDelta: sum(groupsAfter[group].offsets.map(x => x.logEnd)) -
          sum(groupsBefore[group].offsets.map(x => x.logEnd)),
      }]));
    }
  }
  return { date, key, windowEpochSeconds: [start, end], samples: rows.length,
    tests, errors, errorRate: errors / (tests + errors), tps: (tests + errors) / 480,
    meanIncludingDegradedMs: mean, nonDegradedHistogram: { n, lowerMs: meanBound(true), upperMs: meanBound(false) },
    windowOutcomes, classificationCount: total(windowOutcomes), allOutcomes, server, kafka,
    runtime, heap, applied, load, scriptSha, queriesSha256: config.before.queriesSha256 };
});
for (const value of fixed) assert.deepEqual(value, fixed[0], 'six-point fixed inputs');
for (const [file, sha] of Object.entries(summary.sourcesSha256CanonicalLf)) {
  const content = fs.readFileSync(file.replace(/\\/g, path.sep), 'utf8').replace(/\r\n/g, '\n');
  assert.equal(crypto.createHash('sha256').update(content).digest('hex'), sha, file);
}
const result = { issue: 290, specVersion: summary.specVersion,
  method: 'UTC second precision; [start+390,start+870); Tests-weighted means; 30s histogram buckets; whole-round server deltas',
  verifiedSummarySources: Object.keys(summary.sourcesSha256CanonicalLf).length,
  rounds: results, sourcesSha256CanonicalLf: hashes };
if (process.argv.includes('--check')) {
  assert.deepEqual(result, JSON.parse(fs.readFileSync(path.join(root, '261024-second-round-audit.json'), 'utf8')));
  console.log(`PASS: ${results.length} rounds, ${Object.keys(hashes).length} audit sources, 111 sweep source hashes`);
} else {
  process.stdout.write(JSON.stringify(result, null, 2) + '\n');
}
