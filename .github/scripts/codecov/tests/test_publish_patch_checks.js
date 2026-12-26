const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs/promises');
const os = require('node:os');
const path = require('node:path');
const publish = require('../publish_patch_checks.js');

const head = 'a'.repeat(40);
const base = 'b'.repeat(40);
const owner = 'ydb-platform', repo = 'ydb';
const suites = ['cli', 'cpp_sdk', 'cli_workload'];
const runUrl = 'https://github.com/ydb-platform/ydb/actions/runs/';
const statusName = component => `coverage/${component} [non-blocking]`;
const codecovUrl = 'https://api.codecov.io/api/v2/github/ydb-platform/repos/ydb';
const uploadsUrl = `${codecovUrl}/commits/${head}/uploads/`;
const upload = (suite, state = 'merged', name = `${suite}-456-1`) => ({ name, state, flags: [suite] });
const comparison = (name, before, after) => ({
  name, base_report_totals: { lines: 10000, coverage: before },
  head_report_totals: { lines: 10001, coverage: after },
});
const cutoff = '2026-03-06T15:00:00Z';
const earlier = '2026-03-06T14:00:00Z';
const coverageJob = (name, conclusion, when) => ({ name, conclusion, started_at: when, completed_at: when });

function mockCodecov(args, uploads, flags, totals = {}) {
  const calls = [];
  args.fetchImpl = async (input, options) => {
    const url = new URL(input);
    calls.push({ url, signal: options?.signal });
    let body;
    if (url.pathname.endsWith('/uploads/')) body = { results: uploads };
    else if (url.pathname.endsWith('/totals/')) body = totals[url.searchParams.get('flag')];
    else body = flags;
    if (body instanceof Error) throw body;
    return { ok: body !== undefined, json: async () => body };
  };
  return calls;
}

async function fixture(t) {
  const resultDir = await fs.mkdtemp(path.join(os.tmpdir(), 'patch-checks-'));
  t.after(() => fs.rm(resultDir, { recursive: true, force: true }));
  const pr = {
    number: 123,
    head: { sha: head },
    state: 'open',
    base: { sha: base, ref: 'main', repo: { full_name: owner + '/' + repo } },
  };
  const statuses = [];
  const pages = [];
  const writes = [];
  const anchors = [];
  const jobs = [];
  const api = {
    listCommitStatusesForRef: () => { throw new Error('Must paginate commit statuses'); },
    async createCommitStatus(params) {
      assert.equal(params.sha, head);
      (params.target_url.includes('/attempts/') ? writes : anchors).push(params);
      statuses.unshift({ ...params, creator: { login: 'github-actions[bot]' } });
    },
  };
  const args = {
    github: {
      rest: {
        repos: api,
        actions: {
          async getWorkflowRunAttempt() { return { data: { run_started_at: cutoff } }; },
          async listJobsForWorkflowRunAttempt() { return { data: { jobs } }; },
        },
        pulls: { async get(params) { assert.deepEqual(params, { owner, repo, pull_number: 123 }); return { data: pr }; } },
      },
      paginate: {
        async *iterator(method, params) {
          assert.equal(method, api.listCommitStatusesForRef);
          assert.deepEqual(params, { owner, repo, ref: head, per_page: 100 });
          yield { data: statuses };
          for (const data of pages) yield { data };
        },
      },
    },
    context: { repo: { owner, repo }, payload: { pull_request: { number: 123, head: { sha: head }, base: { sha: base } } },
      serverUrl: 'https://github.com', runId: 456 },
    core: { info() {}, warning() {} }, suites, head, base, resultDir, attempt: 1,
    fetchImpl: async () => { throw new Error('Tests must not access the network'); },
  };
  const write = (suite, conclusion, description, upload_name = `${suite}-456-${args.attempt}`, report_totals) =>
    fs.writeFile(path.join(resultDir, suite + '.json'),
      JSON.stringify({ conclusion, description, upload_name, report_totals }));
  return { args, statuses, pages, writes, anchors, jobs, pr, write };
}

test('one short non-blocking status per selected component, preserving its own verdict', async t => {
  const { args, writes, write } = await fixture(t);
  const lookup = t.mock.method(args.github.rest.actions, 'getWorkflowRunAttempt');
  await Promise.all([
    write('cli', 'failure', 'patch 75% (target 80%)'),
    write('cpp_sdk', 'success', 'patch 100% (target 80%)'),
    write('cli_workload', 'neutral', 'patch n/a (no measured lines)'),
  ]);
  args.suites = ['cli', 'cpp_sdk'];
  await publish(args);
  assert.equal(lookup.mock.callCount(), 0);
  assert.deepEqual(writes, [
    { owner, repo, sha: head, context: statusName('cli'), state: 'failure',
      description: 'patch 75% (target 80%)', target_url: runUrl + '456/attempts/1' },
    { owner, repo, sha: head, context: statusName('sdk'), state: 'success',
      description: 'patch 100% (target 80%)', target_url: runUrl + '456/attempts/1' },
  ]);
});

test('real patch verdicts retain their color and use an optional per-component total and delta', async t => {
  const { args, writes, write } = await fixture(t);
  args.suites = ['cli', 'cpp_sdk'];
  await Promise.all([
    write('cli', 'failure', 'patch 75% (target 80%)', 'cli-456-1'),
    write('cpp_sdk', 'success', 'patch 100% (target 80%)', 'cpp_sdk-456-1'),
  ]);
  const calls = mockCodecov(args, [upload('cli'), upload('cpp_sdk')], [
    comparison('cpp_sdk', 54.00, 54.38),
    comparison('cli', 39.80, 39.60),
    comparison('cli_workload', 50, 40),
  ]);
  await publish(args);
  assert.deepEqual(writes.map(({ context, state, description }) => [context, state, description]), [
    [statusName('cli'), 'failure', 'patch 75% (target 80%) · total 39.60% (−0.20%)'],
    [statusName('sdk'), 'success', 'patch 100% (target 80%) · total 54.38% (+0.38%)'],
  ]);
  assert.equal(calls.length, 2);
  assert.equal(calls[0].url.href, uploadsUrl);
  assert.equal(calls[1].url.origin + calls[1].url.pathname, codecovUrl + '/compare/flags');
  assert.deepEqual(Object.fromEntries(calls[1].url.searchParams), { base, head });
  assert.ok(calls[0].signal instanceof AbortSignal);
  assert.equal(calls[0].signal, calls[1].signal);
});

test('only exact merged uploads can show totals and only an exact base can show a delta', async t => {
  const { args, writes, write } = await fixture(t);
  await Promise.all(suites.map(suite => write(suite, 'success', 'patch 100% (target 80%)', `${suite}-456-1`)));
  const calls = mockCodecov(args, [
    upload('cli'), upload('cpp_sdk', 'processing'), upload('cli_workload', 'merged', 'cli_workload-455-1'),
  ], [
    { ...comparison('cli', 10, 20), base_report_totals: null },
    comparison('cpp_sdk', 50, 51),
    comparison('cli_workload', 60, 61),
  ]);
  await publish(args);
  assert.equal(calls.length, 2);
  assert.deepEqual(writes.map(({ description }) => description), [
    'patch 100% (target 80%) · total 20.00%', 'patch 100% (target 80%)', 'patch 100% (target 80%)',
  ]);
});

test('no total or verdict change when both the comparison and pinned head total are unavailable', async t => {
  const { args, writes, write } = await fixture(t);
  args.suites = ['cli'];
  await write('cli', 'failure', 'patch 75% (target 80%)', 'cli-456-1');
  const dupe = comparison('cli', 10, 20);
  for (const flags of [[dupe, dupe], new Error('Codecov unavailable')]) {
    const calls = mockCodecov(args, [upload('cli')], flags);
    await publish(args);
    assert.equal(calls.length, 3);
  }
  assert.equal(writes.length, 2);
  assert.ok(writes.every(s => s.state === 'failure' && s.description === 'patch 75% (target 80%)'));
});

test('skips comparison if this exact upload is not yet available', async t => {
  const { args, writes, write } = await fixture(t);
  args.suites = ['cli'];
  await write('cli', 'success', 'patch 100% (target 80%)', 'cli-456-1');
  const calls = mockCodecov(args, [upload('cli', 'merged', 'cli-456-2')], []);
  await publish(args);
  assert.equal(calls.length, 1);
  assert.equal(writes[0].description, 'patch 100% (target 80%)');
});

test('multiple Codecov uploads fall back to the exact local report, without a Codecov delta', async t => {
  const { args, writes, write } = await fixture(t);
  args.suites = ['cli'];
  args.attempt = 2;
  await write('cli', 'neutral', 'patch n/a (no measured lines)', 'cli-456-2', { lines: 10000, hits: 7162 });
  const calls = mockCodecov(args, [upload('cli'), upload('cli', 'merged', 'cli-456-2')], []);
  await publish(args);
  assert.equal(calls.length, 1);
  assert.equal(writes[0].description, 'patch n/a (no measured lines) · total 71.62% (LCOV)');
  assert.equal(writes[0].state, 'success');
});

test('Codecov totals take precedence over locally counted lines', async t => {
  const { args, writes, write } = await fixture(t);
  args.suites = ['cli'];
  await write('cli', 'failure', 'patch 75% (target 80%)', 'cli-456-1', { lines: 4, hits: 3 });
  mockCodecov(args, [upload('cli')], [comparison('cli', 79, 80)]);
  await publish(args);
  assert.equal(writes[0].description, 'patch 75% (target 80%) · total 80.00% (+1.00%)');
  assert.equal(writes[0].state, 'failure');
});

test('missing or malformed LCOV summary cannot fabricate a total', async t => {
  const { args, writes, write } = await fixture(t);
  args.suites = ['cli'];
  const totals = [null, { lines: 0, hits: 0 }, { lines: 3, hits: 4 }, { lines: 10, hits: -1 }, { lines: '4', hits: 1 }];
  for (const summary of totals) {
    await write('cli', 'success', 'patch 80% (target 80%)', 'cli-456-1', summary);
    await publish(args);
  }
  assert.deepEqual(writes.map(({ description }) => description), totals.map(() => 'patch 80% (target 80%)'));
});

test('a rerun uses the same component context so it supersedes the earlier red result', async t => {
  const { args, writes, anchors, write } = await fixture(t);
  args.suites = ['cli'];
  await write('cli', 'failure', 'patch 75% (target 80%)');
  await publish(args);
  args.attempt = 2;
  await write('cli', 'success', 'patch 92% (target 80%)');
  await publish(args);
  assert.deepEqual(writes.map(({ context, state, target_url }) => [context, state, target_url]), [
    [statusName('cli'), 'failure', runUrl + '456/attempts/1'],
    [statusName('cli'), 'success', runUrl + '456/attempts/2'],
  ]);
  assert.deepEqual(anchors.map(({ context, target_url }) => [context, target_url]), [
    [statusName('cli'), runUrl + '456'],
  ]);
});

test('does not replace a newer pending retry status of the same run', async t => {
  const { args, statuses, writes, write } = await fixture(t);
  args.suites = ['cli'];
  statuses.push({
    context: statusName('cli'), target_url: runUrl + '456/attempts/3',
    state: 'pending', creator: { login: 'github-actions[bot]' },
  });
  await write('cli', 'failure', 'patch 75% (target 80%)');
  args.attempt = 2;
  await publish(args);
  assert.equal(writes.length, 0);

  args.attempt = 3;
  await write('cli', 'failure', 'patch 75% (target 80%)');
  await publish(args);
  assert.equal(writes.length, 1);
  assert.equal(writes[0].target_url, runUrl + '456/attempts/3');
  assert.equal(writes[0].state, 'failure');
});

test('a partial rerun leaves a previously published status on the reused suite intact', async t => {
  const { args, statuses, writes, jobs, write } = await fixture(t);
  args.suites = ['cli', 'cpp_sdk'];
  args.attempt = 2;
  statuses.push({ context: statusName('sdk'), target_url: runUrl + '456/attempts/1',
    state: 'success', description: 'patch 100% (target 80%)', creator: { login: 'github-actions[bot]' } });
  jobs.push(coverageJob('CLI coverage', 'success', cutoff), coverageJob('SDK coverage', 'success', earlier));
  await write('cli', 'failure', 'patch 75% (target 80%)', 'cli-456-2');
  await write('cpp_sdk', 'success', 'patch 100% (target 80%)', 'cpp_sdk-456-1');
  await publish(args);
  assert.deepEqual(writes.map(({ context, state, target_url }) => [context, state, target_url]), [
    [statusName('cli'), 'failure', runUrl + '456/attempts/2'],
  ]);
});

test('rerunning only the publisher can recover a verdict from a reused successful job', async t => {
  const { args, statuses, writes, jobs, write } = await fixture(t);
  args.suites = ['cli'];
  args.attempt = 3;
  jobs.push(coverageJob('CLI coverage', 'success', earlier));
  await write('cli', 'success', 'patch 81% (target 80%)', 'cli-456-2');

  for (const [state, description, previousAttempt] of [
    ['error', 'Patch coverage could not be measured (attempt 2)', 2],
    ['success', 'Cancelled — no measurement (attempt 2)', 2],
    ['failure', 'patch 75% (target 80%)', 1],
  ]) {
    statuses.unshift({ context: statusName('cli'), target_url: runUrl + `456/attempts/${previousAttempt}`,
      state, description, creator: { login: 'github-actions[bot]' } });
    await publish(args);
  }
  assert.equal(writes.length, 3);
  assert.ok(writes.every(status => status.target_url === runUrl + '456/attempts/2' && status.state === 'success'));
  statuses.unshift({ context: statusName('cli'), target_url: runUrl + '456/attempts/4',
    state: 'error', creator: { login: 'github-actions[bot]' } });
  await publish(args);
  assert.equal(writes.length, 3);
});

test('never publishes a receipt from a future attempt', async t => {
  const { args, writes, jobs, write } = await fixture(t);
  args.suites = ['cli'];
  args.attempt = 2;
  jobs.push(coverageJob('CLI coverage', 'success', earlier));
  await write('cli', 'success', 'patch 100% (target 80%)', 'cli-456-3');
  await assert.rejects(publish(args), /Missing or invalid patch coverage results: cli/);
  assert.equal(writes[0].state, 'error');
  assert.equal(writes[0].target_url, runUrl + '456/attempts/2');
});

test('a rerun that fails to refresh its upload cannot republish the earlier receipt', async t => {
  const { args, statuses, writes, jobs, write } = await fixture(t);
  args.suites = ['cli', 'cpp_sdk'];
  args.attempt = 2;
  statuses.push({ context: statusName('cli'), target_url: runUrl + '456/attempts/2',
    state: 'pending', creator: { login: 'github-actions[bot]' } });
  jobs.push(coverageJob('CLI coverage', 'failure', cutoff));
  await write('cli', 'success', 'patch 100% (target 80%)', 'cli-456-1', { lines: 4, hits: 3 });
  await write('cpp_sdk', 'success', 'patch 100% (target 80%)', 'cpp_sdk-456-2');
  const calls = mockCodecov(args, [upload('cli')], [comparison('cli', 79, 80)]);
  await assert.rejects(publish(args), /Missing or invalid patch coverage results: cli/);
  assert.equal(calls.length, 1);
  assert.deepEqual(writes.map(({ context, state, description, target_url }) => [context, state, description, target_url]), [
    [statusName('cli'), 'error', 'CLI coverage failed; see job log (attempt 2)', runUrl + '456/attempts/2'],
    [statusName('sdk'), 'success', 'patch 100% (target 80%)', runUrl + '456/attempts/2'],
  ]);
});

test('rerunning only the publisher can recover LCOV saved before a failed upload', async t => {
  const { args, writes, write } = await fixture(t);
  args.suites = ['cli', 'cpp_sdk'];
  args.attempt = 2;
  const actions = args.github.rest.actions;
  actions.getWorkflowRunAttempt = async ({ attempt_number }) =>
    ({ data: { run_started_at: attempt_number === 1 ? earlier : cutoff } });
  const requests = [];
  actions.listJobsForWorkflowRunAttempt = async ({ attempt_number }) => {
    requests.push(attempt_number);
    return { data: { jobs: ['CLI coverage', 'SDK coverage'].map(name =>
      ({ ...coverageJob(name, 'failure', earlier), run_attempt: attempt_number })) } };
  };
  await write('cli', 'success', 'patch 100% (target 80%)', 'cli-456-1');
  await write('cpp_sdk', 'failure', 'patch 70% (target 80%)', 'cpp_sdk-456-1');
  await publish(args);
  assert.deepEqual(requests, [2, 1]);
  assert.deepEqual(writes.map(({ state, target_url }) => [state, target_url]), [
    ['success', runUrl + '456/attempts/1'], ['failure', runUrl + '456/attempts/1'],
  ]);
});

test('a copied failure cannot revive an earlier or unverified LCOV report', async t => {
  const job = coverageJob('CLI coverage', 'failure', earlier);
  const stale = coverageJob('CLI coverage', 'failure', '2026-03-06T13:30:00Z');
  for (const [source, copy] of [
    [job, coverageJob('CLI coverage', 'failure', '2026-03-06T14:30:00Z')], // attempt 2 failed before saving LCOV
    [stale, stale], // the receipt attempt did not execute this job either
    [{ ...job, conclusion: 'success' }, job],
    [job, { ...job, completed_at: '2026-03-06T14:30:00Z' }],
    [{ ...job, started_at: null }, { ...job, started_at: null }],
    [{ ...job, started_at: 0 }, { ...job, started_at: 0 }],
    [null, job], // previous attempt unavailable
  ]) {
    const { args, writes, write } = await fixture(t);
    args.suites = ['cli'];
    args.attempt = 3;
    const actions = args.github.rest.actions;
    actions.getWorkflowRunAttempt = async ({ attempt_number }) =>
      ({ data: { run_started_at: attempt_number === 1 ? earlier : cutoff } });
    actions.listJobsForWorkflowRunAttempt = async ({ attempt_number }) => {
      if (attempt_number === 1 && !source) throw new Error('Jobs API down');
      return { data: { jobs: [attempt_number === 1 ? source : copy] } };
    };
    await write('cli', 'success', 'patch 100% (target 80%)', 'cli-456-1');
    await assert.rejects(publish(args), /Missing or invalid patch coverage results: cli/);
    assert.equal(writes[0].state, 'error');
    assert.equal(writes[0].target_url, runUrl + '456/attempts/3');
  }
});

test('an unverifiable stale receipt is not accepted when the jobs API is down', async t => {
  const { args, writes, write } = await fixture(t);
  args.suites = ['cli'];
  args.attempt = 2;
  args.github.rest.actions.getWorkflowRunAttempt = async () => { throw new Error('Jobs API down'); };
  await write('cli', 'success', 'patch 100% (target 80%)', 'cli-456-1');
  await assert.rejects(publish(args), /Missing or invalid patch coverage results: cli/);
  assert.equal(writes[0].state, 'error');
});

test('a newer status from this workflow is not overwritten by an older run', async t => {
  const { args, pages, statuses, writes, write } = await fixture(t);
  statuses.push({
    context: statusName('sdk'), target_url: runUrl + '999', creator: { login: 'github-actions[bot]' },
  });
  pages.push([{
    context: statusName('cli'), target_url: runUrl + '457', creator: { login: 'github-actions[bot]' },
  }]);
  args.suites = ['cli'];
  await write('cli', 'failure', 'patch 75% (target 80%)');
  await publish(args);
  assert.equal(writes.length, 0);
});

test('another component, app, or repository cannot make a same-head result look stale', async t => {
  const { args, statuses, writes, write } = await fixture(t);
  statuses.push(
    { context: statusName('cli'), target_url: runUrl + '999', creator: { login: 'codecov[bot]' } },
    { context: statusName('cli'), target_url: runUrl.replace('/ydb/', '/other/') + '999',
      creator: { login: 'github-actions[bot]' } },
    { context: statusName('sdk'), target_url: runUrl + '999', creator: { login: 'github-actions[bot]' } },
  );
  args.suites = ['cli'];
  await write('cli', 'success', 'patch 100% (target 80%)');
  await publish(args);
  assert.deepEqual(writes.map(({ context, state }) => [context, state]), [[statusName('cli'), 'success']]);
});

test('an unmeasured patch is not marked red or shown as a made-up percentage', async t => {
  const { args, writes, write } = await fixture(t);
  args.suites = ['cli_workload'];
  await write('cli_workload', 'neutral', 'patch n/a (no measured lines)');
  await publish(args);
  assert.deepEqual(writes.map(({ context, description, state }) => [context, description, state]),
    [[statusName('workload'), 'patch n/a (no measured lines)', 'success']]);
});

test('an unmeasured patch can still show the total and delta from the exact uploads', async t => {
  const { args, writes, jobs, write } = await fixture(t);
  args.suites = ['cli', 'cpp_sdk'];
  await Promise.all([
    write('cli', 'neutral', 'patch n/a (no measured lines)', 'cli-456-2'),
    write('cpp_sdk', 'failure', 'patch 75% (target 80%)', 'cpp_sdk-456-1'),
  ]);
  args.attempt = 2;
  jobs.push(coverageJob('SDK coverage', 'success', earlier));
  const calls = mockCodecov(args, [upload('cli', 'merged', 'cli-456-2'), upload('cpp_sdk')], [
    comparison('cli', 64.25, 71.62),
    { ...comparison('cpp_sdk', 54.00, 54.38), base_report_totals: null },
  ]);
  await publish(args);
  assert.equal(calls.length, 2);
  assert.deepEqual(writes.map(({ context, description, state, target_url }) => [context, description, state, target_url]), [
    [statusName('cli'), 'patch n/a (no measured lines) · total 71.62% (+7.37%)', 'success', runUrl + '456/attempts/2'],
    [statusName('sdk'), 'patch 75% (target 80%) · total 54.38%', 'failure', runUrl + '456/attempts/1'],
  ]);
});

test('a test-only PR can show the pinned head total when main has no report', async t => {
  const { args, writes, write } = await fixture(t);
  args.suites = ['cli'];
  await write('cli', 'neutral', 'patch n/a (no measured lines)', 'cli-456-1');
  const calls = mockCodecov(args, [upload('cli')], undefined, {
    cli: { totals: { lines: 34363, coverage: 71.62 } },
  });
  await publish(args);
  assert.equal(calls.length, 3);
  assert.equal(calls[2].url.origin + calls[2].url.pathname, codecovUrl + '/totals/');
  assert.deepEqual(Object.fromEntries(calls[2].url.searchParams), { sha: head, flag: 'cli' });
  assert.ok(calls.every(({ signal }) => signal === calls[0].signal));
  assert.equal(writes[0].description, 'patch n/a (no measured lines) · total 71.62%');
  assert.equal(writes[0].state, 'success');
});

test('does not publish for a stale SHA, closed or retargeted PR', async t => {
  const { args, writes, pr } = await fixture(t);
  for (const change of [{ state: 'closed' }, { state: 'open', base: { ref: 'release' } },
    { base: { ref: 'main', repo: { full_name: 'someone/ydb' } } },
    { head: { sha: 'c'.repeat(40) }, base: { ref: 'main', repo: { full_name: owner + '/' + repo } } }]) {
    Object.assign(pr, change);
    await publish(args);
    assert.equal(writes.length, 0);
  }
});

test('the current base branch can advance without invalidating the pinned PR measurement', async t => {
  const { args, writes, pr, write } = await fixture(t);
  pr.base.sha = 'c'.repeat(40);
  args.suites = ['cli'];
  await write('cli', 'success', 'patch 100% (target 80%)');
  await publish(args);
  assert.equal(writes.length, 1);
});

test('a measurement error shows no fabricated percentage and does not hide other results', async t => {
  const { args, writes, jobs, write } = await fixture(t);
  jobs.push(coverageJob('CLI coverage', 'success', cutoff), {
    ...coverageJob('SDK coverage', 'failure', cutoff),
    steps: [
      { name: 'Set up job', conclusion: 'success' },
      { name: 'Checkout measured code', conclusion: 'failure' },
      { name: 'Remove YDB credentials', conclusion: 'failure' },
    ],
  });
  await write('cli', 'success', 100);
  await write('cli_workload', 'success', 'patch 100% (target 80%)');
  await assert.rejects(publish(args), /Missing or invalid patch coverage results: cli, cpp_sdk/);
  assert.deepEqual(writes.map(({ state, description }) => [state, description]), [
    ['error', 'Missing or invalid patch result; see Publish coverage statuses (attempt 1)'],
    ['error', 'SDK coverage failed at Checkout measured code (attempt 1)'],
    ['success', 'patch 100% (target 80%)'],
  ]);
});

test('only attributes failures to known steps in this attempt, never to copied or ambiguous jobs', async t => {
  const failed = { ...coverageJob('Workload coverage', 'failure', cutoff),
    steps: [{ name: 'Run suite', conclusion: 'failure' }] };
  const fallback = 'Patch result unavailable; see coverage job log';
  for (const [rows, expected] of [
    [[failed], 'Workload coverage failed at Run suite'],
    [[{ ...failed, conclusion: 'timed_out' }], 'Workload coverage timed out'],
    [[{ ...failed, steps: [{ name: 'untrusted step', conclusion: 'failure' }] }], 'Workload coverage failed; see job log'],
    [[{ ...failed, completed_at: earlier }], fallback],
    [[{ ...failed, run_attempt: 1 }], fallback],
    [[failed, failed], fallback],
    [[], fallback],
  ]) {
    const { args, jobs, writes } = await fixture(t);
    args.suites = ['cli_workload'];
    args.attempt = 2;
    jobs.push(...rows);
    await assert.rejects(publish(args), /Missing or invalid patch coverage results: cli_workload/);
    assert.equal(writes[0].description, `${expected} (attempt 2)`);
    assert.equal(writes[0].target_url, runUrl + '456/attempts/2');
  }
});

test('rejects unknown suites and surfaces GitHub API errors', async t => {
  const { args, writes, write } = await fixture(t);
  await assert.rejects(publish({ ...args, suites: ['../outside'] }), /Invalid patch coverage components/);
  await assert.rejects(publish({ ...args, attempt: '2' }), /Invalid pinned PR base, head or workflow attempt/);
  await write('cli', 'success', 'patch 100% (target 80%)');
  args.github.rest.repos.createCommitStatus = async () => { throw new Error('Missing statuses: write'); };
  await assert.rejects(publish(args), /Missing statuses: write/);
  assert.equal(writes.length, 0);
});

test('a failed component status write does not hide another component verdict', async t => {
  const { args, writes, write } = await fixture(t);
  args.suites = ['cli', 'cpp_sdk'];
  await Promise.all([
    write('cli', 'failure', 'patch 75% (target 80%)'),
    write('cpp_sdk', 'success', 'patch 100% (target 80%)'),
  ]);
  const api = args.github.rest.repos;
  const create = api.createCommitStatus;
  api.createCommitStatus = async params => {
    if (params.context === statusName('cli')) throw new Error('502 Bad Gateway');
    await create(params);
  };
  await assert.rejects(publish(args), /Could not publish coverage\/cli \[non-blocking\]: 502 Bad Gateway/);
  assert.deepEqual(writes.map(({ context, state }) => [context, state]), [[statusName('sdk'), 'success']]);
});

test('does not publish unguarded statuses when listing previous statuses fails', async t => {
  const { args, writes, write } = await fixture(t);
  args.suites = ['cli'];
  await write('cli', 'success', 'patch 100% (target 80%)');
  args.github.paginate.iterator = async function* () { throw new Error('Cannot list previous statuses'); };
  await assert.rejects(publish(args), /Cannot list previous statuses/);
  assert.deepEqual(writes, []);
});
