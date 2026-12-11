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

function mockCodecov(args, uploads, flags) {
  const calls = [];
  args.fetchImpl = async (input, options) => {
    const url = new URL(input);
    calls.push({ url, signal: options?.signal });
    const body = url.pathname.endsWith('/uploads/') ? { results: uploads } : flags;
    if (body instanceof Error) throw body;
    return { ok: true, json: async () => body };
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
  const api = {
    listCommitStatusesForRef: () => { throw new Error('Must paginate commit statuses'); },
    async createCommitStatus(params) {
      assert.equal(params.sha, head);
      writes.push(params);
      statuses.unshift({ ...params, creator: { login: 'github-actions[bot]' } });
    },
  };
  const args = {
    github: {
      rest: {
        repos: api,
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
    core: { info() {}, warning() {} }, suites, head, base, resultDir,
    fetchImpl: async () => { throw new Error('Tests must not access the network'); },
  };
  const write = (suite, conclusion, description, upload_name) => fs.writeFile(path.join(resultDir, suite + '.json'),
    JSON.stringify({ conclusion, description, upload_name }));
  return { args, statuses, pages, writes, pr, write };
}

test('one short non-blocking status per selected component, preserving its own verdict', async t => {
  const { args, writes, write } = await fixture(t);
  await Promise.all([
    write('cli', 'failure', 'patch 75% (target 80%)'),
    write('cpp_sdk', 'success', 'patch 100% (target 80%)'),
    write('cli_workload', 'neutral', 'patch n/a (no measured lines)'),
  ]);
  args.suites = ['cli', 'cpp_sdk'];
  await publish(args);
  assert.deepEqual(writes, [
    { owner, repo, sha: head, context: statusName('cli'), state: 'failure',
      description: 'patch 75% (target 80%)', target_url: runUrl + '456' },
    { owner, repo, sha: head, context: statusName('sdk'), state: 'success',
      description: 'patch 100% (target 80%)', target_url: runUrl + '456' },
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

test('never substitutes other uploads, unmerged uploads, or a flag without comparable totals', async t => {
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
  assert.ok(writes.every(s => s.description === 'patch 100% (target 80%)'));
});

test('ambiguous and unavailable comparisons omit the total without retries or result changes', async t => {
  const { args, writes, write } = await fixture(t);
  args.suites = ['cli'];
  await write('cli', 'failure', 'patch 75% (target 80%)', 'cli-456-1');
  const dupe = comparison('cli', 10, 20);
  for (const flags of [[dupe, dupe], new Error('Codecov unavailable')]) {
    const calls = mockCodecov(args, [upload('cli')], flags);
    await publish(args);
    assert.equal(calls.length, 2);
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

test('a rerun uses the same component context so it supersedes the earlier red result', async t => {
  const { args, writes, write } = await fixture(t);
  args.suites = ['cli'];
  await write('cli', 'failure', 'patch 75% (target 80%)');
  await publish(args);
  await write('cli', 'success', 'patch 92% (target 80%)');
  await publish(args);
  assert.deepEqual(writes.map(({ context, state }) => [context, state]), [
    [statusName('cli'), 'failure'], [statusName('cli'), 'success'],
  ]);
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
  const { args, writes, write } = await fixture(t);
  await write('cli', 'success', 100);
  await write('cli_workload', 'success', 'patch 100% (target 80%)');
  await assert.rejects(publish(args), /Missing or invalid patch coverage results: cli, cpp_sdk/);
  assert.deepEqual(writes.map(({ state, description }) => [state, description]), [
    ['error', 'Patch coverage could not be measured'], ['error', 'Patch coverage could not be measured'],
    ['success', 'patch 100% (target 80%)'],
  ]);
});

test('rejects unknown suites and surfaces GitHub API errors', async t => {
  const { args, writes, write } = await fixture(t);
  await assert.rejects(publish({ ...args, suites: ['../outside'] }), /Invalid patch coverage components/);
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
