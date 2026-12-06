const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs/promises');
const os = require('node:os');
const path = require('node:path');
const publish = require('../publish_patch_checks.js');

const head = 'a'.repeat(40);
const owner = 'ydb-platform', repo = 'ydb';
const suites = ['cli', 'cpp_sdk', 'cli_workload'];

async function fixture(t) {
  const resultDir = await fs.mkdtemp(path.join(os.tmpdir(), 'patch-checks-'));
  t.after(() => fs.rm(resultDir, { recursive: true, force: true }));
  const pr = { number: 123, head: { sha: head }, state: 'open', base: { ref: 'main', repo: { full_name: owner + '/' + repo } } };
  const checks = [];
  const api = {
    listForRef: () => { throw new Error('Must paginate check runs'); },
    async create(params) {
      assert.equal(params.head_sha, head);
      checks.push({ ...params, id: checks.length + 1, app: { slug: 'github-actions' } });
    },
    async update(params) {
      assert.equal(params.head_sha, undefined);
      Object.assign(checks.find(c => c.id === params.check_run_id), params);
    },
  };
  const args = {
    github: {
      rest: {
        checks: api,
        pulls: { async get(params) { assert.deepEqual(params, { owner, repo, pull_number: 123 }); return { data: pr }; } },
      },
      async paginate(method, params) {
        assert.equal(method, api.listForRef);
        assert.deepEqual(params, { owner, repo, ref: head, check_name: params.check_name, filter: 'all', per_page: 100 });
        return checks.filter(c => c.name === params.check_name);
      },
    },
    context: { repo: { owner, repo }, payload: { pull_request: { number: 123, head: { sha: head } } },
      serverUrl: 'https://github.com', runId: 456 },
    core: { info() {}, warning() {} }, suites, head, resultDir,
  };
  const write = (suite, conclusion, title) => fs.writeFile(path.join(resultDir, suite + '.json'),
    JSON.stringify({ conclusion, output: { title, summary: 'Measured by the trusted checker.' } }));
  return { args, checks, pr, write };
}

test('one completed check per selected suite, preserving its own verdict and English title', async t => {
  const { args, checks, write } = await fixture(t);
  const verdicts = [
    ['cli', 'success', '92.00% of changed lines covered (target 80.00%)'],
    ['cpp_sdk', 'failure', '75.00% of changed lines covered (target 80.00%)'],
    ['cli_workload', 'neutral', 'No changed lines measured'],
  ];
  await Promise.all(verdicts.map(v => write(...v)));
  await publish(args);
  assert.deepEqual(checks.map(c => [c.name, c.conclusion, c.output.title]), verdicts.map((v, i) =>
    ['Patch coverage / ' + ['CLI', 'SDK', 'workload'][i], ...v.slice(1)]));
  assert.ok(checks.every(c => c.status === 'completed' &&
    c.details_url === 'https://github.com/ydb-platform/ydb/actions/runs/456'));
});

test('updates only its own PR check on reruns, not another app, PR, or newer result', async t => {
  const { args, checks, write } = await fixture(t);
  args.suites = ['cli'];
  await write('cli', 'failure', 'Below target');
  await publish(args);
  const ours = checks[0];
  checks.unshift({ ...ours, id: 2, app: { slug: 'codecov' } },
    { ...ours, id: 3, external_id: 'cpp-codecov:pr-999:cli:999' });
  await write('cli', 'success', 'At target');
  await publish(args);
  assert.equal(ours.conclusion, 'success');
  args.context.runId++;
  await publish(args);
  args.context.runId--;
  await write('cli', 'failure', 'Stale verdict');
  await publish(args);
  assert.equal(checks.length, 3);
  assert.equal(ours.output.title, 'At target');
  assert.deepEqual(checks.slice(0, 2).map(c => c.conclusion), ['failure', 'failure']);
});

test('does not publish for a stale SHA, closed or retargeted PR', async t => {
  const { args, checks, pr } = await fixture(t);
  for (const change of [{ state: 'closed' }, { state: 'open', base: { ref: 'release' } },
    { base: { ref: 'main', repo: { full_name: 'someone/ydb' } } }, { head: { sha: 'b'.repeat(40) } }]) {
    Object.assign(pr, change);
    await publish(args);
    assert.equal(checks.length, 0);
  }
});

test('a measurement error shows no fabricated percentage and does not hide other results', async t => {
  const { args, checks, write } = await fixture(t);
  await write('cli', 'not-a-conclusion', '100%');
  await write('cli_workload', 'success', 'At target');
  await assert.rejects(publish(args), /Missing or invalid patch coverage results: cli, cpp_sdk/);
  assert.deepEqual(checks.map(c => c.output.title), [
    'Patch coverage could not be measured', 'Patch coverage could not be measured', 'At target']);
});

test('rejects unknown suites and surfaces GitHub API errors', async t => {
  const { args, checks, write } = await fixture(t);
  await assert.rejects(publish({ ...args, suites: ['../outside'] }), /Invalid patch coverage components/);
  await write('cli', 'success', 'At target');
  args.github.rest.checks.create = async () => { throw new Error('Missing checks: write'); };
  await assert.rejects(publish(args), /Missing checks: write/);
  assert.equal(checks.length, 0);
});
