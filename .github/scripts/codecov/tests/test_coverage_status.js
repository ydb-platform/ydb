const test = require('node:test');
const assert = require('node:assert/strict');
const { coverageJobsForAttempt, createCoverageStatus, latestOwnStatuses } = require('../coverage_status.js');

const repository = { owner: 'ydb-platform', repo: 'ydb' };
const prefix = 'https://github.com/ydb-platform/ydb/actions/runs/';
const name = 'coverage/cli [non-blocking]';

test('attempt metadata distinguishes copied, running and queued-then-cancelled jobs', async () => {
  const request = { ...repository, run_id: 42, attempt_number: 2 };
  const cutoff = '2026-12-07T10:08:17Z';
  const github = { rest: { actions: {
    async getWorkflowRunAttempt(params) {
      assert.deepEqual(params, request);
      return { data: { run_started_at: cutoff } };
    },
    async listJobsForWorkflowRunAttempt(params) {
      assert.deepEqual(params, { ...request, per_page: 100 });
      return { data: { jobs: [
        { name: 'SDK coverage', run_attempt: 2, created_at: cutoff,
          started_at: '2026-12-01T10:08:17Z', completed_at: '2026-12-01T10:09:17Z' },
        { name: 'Coverage (cli)', started_at: '2026-12-07T10:37:33Z' },
        { name: 'Workload coverage', started_at: null, completed_at: '2026-12-07T10:09:17Z' },
        { name: 'Detect suites', started_at: cutoff },
      ] } };
    },
  } } };
  const jobs = await coverageJobsForAttempt(github, repository, { run: 42, attempt: 2 });
  assert.deepEqual([...jobs].map(([suite, { executed }]) => [suite, executed]), [
    ['cpp_sdk', false], ['cli', true], ['cli_workload', true],
  ]);
  const unknown = await coverageJobsForAttempt(github, repository, { run: 42, attempt: 2 }, null);
  assert.equal(unknown.get('cpp_sdk').executed, null);
});

test('attempt links stay visible without hiding newer runs from a legacy publisher', async () => {
  const history = [];
  const github = {
    rest: { repos: {
      async createCommitStatus(params) { history.unshift({ ...params, creator: { login: 'github-actions[bot]' } }); },
      listCommitStatusesForRef() {},
    } },
    paginate: { async * iterator() { yield { data: history }; } },
  };
  const params = { ...repository, context: name, state: 'success', description: 'patch 90% (target 80%)' };
  await createCoverageStatus(github, params, prefix, { run: 42, attempt: 1 });
  await createCoverageStatus(github, params, prefix, { run: 42, attempt: 2 }, { run: 42, attempt: 1 });
  assert.deepEqual(history.map(entry => entry.target_url), [
    `${prefix}42/attempts/2`, `${prefix}42/attempts/1`, `${prefix}42`,
  ]);
  // The old publisher only recognizes the bare URL and still sees run 42.
  assert.equal(history.find(({ target_url }) => /^\d+$/.test(target_url.slice(prefix.length))).target_url,
    `${prefix}42`);
  const latest = await latestOwnStatuses(github, repository.owner, repository.repo, 'head', new Set([name]), prefix);
  assert.equal(latest.get(name).attempt, 2);
});

test('a failed compatibility write must not publish an attempt-only status', async () => {
  const urls = [];
  const github = { rest: { repos: { async createCommitStatus({ target_url }) {
    urls.push(target_url);
    throw new Error('injected API error');
  } } } };
  await assert.rejects(createCoverageStatus(github, {}, prefix, { run: 42, attempt: 1 }), /injected API error/);
  assert.deepEqual(urls, [`${prefix}42`]);
});
