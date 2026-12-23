const test = require('node:test');
const assert = require('node:assert/strict');
const reconcile = require('../reconcile_coverage_retry.js');

const owner = 'ydb-platform', repo = 'ydb';
const repository = `${owner}/${repo}`;
const head = 'a'.repeat(40);
const forkOwner = 'pnv1', branch = 'improve-cli-coverage-2';
const fork = { full_name: `${forkOwner}/ydb`, owner: { login: forkOwner } };
const workflowPath = '.github/workflows/cpp_codecov.yml';
const run = 456, attempt = 2;
const runUrl = `https://github.com/${repository}/actions/runs/${run}`;
const attemptUrl = `${runUrl}/attempts/${attempt}`;
const statusName = label => `coverage/${label} [non-blocking]`;
const attemptStarted = '2026-12-09T12:00:00Z';

function status(label, state, target_url = runUrl, login = 'github-actions[bot]') {
  return { context: statusName(label), state, target_url, creator: { login } };
}

function job(suite, status, conclusion = null) {
  const names = { cli: 'CLI coverage', cpp_sdk: 'SDK coverage', cli_workload: 'Workload coverage' };
  return { name: names[suite], status, conclusion, run_attempt: attempt, run_id: run };
}

function fixture(action = 'in_progress', conclusion = null, currentAttempt = attempt) {
  const writes = [], statuses = [], jobs = [], sleeps = [];
  const snapshot = {
    id: run,
    run_attempt: currentAttempt,
    run_started_at: attemptStarted,
    path: workflowPath,
    event: 'pull_request_target',
    status: action,
    conclusion,
    head_sha: head,
    head_branch: branch,
    head_repository: fork,
    repository: { full_name: repository },
    // Fork runs do not necessarily include pull request references in this payload.
    pull_requests: [],
  };
  const live = structuredClone(snapshot);
  const archived = structuredClone(snapshot);
  const pr = {
    number: 61033,
    state: 'open',
    head: { sha: head, ref: branch, repo: fork },
    base: { ref: 'main', repo: { full_name: repository } },
  };
  const pulls = [pr];
  const expectRepo = params => {
    assert.equal(params.owner, owner);
    assert.equal(params.repo, repo);
  };
  const rest = {
    actions: {
      async getWorkflowRun(params) {
        expectRepo(params);
        assert.equal(params.run_id, run);
        return { data: live };
      },
      async getWorkflowRunAttempt(params) {
        expectRepo(params);
        assert.equal(params.run_id, run);
        assert.equal(params.attempt_number, currentAttempt);
        return { data: archived };
      },
      async listJobsForWorkflowRunAttempt(params) {
        expectRepo(params);
        assert.equal(params.run_id, run);
        assert.equal(params.attempt_number, currentAttempt);
        return { data: { jobs, total_count: jobs.length } };
      },
    },
    pulls: {
      async list(params) {
        expectRepo(params);
        assert.equal(params.head, `${forkOwner}:${branch}`);
        assert.equal(params.base, 'main');
        assert.equal(params.state, 'open');
        return { data: pulls };
      },
    },
    repos: {
      async listCommitStatusesForRef(params) {
        expectRepo(params);
        assert.equal(params.ref, head);
        return { data: statuses };
      },
      async createCommitStatus(params) {
        expectRepo(params);
        assert.equal(params.sha, head);
        writes.push(params);
        statuses.unshift({ ...params, creator: { login: 'github-actions[bot]' } });
      },
    },
  };
  const page = response => response.data.jobs || response.data;
  const paginate = Object.assign(async (method, params) => page(await method(params)), {
    async *iterator(method, params) { yield { data: page(await method(params)) }; },
  });
  const args = {
    github: { rest, paginate },
    context: {
      repo: { owner, repo },
      eventName: 'workflow_run',
      serverUrl: 'https://github.com',
      payload: { action, workflow_run: snapshot, repository: { full_name: repository } },
    },
    core: { info() {}, warning() {} },
    sleep: async ms => { sleeps.push(ms); },
  };
  return { args, snapshot, live, archived, pr, pulls, writes, statuses, jobs, sleeps };
}

test('marks only a selected rerun pending and points to its new attempt', async () => {
  const { args, jobs, statuses, writes } = fixture();
  statuses.push(status('cli', 'success'), status('sdk', 'failure'), status('workload', 'error'));
  jobs.push(
    { name: 'Detect suites', status: 'completed', conclusion: 'success', run_attempt: attempt },
    job('cli', 'completed', 'success'), job('cpp_sdk', 'in_progress'), job('cli_workload', 'completed', 'skipped'),
  );

  await reconcile(args);

  assert.equal(writes.length, 1);
  assert.equal(writes[0].context, statusName('sdk'));
  assert.equal(writes[0].state, 'pending');
  assert.equal(writes[0].target_url, attemptUrl);
  assert.match(writes[0].description, /attempt 2/i);
});

test('also recognizes a coverage job from before the display-name change', async () => {
  const { args, jobs, statuses, writes } = fixture();
  statuses.push(status('cli', 'error'));
  jobs.push({ ...job('cli', 'in_progress'), name: 'Coverage (cli)' });

  await reconcile(args);

  assert.deepEqual(writes.map(item => [item.context, item.state]), [[statusName('cli'), 'pending']]);
});

test('rerunning detection updates earlier failures before its matrix jobs exist', async () => {
  const { args, jobs, sleeps, statuses, writes } = fixture();
  statuses.push(status('cli', 'error'), status('sdk', 'failure'), status('workload', 'success'));
  jobs.push({ name: 'Detect suites', status: 'queued', conclusion: null, run_attempt: attempt });

  await reconcile(args);

  assert.deepEqual(sleeps, []);
  assert.deepEqual(writes.map(item => [item.context, item.state, item.target_url]), [
    [statusName('cli'), 'pending', attemptUrl], [statusName('sdk'), 'pending', attemptUrl],
  ]);
});

test('checks fork, branch, exact open PR head and current run identity before publishing', async () => {
  for (const change of [
    ({ pr }) => { pr.head = { ...pr.head, sha: 'b'.repeat(40) }; },
    ({ pr }) => { pr.head = { ...pr.head, repo: { full_name: 'someone/ydb' } }; },
    ({ pr }) => { pr.head = { ...pr.head, ref: 'unrelated' }; },
    ({ pr }) => { pr.base = { ...pr.base, ref: 'stable' }; },
    ({ pr }) => { pr.state = 'closed'; },
    ({ live }) => { live.run_attempt = attempt + 1; },
    ({ live }) => { live.head_sha = 'b'.repeat(40); },
    ({ live }) => { live.status = 'completed'; },
    ({ snapshot }) => { snapshot.path = '.github/workflows/unrelated.yml'; },
    ({ snapshot }) => { snapshot.event = 'push'; },
  ]) {
    const f = fixture();
    f.jobs.push(job('cpp_sdk', 'in_progress'));
    f.statuses.push(status('sdk', 'failure'));
    change(f);

    await reconcile(f.args);

    assert.deepEqual(f.writes, []);
  }
});

test('does not publish for an ambiguous fork pull request', async () => {
  const { args, jobs, statuses, pr, pulls, writes } = fixture();
  jobs.push(job('cpp_sdk', 'in_progress'));
  statuses.push(status('sdk', 'failure'));
  pulls.push({ ...pr, number: pr.number + 1 });

  await reconcile(args);

  assert.deepEqual(writes, []);
});

test('delayed starts do not replace results already published for this or a newer attempt', async () => {
  const { args, jobs, statuses, writes } = fixture();
  jobs.push(job('cli', 'in_progress'), job('cpp_sdk', 'in_progress'), job('cli_workload', 'in_progress'));
  statuses.push(
    status('cli', 'success', attemptUrl),
    status('sdk', 'failure', `${runUrl}/attempts/3`),
    status('workload', 'failure', runUrl.replace(/456$/, '457')),
  );

  await reconcile(args);

  assert.deepEqual(writes, []);
});

test('a later retry reopens a cancelled status, not a genuine success or other synthetic success', async () => {
  const { args, jobs, statuses, writes } = fixture('in_progress', null, 3);
  for (const suite of ['cli', 'cpp_sdk', 'cli_workload']) {
    jobs.push({ ...job(suite, 'queued'), run_attempt: 3 });
  }
  statuses.push(
    { ...status('cli', 'success', attemptUrl), description: 'Cancelled — no measurement (attempt 2)' },
    { ...status('sdk', 'success', attemptUrl), description: 'patch 100% (target 80%)' },
    { ...status('workload', 'success', attemptUrl), description: 'Completed — no measurement (attempt 2)' },
  );

  await reconcile(args);

  assert.deepEqual(writes.map(item => [item.context, item.state, item.target_url]), [
    [statusName('cli'), 'pending', `${runUrl}/attempts/3`],
  ]);
});

test('does not overwrite pending a second time for a duplicate notification', async () => {
  const { args, jobs, statuses, writes } = fixture();
  jobs.push(job('cpp_sdk', 'queued'));
  statuses.push(status('sdk', 'failure'));

  await reconcile(args);
  await reconcile(args);

  assert.equal(writes.length, 1);
});

test('allows time for retry jobs to become visible without resetting other results', async () => {
  const { args, jobs, sleeps, statuses, writes } = fixture();
  statuses.push(status('sdk', 'failure'), status('workload', 'success'));
  args.sleep = async ms => {
    sleeps.push(ms);
    jobs.push(job('cpp_sdk', 'queued'));
  };

  await reconcile(args);

  assert.equal(sleeps.length, 1);
  assert.deepEqual(writes.map(item => [item.context, item.target_url]), [[statusName('sdk'), attemptUrl]]);
});

test('a newer verdict arriving while job metadata is delayed wins over the start event', async () => {
  const { args, jobs, statuses, writes } = fixture();
  statuses.push(status('sdk', 'failure'));
  args.sleep = async () => {
    jobs.push(job('cpp_sdk', 'in_progress'));
    statuses.unshift(status('sdk', 'success', attemptUrl));
  };

  await reconcile(args);

  assert.deepEqual(writes, []);
});

test('cancellation without job metadata closes only own pending statuses of this attempt', async () => {
  const { args, statuses, writes } = fixture('completed', 'cancelled');
  statuses.push(
    status('cli', 'pending', attemptUrl),
    status('sdk', 'pending', `${runUrl}/attempts/1`),
    status('workload', 'failure', `${runUrl}/attempts/1`),
    status('docs', 'pending', attemptUrl, 'someone-else'),
  );

  await reconcile(args);

  assert.equal(writes.length, 1);
  assert.equal(writes[0].context, statusName('cli'));
  assert.equal(writes[0].state, 'success');
  assert.equal(writes[0].target_url, attemptUrl);
  assert.match(writes[0].description, /cancelled.*no measurement.*attempt 2/i);
});

test('a failed jobs lookup does not prevent already-owned pending statuses from closing', async () => {
  const { args, statuses, writes } = fixture('completed', 'cancelled');
  statuses.push(status('cli', 'pending', attemptUrl), status('sdk', 'failure', runUrl));
  args.github.rest.actions.listJobsForWorkflowRunAttempt = async () => { throw new Error('Jobs API down'); };

  await reconcile(args);

  assert.deepEqual(writes.map(({ context, state }) => [context, state]), [[statusName('cli'), 'success']]);
});

test('a cancelled suite supersedes earlier red when the start event was missed', async () => {
  const { args, jobs, statuses, writes } = fixture('completed', 'cancelled');
  jobs.push(
    { ...job('cli', 'completed', 'cancelled'), started_at: null, completed_at: '2026-12-09T12:00:01Z' },
    // Copied jobs can still have this run_attempt and a new created_at.
    {
      ...job('cpp_sdk', 'completed', 'cancelled'), created_at: attemptStarted,
      started_at: '2026-12-09T10:00:00Z', completed_at: '2026-12-09T10:00:01Z',
    },
    { ...job('cli_workload', 'completed', 'cancelled'), started_at: attemptStarted },
  );
  statuses.push(
    status('cli', 'failure'), status('sdk', 'error'), status('workload', 'failure', attemptUrl),
  );

  await reconcile(args);
  await reconcile(args);

  assert.deepEqual(writes.map(item => [item.context, item.state, item.target_url, item.description]), [
    [statusName('cli'), 'success', attemptUrl, 'Cancelled — no measurement (attempt 2)'],
  ]);
});

test('a late cancellation clears only old pending state even after another retry starts', async () => {
  const { args, live, statuses, writes } = fixture('completed', 'cancelled');
  Object.assign(live, { run_attempt: 3, status: 'in_progress', conclusion: null });
  statuses.push(
    status('cli', 'pending', attemptUrl),
    status('sdk', 'pending', `${runUrl}/attempts/3`),
    status('workload', 'success', `${runUrl}/attempts/3`),
  );

  await reconcile(args);

  assert.deepEqual(writes.map(item => [item.context, item.target_url]), [[statusName('cli'), attemptUrl]]);
  assert.match(writes[0].description, /cancelled.*no measurement.*attempt 2/i);
});

test('moves a previous pending status forward only for a suite rerunning now', async () => {
  const { args, jobs, statuses, writes } = fixture();
  jobs.push(job('cli', 'completed', 'cancelled'), job('cpp_sdk', 'queued'));
  statuses.push(
    status('cli', 'pending', `${runUrl}/attempts/1`),
    status('sdk', 'pending', `${runUrl}/attempts/1`),
  );

  await reconcile(args);

  assert.deepEqual(writes.map(item => [item.context, item.state, item.target_url]), [
    [statusName('sdk'), 'pending', attemptUrl],
  ]);
});

test('failure leaves no stale pending when the retry ended before publishing a measurement', async () => {
  const { args, statuses, writes } = fixture('completed', 'failure');
  statuses.push(status('cli', 'pending', attemptUrl), status('sdk', 'success', attemptUrl));

  await reconcile(args);

  assert.equal(writes.length, 1);
  assert.equal(writes[0].context, statusName('cli'));
  assert.equal(writes[0].state, 'error');
  assert.equal(writes[0].target_url, attemptUrl);
  assert.match(writes[0].description, /attempt 2/i);
});
