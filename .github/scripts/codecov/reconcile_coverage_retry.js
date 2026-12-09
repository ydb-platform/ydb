// The trusted workflow_run watcher only uses GitHub API metadata. It must not
// check out measured code, download artifacts, or run anything from the PR.
const { setTimeout: delay } = require('node:timers/promises');
const {
  componentLabels, suitesByJob, statusName, runPrefix, compareVersion, latestOwnStatuses,
  coverageJobsForAttempt, createCoverageStatus,
} = require('./coverage_status.js');

const workflowPath = '.github/workflows/cpp_codecov.yml';
const cancelledMessage = 'Cancelled — no measurement';
const activeJobs = new Set(['queued', 'in_progress', 'waiting', 'pending', 'requested']);

function retryable(previous) {
  // Commit statuses have no cancelled/neutral state. The synthetic success
  // written on cancellation is not a measured result and can be superseded.
  return ['error', 'failure', 'pending'].includes(previous.state) ||
    (previous.state === 'success' &&
      previous.description === `${cancelledMessage} (attempt ${previous.attempt})`);
}

async function activeSuites(github, repo, { run, attempt }, candidates, sleep) {
  // The attempt can start before its matrix entries appear in the jobs API.
  for (let check = 0; check < 4; check += 1) {
    const { data } = await github.rest.actions.listJobsForWorkflowRunAttempt({
      ...repo, run_id: run, attempt_number: attempt, per_page: 100,
    });
    const visible = new Set();
    const active = new Set();
    for (const job of data.jobs) {
      if (job.run_attempt != null && job.run_attempt !== attempt) continue;
      const running = !job.conclusion && activeJobs.has(job.status);
      // Re-running Detect also reruns its dependent matrix. The inputs are
      // still pinned to the same PR head; copied Detect jobs are terminal.
      if (job.name === 'Detect suites' && running) return candidates;
      const suite = suitesByJob.get(job.name);
      if (!candidates.has(suite)) continue;
      visible.add(suite);
      if (running) active.add(suite);
    }
    // Copied results from jobs not selected by a partial rerun are already
    // terminal. Only real queued/running matrix entries replace a red status.
    if (visible.size === candidates.size || check === 3) return active;
    await sleep(5000);
  }
}

module.exports = async function reconcileCoverageRetry({ github, context, core, sleep = delay }) {
  const { owner, repo } = context.repo;
  const repository = { owner, repo };
  const fullName = `${owner}/${repo}`;
  const { action, workflow_run: eventRun } = context.payload;
  if (fullName !== 'ydb-platform/ydb' || !['in_progress', 'completed'].includes(action) ||
      eventRun?.path !== workflowPath || eventRun.event !== 'pull_request_target') return;

  const { id: run, run_attempt: attempt, head_sha: head, head_branch: branch } = eventRun;
  const headRepo = eventRun.head_repository?.full_name;
  if (!Number.isSafeInteger(run) || run <= 0 || !Number.isSafeInteger(attempt) || attempt < 2 ||
      typeof head !== 'string' || !/^[a-f0-9]{40}$/.test(head) ||
      typeof headRepo !== 'string' || !/^[a-z0-9-]+\/[a-z0-9_.-]+$/i.test(headRepo) ||
      typeof branch !== 'string' || !branch.trim() || /[\x00-\x1f\x7f]/.test(branch)) return;

  const start = action === 'in_progress';
  async function liveRun() {
    // A delayed completion still owns its exact pending status after another
    // retry starts, unless that newer retry has already superseded it.
    const request = { ...repository, run_id: run };
    const { data } = start ? await github.rest.actions.getWorkflowRun(request)
      : await github.rest.actions.getWorkflowRunAttempt({ ...request, attempt_number: attempt });
    if (data.id !== run || data.run_attempt !== attempt || data.head_sha !== head ||
        data.path !== workflowPath || data.event !== 'pull_request_target' ||
        data.head_branch !== branch || data.head_repository?.full_name !== headRepo ||
        data.status !== action) return null;
    return data;
  }
  const observed = await liveRun();
  if (!observed || (!start && !observed.conclusion)) return;
  const cancelled = !start && observed.conclusion === 'cancelled';

  const prefix = runPrefix(context.serverUrl, owner, repo);
  const version = { run, attempt };
  const all = [...componentLabels.keys()];
  const loadStatuses = suites => latestOwnStatuses(github, owner, repo, head,
    new Set([...suites].map(statusName)), prefix);
  const canWrite = (previous, cancelledSuite = false) => {
    if (previous?.run !== run) return false;
    const order = compareVersion(previous, version);
    if (start) return order < 0 && retryable(previous);
    if (order === 0) return previous.state === 'pending';
    return cancelledSuite && order < 0 && retryable(previous);
  };
  const statuses = await loadStatuses(all);
  let candidates = new Set(all.filter(suite => canWrite(statuses.get(statusName(suite)))));
  const cancelledSuites = new Set();
  if (cancelled) {
    // The run can be cancelled before the in-progress watcher publishes
    // pending. An older status then needs positive evidence that its suite
    // was cancelled in this attempt; a partial retry also lists copied jobs.
    const earlier = new Set(all.filter(suite =>
      !candidates.has(suite) && canWrite(statuses.get(statusName(suite)), true)));
    if (earlier.size) {
      try {
        const jobs = await coverageJobsForAttempt(github, repository, version, observed.run_started_at);
        for (const suite of earlier) {
          const job = jobs.get(suite);
          if (job?.executed !== true || job.job.conclusion !== 'cancelled') continue;
          cancelledSuites.add(suite);
          candidates.add(suite);
        }
      } catch (error) {
        // Already-owned pending statuses can still be closed safely.
        core.warning(`Could not check which coverage jobs were cancelled: ${error.message}`);
      }
    }
  }
  if (!candidates.size) return;

  if (start) {
    candidates = await activeSuites(github, repository, version, candidates, sleep);
    if (!candidates.size) return;
  }

  // A fork's workflow_run.pull_requests may be empty. Resolve the matching
  // open PR from its remote branch, then require exactly the measured head.
  const { data: prs } = await github.rest.pulls.list({
    ...repository, head: `${headRepo.split('/')[0]}:${branch}`, base: 'main', state: 'open', per_page: 100,
  });
  const matching = prs.filter(pr => pr.state === 'open' && pr.head?.sha === head &&
    pr.head.ref === branch && pr.head.repo?.full_name === headRepo &&
    pr.base?.ref === 'main' && pr.base.repo?.full_name === fullName);
  if (matching.length !== 1 || prs.length >= 100) {
    core.info('Skipping retry statuses: no unique open PR for the current attempt head.');
    return;
  }

  // The start/completion events can be delayed. Recheck after the API lookups,
  // while serialized with the normal publisher for this commit.
  const live = await liveRun();
  if (!live || (!start && !live.conclusion)) return;
  const latest = await loadStatuses(candidates);
  const state = start ? 'pending' : ['cancelled', 'success', 'neutral', 'skipped'].includes(live.conclusion)
    ? 'success' : 'error';
  const message = start ? 'Rerunning coverage' : live.conclusion === 'cancelled'
    ? cancelledMessage : state === 'success'
      ? 'Completed — no measurement' : 'Patch coverage could not be measured';
  const errors = [];
  for (const suite of candidates) {
    const name = statusName(suite);
    const previous = latest.get(name);
    if (!canWrite(previous, live.conclusion === 'cancelled' && cancelledSuites.has(suite))) continue;
    try {
      await createCoverageStatus(github, {
        ...repository, sha: head, context: name, state, description: `${message} (attempt ${attempt})`,
      }, prefix, version, previous);
    } catch (error) {
      const problem = `Could not update retry status for ${name}: ${error.message}`;
      core.warning(problem);
      errors.push(problem);
    }
  }
  if (errors.length) throw new Error(errors.join('\n'));
};
