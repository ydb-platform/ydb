// Shared by the trusted coverage publisher and retry lifecycle handler.
const componentLabels = new Map([['cli', 'cli'], ['cpp_sdk', 'sdk'], ['cli_workload', 'workload']]);
const suitesByJob = new Map([
  ['CLI coverage', 'cli'], ['SDK coverage', 'cpp_sdk'], ['Workload coverage', 'cli_workload'],
  // Reruns use the workflow definition from the original run.
  ...[...componentLabels.keys()].map(suite => [`Coverage (${suite})`, suite]),
]);

function statusName(suite) {
  return `coverage/${componentLabels.get(suite)} [non-blocking]`;
}

function runPrefix(serverUrl, owner, repo) {
  return `${serverUrl}/${owner}/${repo}/actions/runs/`;
}

function attemptUrl(prefix, run, attempt) {
  return `${prefix}${run}/attempts/${attempt}`;
}

function compareVersion(a, b) {
  return a.run - b.run || a.attempt - b.attempt;
}

async function coverageJobsForAttempt(github, repository, { run, attempt }, runStartedAt) {
  const request = { ...repository, run_id: run, attempt_number: attempt };
  if (runStartedAt === undefined) {
    const { data } = await github.rest.actions.getWorkflowRunAttempt(request);
    runStartedAt = data.run_started_at;
  }
  const cutoff = Date.parse(runStartedAt);
  const { data } = await github.rest.actions.listJobsForWorkflowRunAttempt({ ...request, per_page: 100 });
  const jobs = new Map();
  for (const job of data.jobs) {
    const suite = suitesByJob.get(job.name);
    if (!suite) continue;
    const started = Date.parse(job.started_at);
    const completed = Date.parse(job.completed_at);
    // On partial reruns GitHub gives copied jobs the new attempt number,
    // job ID and created_at, but retains their previous execution times.
    const executed = Number.isFinite(completed) && Number.isFinite(cutoff) ? completed >= cutoff
      : started >= cutoff ? true : null;
    // Ambiguous metadata must not turn a previous report into a current one.
    jobs.set(suite, { job, executed: jobs.has(suite) ? null : executed });
  }
  return jobs;
}

async function latestOwnStatuses(github, owner, repo, head, names, prefix) {
  const statuses = new Map();
  // The endpoint returns statuses newest first. Only the current status from
  // our publisher for each context is relevant, not every prior attempt.
  for await (const { data } of github.paginate.iterator(github.rest.repos.listCommitStatusesForRef, {
    owner, repo, ref: head, per_page: 100,
  })) {
    for (const status of data) {
      const { context: name, creator, target_url: url, state, description } = status;
      if (!names.has(name) || statuses.has(name) || creator?.login !== 'github-actions[bot]' ||
          typeof url !== 'string' || !url.startsWith(prefix)) continue;
      const match = /^([1-9]\d*)(?:\/attempts\/([1-9]\d*))?$/.exec(url.slice(prefix.length));
      if (!match) continue;
      // Older publishers used a bare run URL. Keep recognizing those results,
      // while preferring a numbered rerun of the same run over the legacy URL.
      const run = Number(match[1]);
      const attempt = Number(match[2] ?? 1);
      if (Number.isSafeInteger(run) && Number.isSafeInteger(attempt)) {
        statuses.set(name, { run, attempt, state, description });
      }
    }
    if (statuses.size === names.size) break;
  }
  return statuses;
}

async function createCoverageStatus(github, params, prefix, version, previous) {
  const { run, attempt } = version;
  if (previous?.run !== run) {
    // A rerun pinned to an old workflow recognizes only bare run URLs. Leave
    // a same-context entry in history so it still sees this newer run. The
    // attempt-specific entry below is the one visible on the PR.
    await github.rest.repos.createCommitStatus({ ...params, target_url: `${prefix}${run}` });
  }
  await github.rest.repos.createCommitStatus({ ...params, target_url: attemptUrl(prefix, run, attempt) });
}

module.exports = {
  componentLabels, suitesByJob, statusName, runPrefix, attemptUrl, compareVersion,
  coverageJobsForAttempt, latestOwnStatuses, createCoverageStatus,
};
