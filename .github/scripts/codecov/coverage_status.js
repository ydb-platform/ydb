// Shared by the trusted coverage publisher and retry lifecycle handler.
const componentLabels = new Map([['cli', 'cli'], ['cpp_sdk', 'sdk'], ['cli_workload', 'workload']]);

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

async function latestOwnStatuses(github, owner, repo, head, names, prefix) {
  const statuses = new Map();
  // The endpoint returns statuses newest first. Only the current status from
  // our publisher for each context is relevant, not every prior attempt.
  for await (const { data } of github.paginate.iterator(github.rest.repos.listCommitStatusesForRef, {
    owner, repo, ref: head, per_page: 100,
  })) {
    for (const status of data) {
      const { context: name, creator, target_url: url, state } = status;
      if (!names.has(name) || statuses.has(name) || creator?.login !== 'github-actions[bot]' ||
          typeof url !== 'string' || !url.startsWith(prefix)) continue;
      const match = /^([1-9]\d*)(?:\/attempts\/([1-9]\d*))?$/.exec(url.slice(prefix.length));
      if (!match) continue;
      // Older publishers used a bare run URL. Keep recognizing those results,
      // while preferring a numbered rerun of the same run over the legacy URL.
      const run = Number(match[1]);
      const attempt = Number(match[2] ?? 1);
      if (Number.isSafeInteger(run) && Number.isSafeInteger(attempt)) statuses.set(name, { run, attempt, state });
    }
    if (statuses.size === names.size) break;
  }
  return statuses;
}

module.exports = { componentLabels, statusName, runPrefix, attemptUrl, compareVersion, latestOwnStatuses };
