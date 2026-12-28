# YDB CLI changelog fragments

Add one Markdown file here for each user-visible change. Internal changes,
tests, and hidden commands or options need no entry.

Choose a unique, descriptive name using lowercase letters, digits, and hyphens.
Use the suffix that describes the change.

| Suffix | Example |
| --- | --- |
| `.feature.md` | `bridge-set-s3-keys.feature.md` |
| `.improvement.md` | `cluster-config-dry-run.improvement.md` |
| `.bugfix.md` | `scheme-rmdir-escaping.bugfix.md` |

Write one short paragraph in English describing what changed for the user.
Omit the heading, bullet, version, and PR number. For example,

```markdown
Fixed `ydb scheme rmdir --recursive` for paths containing backticks or backslashes.
```

Creating the file by hand is enough. To preview all pending changes, run
the following command from `ydb/apps/ydb/` with [pipx](https://pipx.pypa.io/) installed.

```sh
pipx run --spec towncrier==25.8.0 towncrier build --draft --version Unreleased
```

The release workflow adds the version and entries to [CHANGELOG.md](../CHANGELOG.md)
and removes the included fragments in the same commit. Leave that file to the workflow.
