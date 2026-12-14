`ydb tools restore` now returns `BAD_REQUEST` for any destination path containing a standalone `..` component, such as `--path /Root/old/../copy`. Use `--path /Root/copy` for that destination.
