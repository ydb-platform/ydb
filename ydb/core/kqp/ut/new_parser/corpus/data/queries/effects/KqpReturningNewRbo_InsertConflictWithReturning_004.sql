INSERT INTO `/Root/ReturningConflictTable` (key, value) VALUES
    (1u, "ok"u), (101u, "conflict"u), (102u, "ok2"u)
RETURNING *;
