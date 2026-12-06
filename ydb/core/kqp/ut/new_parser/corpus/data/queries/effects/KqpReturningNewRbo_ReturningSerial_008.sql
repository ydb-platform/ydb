--!syntax_v1
DELETE FROM ReturningTable WHERE key <= 3 RETURNING key, value
