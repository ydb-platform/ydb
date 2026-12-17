--!syntax_v1
DELETE FROM ReturningTableExtraValue WHERE key = 2 RETURNING key, value, value2;
