UPSERT INTO test1 (id, v) VALUES (1, '321'u) RETURNING id, v;
REPLACE INTO test1 (id, v) VALUES (1, '111'u) RETURNING v, id;
