UPSERT INTO test1 (id, v) VALUES (2, '321'u) RETURNING id, v;
REPLACE INTO test1 (id, v) VALUES (2, '111'u) RETURNING v, id;
