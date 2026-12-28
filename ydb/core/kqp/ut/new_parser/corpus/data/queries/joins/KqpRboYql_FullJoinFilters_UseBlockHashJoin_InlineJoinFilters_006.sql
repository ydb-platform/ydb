UPSERT INTO `/Root/l` (id, k, v) VALUES
    (1, 1, 10), (2, 2, 30), (3, 2, 50), (4, 3, 40), (5, 5, NULL), (6, NULL, 60), (7, 7, 70);
UPSERT INTO `/Root/r` (id, k, v) VALUES
    (1, 1, 20), (2, 2, 20), (3, 2, 40), (4, 4, 30), (5, 5, 10), (6, NULL, 50), (8, 8, 80);
