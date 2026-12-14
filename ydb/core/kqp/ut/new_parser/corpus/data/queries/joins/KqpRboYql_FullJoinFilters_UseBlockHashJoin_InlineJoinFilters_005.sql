PRAGMA YqlSelect = 'force';

                SELECT l.id, r.id FROM `/Root/l` AS l
                FULL JOIN (SELECT * FROM `/Root/r` WHERE id < 0) AS r
                ON l.k = r.k AND l.v > r.v ORDER BY l.id, r.id;
