PRAGMA YqlSelect = 'force';

                SELECT l.id, r.id FROM (SELECT * FROM `/Root/l` WHERE id = 1) AS l
                FULL JOIN (SELECT * FROM `/Root/r` WHERE id = 1) AS r
                ON l.v > r.v ORDER BY l.id, r.id;
