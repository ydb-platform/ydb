PRAGMA YqlSelect = 'force';

                SELECT l.id, r.id FROM `/Root/l` AS l FULL JOIN `/Root/r` AS r
                ON l.k = r.k AND l.v > r.v ORDER BY l.id, r.id;
