PRAGMA YqlSelect = 'force';

                SELECT l.id, r.id FROM `/Root/l` AS l FULL JOIN `/Root/r` AS r
                ON l.k = r.k AND r.v > 25 ORDER BY l.id, r.id;
