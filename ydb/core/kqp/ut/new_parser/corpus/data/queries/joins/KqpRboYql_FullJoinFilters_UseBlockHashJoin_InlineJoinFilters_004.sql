PRAGMA YqlSelect = 'force';

                SELECT COUNT(*) FROM `/Root/l` AS l FULL JOIN `/Root/r` AS r
                ON l.k = r.k AND l.v > r.v;
