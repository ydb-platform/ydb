PRAGMA YqlSelect = "force"; declare $limit as Uint64; select a from `/Root/olap` order by a limit $limit;
