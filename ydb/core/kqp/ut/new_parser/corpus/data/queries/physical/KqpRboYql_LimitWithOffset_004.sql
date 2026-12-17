PRAGMA YqlSelect = "force"; declare $limit as Uint64; declare $offset as Uint64; select a from `/Root/olap` limit $limit offset $offset;
