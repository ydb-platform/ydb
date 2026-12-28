PRAGMA YqlSelect = "force"; declare $limit as Uint64; declare $offset as Uint64; select a from `/Root/row` order by a limit $limit offset $offset;
