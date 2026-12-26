#pragma once

#include "twin_tables.h"

namespace NKikimr::NKqp::NNullablePk {

// Tables `/Root/kv_*` (a Int64, b Int64, v Int32, PRIMARY KEY (a, b)) with both key columns nullable.
TTwins CreateKeyValue(TTwinTables& test, const std::vector<ui32>& shardCounts, const TString& hashColumns = "a");

// Leaves 15 rows, v is unique. In key order (NULL is the smallest key):
//   (NULL, NULL, 1) (NULL, 0, 2) (NULL, 1, 3) (NULL, 5, 4) (-1, NULL, 14) (-1, 1, 15) (0, NULL, 5) (0, 0, 6) (0, 5, 7)
//   (1, NULL, 8) (1, 1, 9) (1, 5, 10) (2, NULL, 11) (2, 0, 12) (5, 5, 13)
// They come from eight writes with interleaved keys, so a column shard keeps them in portions that intersect, three
// of the rows have an older version in another portion and three more rows are written and then deleted.
void FillKeyValue(TTwinTables& test, const TTwins& twins);

// The rows FillKeyValue leaves, as `SELECT a, b, v ... ORDER BY a, b` returns them.
TString KeyValueRows();

// SELECTs over the rows FillKeyValue leaves, with `$T` for the table: every form of a condition on the key columns
// that the range extractor turns into key ranges and forms it cannot, read forwards, backwards and with a limit.
std::vector<TString> KeyValueFilterQueries();

// Tables `/Root/abc_*` (a Int64, b Int64, c Int64, v Int32, PRIMARY KEY (a, b, c)) with every key column nullable,
// hashed by the whole key.
TTwins CreateThreeColumnKey(TTwinTables& test, const std::vector<ui32>& shardCounts);

// Leaves 27 rows: every key with a of (NULL, 1, 2), b of (NULL, 0, 5) and c of (NULL, 5, 7). v is the place of the row
// in key order, from 1: (NULL, NULL, NULL, 1) (NULL, NULL, 5, 2) (NULL, NULL, 7, 3) (NULL, 0, NULL, 4) ...
// (1, NULL, NULL, 10) (1, NULL, 5, 11) (1, NULL, 7, 12) (1, 0, NULL, 13) ... (2, 5, 7, 27).
// The rows come from writes with interleaved keys, four of them have an older version in another portion and three
// more rows are written and then deleted.
void FillThreeColumnKey(TTwinTables& test, const TTwins& twins);

// SELECTs over the rows FillThreeColumnKey leaves, with `$T` for the table: a NULL cell in the middle of a point, of
// a key prefix and of a range bound, read forwards, backwards and with a limit.
std::vector<TString> ThreeColumnKeyQueries();

}   // namespace NKikimr::NKqp::NNullablePk
