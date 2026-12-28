PRAGMA warning('disable', '4510');
PRAGMA AnsiInForEmptyOrNullableItemsCollections;

$rowType = Struct<key: Utf8?>;
$keys = AsTuple(AsAtom('key'));

SELECT
    YQL::RangeComputeFor($rowType, ($r) -> (($r.key < '\x80') ?? FALSE), $keys) AS lt,
    YQL::RangeComputeFor($rowType, ($r) -> (($r.key <= '\x80') ?? FALSE), $keys) AS le,
    YQL::RangeComputeFor($rowType, ($r) -> (($r.key < '\x80\x00') ?? FALSE), $keys) AS lt_invalid_continuation,
    YQL::RangeComputeFor($rowType, ($r) -> (($r.key < '\xdf\xc0') ?? FALSE), $keys) AS lt_next_range,
    YQL::RangeComputeFor($rowType, ($r) -> (($r.key < '\xff') ?? FALSE), $keys) AS lt_past_end,
    YQL::RangeComputeFor($rowType, ($r) -> (($r.key > '\x80') ?? FALSE), $keys) AS gt,
    YQL::RangeComputeFor($rowType, ($r) -> (($r.key >= '\x80') ?? FALSE), $keys) AS ge,
    YQL::RangeComputeFor($rowType, ($r) -> (($r.key > '\xff') ?? FALSE), $keys) AS gt_past_end,
    YQL::RangeComputeFor($rowType, ($r) -> (($r.key >= '\xff') ?? FALSE), $keys) AS ge_past_end,
    YQL::RangeComputeFor($rowType, ($r) -> (($r.key == '\x80') ?? FALSE), $keys) AS eq,
    YQL::RangeComputeFor($rowType, ($r) -> (($r.key != '\x80') ?? FALSE), $keys) AS ne,
    YQL::RangeComputeFor($rowType, ($r) -> (($r.key IN ('\x80', '\xff')) ?? FALSE), $keys) AS invalid_in,
    YQL::RangeComputeFor($rowType, ($r) -> (($r.key IN ('\x80', 'a', '\xff', NULL)) ?? FALSE), $keys) AS mixed_in
;
