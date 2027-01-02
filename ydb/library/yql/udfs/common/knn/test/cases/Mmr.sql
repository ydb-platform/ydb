$query = Knn::ToBinaryStringFloat([1.0f, 0.0f]);
$near = Knn::ToBinaryStringFloat([4.0f, 3.0f]);
$other = Knn::ToBinaryStringFloat([0.0f, -1.0f]);
$opposite = Knn::ToBinaryStringFloat([-1.0f, 0.0f]);

$pool = [
    ($other, 1ul),
    ($near, 2ul),
    ($opposite, 3ul),
    ($near, 4ul)
];

-- The first pick uses relevance even at weight 0. Later rounds consider every previous pick.
SELECT
    Knn::Mmr($query, $pool, 3ul, 0.0) AS diverse,
    Knn::Mmr($query, $pool, 3ul, 0.3) AS balanced,
    Knn::Mmr($query, $pool, 9ul, 1.0) AS nearest,
    Knn::Mmr($query, $pool, 0ul, 0.5) AS zero_limit,
    Knn::Mmr($query, ListTake($pool, 0), 2ul, 0.5) AS empty_pool;

$stored = ListMap($pool, ($item) -> {
    RETURN (Just(Untag($item.0, "FloatVector")), AsStruct($item.1 AS id, 42 AS score));
});

SELECT
    Knn::Mmr($query, $stored, 2ul, 0.3) AS documents,
    Knn::Mmr(Nothing(String?), $stored, 2ul, 0.3) IS NULL AS missing_query,
    Knn::Mmr($query, Nothing(List<Tuple<String, Uint64>>?), 2ul, 0.5) IS NULL AS missing_list;

$bytes = Knn::ToBinaryStringInt8([1t, 0t]);
SELECT Knn::Mmr($bytes, [($bytes, Nothing(Utf8?)), ($bytes, Just("second"u))], 2ul, 0.5) AS labels;
