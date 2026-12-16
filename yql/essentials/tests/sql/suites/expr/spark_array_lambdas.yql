$increment = ($x) -> ($x + 1);
$add_index = ($x, $i) -> ($x + $i);
$greater_than_one = ($x) -> ($x > 1);
$even_index = ($x, $i) -> ($i % 2 == 0);

$evaluate = ($items) -> (
    AsStruct(
        Spark::array_transform($items, $increment) AS transformed,
        Spark::array_transform_indexed($items, $add_index) AS transformed_indexed,
        Spark::array_filter($items, $greater_than_one) AS filtered,
        Spark::filter($items, $greater_than_one) AS filtered_alias,
        Spark::array_filter_indexed($items, $even_index) AS filtered_indexed,
        Spark::array_exists($items, $greater_than_one) AS any_match,
        Spark::array_forall($items, $greater_than_one) AS all_match
    )
);

SELECT
    $evaluate(ListCreate(Int32)) AS empty,
    $evaluate([1, 2, 3]) AS nonempty
;

-- Reading past the decisive element must fail even if the predicate is skipped.
$checked_items = ($stop) -> (
    ListMap(
        ListFromRange(0, 4), ($item) -> (
            Ensure($item, $item <= $stop, 'Read past decisive element: ' || CAST($item AS String))
        )
    )
);

$after_null = ($item) -> (IF($item == 0, Nothing(Bool?), Just($item == 1)));

SELECT
    Spark::array_exists($checked_items(0), ($item) -> ($item == 0)) AS exists_first,
    Spark::array_forall($checked_items(0), ($item) -> ($item != 0)) AS forall_first,
    Spark::array_exists(Just($checked_items(0)), ($item) -> ($item == 0)) AS exists_optional,
    Spark::array_forall(Just($checked_items(0)), ($item) -> ($item != 0)) AS forall_optional,
    Spark::array_exists($checked_items(1), $after_null) AS exists_after_null,
    Spark::array_forall($checked_items(1), ($item) -> (NOT $after_null($item))) AS forall_after_null
;
