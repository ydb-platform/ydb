USE plato;

-- Explicit callables keep predicates inside the flatten chains under test.
$repeated = ($row) -> {
    RETURN YQL::FlatMap($row.items, ($first) -> (
        YQL::FlatMap($first, ($second) -> (
            YQL::OptionalIf($second != 'x', AsStruct($row.key AS key, $second AS item))
        ))
    ));
};

INSERT INTO OutputRepeated
PROCESS NestedInput USING $repeated(TableRow());

$structs = ($row) -> {
    RETURN YQL::FlatMap($row.records, ($item) -> (
        YQL::OptionalIf(NOT ($item.key = 'x'), AsStruct($row.key AS key, $item.key AS item_key))
    ));
};

INSERT INTO OutputStruct
PROCESS NestedInput USING $structs(TableRow());

$guarded = ($row) -> {
    RETURN YQL::FlatListIf($row.key != '800',
        YQL::FlatMap($row.records, ($item) -> (
            YQL::OptionalIf($item.key != 'x', AsStruct($row.key AS key))
        ))
    );
};

INSERT INTO OutputGuarded
PROCESS NestedInput USING $guarded(TableRow());

$interleaved = ($row) -> {
    RETURN YQL::FlatMap($row.items, ($first) -> (
        YQL::FlatListIf($row.key != '800',
            YQL::FlatMap($first, ($second) -> (
                YQL::If($second = 'x',
                    YQL::OptionalIf($row.key != '075', AsStruct($row.key AS key)),
                    YQL::OptionalIf($row.key = '075', AsStruct($row.key AS key))
                )
            ))
        )
    ));
};

INSERT INTO OutputInterleaved
PROCESS NestedInput USING $interleaved(TableRow());

INSERT INTO OutputValueOnly
SELECT AsList(YQL::ListIf(key = '075', key)) AS nested_values
FROM NestedInput;

$equalBranches = ($row) -> {
    $value = AsStruct($row.key AS key);
    RETURN YQL::If($row.key = '075', AsList($value, $value), AsList(AsStruct('other' AS key), $value));
};

INSERT INTO OutputEqualBranches
PROCESS NestedInput USING $equalBranches(TableRow());

$nonEmptyBranches = ($row) -> {
    $value = AsStruct($row.key AS key);
    RETURN YQL::If($row.key = '075',
        AsList($value, $value),
        YQL::If(ListLength($row.records) > 0, AsList($value), AsList($value, $value, $value))
    );
};

INSERT INTO OutputNonEmptyBranches
PROCESS NestedInput USING $nonEmptyBranches(TableRow());

$typedBranches = ($row) -> {
    $value = AsStruct($row.key AS key);
    RETURN YQL::If($row.key = '075',
        YQL::List(ListType(TypeOf($value)), $value, $value),
        YQL::List(ListType(TypeOf($value)), $value)
    );
};

INSERT INTO OutputTypedBranches
PROCESS NestedInput USING $typedBranches(TableRow());

$emptyBranch = ($row) -> {
    $value = AsStruct($row.key AS key);
    RETURN YQL::If($row.key = '075', AsList($value), ListCreate(TypeOf($value)));
};

INSERT INTO OutputEmptyBranch
PROCESS NestedInput USING $emptyBranch(TableRow());
