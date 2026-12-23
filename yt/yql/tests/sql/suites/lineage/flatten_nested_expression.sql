USE plato;

-- Explicit callables keep both flatten stages visible to lineage analysis.
$extract = ($row) -> {
    RETURN YQL::FlatMap($row.items, ($list) -> (
        YQL::FlatMap($list, ($record) -> (
            Just(AsStruct($record.key AS member, $record.key || '!' AS computed))
        ))
    ));
};

INSERT INTO Output
PROCESS Input USING $extract(TableRow());
