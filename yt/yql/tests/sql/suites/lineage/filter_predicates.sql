USE plato;

INSERT INTO OutputFiltered
SELECT key FROM (
    SELECT key, subkey, CAST(subkey AS Int32) + 1 AS renamed
    FROM Input WHERE value = 'abc' OR value = 'ddd'
) WHERE renamed > 0 AND subkey = '1';

INSERT INTO OutputConstant
SELECT 1 AS literal FROM Input WHERE value = 'abc';

INSERT INTO OutputValueOnly
SELECT CASE WHEN value = 'abc' THEN key ELSE subkey END AS key FROM Input;

$rowChoice = ($row) -> {
    RETURN YQL::If(
        $row.subkey = '1',
        YQL::Just(AsStruct($row.key AS chosen)),
        YQL::Just(AsStruct($row.value AS chosen))
    );
};

INSERT INTO OutputRowChoice
PROCESS Input USING $rowChoice(TableRow());

$listChoice = ($row) -> {
    RETURN YQL::If(
        $row.subkey = '1',
        AsList(AsStruct($row.key AS chosen)),
        YQL::If(
            $row.key = '075',
            AsList(AsStruct($row.value AS chosen)),
            AsList(AsStruct($row.subkey AS chosen))
        )
    );
};

INSERT INTO OutputListChoice
PROCESS Input USING $listChoice(TableRow());

$rowGuard = ($row) -> {
    RETURN YQL::If(
        $row.subkey = '1',
        YQL::Just(AsStruct($row.key AS chosen)),
        YQL::OptionalIf($row.value = 'abc', AsStruct($row.value AS chosen))
    );
};

INSERT INTO OutputRowGuard
PROCESS Input USING $rowGuard(TableRow());

INSERT INTO OutputConditionalFilter
SELECT key FROM Input WHERE IF(subkey = '1', key = '075', value = 'abc');

INSERT INTO OutputFalse
SELECT key FROM Input WHERE false;
