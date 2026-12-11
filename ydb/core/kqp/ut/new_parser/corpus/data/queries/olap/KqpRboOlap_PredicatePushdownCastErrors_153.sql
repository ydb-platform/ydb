--!syntax_v1
    DECLARE $in_value AS UInt64;
    SELECT `key` FROM `/Root/olapStore/OlapParametersTable` WHERE
$in_value > UInt16_column
