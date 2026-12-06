--!syntax_v1
    DECLARE $in_value AS UInt32;
    SELECT `key` FROM `/Root/olapStore/OlapParametersTable` WHERE
$in_value = UInt64_column
