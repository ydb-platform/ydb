--!syntax_v1
    DECLARE $in_value AS Utf8;
    SELECT `key` FROM `/Root/olapStore/OlapParametersTable` WHERE
$in_value > Utf8_column
