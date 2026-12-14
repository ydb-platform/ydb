--!syntax_v1
    DECLARE $in_value AS Timestamp;
    SELECT `key` FROM `/Root/olapStore/OlapParametersTable` WHERE
$in_value = Timestamp_column
