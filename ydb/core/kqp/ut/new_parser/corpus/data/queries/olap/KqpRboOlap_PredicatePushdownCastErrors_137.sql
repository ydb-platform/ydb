--!syntax_v1
    DECLARE $in_value AS Date;
    SELECT `key` FROM `/Root/olapStore/OlapParametersTable` WHERE
$in_value > Datetime_column
