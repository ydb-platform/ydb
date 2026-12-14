--!syntax_v1
    DECLARE $in_value AS Date;
    SELECT `key` FROM `/Root/olapStore/OlapParametersTable` WHERE
Datetime_column > $in_value
