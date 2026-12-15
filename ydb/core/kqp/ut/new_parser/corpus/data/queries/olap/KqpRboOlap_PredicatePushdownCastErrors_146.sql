--!syntax_v1
    DECLARE $in_value AS Date;
    SELECT `key` FROM `/Root/olapStore/OlapParametersTable` WHERE
Timestamp_column = $in_value
