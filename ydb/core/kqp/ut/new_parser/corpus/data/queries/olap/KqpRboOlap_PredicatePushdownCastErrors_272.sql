--!syntax_v1
    DECLARE $in_value AS Int8;
    SELECT `key` FROM `/Root/olapStore/OlapParametersTable` WHERE
Int64_column > $in_value
