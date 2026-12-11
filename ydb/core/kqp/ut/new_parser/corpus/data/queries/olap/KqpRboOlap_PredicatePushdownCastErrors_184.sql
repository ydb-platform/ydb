--!syntax_v1
    DECLARE $in_value AS Int8;
    SELECT `key` FROM `/Root/olapStore/OlapParametersTable` WHERE
Int32_column > $in_value
