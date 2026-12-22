--!syntax_v1
    DECLARE $in_value AS Float;
    SELECT `key` FROM `/Root/olapStore/OlapParametersTable` WHERE
Float_column > $in_value
