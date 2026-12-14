--!syntax_v1
    DECLARE $in_value AS Int64;
    SELECT `key` FROM `/Root/olapStore/OlapParametersTable` WHERE
$in_value = Double_column
