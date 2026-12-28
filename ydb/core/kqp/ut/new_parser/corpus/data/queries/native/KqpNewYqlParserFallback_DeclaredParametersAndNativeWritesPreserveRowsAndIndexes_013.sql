PRAGMA YqlSelectAllowUnnamedGroupByExpr; DECLARE $x AS Int64; SELECT $x AS k, SUM(id + $x) FROM `/Root/t` GROUP BY $x;
