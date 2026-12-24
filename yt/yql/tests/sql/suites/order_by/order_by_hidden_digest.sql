-- DQ-203: the ORDER BY expression is materialized as a hidden sort key.
PRAGMA yt.EnableHybridSortWithAuxColumns = "true";

SELECT key, value
FROM plato.Input
ORDER BY Digest::Md5Hex(key) ASC;

SELECT key, value
FROM plato.Input
ORDER BY Digest::Md5Hex(key) DESC;
