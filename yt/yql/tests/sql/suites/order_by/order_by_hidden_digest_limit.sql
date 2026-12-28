-- DQ-203: execute TopSort by a hidden key without reusing a full sort.
-- Keep LIMIT on YtSort so the hybrid transformer builds TopSort itself.
PRAGMA yt.EnableHybridSortWithAuxColumns = "true";
PRAGMA yt.DisableOptimizers = "PhysicalOptimizer-TopSort";

SELECT key, value
FROM plato.Input
ORDER BY Digest::Md5Hex(key) ASC
LIMIT 3;

SELECT key, value
FROM plato.Input
ORDER BY Digest::Md5Hex(key) DESC
LIMIT 3;
