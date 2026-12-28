-- DQ-203: the hidden ASC key keeps Optional<Decimal>, while the result contains only String.
PRAGMA yt.EnableHybridSortWithAuxColumns = "true";
PRAGMA yt.UseNativeYtTypes = "true";

SELECT key
FROM plato.Input
ORDER BY CAST(key AS Decimal(9,0)) ASC;
