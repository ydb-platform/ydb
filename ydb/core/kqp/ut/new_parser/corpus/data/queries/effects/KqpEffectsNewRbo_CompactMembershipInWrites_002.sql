PRAGMA AnsiInForEmptyOrNullableItemsCollections; INSERT INTO CompactOutput SELECT l.k FROM CompactLeft AS l WHERE l.k IN (SELECT k FROM CompactRight);
