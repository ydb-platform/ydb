PRAGMA AnsiInForEmptyOrNullableItemsCollections; INSERT INTO CompactOutput SELECT l.k FROM CompactLeft AS l WHERE l.k NOT IN COMPACT (SELECT k FROM CompactRight);
