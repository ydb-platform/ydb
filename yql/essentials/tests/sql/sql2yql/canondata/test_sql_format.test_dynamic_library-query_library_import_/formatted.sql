/* skip runonopt: PRAGMA Library is absent from the optimized graph, but DynamicLibrary still imports it. */
PRAGMA Library('library.sql');

PRAGMA DynamicLibrary('consumer', @@
    IMPORT library SYMBOLS $value;
    $result = $value + 1;
    EXPORT $result;
@@);

$result = DynamicImport('consumer', '$result');

SELECT
    $result
;
