$content = '$value = ' || CAST(42 AS String) || '; EXPORT $value;';

PRAGMA DynamicLibrary('computed', $content);

$value = DynamicImport('computed', '$value');

SELECT
    $value
;
