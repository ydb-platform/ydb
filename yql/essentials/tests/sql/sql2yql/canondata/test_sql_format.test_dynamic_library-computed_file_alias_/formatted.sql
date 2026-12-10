PRAGMA config.flags('RepeatTransformLimit', '1000');
PRAGMA File('f', 'http_test://library.sql');

PRAGMA DynamicLibrary('a', @@
    $make = ($name) -> { RETURN FileContent($name); };
    EXPORT $make;
@@);

$make = DynamicImport('a', '$make');
$content = $make('f');

PRAGMA DynamicLibrary('b', $content);

$value = DynamicImport('b', '$value');

SELECT
    $value
;
