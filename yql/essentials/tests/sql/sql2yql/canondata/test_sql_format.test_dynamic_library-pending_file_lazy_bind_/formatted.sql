PRAGMA config.flags('RepeatTransformLimit', '1000');

PRAGMA DynamicLibrary('a', @@
    $make = ($name) -> { RETURN FileContent($name); };
    EXPORT $make;
@@);

$url = 'http_test://' || 'library.sql';

PRAGMA File('f', $url);

$make = EvaluateCode(FuncCode('LazyBind', AtomCode('/dynlib/a'), AtomCode('$make')));
$content = $make('f');

PRAGMA DynamicLibrary('b', $content);

$value = DynamicImport('b', '$value');

SELECT
    $value
;
