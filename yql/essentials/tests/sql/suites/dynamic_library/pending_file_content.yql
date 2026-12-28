PRAGMA DynamicLibrary('a', @@
    $make = () -> { RETURN FileContent('f'); };
    EXPORT $make;
@@);

$url = 'http_test://' || 'library.sql';

PRAGMA File('f', $url);

$make = DynamicImport('a', '$make');
$content = $make();

PRAGMA DynamicLibrary('b', $content);

$value = DynamicImport('b', '$value');

SELECT
    $value
;
