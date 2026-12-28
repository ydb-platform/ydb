PRAGMA DynamicLibrary('a', @@
    $make = () -> { RETURN FileContent('f'); };
    EXPORT $make;
@@);

$url = 'http_test://' || 'library.sql';

PRAGMA File('g', $url);
PRAGMA File('f', 'http_test://library.sql');

$make = DynamicImport('a', '$make');
$content = $make();

PRAGMA DynamicLibrary('b', $content);

$value = DynamicImport('b', '$value');

SELECT
    $value
;
