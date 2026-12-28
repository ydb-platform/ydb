$content = @@$make = () -> { RETURN '$value = 42; EXPORT $value;'; };@@ || 'EXPORT $make;';

PRAGMA DynamicLibrary('a', $content);

$make = DynamicImport('a', '$make');
$generated = $make();

PRAGMA DynamicLibrary('b', $generated);

$value = DynamicImport('b', '$value');

SELECT
    $value
;
