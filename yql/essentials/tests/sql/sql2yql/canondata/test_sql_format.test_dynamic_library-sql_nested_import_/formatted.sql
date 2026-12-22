PRAGMA DynamicLibrary('base', '$value = 42; EXPORT $value;');

PRAGMA DynamicLibrary('consumer', @@
    $value = DynamicImport('base', '$value');
    EXPORT $value;
@@);

$value = DynamicImport('consumer', '$value');

SELECT
    $value
;
