PRAGMA DynamicLibrary('duplicate', '$value = 42; EXPORT $value;');
PRAGMA DynamicLibrary('duplicate', @@((let $value (Int32 '100)) (export $value))@@, 'yqls');

$value = DynamicImport('duplicate', '$value');

SELECT
    $value
;
