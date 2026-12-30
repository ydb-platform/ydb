PRAGMA DynamicLibrary('ansi', @@--!ansi_lexer
    /* outer /* nested */ */
    $value = 'ANSI string';
    EXPORT $value;
@@);

$value = DynamicImport('ansi', '$value');

SELECT
    $value
;
