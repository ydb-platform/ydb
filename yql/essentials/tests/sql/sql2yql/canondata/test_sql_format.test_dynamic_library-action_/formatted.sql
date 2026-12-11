PRAGMA DynamicLibrary('actions', @@
    DEFINE ACTION $action($value) AS
        SELECT $value;
    END DEFINE;
    EXPORT $action;
@@);

$action = DynamicImport('actions', '$action');

DO
    $action(42)
;

DO
    $action(100)
;
