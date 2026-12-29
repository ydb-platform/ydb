# ODBC driver for {{ ydb-short-name }}

The {{ ydb-short-name }} driver lets applications run [YQL](../../yql/reference/index.md) queries through Open Database Connectivity (ODBC). You can install the driver without the C++ SDK.

## Installation {#install}

On Ubuntu and Windows, download the `ydb-odbc` package from the [latest {{ ydb-short-name }} C++ SDK release](https://github.com/ydb-platform/ydb-cpp-sdk/releases/latest) into an empty directory. Run the commands in that directory.

{% list tabs %}

- Ubuntu 24.04 (amd64)

  Install the driver from the `.deb` package and check its registration in unixODBC.

  ```bash
  sudo apt install unixodbc ./ydb-odbc_*_amd64.deb
  odbcinst -q -d -n YDB
  ```

  The `Driver` field should show the path to `libydb-odbc.so`. If a driver named `YDB` is already registered, the package preserves the existing path.

- Windows (x64)

  Open 64-bit PowerShell as an administrator. Install the `.nupkg` package with [Chocolatey](https://chocolatey.org/install) and check the registered path to `ydb-odbc.dll`.

  ```powershell
  choco install ydb-odbc "--source=$PWD"
  Get-ItemPropertyValue -LiteralPath 'HKLM:\SOFTWARE\ODBC\ODBCINST.INI\YDB' -Name Driver
  ```

- macOS 26 or later (Apple Silicon)

  [Homebrew](https://brew.sh/) installs the prebuilt driver and iODBC.

  ```bash
  brew tap ydb-platform/ydb-cpp-sdk https://github.com/ydb-platform/ydb-cpp-sdk.git && brew install ydb-platform/ydb-cpp-sdk/ydb-odbc
  ```

{% endlist %}

## Connection string {#connect}

[Start a local database in Docker](../../quickstart.md#install). On Ubuntu and Windows, use this connection string for anonymous access to the `/local` database.

```text
Driver=YDB;Endpoint=grpc://localhost:2136;Database=/local;AuthMode=Anonymous;AnsiSQL=1
```

On macOS, give iODBC the absolute path to the driver library. With the default Homebrew prefix, replace `Driver=YDB` with `Driver=/opt/homebrew/lib/ydb-odbc/libydb-odbc.dylib`.

For another database, change the server address in `Endpoint` and the path in `Database`. For token authentication, use `grpcs://` (TLS), set `AuthMode=Environment`, and pass the token in the `YDB_ACCESS_TOKEN_CREDENTIALS` environment variable. The `AnsiSQL=1` setting enables the ANSI SQL lexer and Unicode string literals.

On Ubuntu, check the connection with `isql`. The query should return `42`.

```bash
printf 'SELECT 42 AS value;\n' | isql -b -v -k \
  'Driver=YDB;Endpoint=grpc://localhost:2136;Database=/local;AuthMode=Anonymous;AnsiSQL=1'
```

## Haskell example {#example}

The program runs two parameterized queries over ODBC in a single [transaction](../../concepts/transactions.md). The first query retrieves the premiere date of season five of Silicon Valley. The second selects episodes that aired in the first 15 days of the season.

The example requires GHC, Cabal, the [ODBC driver](#install), and the [local database `/local`](#connect). On Ubuntu, you also need the `unixodbc-dev` package. On macOS, the example uses the default Homebrew prefix `/opt/homebrew`.

Make sure the database has no tables named `series`, `seasons`, or `episodes`. The program creates these tables and drops them when it exits.

```haskell
{- cabal:
build-depends: base, HDBC, HDBC-odbc
-}
{- project:
if os(darwin)
  package HDBC-odbc
    extra-include-dirs: /opt/homebrew/opt/libiodbc/include
    extra-lib-dirs: /opt/homebrew/opt/libiodbc/lib
-}

import Control.Exception (bracket, bracket_)
import Control.Monad (void)
import Database.HDBC
import Database.HDBC.ODBC (Connection, connectODBC, setAutoCommit)
import System.Info (os)

main :: IO ()
main = bracket (connectODBC connection) disconnect $ \db -> do
    void $ setAutoCommit db True
    withTables db $ do
        runRaw db "UPSERT INTO series (series_id, title) VALUES (2, 'Silicon Valley')"
        runRaw db "UPSERT INTO seasons (series_id, season_id, first_aired) VALUES (2, 5, 17615)"
        runRaw db $ unwords
            [ "UPSERT INTO episodes (series_id, season_id, episode_id, title, air_date) VALUES"
            , "(2, 5, 1, 'Grow Fast or Die Slow', 17615),"
            , "(2, 5, 2, 'Reorientation', 17622),"
            , "(2, 5, 3, 'Chief Operating Officer', 17629),"
            , "(2, 5, 4, 'Tech Evangelist', 17636)" ]

        let season = 5
        (title, rows) <- bracket_ (setAutoCommit db False) (setAutoCommit db True) $
            withTransaction db (getEpisodes 2 season)
        putStrLn $ title ++ ", Season " ++ show season
        mapM_ printEpisode rows
  where
    driver | os == "darwin" = "/opt/homebrew/lib/ydb-odbc/libydb-odbc.dylib"
           | otherwise = "YDB"
    connection = "Driver=" ++ driver ++ ";Endpoint=grpc://localhost:2136;Database=/local;AuthMode=Anonymous;AnsiSQL=1"
    printEpisode [number, name] = putStrLn $ show (fromSql number :: Int) ++ ". " ++ fromSql name
    printEpisode _ = fail "Expected episode_id and title"

getEpisodes :: Int -> Int -> Connection -> IO (String, [[SqlValue]])
getEpisodes series season db = do
    let keys = map toSql [series, season]
    [[title, first]] <- quickQuery' db (unwords
        [ "SELECT s.title, t.first_aired FROM series AS s"
        , "JOIN seasons AS t ON s.series_id = t.series_id"
        , "WHERE s.series_id = CAST(? AS Int32) AND t.season_id = CAST(? AS Int32)" ]) keys
    let start = fromSql first :: Int
    rows <- quickQuery' db (unwords
        [ "SELECT episode_id, title FROM episodes"
        , "WHERE series_id = CAST(? AS Int32) AND season_id = CAST(? AS Int32)"
        , "AND air_date >= CAST(? AS Int32) AND air_date < CAST(? AS Int32)"
        , "ORDER BY episode_id" ]) (keys ++ map toSql [start, start + 15])
    pure (fromSql title, rows)

withTables :: Connection -> IO a -> IO a
withTables db action =
    table "series" "series_id Int32, title Utf8, PRIMARY KEY (series_id)" $
    table "seasons" ("series_id Int32, season_id Int32, first_aired Int32, " ++
                     "PRIMARY KEY (series_id, season_id)") $
    table "episodes" ("series_id Int32, season_id Int32, episode_id Int32, title Utf8, " ++
                      "air_date Int32, PRIMARY KEY (series_id, season_id, episode_id)") action
  where
    table name columns = bracket_
        (runRaw db ("CREATE TABLE " ++ name ++ " (" ++ columns ++ ")"))
        (runRaw db ("DROP TABLE " ++ name))
```

The program prints the titles of three episodes.

```text
Silicon Valley, Season 5
1. Grow Fast or Die Slow
2. Reorientation
3. Chief Operating Officer
```
