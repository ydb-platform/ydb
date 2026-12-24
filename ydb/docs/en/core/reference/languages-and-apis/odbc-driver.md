# ODBC driver for {{ ydb-short-name }}

The {{ ydb-short-name }} driver lets applications run [YQL](../../yql/reference/index.md) queries through Open Database Connectivity (ODBC). You can install the driver without the C++ SDK.

## Installation {#install}

On Ubuntu and Windows, download the package from [release 3.31.0](https://github.com/ydb-platform/ydb-cpp-sdk/releases/tag/v3.31.0) and run the commands in the download directory.

{% list tabs %}

- Ubuntu 24.04 (amd64)

  Install [`ydb-odbc_3.31.0_amd64.deb`](https://github.com/ydb-platform/ydb-cpp-sdk/releases/download/v3.31.0/ydb-odbc_3.31.0_amd64.deb) and check the driver registration in unixODBC.

  ```bash
  sudo apt install unixodbc ./ydb-odbc_3.31.0_amd64.deb
  odbcinst -q -d -n YDB
  ```

  The `Driver` field should show the path to `libydb-odbc.so`. If a driver named `YDB` is already registered, the package preserves the existing path.

- Windows (x64)

  Open 64-bit PowerShell as an administrator. Install [`ydb-odbc.3.31.0.nupkg`](https://github.com/ydb-platform/ydb-cpp-sdk/releases/download/v3.31.0/ydb-odbc.3.31.0.nupkg) with [Chocolatey](https://chocolatey.org/install) and check the registered path to `ydb-odbc.dll`.

  ```powershell
  choco install ydb-odbc "--source=$PWD"
  Get-ItemPropertyValue -LiteralPath 'HKLM:\SOFTWARE\ODBC\ODBCINST.INI\YDB' -Name Driver
  ```

- macOS 26 or later (Apple Silicon)

  [Homebrew](https://brew.sh/) builds the driver from `main` and installs iODBC.

  ```bash
  brew tap ydb-platform/ydb-cpp-sdk https://github.com/ydb-platform/ydb-cpp-sdk.git && brew install --HEAD ydb-platform/ydb-cpp-sdk/ydb-odbc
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

The application queries the [TV series database](../../dev/example-app/index.md) for episodes that aired in the first 15 days of season five of Silicon Valley.

[Install the driver](#install) and [start a local database](#connect). Make sure the names `series`, `seasons`, and `episodes` are available. The application drops the tables it creates.

Save the code as `Main.hs` in an empty directory. The application runs [CREATE TABLE](../../yql/reference/syntax/create_table/index.md) and [UPSERT](../../yql/reference/syntax/upsert_into.md) in autocommit mode. Dates are in days since January 1, 1970.

The `getEpisodes` function reads the premiere date and selects episodes in one [transaction](../../concepts/transactions.md). The `quickQuery'` function binds values to the `?` markers in order. HDBC-odbc sends numbers as text, so the queries use [CAST](../../yql/reference/syntax/expressions.md#cast) to convert them to `Int32`.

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

Run the command for your OS in the directory containing `Main.hs`. Cabal installs `HDBC` and `HDBC-odbc` and runs the example.

{% list tabs %}

- Ubuntu 24.04 (amd64)

  Install GHC and cabal-install with [GHCup](https://www.haskell.org/ghcup/). The example was tested with GHC 9.14.1 and cabal-install 3.16.1.0.

  ```bash
  sudo apt install unixodbc-dev && cabal update && cabal run Main.hs
  ```

- macOS 26 or later (Apple Silicon)

  If Homebrew uses a different prefix, replace `/opt/homebrew` in `Main.hs` with the output of `brew --prefix`.

  ```bash
  brew install ghc cabal-install && cabal update && cabal run Main.hs
  ```

{% endlist %}

The query returns three episodes. The fourth aired 21 days after the premiere.

```text
Silicon Valley, Season 5
1. Grow Fast or Die Slow
2. Reorientation
3. Chief Operating Officer
```
