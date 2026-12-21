# ODBC driver for {{ ydb-short-name }}

Open Database Connectivity (ODBC) is a standard interface for accessing databases. The {{ ydb-short-name }} driver lets ODBC applications connect to a database and run [YQL](../../yql/reference/index.md) queries.

## Installation {#install}

Choose a [release on GitHub](https://github.com/ydb-platform/ydb-cpp-sdk/releases) and look for the `ydb-odbc` package for your platform under **Assets**. The driver comes in a separate package from the C++ SDK. If the release doesn't include the package you need, [build the driver from source](https://github.com/ydb-platform/ydb-cpp-sdk/blob/main/odbc/README.md#install-and-build).

{% list tabs %}

- Ubuntu 24.04 (amd64)

  Download `ydb-odbc_<version>_amd64.deb`. If the release has no prebuilt package, use Git and the SDK repository's packaging script to build one from `main`. The script installs build dependencies with `sudo apt-get`. The last command takes you to the directory containing the package.

  ```bash
  git clone https://github.com/ydb-platform/ydb-cpp-sdk.git
  cd ydb-cpp-sdk
  YDB_DEB_COMPONENTS=ydb-odbc ./scripts/build_cpack_deb_packages.sh
  cd build-deb/packages
  ```

  Install the downloaded or built package from its directory. The package registers the driver with the unixODBC driver manager. The `odbcinst` command displays the registered driver's settings.

  ```bash
  sudo apt install unixodbc odbcinst ./ydb-odbc_*.deb
  odbcinst -q -d -n YDB
  ```

- Windows (x64)

  Download `ydb-odbc.<version>.nupkg`. Open 64-bit PowerShell as an administrator in the download directory. Install the driver with [Chocolatey](https://chocolatey.org/) and verify that Windows lists it as `YDB`.

  ```powershell
  choco install ydb-odbc --source="$PWD"
  Get-OdbcDriver -Name YDB -Platform "64-bit"
  ```

- macOS 26 or later (Apple Silicon)

  Download `ydb-odbc.rb` and run the commands below in the download directory. The first command creates a local [Homebrew](https://brew.sh/) tap. Run it only on the first installation. Homebrew downloads the matching driver archive and verifies its checksum.

  ```bash
  brew tap-new --no-git ydb-platform/odbc
  cp ydb-odbc.rb "$(brew --repository ydb-platform/odbc)/Casks/"
  brew install --cask ydb-platform/odbc/ydb-odbc
  echo "$(brew --prefix)/lib/ydb-odbc/libydb-odbc.dylib"
  ```

  To connect through iODBC, set `Driver` to the absolute library path printed by the last command.

{% endlist %}

## Connection string {#connect}

Use this connection string to connect to a [local database running in Docker](../../quickstart.md#install).

```text
Driver=YDB;Endpoint=grpc://localhost:2136;Database=/local;AuthMode=Anonymous;AnsiSQL=1
```

- `Driver` specifies the registered driver name or the path to the driver library.
- `Endpoint` specifies the server address and port. The `grpc://` scheme uses an unencrypted connection, and `grpcs://` enables TLS.
- `Database` specifies the database path.
- `AuthMode` selects the authentication method. The local example allows anonymous access. To authenticate with a token, use `grpcs://`, set `AuthMode=Environment`, and pass the token in the `YDB_ACCESS_TOKEN_CREDENTIALS` environment variable.
- `AnsiSQL=1` enables the ANSI SQL lexer and treats string literals as Unicode.

## PHP example application {#example}

This application creates the [TV series database](../../dev/example-app/index.md) and lists the episodes that aired in the first 15 days of season five of Silicon Valley.

Before running the example on Ubuntu 24.04, [install the {{ ydb-short-name }} ODBC driver](#install) and [start a local database in Docker](../../quickstart.md#install). Make sure the `/local` database has no tables named `series`, `seasons`, or `episodes`.

Install PHP with the [PDO_ODBC](https://www.php.net/manual/en/ref.pdo-odbc.php) extension and check that PHP loads it.

```bash
sudo apt install php-cli php-odbc
php --ri pdo_odbc
```

Save the code below as `basic.php`. The application uses [UPSERT](../../yql/reference/syntax/upsert_into.md) to populate the tables. It stores dates as days since January 1, 1970. For example, `17615` represents March 25, 2018.

Both [SELECT](../../yql/reference/syntax/select/index.md) queries run in one [transaction](../../concepts/transactions.md). The first query retrieves the series title and the season premiere date. The application calculates the end of the date range and passes it to the second query. The `bindValue` method binds an integer to each `?` by position, starting at 1. If an error occurs, the application rolls back the active transaction and rethrows the exception.

```php
<?php
$db = new PDO(
    'odbc:Driver=YDB;Endpoint=grpc://localhost:2136;Database=/local;AuthMode=Anonymous;AnsiSQL=1',
    '', '', [PDO::ATTR_ERRMODE => PDO::ERRMODE_EXCEPTION]
);

$db->exec("CREATE TABLE series (
    series_id Int32 NOT NULL, title Utf8,
    PRIMARY KEY (series_id)
)");
$db->exec("CREATE TABLE seasons (
    series_id Int32 NOT NULL, season_id Int32 NOT NULL, first_aired Int32,
    PRIMARY KEY (series_id, season_id)
)");
$db->exec("CREATE TABLE episodes (
    series_id Int32 NOT NULL, season_id Int32 NOT NULL, episode_id Int32 NOT NULL,
    title Utf8, air_date Int32,
    PRIMARY KEY (series_id, season_id, episode_id)
)");

$db->exec("UPSERT INTO series (series_id, title) VALUES (2, 'Silicon Valley')");
$db->exec("UPSERT INTO seasons (series_id, season_id, first_aired) VALUES (2, 5, 17615)");
$db->exec("UPSERT INTO episodes (series_id, season_id, episode_id, title, air_date) VALUES
    (2, 5, 1, 'Grow Fast or Die Slow', 17615),
    (2, 5, 2, 'Reorientation', 17622),
    (2, 5, 3, 'Chief Operating Officer', 17629),
    (2, 5, 4, 'Tech Evangelist', 17636)");

$seriesId = 2;
$seasonId = 5;
$db->beginTransaction();
try {
    $season = $db->prepare("SELECT s.title AS title, t.first_aired AS first_aired
        FROM series AS s
        INNER JOIN seasons AS t ON s.series_id = t.series_id
        WHERE s.series_id = ? AND t.season_id = ?");
    $season->bindValue(1, $seriesId, PDO::PARAM_INT);
    $season->bindValue(2, $seasonId, PDO::PARAM_INT);
    $season->execute();
    $row = $season->fetch(PDO::FETCH_ASSOC);
    $season->closeCursor();
    if ($row === false) {
        throw new RuntimeException('Season not found');
    }

    $start = (int) $row['first_aired'];
    $episodes = $db->prepare("SELECT episode_id, title FROM episodes
        WHERE series_id = ? AND season_id = ? AND air_date >= ? AND air_date < ?
        ORDER BY episode_id");
    $episodes->bindValue(1, $seriesId, PDO::PARAM_INT);
    $episodes->bindValue(2, $seasonId, PDO::PARAM_INT);
    $episodes->bindValue(3, $start, PDO::PARAM_INT);
    $episodes->bindValue(4, $start + 15, PDO::PARAM_INT);
    $episodes->execute();
    $rows = $episodes->fetchAll(PDO::FETCH_ASSOC);
    $episodes->closeCursor();
    $db->commit();
} catch (Throwable $error) {
    if ($db->inTransaction()) {
        $db->rollBack();
    }
    throw $error;
}

echo $row['title'], ", Season ", $seasonId, PHP_EOL;
foreach ($rows as $episode) {
    echo $episode['episode_id'], ". ", $episode['title'], PHP_EOL;
}
```

Run `php basic.php`. The fourth episode aired 21 days after the premiere, so the query returns only three episodes.

```text
Silicon Valley, Season 5
1. Grow Fast or Die Slow
2. Reorientation
3. Chief Operating Officer
```

The tables remain in the database. Before running the example again, drop only the tables the example created. Run each statement separately in [{{ ydb-ui-name }}](../ydb-ui/index.md).

```yql
DROP TABLE episodes;
DROP TABLE seasons;
DROP TABLE series;
```
