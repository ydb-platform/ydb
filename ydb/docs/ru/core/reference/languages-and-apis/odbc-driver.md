# ODBC-драйвер для {{ ydb-short-name }}

Приложения с поддержкой ODBC (Open Database Connectivity) могут выполнять запросы [YQL](../../yql/reference/index.md) в {{ ydb-short-name }} через драйвер без установки C++ SDK.

## Установка {#install}

Скачайте файл для своей ОС из [релиза 3.31.0](https://github.com/ydb-platform/ydb-cpp-sdk/releases/tag/v3.31.0). Выполните команды в каталоге загрузки.

{% list tabs %}

- Ubuntu 24.04 (amd64)

  Установите [`ydb-odbc_3.31.0_amd64.deb`](https://github.com/ydb-platform/ydb-cpp-sdk/releases/download/v3.31.0/ydb-odbc_3.31.0_amd64.deb) и проверьте регистрацию драйвера в unixODBC.

  ```bash
  sudo apt install unixodbc ./ydb-odbc_3.31.0_amd64.deb
  odbcinst -q -d -n YDB
  ```

  Поле `Driver` содержит путь к `libydb-odbc.so`. Если драйвер `YDB` уже зарегистрирован, пакет сохранит прежний путь.

- Windows (x64)

  Откройте 64-разрядный PowerShell от имени администратора. Установите [`ydb-odbc.3.31.0.nupkg`](https://github.com/ydb-platform/ydb-cpp-sdk/releases/download/v3.31.0/ydb-odbc.3.31.0.nupkg) через [Chocolatey](https://chocolatey.org/install) и проверьте путь к `ydb-odbc.dll`.

  ```powershell
  choco install ydb-odbc "--source=$PWD"
  Get-ItemPropertyValue -LiteralPath 'HKLM:\SOFTWARE\ODBC\ODBCINST.INI\YDB' -Name Driver
  ```

- macOS 26 и новее (Apple Silicon)

  Для установки готового драйвера через [Homebrew](https://brew.sh/) скачайте [`ydb-odbc.rb`](https://github.com/ydb-platform/ydb-cpp-sdk/releases/download/v3.31.0/ydb-odbc.rb). Команда `brew tap-new` нужна только при первой установке.

  ```bash
  brew tap-new --no-git ydb-platform/odbc
  cp ydb-odbc.rb "$(brew --repository ydb-platform/odbc)/Casks/"
  brew install --cask ydb-platform/odbc/ydb-odbc
  ```

  Если нужна версия из ветки `main`, соберите драйвер с помощью формулы Homebrew вместо установки готового пакета.

  ```bash
  brew tap ydb-platform/ydb-cpp-sdk https://github.com/ydb-platform/ydb-cpp-sdk.git
  brew install --HEAD ydb-platform/ydb-cpp-sdk/ydb-odbc
  brew test --HEAD ydb-platform/ydb-cpp-sdk/ydb-odbc
  ```

{% endlist %}

## Строка подключения {#connect}

[Запустите {{ ydb-short-name }} в Docker](../../quickstart.md#install). В Ubuntu и Windows используйте эту строку для анонимного подключения к базе `/local`.

```text
Driver=YDB;Endpoint=grpc://localhost:2136;Database=/local;AuthMode=Anonymous;AnsiSQL=1
```

В macOS укажите для iODBC полный путь к библиотеке драйвера. При стандартной установке Homebrew замените `Driver=YDB` на `Driver=/opt/homebrew/lib/ydb-odbc/libydb-odbc.dylib`.

Для другой базы измените адрес сервера в `Endpoint` и путь в `Database`. Для доступа по токену укажите `grpcs://` (TLS) и `AuthMode=Environment`, а токен передайте в переменной окружения `YDB_ACCESS_TOKEN_CREDENTIALS`. Параметр `AnsiSQL=1` включает лексический анализатор ANSI SQL и строковые литералы Unicode.

В Ubuntu проверьте подключение через `isql`. Запрос должен вернуть `42`.

```bash
printf 'SELECT 42 AS value;\n' | isql -b -v -k \
  'Driver=YDB;Endpoint=grpc://localhost:2136;Database=/local;AuthMode=Anonymous;AnsiSQL=1'
```

## Пример на Haskell {#example}

Приложение выбирает из [справочника сериалов](../../dev/example-app/index.md) эпизоды, вышедшие за первые 15 дней пятого сезона Silicon Valley.

[Установите драйвер в Ubuntu 24.04](#install) и [запустите локальную базу](#connect). Имена `series`, `seasons` и `episodes` должны быть свободны. Приложение само создаёт и удаляет таблицы.

Установите GHC и HDBC, затем соберите [HDBC-odbc](https://github.com/hdbc/hdbc-odbc) для текущего пользователя.

```bash
sudo apt install -y curl ghc unixodbc-dev libghc-hdbc-dev libghc-concurrent-extra-dev
rev=059a78a797f0ed3c0b3097b73f644e2012dc7efc
curl -fsSL "https://codeload.github.com/hdbc/hdbc-odbc/tar.gz/$rev" -o hdbc-odbc.tar.gz
tar -xzf hdbc-odbc.tar.gz
(
  cd "hdbc-odbc-$rev"
  runghc Setup.hs configure --user
  runghc Setup.hs build
  runghc Setup.hs install
)
```

Сохраните код в `Main.hs`. Приложение создаёт и заполняет таблицы в режиме автокоммита с помощью [CREATE TABLE](../../yql/reference/syntax/create_table/index.md) и [UPSERT](../../yql/reference/syntax/upsert_into.md). Даты хранятся в днях с 1 января 1970 года.

Функция `getEpisodes` получает дату премьеры и выбирает эпизоды в одной [транзакции](../../concepts/transactions.md). `quickQuery'` связывает параметры с маркерами `?` по порядку. HDBC-odbc передаёт числа как текст, поэтому [CAST](../../yql/reference/syntax/expressions.md#cast) приводит их к `Int32`.

```haskell
import Control.Exception (bracket, bracket_)
import Control.Monad (void)
import Database.HDBC
import Database.HDBC.ODBC (Connection, connectODBC, setAutoCommit)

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
    connection = "Driver=YDB;Endpoint=grpc://localhost:2136;Database=/local;AuthMode=Anonymous;AnsiSQL=1"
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

Запустите приложение.

```bash
runghc Main.hs
```

В выборку попадут три эпизода. Четвёртый вышел через 21 день после премьеры.

```text
Silicon Valley, Season 5
1. Grow Fast or Die Slow
2. Reorientation
3. Chief Operating Officer
```
