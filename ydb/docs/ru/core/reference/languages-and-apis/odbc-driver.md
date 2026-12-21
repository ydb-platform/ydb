# ODBC-драйвер для {{ ydb-short-name }}

ODBC (Open Database Connectivity) — стандартный интерфейс для работы приложений с базами данных. Драйвер {{ ydb-short-name }} позволяет подключиться к базе и выполнять запросы [YQL](../../yql/reference/index.md) из приложений с поддержкой ODBC.

## Установка {#install}

Выберите [релиз на GitHub](https://github.com/ydb-platform/ydb-cpp-sdk/releases) и найдите в разделе **Assets** пакет `ydb-odbc` для своей платформы. Драйвер поставляется отдельно от C++ SDK. Если в релизе нет нужного пакета, [соберите драйвер из исходного кода](https://github.com/ydb-platform/ydb-cpp-sdk/blob/main/odbc/README.md#install-and-build).

{% list tabs %}

- Ubuntu 24.04 (amd64)

  Скачайте `ydb-odbc_<версия>_amd64.deb`. Если готового пакета нет, соберите его из ветки `main` с помощью Git и скрипта из репозитория SDK. Скрипт установит зависимости сборки через `sudo apt-get`. Последняя команда переходит в каталог с готовым пакетом.

  ```bash
  git clone https://github.com/ydb-platform/ydb-cpp-sdk.git
  cd ydb-cpp-sdk
  YDB_DEB_COMPONENTS=ydb-odbc ./scripts/build_cpack_deb_packages.sh
  cd build-deb/packages
  ```

  Установите скачанный или собранный пакет из каталога, в котором он находится. При установке пакет регистрирует драйвер в менеджере драйверов unixODBC. Команда `odbcinst` выводит параметры зарегистрированного драйвера.

  ```bash
  sudo apt install unixodbc odbcinst ./ydb-odbc_*.deb
  odbcinst -q -d -n YDB
  ```

- Windows (x64)

  Скачайте `ydb-odbc.<версия>.nupkg`. В каталоге с пакетом откройте 64-разрядную PowerShell от имени администратора. Установите драйвер через [Chocolatey](https://chocolatey.org/) и проверьте, что он зарегистрирован под именем `YDB`.

  ```powershell
  choco install ydb-odbc --source="$PWD"
  Get-OdbcDriver -Name YDB -Platform "64-bit"
  ```

- macOS 26 и новее (Apple Silicon)

  Скачайте файл `ydb-odbc.rb` и выполните команды в каталоге с этим файлом. Первая команда создаёт локальный репозиторий [Homebrew](https://brew.sh/). Выполните её только при первой установке. Homebrew скачает архив драйвера выбранной версии и проверит его контрольную сумму.

  ```bash
  brew tap-new --no-git ydb-platform/odbc
  cp ydb-odbc.rb "$(brew --repository ydb-platform/odbc)/Casks/"
  brew install --cask ydb-platform/odbc/ydb-odbc
  echo "$(brew --prefix)/lib/ydb-odbc/libydb-odbc.dylib"
  ```

  Для подключения через iODBC укажите в параметре `Driver` абсолютный путь к библиотеке, который вывела последняя команда.

{% endlist %}

## Подключение {#connect}

Для работы с [локальной базой в Docker](../../quickstart.md#install) передайте приложению строку подключения.

```text
Driver=YDB;Endpoint=grpc://localhost:2136;Database=/local;AuthMode=Anonymous;AnsiSQL=1
```

- `Driver` — имя зарегистрированного драйвера или путь к библиотеке.
- `Endpoint` — адрес сервера и порт. Схема `grpc://` задаёт соединение без шифрования, а `grpcs://` включает TLS.
- `Database` — путь к базе данных.
- `AuthMode` — способ аутентификации. В локальном примере разрешён анонимный доступ. Для подключения по токену используйте `grpcs://`, задайте `AuthMode=Environment` и передайте токен в переменной окружения `YDB_ACCESS_TOKEN_CREDENTIALS`.
- `AnsiSQL=1` включает лексический анализатор ANSI SQL и интерпретацию строковых литералов как Unicode.

## Тестовое приложение на PHP {#example}

Приложение создаёт [справочник сериалов](../../dev/example-app/index.md) и выводит эпизоды, вышедшие за первые 15 дней пятого сезона сериала Silicon Valley.

Перед запуском примера в Ubuntu 24.04 [установите ODBC-драйвер {{ ydb-short-name }}](#install) и [запустите локальную базу в Docker](../../quickstart.md#install). Убедитесь, что в базе `/local` нет таблиц `series`, `seasons` и `episodes`.

Установите PHP с расширением [PDO_ODBC](https://www.php.net/manual/ru/ref.pdo-odbc.php) и проверьте, что оно загружено.

```bash
sudo apt install php-cli php-odbc
php --ri pdo_odbc
```

Сохраните код в файле `basic.php`. Приложение заполняет таблицы с помощью [UPSERT](../../yql/reference/syntax/upsert_into.md). Даты хранятся в днях с 1 января 1970 года. Например, `17615` соответствует 25 марта 2018 года.

Оба запроса [SELECT](../../yql/reference/syntax/select/index.md) выполняются в одной [транзакции](../../concepts/transactions.md). Первый запрос получает название сериала и дату начала сезона. Приложение вычисляет верхнюю границу интервала и передаёт её во второй запрос. Метод `bindValue` связывает каждый знак `?` с целочисленным параметром по его позиции, начиная с единицы. При ошибке приложение откатывает активную транзакцию и передаёт исключение вызывающему коду.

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

Запустите приложение командой `php basic.php`. Четвёртый эпизод вышел через 21 день после премьеры, поэтому в выборку попадут только три эпизода.

```text
Silicon Valley, Season 5
1. Grow Fast or Die Slow
2. Reorientation
3. Chief Operating Officer
```

Таблицы остаются в базе. Перед повторным запуском удалите только таблицы, созданные примером. Выполните в [интерфейсе {{ ydb-ui-name }}](../ydb-ui/index.md) каждый запрос отдельно.

```yql
DROP TABLE episodes;
DROP TABLE seasons;
DROP TABLE series;
```
