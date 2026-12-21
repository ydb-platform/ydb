# Установка SDK

<!-- markdownlint-disable blanks-around-fences -->

Ниже приведены инструкции по быстрой установке SDK. На рабочей станции должны быть предварительно установлены и сконфигурированы инструменты по работе с выбранным языком программирования, а также пакетные менеджеры.

Описание порядка сборки из исходного кода размещено в репозиториях исходного кода на GitHub, ссылки на которые приведены на странице [{{ ydb-short-name }} SDK - Обзор](../index.md).

{% list tabs %}

- Go

  Выполните команду из командной строки:

  {% include [install/cmd_go.md](install/cmd_go.md) %}

  Для успешной установки в вашем окружении должен быть установлен [Go](https://go.dev/doc/install) версии не ниже 1.17.

- Java

  Добавьте зависимости в Maven-проект, как описано в пункте ["Install the SDK"](https://github.com/ydb-platform/ydb-java-sdk#install-the-sdk) файла `readme.md` в репозитории исходного кода.

- Python

  Выполните команду из командной строки:

  {% include [install/cmd_python.md](install/cmd_python.md) %}

  Если команда не выполнилась успешно, убедитесь, что в вашем окружении установлен [Python3](https://www.python.org/downloads/) версии 3.8 или более новой, со включенным  пакетным менеджером [pip](https://pypi.org/project/pip/).

- С#

  {% include [install/cmd_dotnet.md](install/cmd_dotnet.md) %}

- JavaScript

  {% include [install/cmd_npm.md](install/cmd_npm.md) %}

  Минимальная поддерживаемая версия [Node.js®](https://nodejs.org/en/download) не ниже 20.19.

- Rust

  {% include [install/cmd_rust.md](install/cmd_rust.md) %}

- C++

  Выберите способ установки для вашей платформы. Найдите готовые пакеты и архивы в разделе **Assets** выбранного [релиза SDK на GitHub](https://github.com/ydb-platform/ydb-cpp-sdk/releases). Если в релизе нет нужного файла, соберите SDK из исходного кода.

  ## Ubuntu 24.04 (amd64)

  Установите два пакета из одного релиза. В примере используется версия `v3.28.0`. Для другой версии измените значение `TAG`.

  {% include [install/cmd_cpp_deb.md](install/cmd_cpp_deb.md) %}

  Пакет `yandex-googleapis-api-common-protos` содержит обязательную зависимость SDK, а `libydb-cpp-dev` — статическую библиотеку, заголовочные файлы и конфигурацию CMake. При настройке проекта передайте `-DCMAKE_PREFIX_PATH=/usr/share/yandex`.

  Дополнительные плагины скачайте из того же релиза и установите командой `sudo apt install ./имя_файла.deb`.

  - `libydb-cpp-iam-dev` — аутентификация с помощью IAM.
  - `libydb-cpp-otel-metrics-dev` — метрики OpenTelemetry.
  - `libydb-cpp-otel-tracing-dev` — трассировка OpenTelemetry. Установите вместе с плагином метрик.

  ## macOS (Apple Silicon)

  Чтобы собрать текущую версию из ветки `main`, подключите репозиторий SDK к [Homebrew](https://brew.sh/) и установите формулу с флагом `--HEAD`.

  ```bash
  brew tap ydb-platform/ydb-cpp-sdk https://github.com/ydb-platform/ydb-cpp-sdk.git
  brew install --HEAD ydb-platform/ydb-cpp-sdk/ydb-cpp-sdk
  ```

  Скопируйте значение `CMAKE_PREFIX_PATH` из вывода Homebrew. Чтобы обновить SDK, выполните `brew upgrade --fetch-HEAD ydb-platform/ydb-cpp-sdk/ydb-cpp-sdk`.

  Если нужна конкретная версия и у вас macOS 26 или новее, распакуйте архив `ydb-cpp-sdk-<версия>-macos-arm64.tar.gz` из релиза. Установите зависимости командой `brew install libidn libidn2 libnghttp2 openssl@3`. Включите в `CMAKE_PREFIX_PATH` каталог распакованного SDK и пути к этим зависимостям. Путь к каждой зависимости можно получить командой `brew --prefix`, например `brew --prefix libidn`.

  ## Windows (x64)

  Для установки через [Chocolatey](https://chocolatey.org/) скачайте `ydb-cpp-sdk.<версия>.nupkg` из релиза. Откройте PowerShell от имени администратора в каталоге с пакетом и укажите этот каталог как источник.

  ```powershell
  choco install ydb-cpp-sdk --source="$PWD"
  ```

  Chocolatey устанавливает SDK в `$env:ChocolateyInstall\lib\ydb-cpp-sdk\tools\sdk`. Для обновления скачайте новый пакет в тот же каталог и выполните `choco upgrade ydb-cpp-sdk --source="$PWD"`.

  Для установки вручную распакуйте архив `ydb-cpp-sdk-<версия>-windows-x64.zip` из релиза.

  В обоих случаях используйте `clang-cl` с инструментами Visual Studio 2022 для x64 и конфигурацию Release с `-DCMAKE_MSVC_RUNTIME_LIBRARY=MultiThreaded`. В `CMAKE_PREFIX_PATH` укажите через точку с запятой каталог SDK и пути к совместимым статическим сборкам OpenSSL и GNU libiconv для x64 Release.

  ## Сборка из исходного кода

  Установите [зависимости для сборки](https://github.com/ydb-platform/ydb-cpp-sdk#prerequisites), клонируйте [репозиторий SDK](https://github.com/ydb-platform/ydb-cpp-sdk) и перейдите в его корневой каталог. В примере используется Clang. Для GCC замените `release-clang` на `release-gcc`.

  {% include [install/cmd_cpp_build.md](install/cmd_cpp_build.md) %}

  При настройке проекта передайте `-DCMAKE_PREFIX_PATH="$HOME/ydb-cpp-sdk-install"`.

  ## Подключение SDK к проекту CMake

  Добавьте в `CMakeLists.txt` после объявления цели `myapp` вызовы для поиска SDK и подключения компонентов `Driver` и `Table`. Замените `myapp` на имя цели вашего приложения.

  {% include [install/cmd_cpp_cmake.md](install/cmd_cpp_cmake.md) %}

- PHP

  {% include [install/cmd_php.md](install/cmd_php.md) %}

{% endlist %}
