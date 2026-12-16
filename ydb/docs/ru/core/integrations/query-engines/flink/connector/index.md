# Коннектор {{ ydb-short-name }} для Apache Flink

Коннектор {{ ydb-short-name }} для Apache Flink позволяет читать сообщения из [топиков](../../../../concepts/datamodel/topic.md) {{ ydb-short-name }} и записывать их в топики. В Flink SQL используйте коннектор `ydb-topic`, в DataStream API классы `YdbTopicSource` и `YdbTopicSink`.

В Flink SQL топик описывается как таблица: запрос `SELECT` читает из неё сообщения, а `INSERT INTO` записывает их в топик. Тело сообщения разбирает и формирует [формат](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/connectors/table/formats/overview/) Apache Flink, например `json` или `raw`, а служебные поля сообщения, например номер партиции и смещение, доступны как столбцы метаданных. Параметры таблицы описаны в [справочнике](reference.md#options).

Исходный код коннектора доступен на [GitHub](https://github.com/ydb-platform/ydb-flink). Другие способы работы с {{ ydb-short-name }} из Apache Flink, в том числе через Kafka API, описаны в статье [Apache Flink](../index.md).

## Совместимость и установка {#installation}

Коннектор рассчитан на Apache Flink 1.20 и требует как минимум Java 11. При выборе более новой версии Java проверьте её [совместимость с Apache Flink](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/deployment/java_compatibility/).

Чтобы использовать коннектор в коде [джобы](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/concepts/glossary/#flink-job) (job) Apache Flink, добавьте в проект зависимость `tech.ydb.flink:flink-connector-ydb` с классификатором `all`. Этот JAR-файл содержит коннектор и его зависимости, кроме библиотек Apache Flink. Их [подключите к проекту отдельно](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/configuration/overview/). В примерах ниже версия коннектора задана свойством сборки: `ydb.flink.version` для Maven и `ydbFlinkVersion` для Gradle. Присвойте свойству актуальную версию со страницы [Maven Central](https://central.sonatype.com/artifact/tech.ydb.flink/flink-connector-ydb).

{% list tabs %}

- Maven

  ```xml
  <dependency>
      <groupId>tech.ydb.flink</groupId>
      <artifactId>flink-connector-ydb</artifactId>
      <version>${ydb.flink.version}</version>
      <classifier>all</classifier>
  </dependency>
  ```

- Gradle

  ```kotlin
  implementation("tech.ydb.flink:flink-connector-ydb:$ydbFlinkVersion:all")
  ```

{% endlist %}

Чтобы использовать коннектор в [Flink SQL Client](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/table/sqlclient/), скачайте со страницы Maven Central файл `flink-connector-ydb-<версия>-all.jar` или [соберите его из исходного кода](#build). Поместите файл в каталог `${FLINK_HOME}/lib` дистрибутива Apache Flink и перезапустите кластер Apache Flink: JAR-файлы из этого каталога загружаются при запуске JobManager и TaskManager. Если коннектор не установлен, запрос к таблице с коннектором `ydb-topic` завершается ошибкой, текст которой начинается с `Could not find any factory for identifier 'ydb-topic'`. Пример установки на локальный кластер приведён в [быстром старте](quickstart.md).

### Сборка из исходного кода {#build}

Для сборки нужен JDK 11: сборка использует Java toolchain и не скачивает JDK автоматически. Клонируйте репозиторий и запустите сборку:

```bash
git clone https://github.com/ydb-platform/ydb-flink.git
cd ydb-flink
./gradlew build
```

Сборка запускает модульные тесты и помещает файл `flink-connector-ydb-<версия>-all.jar` в каталог `flink-connector-ydb/build/libs/`. Если Gradle не находит JDK 11, проверьте список доступных ему JDK командой `./gradlew -q javaToolchains`.

## Особенности и ограничения {#limitations}

При работе с коннектором учитывайте следующее:

- источник неограниченный (unbounded): джоба чтения не завершается, когда сообщения в топике заканчиваются, а ждёт новые сообщения;
- источник читает топик от имени [читателя](../../../../concepts/datamodel/topic.md#consumer), заданного параметром `consumer`. Коннектор не создаёт читателя, поэтому добавьте его до запуска джобы, например запросом [ALTER TOPIC ... ADD CONSUMER](../../../../yql/reference/syntax/alter-topic.md#add-consumer). Список читателей топика выводит команда [scheme describe](../../../../reference/ydb-cli/commands/scheme-describe.md);
- по умолчанию после завершения [чекпоинта](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/fault-tolerance/checkpointing/) коннектор отправляет запрос на фиксацию позиций чтения в читателе. При восстановлении из чекпоинта или точки сохранения (savepoint) источник продолжает чтение с позиций из состояния джобы, а при запуске без состояния с позиции, зафиксированной в читателе. Подробнее в разделе [Позиции чтения и восстановление](reference.md#offsets);
- приёмник гарантирует доставку at-least-once (не менее одного раза), если включены чекпоинты: после сбоя сообщения не теряются, но могут быть записаны повторно. В Flink SQL эта гарантия действует по умолчанию, а в DataStream API её нужно задать явно, потому что по умолчанию там используется `NONE`. Подробнее в разделе [Гарантии доставки](reference.md#delivery-guarantees);
- приёмник не поддерживает гарантию exactly-once (ровно один раз): он записывает сообщения вне транзакций {{ ydb-short-name }}, поэтому сообщение, подтверждённое сервером, нельзя отменить при откате джобы к чекпоинту;
- приёмник выбирает партицию один раз для каждой подзадачи, а не для каждого сообщения, поэтому распределение сообщений по партициям по значению ключа не поддерживается. Подробнее в разделе [Распределение по партициям](reference.md#partitioning);
- источник в DataStream API читает только один топик: читатель коннектора не поддерживает несколько топиков в одной сессии чтения.
