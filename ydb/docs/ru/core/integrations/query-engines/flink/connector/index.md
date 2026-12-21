# Flink Connector {{ ydb-short-name }}

Flink Connector {{ ydb-short-name }} предназначен для потоковой обработки данных. Он поддерживает непрерывное чтение сообщений из [топиков](../../../../concepts/datamodel/topic.md) {{ ydb-short-name }} и запись в них. В [Flink SQL](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/table/sql/overview/) используется коннектор `ydb-topic`, в [DataStream API](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/overview/) источник `YdbTopicSource` и приёмник `YdbTopicSink`.

Исходный код коннектора доступен на [GitHub](https://github.com/ydb-platform/ydb-flink).

Документация коннектора состоит из статей:

- [Обзор](index.md): возможности коннектора, установка и принципы работы;
- [Быстрый старт](quickstart.md): пошаговый запуск первой [джобы](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/concepts/glossary/#flink-job), которая записывает сообщения в топик и читает их;
- [Примеры](examples.md): фильтрация потока, чтение метаданных сообщений, построение ODS из сырого слоя, распределение по партициям и повторная обработка из DLQ;
- [Справочник](reference.md): параметры коннектора, метаданные сообщений, аутентификация и метрики.

## Возможности {#features}

- чтение и запись топиков в Flink SQL и DataStream API. Базовый сценарий описан в [быстром старте](quickstart.md);
- доступ к служебным полям и пользовательским метаданным сообщений в Flink SQL. Подробнее см. в разделе [Метаданные сообщений](reference.md#metadata);
- фиксация позиций чтения в [читателе](../../../../concepts/datamodel/topic.md#consumer) после каждого [чекпоинта](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/fault-tolerance/checkpointing/). Подробнее см. в разделе [Позиции чтения](#offsets);
- гарантия доставки at-least-once при записи. Подробнее см. в разделе [Гарантии доставки](reference.md#delivery-guarantees);
- обнаружение новых партиций во время работы джобы. Подробнее см. в разделе [Чтение из топика](reference.md#reading);
- сжатие сообщений при записи кодеками `gzip`, `zstd` и `lzop` и чтение сжатых сообщений. Подробнее см. в разделе [Запись](reference.md#writing-options);
- стратегии распределения сообщений по партициям, в том числе собственные. Подробнее см. в разделе [Распределение по партициям](#partitioning);
- автоматическое создание топика перед записью, если его нет. Подробнее см. в разделе [Подготовка топика](reference.md#topic-prepare-strategy);
- отложенное чтение, например для повторной обработки сообщений через DLQ. Подробнее см. в разделе [Отложенное чтение](reference.md#read-delay);
- ограничение скорости чтения и записи. Подробнее см. в разделах [Чтение](reference.md#reading-options) и [Запись](reference.md#writing-options);
- метрики источника и приёмника. Подробнее см. в разделе [Метрики](reference.md#metrics).

## Совместимость и установка {#installation}

{% note info %}

Коннектор требует Java 11 и выше и рассчитан на Apache Flink 1.20.

{% endnote %}

Чтобы использовать коннектор в коде джобы, добавьте зависимость в проект:

{% list tabs %}

- Maven

  ```xml
  <dependency>
      <groupId>tech.ydb.flink</groupId>
      <artifactId>flink-connector-ydb</artifactId>
      <version>${connectorVersion}</version>
      <classifier>all</classifier>
  </dependency>
  ```

- Gradle

  ```kotlin
  implementation("tech.ydb.flink:flink-connector-ydb:$connectorVersion:all")
  ```

{% endlist %}

Где:

- `connectorVersion`: актуальная версия коннектора со страницы [Maven Central](https://central.sonatype.com/artifact/tech.ydb.flink/flink-connector-ydb).

Классификатор `all` подключает JAR-файл, в который входят все зависимости коннектора, кроме библиотек Apache Flink.

Чтобы использовать коннектор в [Flink SQL Client](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/table/sqlclient/), [соберите его из исходного кода](https://github.com/ydb-platform/ydb-flink#build) или скачайте из [репозитория Maven](https://central.sonatype.com/artifact/tech.ydb.flink/flink-connector-ydb). После сборки или загрузки поместите файл `flink-connector-ydb-<версия>-all.jar` в каталог `${FLINK_HOME}/lib`.

## Работа с топиками {#topics}

Топик {{ ydb-short-name }} состоит из [партиций](../../../../concepts/datamodel/topic.md#partitioning). Позицию чтения хранит [читатель](../../../../concepts/datamodel/topic.md#consumer): для каждой партиции он запоминает смещение следующего непрочитанного сообщения.

Партиции топика распределяются между [подзадачами](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/concepts/glossary/#sub-task) источника. Каждую партицию читает одна подзадача, поэтому порядок записи внутри партиции сохраняется. Если подзадач больше, чем партиций, лишние простаивают, поэтому параллелизм источника не стоит задавать больше числа партиций.

Приёмник превращает каждую строку таблицы или элемент потока в отдельное сообщение. Подзадачи приёмника пишут в топик параллельно, а партицию для каждой из них определяет [стратегия распределения](#partitioning).

### Формат сообщений {#formats}

Тело сообщения разбирает и формирует [формат](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/connectors/table/formats/overview/) Apache Flink, заданный параметром `format`, например `json` или `raw`. Номер партиции, смещение, время записи и другие служебные поля, а также пользовательские метаданные сообщения доступны в Flink SQL как отдельные столбцы. Список полей приведён в [справочнике](reference.md#metadata). Пример запроса см. в разделе [Чтение метаданных сообщений](examples.md#metadata).

При записи коннектор сжимает сообщения кодеком из параметра `codec`. Топик должен поддерживать выбранный [кодек](../../../../concepts/datamodel/topic.md#message-codec).

### Распределение по партициям {#partitioning}

Партицию для записи определяет стратегия из параметра `sink.partitioner`. По умолчанию используется `fixed`, также доступны `round-robin`, `random-group` и собственная реализация. Описание стратегий приведено в [справочнике](reference.md#partitioning).

### Позиции чтения {#offsets}

Источник работает от имени читателя, указанного в параметре `consumer`. Коннектор не создаёт читателя, поэтому добавьте его до запуска джобы, например запросом [ALTER TOPIC ... ADD CONSUMER](../../../../yql/reference/syntax/alter-topic.md#add-consumer). Список читателей топика выводит команда [scheme describe](../../../../reference/ydb-cli/commands/scheme-describe.md).

При каждом запуске джобы, в том числе при восстановлении из [чекпоинта](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/fault-tolerance/checkpointing/) или [точки сохранения](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/ops/state/savepoints/), источник начинает с позиций, зафиксированных в читателе. Если позиций нет, источник начинает с самого раннего доступного сообщения или с момента, заданного параметром читателя `read_from`.

После каждого завершённого чекпоинта источник асинхронно фиксирует текущие позиции в читателе. Если фиксация не удалась, джоба продолжает работать, а актуальные позиции источник отправит после следующего чекпоинта. При перезапуске джоба повторно обработает сообщения, полученные после последней фиксации. Отправку запросов на фиксацию отражают [метрики источника](reference.md#source-metrics) `commitsSucceeded` и `commitsFailed`. Подробнее см. в разделе [Позиции чтения](reference.md#offsets) справочника.

## Особенности и ограничения {#limitations}

При работе с коннектором учитывайте следующее:

- источник неограниченный: джоба чтения не завершается, когда сообщения в топике заканчиваются, а ждёт новые;
- приёмник гарантирует доставку at-least-once, если включены чекпоинты: после сбоя сообщения не теряются, но могут быть записаны повторно. Подробнее см. в разделе [Гарантии доставки](reference.md#delivery-guarantees);
- приёмник сам не распределяет сообщения по ключу. Записи между подзадачами приёмника распределяет Apache Flink, а со стратегией `fixed` каждая подзадача пишет в одну и ту же партицию. Поэтому записи с одинаковым ключом попадут в одну партицию, если поток распределён по ключу до приёмника, например методом `keyBy` в DataStream API.

## Что дальше {#whats-next}

- [Быстрый старт](quickstart.md): пошаговый запуск первой джобы с коннектором;
- [Топики](../../../../concepts/datamodel/topic.md): партиции, читатели и позиции чтения в {{ ydb-short-name }};
- [Справочник](reference.md): параметры коннектора, метаданные сообщений, аутентификация и метрики.
