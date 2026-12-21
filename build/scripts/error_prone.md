# Error Prone из contrib

`USE_ERROR_PRONE(2.53.0)` подключает Error Prone из `contrib/java/com/google/errorprone/error_prone_core/2.53.0`. Модуль `JAVA_CONTRIB_ANNOTATION_PROCESSOR()` собирает список Maven JAR в `.cplst`, а `run_javac.py` передаёт эти JAR в `-processorpath`.

Явно можно указать любую импортированную версию `error_prone_core` в формате `major.minor[.patch]`, совместимую с JDK компилятора. Вызов `USE_ERROR_PRONE()` без версии выбирает contrib по JDK: 11 → 2.7.1, 17 → 2.10.0, 21–23 → 2.30.0, 24–27 → 2.47.0. Готовые сборки Error Prone из Sandbox и `USE_SYSTEM_ERROR_PRONE` больше не используются.

Закрепите версию в модуле, если для обновления NullAway нужен более новый Error Prone, а менять версию для всех модулей на том же JDK рано. `PEERDIR` и `DEPENDENCY_MANAGEMENT` управляют зависимостями приложения. Версию инструмента на `-processorpath` выбирает `USE_ERROR_PRONE`. Начиная с Error Prone 2.43 нужен JDK компилятора 21 или новее. Для штатного JDK сборка проверяет это требование при конфигурации Java-модуля даже без NullAway.

При `-DUSE_SYSTEM_JDK=/путь/к/jdk` сборка пропускает проверку минимальной версии JDK для Error Prone. Версию инструмента по умолчанию и флаги определяет `JDK_REAL_VERSION`. Укажите `JDK_VERSION`, соответствующую установленному компилятору. При несовпадении версий ошибка может возникнуть при запуске `javac`.

В `PROTO_LIBRARY` вызов `USE_ERROR_PRONE()` передаёт выбранную версию в Gradle. Нативная сборка внешних Java-модулей, включая protobuf, запускает `javac` без Error Prone и сохраняет `--should-stop=ifError=FLOW` на JDK 24–27.

После вызова макроса `${ERROR_PRONE_VERSION}` раскрывается в выбранную версию. Подключайте общий `.inc` после выбора JDK и вызова `USE_ERROR_PRONE()`. Повторный вызов без аргумента сохраняет закреплённую версию.

Error Prone и NullAway используют общий обработчик classpath: `--error-prone` и `--error-prone-plugin` принимают `@путь.cplst`. Отсутствующий или пустой файл останавливает сборку; сообщение об отсутствующем файле указывает требуемый тип `JAVA_CONTRIB_ANNOTATION_PROCESSOR`.

NullAway подключается через `USE_NULLAWAY()`. По умолчанию её версия зависит от JDK. Для явно выбранного Error Prone можно отдельно указать совместимую версию через `USE_NULLAWAY(<версия>)`.

## Обязательные флаги javac

Нативная сборка добавляет `--should-stop=ifError=FLOW` начиная с Error Prone 2.36.0. На JDK 21 начиная с Error Prone 2.46.0 она также добавляет `-XDaddTypeAnnotationsToSymbol=true`. В нативной сборке NullAway требует второй флаг на JDK 11, 17 и 21 независимо от версии Error Prone. При выборе одной версии явно и по умолчанию макрос передаёт одинаковые флаги.

## Ограничения экспорта в Gradle

Граф экспорта сохраняет выбранную версию Error Prone. При генерации проекта действуют два ограничения.

- Генератор заменяет версии 2.x ниже 2.23 на 2.23.0 из-за сбоев на сгенерированном коде. Например, для `USE_ERROR_PRONE(2.16)` нативная сборка использует 2.16, а Gradle получает 2.23.0.
- Основной код и тесты используют общую конфигурацию Error Prone. Если они запрашивают 2.30.0 и 2.53.0, Gradle по умолчанию выбирает 2.53.0 для обоих.

Gradle-плагин Error Prone сам выставляет политику `FLOW`. Для флага аннотаций генератор учитывает JDK проекта Gradle и требования всех версий Error Prone из графа.

NullAway подключим к Gradle позднее.

## Зависимости инструмента

`JAVA_CONTRIB_ANNOTATION_PROCESSOR` собирает `.cplst` на той же базе, что и `JAVA_CONTRIB_PROGRAM`. У Error Prone 2.47.0 в `.cplst` остаётся Protobuf 3.25.5 при `JAVA_PROTO_RUNTIME_VERSION=4.33.0` и `4.35.1`.

Все версии `error_prone_core` в contrib объявлены через `JAVA_CONTRIB_ANNOTATION_PROCESSOR()`. Для новой версии нужен тот же тип модуля.

## Воспроизведение

Создайте временный модуль:

```yamake
JAVA_LIBRARY(ep-probe)
JDK_VERSION(21)
USE_ERROR_PRONE(2.53.0)
JAVA_SRCS(Probe.java)
JAVAC_FLAGS(-XepDisableAllChecks -Xep:DeadException:ERROR)
END()
```

```java
package fixture;

class Probe {
    void run() {
        new Exception();
    }
}
```

`ya make <модуль> --ignore-recurses` выдаст `[DeadException]`. После замены `ERROR` на `OFF` модуль соберётся. Повторите с `USE_ERROR_PRONE()`, чтобы проверить выбор contrib по JDK.

На macOS ARM64 пары JDK и Error Prone 11/2.7.1, 17/2.10.0, 21/2.30.0, 25/2.47.0, 21/2.53.0 и 25/2.53.0 дали ожидаемый результат в режимах `ERROR` и `OFF`. Error Prone 2.53.0 и NullAway 0.13.8 вместе проверены на JDK 21.
