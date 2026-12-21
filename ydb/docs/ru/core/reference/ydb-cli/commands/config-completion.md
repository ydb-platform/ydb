# Автодополнение команд

Команда `config completion` генерирует скрипт автодополнения команд и параметров {{ ydb-short-name }} CLI для Bash или Zsh и печатает его в стандартный поток вывода. Она не подключается к базе данных и не изменяет настройки оболочки.

```bash
{{ ydb-cli }} [global options...] config completion [shell]
```

Помимо [глобальных параметров](global-options.md), команда принимает один необязательный аргумент `shell`: `bash` или `zsh`. Если аргумент не задан, {{ ydb-short-name }} CLI определяет оболочку по переменной окружения `SHELL`. Если определить поддерживаемую оболочку не удалось, команда выводит подсказку и завершается с ошибкой.

## Примеры {#examples}

Сохранить скрипт для Bash в файл `ydb-completion.bash` в текущем каталоге:

```bash
{{ ydb-cli }} config completion bash > ydb-completion.bash
```

Вывести первую строку скрипта для Zsh без сохранения в файл:

```bash
{{ ydb-cli }} config completion zsh | head -1
```

Результат:

```text
#compdef ydb
```
