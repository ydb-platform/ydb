# Bun

Платформенные ресурсы Bun для Linux и macOS (x86_64 и ARM64).
Каждый ресурс содержит один исполняемый файл `bun`.

[Обновление Bun](../../../devtools/frontend_build_platform/toolchain/bun/README.md).

[catalog.json](catalog.json) хранит текущую версию, ссылку на релиз и идентификаторы ресурсов. Из него генерируется [bun.sbr.json](bun.sbr.json).

Ресурсы используют:

- `ya tool bun` — через `formula` в `build/tools/tools/bun.tool.json`;
- сборщик nots и его пользовательские скрипты — через корневой [ya.make](ya.make);
- `nots/cli` — через `ya tool bun`.
