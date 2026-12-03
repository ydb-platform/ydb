#!/bin/bash
# fake-ydbd admin bs disk metadata read PATH --json | write PATH --from-json FILE [--validate-config]
key="$SIM_STORE/$FAKE_HOST/disks/$(echo "$6" | tr '/' '_')"
case "$5" in
  read) [ -f "$key" ] && cat "$key" || echo '{}' ;;
  write)
    [ "$7" = "--from-json" ] || exit 2
    src="$SIM_STORE/$FAKE_HOST/files$8"
    [ -f "$src" ] || src="$8"
    python3 -c 'import json,sys; r=json.load(open(sys.argv[1])); json.dump(r, open(sys.argv[2],"w"))' "$src" "$key" && echo OK ;;
  clean) echo '{}' > "$key"; echo cleaned ;;
  *) exit 2 ;;
esac
