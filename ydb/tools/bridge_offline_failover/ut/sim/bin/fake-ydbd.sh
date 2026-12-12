#!/bin/bash
# fake-ydbd admin bs disk metadata read PATH --json | write PATH --from-json FILE [--validate-config] | clean PATH
#           admin bs disk info PATH -k KEY
if [ "$4" = "info" ]; then
  guid="$SIM_STORE/$FAKE_HOST/guids/$(echo "$5" | tr '/' '_')"
  [ -f "$guid" ] || exit 1
  echo "Version: 2"; echo "Guid: $(cat "$guid")"; exit 0
fi
key="$SIM_STORE/$FAKE_HOST/disks/$(echo "$6" | tr '/' '_')"
case "$5" in
  read) [ -f "$key" ] && cat "$key" || echo '{}' ;;
  write)
    [ "$7" = "--from-json" ] || exit 2
    src="$SIM_STORE/$FAKE_HOST/files$8"
    [ -f "$src" ] || src="$8"
    # as WritePDiskMetadata: a committed configuration without PrevConfig gets the committed one on the disk as its
    # parent, and so another fingerprint
    python3 -c 'import json,os,sys
r=json.load(open(sys.argv[1]))
old=json.load(open(sys.argv[2])) if os.path.exists(sys.argv[2]) else {}
c=r.get("CommittedStorageConfig")
p=old.get("CommittedStorageConfig")
if c is not None and "PrevConfig" not in c and p is not None:
    c["PrevConfig"]={"Generation": p.get("Generation"), "Fingerprint": p.get("Fingerprint")}
    c["Fingerprint"]="cGFyZW50LWFkZGVk"
json.dump(r, open(sys.argv[2],"w"))' "$src" "$key" && echo OK ;;
  clean) echo '{}' > "$key"; echo cleaned ;;
  *) exit 2 ;;
esac
