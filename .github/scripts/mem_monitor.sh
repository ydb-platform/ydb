#!/usr/bin/env bash
# Temporary diagnostics for runner shutdowns during tests.
# Everything goes to stdout: the job log is streamed live, so it survives a VM kill, unlike uploaded artifacts.

PARENT=$1
INTERVAL=${2:-30}
DMESG_SEEN=0
ITER=0

while kill -0 "$PARENT" 2>/dev/null; do
    ITER=$((ITER + 1))
    echo "MEMMON === $(date -u +%FT%TZ) iter=$ITER load=$(cut -d' ' -f1-4 /proc/loadavg)"

    grep -E '^(MemTotal|MemFree|MemAvailable|Cached|Shmem|AnonPages|Slab|SUnreclaim|VmallocUsed|Unevictable|Mlocked|PageTables|KernelStack|Percpu|Committed_AS|SwapTotal|SwapFree):' /proc/meminfo |
        awk '{printf "%s%.1fG ", $1, $2 / 1048576} END {print ""}' | sed 's/^/MEMMON meminfo /'

    ps -eo stat --no-headers | cut -c1 | sort | uniq -c | awk '{printf "%s=%s ", $2, $1} END {print ""}' | sed 's/^/MEMMON states /'

    # VmPin is the memory pinned by the kernel for RDMA memory regions; it is not part of RSS accounting limits.
    cat /proc/[0-9]*/status 2>/dev/null |
        awk '/^VmPin:/ {pin += $2} /^VmLck:/ {lck += $2} /^VmRSS:/ {rss += $2} END {printf "MEMMON sums rss=%.1fG pinned=%.1fG locked=%.1fG\n", rss / 1048576, pin / 1048576, lck / 1048576}'

    ps -eo rss,comm --no-headers |
        awk '{rss[$2] += $1; cnt[$2]++} END {for (c in rss) printf "%.1f %s x%d\n", rss[c] / 1048576, c, cnt[c]}' |
        sort -rn | head -8 | awk '{printf "%sG:%s:%s ", $1, $2, $3} END {print ""}' | sed 's/^/MEMMON by_name /'

    ps -eo pid,ppid,stat,etimes,rss,nlwp,args --sort=-rss --no-headers | head -10 |
        awk '{printf "MEMMON top pid=%s ppid=%s stat=%s age=%ss rss=%.1fG thr=%s cmd=", $1, $2, $3, $4, $5 / 1048576, $6; s = ""; for (i = 7; i <= NF; i++) s = s $i " "; print substr(s, 1, 220)}'

    # Processes that are stuck in the kernel or already dead but not reaped.
    ps -eo pid,ppid,stat,etimes,rss,args --no-headers |
        awk '$3 ~ /^[DZ]/ {printf "MEMMON stuck pid=%s ppid=%s stat=%s age=%ss rss=%.1fG cmd=", $1, $2, $3, $4, $5 / 1048576; s = ""; for (i = 6; i <= NF; i++) s = s $i " "; print substr(s, 1, 160)}' | head -15

    if command -v rdma >/dev/null 2>&1; then
        rdma resource show 2>&1 | head -5 | sed 's/^/MEMMON rdma /'
    elif [ "$ITER" = 1 ]; then
        echo "MEMMON rdma tool is not installed"
    fi

    if sudo -n true 2>/dev/null; then
        sudo -n cat /proc/vmallocinfo 2>/dev/null |
            awk '/rxe/ {n++; b += $2} END {printf "MEMMON vmalloc_rxe allocations=%d size=%.2fG\n", n, b / 1073741824}'
        DMESG_NOW=$(sudo -n dmesg 2>/dev/null | wc -l)
        if [ "$DMESG_NOW" -gt "$DMESG_SEEN" ]; then
            sudo -n dmesg 2>/dev/null | tail -n $((DMESG_NOW - DMESG_SEEN)) |
                grep -iE 'oom|out of memory|killed process|rxe|rdma|infiniband|hung_task|blocked for more|page allocation|soft lockup|rcu.*stall' |
                tail -20 | cut -c1-300 | sed 's/^/MEMMON dmesg /'
            DMESG_SEEN=$DMESG_NOW
        fi
    elif [ "$ITER" = 1 ]; then
        echo "MEMMON no passwordless sudo: dmesg and vmallocinfo are skipped"
    fi

    sleep "$INTERVAL"
done
