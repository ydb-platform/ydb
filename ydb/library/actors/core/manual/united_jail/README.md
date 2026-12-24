# Manual check: United executor jail

This standalone program exercises the experimental Linux jail in an actor system
with one ordinary shared worker, one logical pool, and Waker enabled. It starts
no cluster and does not change `ydbd` configuration. It is not an automated test
or a performance benchmark.

## Build and run

From the repository root, on a Linux machine where the process can run on at
least two logical CPUs:

```sh
./ya make --build relwithdebinfo ydb/library/actors/core/manual/united_jail
bin=./ydb/library/actors/core/manual/united_jail/united_jail
"$bin" --help
"$bin"                           # --mode all --order both (six cases)
"$bin" --mode reserve --order after
```

`--mode` accepts `all`, `off`, `isolate`, or `reserve`; `--order` accepts `both`,
`before`, or `after`. Each case starts a fresh actor system. The first two CPUs
allowed to the process form the baseline mask; the first of those is the jail
mask. CPU IDs need not be consecutive. The long `Receive` is held at a barrier.
For jail-enabled cases the timeout is 250 ms and the observer scans every 5 ms.

## What the cases demonstrate

A probe is sent to a different mailbox while the ordinary worker is still in
its long handler. `before` means the worker still has the baseline mask just
after the send; `after` means the probe is sent after the narrowed mask has been
observed. These are observations of Linux affinity, not timestamps of internal
callbacks. In `off`, the order is relative to the observation threshold, since
no affinity change is expected.

| Mode | While the long handler is held | After releasing it |
| --- | --- | --- |
| `off` | The ordinary worker retains its baseline mask and the probe waits. | The probe runs on the ordinary TID with the baseline mask. |
| `isolate` | The ordinary worker has the jail mask and the probe still waits. | The probe runs on the ordinary TID with the restored baseline mask. |
| `reserve` | The ordinary worker has the jail mask. The probe runs once on another TID with the **baseline** mask. | With the reserve still held in the probe, the ordinary TID runs a follow-up event with the restored baseline mask. |

Read the case's mode and order, elapsed milliseconds, TIDs, and actual masks
together with its `PASS`, `FAIL`, or `SKIP` result. In particular, a different TID
alone is not evidence that the original worker's mask was restored. An unmet
ordering check or timeout is not a pass. The program stops on the first failure.

Exit codes: `0` — all requested cases passed, or help was printed; `1` — check
failed; `2` — invalid arguments; `77` — skipped (non-Linux or fewer than two
available CPUs). Help and argument validation work before platform checks.
