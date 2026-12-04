# MPMC ring queue model

`queue_v4_model_v2.pml` models [`TMPMCRingQueueV4Correct`](../mpmc_ring_queue_v4_correct.h).
It models the signed per-slot overtake counter, the shared overtake flag and
counter, the reader safety margin, and the full-queue return from `TryPush`.
The verifier checks for duplicate reads and drains every value accepted by
the ring after the concurrent operations finish.

The bounded model uses sequentially consistent memory and represents a
successful slot CAS as one atomic transition. It represents the internal
overtaken cache as a channel. It covers the ring itself, with two producers,
two consumers, and two slots by default.

Run in a temporary directory to keep the generated verifier out of the source tree.

```sh
spin -a /path/to/queue_v4_model_v2.pml
cc -O2 -DSAFETY -o pan pan.c
./pan -m10000
```
