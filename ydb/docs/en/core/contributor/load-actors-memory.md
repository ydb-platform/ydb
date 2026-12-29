# MemoryLoad

Allocates memory blocks of the specified size at certain intervals. After the load is removed, the allocated memory is released. Using this actor, you can test the logic, e.g., whether a certain trigger is fired when the [RSS](https://en.wikipedia.org/wiki/Resident_set_size) limit is reached.

{% note info %}

This ad-hoc actor is used for testing specific functionality. This is not a load actor. It is designed to check whether something works properly.

{% endnote %}

## Actor parameters {#options}

| Parameter         | Description                                         |
|-------------------|-----------------------------------------------------|
| `DurationSeconds` | Load duration in seconds.                           |
| `BlockSize`       | Average block size in bytes. The actor chooses a random size from 0 to `2 × BlockSize` inclusive. |
| `IntervalUs`      | Interval between block allocations in microseconds. |

## Examples {#examples}

The following actor allocates blocks with an average size of 1 MiB every 9 seconds for 3600 seconds. Each block has a random size between 0 and 2 MiB. It allocates approximately 400 blocks with an expected total size of about 400 MiB:

```proto
MemoryLoad: {
    DurationSeconds: 3600
    BlockSize: 1048576
    IntervalUs: 9000000
}
```
