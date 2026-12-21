Fixed `ydb topic read --commit 1` returning before the server confirmed the consumer offset, which could cause the next read to repeat messages.
