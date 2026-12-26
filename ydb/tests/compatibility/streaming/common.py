def disabled_feature_flags(versions, extra=()):
    disabled = ["enable_drain_on_shutdown", *extra]
    # 26.4 DataShards omit CreatedOn, which 27.1 KQP requires with WriteSeqNums.
    if min(versions) < (27, 1) <= max(versions):
        disabled.append("enable_data_shard_uncommitted_write_seq_num")
    return disabled
