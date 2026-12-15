SELECT a FROM `/Root/t1`
WITH (sampling_rate="1", sampling_seed="42", sampling_memtable_stride="1")
ORDER BY a LIMIT 1;
