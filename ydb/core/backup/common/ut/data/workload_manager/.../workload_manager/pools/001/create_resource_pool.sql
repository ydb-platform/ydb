CREATE RESOURCE POOL `analytics` WITH (
    concurrent_query_limit = '4',
    queue_size = '-1',
    database_load_cpu_threshold = '-1',
    resource_weight = '-1',
    total_cpu_limit_percent_per_node = '-1',
    query_cpu_limit_percent_per_node = '-1',
    query_memory_limit_percent_per_node = '-1',
    total_memory_limit_percent_per_node = '-1',
    total_cpu_guarantee_percent_per_node = '-1'
);
