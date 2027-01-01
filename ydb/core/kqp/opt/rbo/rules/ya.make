YQL_LIBRARY()

SRCS(
    add_keyless_join_keys.cpp
    eliminate_true_conjuncts.cpp
    eliminate_zero_limit.cpp
    expand_insert_revert.cpp
    expand_replicate.cpp
    fuse_column_read.cpp
    inline_join_filters.cpp
    materialize_join_key_casts.cpp
    kqp_rbo_index_selection.cpp
    propagate_topsort_through_stage.cpp
    pull_up_map_over_cbo.cpp
    push_map_elements_through_input.cpp
    share_table_reads.cpp
    simplify_join_filters.cpp
)

JOIN_SRCS(
    all_expand.cpp
    expand_cbo_tree.cpp
    expand_distinct_aggregation.cpp
    expand_grouping_sets.cpp
    expand_whole_partition_window.cpp
)

JOIN_SRCS(
    all_extract.cpp
    extract_common_conjuncts.cpp
    extract_join_expressions.cpp
)

JOIN_SRCS(
    all_inline_m1.cpp
    inline_cbo_tree.cpp
    inline_generic_in_exists_subplan.cpp
    inline_scalar_subplan.cpp
    inline_simple_in_exists_subplan.cpp
)

JOIN_SRCS(
    all_kqp.cpp
    kqp_cbo_trees.cpp
    traces/kqp_cbo_trace.cpp
)

JOIN_SRCS(
    all_propagate_m1.cpp
    propagate_aggregate_through_stage.cpp
    propagate_hash_func_stage.cpp
    propagate_limit_through_stage.cpp
)

JOIN_SRCS(
    all_push_filter.cpp
    push_filter_into_join.cpp
    push_filter_through_aggregate.cpp
    push_filter_through_union_all.cpp
    push_filter_under_map.cpp
)

JOIN_SRCS(
    all_push_olap.cpp
    push_olap_aggregate.cpp
    push_olap_filter.cpp
    push_olap_projection.cpp
)

JOIN_SRCS(
    all_push_rest_1.cpp
    push_limit_into_sort.cpp
    push_top_sort_through_union_all.cpp
    push_ranges.cpp
    push_simple_join_filter.cpp
)

JOIN_SRCS(
    all_rewrite.cpp
    rewrite_join_to_index_lookup_join.cpp
    rewrite_right_join.cpp
)

JOIN_SRCS(
    all_misc_1.cpp
    apply_cbo.cpp
    assign_stages.cpp
    build_initial_cbo_tree.cpp
    constant_folding_stage.cpp
    decorrelation/dependent_join_pushdown.cpp
    decorrelation/pull_up_correlated_predicate.cpp
    disable_blocks_on_columns_limit.cpp
    eliminate_duplicate_aggregations.cpp
    eliminate_duplicate_sort_keys.cpp
    eliminate_left_join.cpp
    fuse_filters.cpp
)

JOIN_SRCS(
    all_misc_2.cpp
    merge_union_all.cpp
    peephole_predicate.cpp
)

PEERDIR(
    ydb/core/kqp/common/udf_determinism
    ydb/core/kqp/opt/peephole
    ydb/core/kqp/opt/physical
    ydb/core/kqp/opt/cbo
    ydb/core/kqp/opt/cbo/solver
)

END()
