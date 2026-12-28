#ifndef CLIENT_COMMON_INL_H_
#error "Direct inclusion of this file is not allowed, include client_common.h"
// For the sake of sane code completion.
#include "client_common.h"
#endif

namespace NYT::NApi::NDetail {

////////////////////////////////////////////////////////////////////////////////

template <class TRegisterParameter>
void RegisterSelectRowsOptionsBase(TRegisterParameter registerParameter)
{
    registerParameter("range_expansion_limit", &TSelectRowsOptionsBase::RangeExpansionLimit)
        .Optional(/*init*/ false);
    registerParameter("max_subqueries", &TSelectRowsOptionsBase::MaxSubqueries)
        .GreaterThan(0)
        .Optional(/*init*/ false);
    registerParameter("min_row_count_per_subquery", &TSelectRowsOptionsBase::MinRowCountPerSubquery)
        .GreaterThan(0)
        .Optional(/*init*/ false);
    registerParameter("udf_registry_path", &TSelectRowsOptionsBase::UdfRegistryPath)
        .Default();
    registerParameter("verbose_logging", &TSelectRowsOptionsBase::VerboseLogging)
        .Optional(/*init*/ false);
    registerParameter("new_range_inference", &TSelectRowsOptionsBase::NewRangeInference)
        .Optional(/*init*/ false);
    registerParameter("syntax_version", &TSelectRowsOptionsBase::SyntaxVersion)
        .Optional(/*init*/ false);
    registerParameter("expression_builder_version", &TSelectRowsOptionsBase::ExpressionBuilderVersion)
        .Optional(/*init*/ false);
    registerParameter("merge_versioned_rows", &TSelectRowsOptionsBase::MergeVersionedRows)
        .Optional(/*init*/ false);
}

template <class TRegisterParameter>
void RegisterSelectRowsOptions(TRegisterParameter registerParameter)
{
    registerParameter("replica_consistency", &TSelectRowsOptions::ReplicaConsistency)
        .Optional(/*init*/ false);
    registerParameter("versioned_read_options", &TSelectRowsOptions::VersionedReadOptions)
        .Optional(/*init*/ false);
    registerParameter("enable_parallelize_unordered_group_by", &TSelectRowsOptions::EnableParallelizeUnorderedGroupBy)
        .Optional(/*init*/ false);
    registerParameter("hyper_log_log_precision", &TSelectRowsOptions::HyperLogLogPrecision)
        .GreaterThan(6)
        .LessThan(15)
        .Optional(/*init*/ false);
    registerParameter("input_row_limit", &TSelectRowsOptions::InputRowLimit)
        .Optional(/*init*/ false);
    registerParameter("output_row_limit", &TSelectRowsOptions::OutputRowLimit)
        .Optional(/*init*/ false);
    registerParameter("allow_full_scan", &TSelectRowsOptions::AllowFullScan)
        .Optional(/*init*/ false);
    registerParameter("allow_join_without_index", &TSelectRowsOptions::AllowJoinWithoutIndex)
        .Optional(/*init*/ false);
    registerParameter("execution_pool", &TSelectRowsOptions::ExecutionPool)
        .Optional(/*init*/ false);
    registerParameter("fail_on_incomplete_result", &TSelectRowsOptions::FailOnIncompleteResult)
        .Optional(/*init*/ false);
    registerParameter("enable_code_cache", &TSelectRowsOptions::EnableCodeCache)
        .Optional(/*init*/ false);
    registerParameter("workload_descriptor", &TSelectRowsOptions::WorkloadDescriptor)
        .Optional(/*init*/ false);
    registerParameter("use_canonical_null_relations", &TSelectRowsOptions::UseCanonicalNullRelations)
        .Optional(/*init*/ false);
    registerParameter("execution_backend", &TSelectRowsOptions::ExecutionBackend)
        .Optional(/*init*/ false);
    registerParameter("optimization_level", &TSelectRowsOptions::OptimizationLevel)
        .Optional(/*init*/ false);
    registerParameter("use_lookup_cache", &TSelectRowsOptions::UseLookupCache)
        .Optional(/*init*/ false);
    registerParameter("rowset_processing_batch_size", &TSelectRowsOptions::RowsetProcessingBatchSize)
        .GreaterThan(0)
        .Optional(/*init*/ false);
    registerParameter("write_rowset_size", &TSelectRowsOptions::WriteRowsetSize)
        .GreaterThan(0)
        .Optional(/*init*/ false);
    registerParameter("max_join_batch_size", &TSelectRowsOptions::MaxJoinBatchSize)
        .GreaterThan(0)
        .Optional(/*init*/ false);
    registerParameter("use_order_by_in_join_subqueries", &TSelectRowsOptions::UseOrderByInJoinSubqueries)
        .Optional(/*init*/ false);
    registerParameter("statistics_aggregation", &TSelectRowsOptions::StatisticsAggregation)
        .Optional(/*init*/ false);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NApi::NDetail
