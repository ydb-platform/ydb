#pragma once

#include <ydb/core/base/feature_flags.h>

namespace NKikimr {

template <typename TDerived>
class TTestFeatureFlagsHolder {
public:
    TFeatureFlags FeatureFlags;

    #define FEATURE_FLAG_SETTER(name) \
        TDerived& Set##name(std::optional<bool> value) { \
            if (value) { \
                FeatureFlags.Set##name(*value); \
            } \
            return *static_cast<TDerived*>(this); \
        }

    FEATURE_FLAG_SETTER(AllowYdbRequestsWithoutDatabase)
    FEATURE_FLAG_SETTER(EnablePersistentQueryStats)
    FEATURE_FLAG_SETTER(EnablePersistentPartitionStats)
    FEATURE_FLAG_SETTER(AllowUpdateChannelsBindingOfSolomonPartitions)
    FEATURE_FLAG_SETTER(EnableDataColumnForIndexTable)
    FEATURE_FLAG_SETTER(EnableClockGettimeForUserCpuAccounting)
    FEATURE_FLAG_SETTER(EnableOlapSchemaOperations)
    FEATURE_FLAG_SETTER(EnableBackgroundCompaction)
    FEATURE_FLAG_SETTER(EnableBackgroundCompactionServerless)
    FEATURE_FLAG_SETTER(EnableBorrowedSplitCompaction)
    FEATURE_FLAG_SETTER(EnableNotNullColumns)
    FEATURE_FLAG_SETTER(EnableBulkUpsertToAsyncIndexedTables)
    FEATURE_FLAG_SETTER(EnableChangefeeds)
    FEATURE_FLAG_SETTER(EnableMoveIndex)
    FEATURE_FLAG_SETTER(EnableNotNullDataColumns)
    FEATURE_FLAG_SETTER(EnableArrowFormatAtDatashard)
    FEATURE_FLAG_SETTER(EnableGrpcAudit)
    FEATURE_FLAG_SETTER(EnableChangefeedInitialScan)
    FEATURE_FLAG_SETTER(EnableDataShardGenericReadSets)
    FEATURE_FLAG_SETTER(EnableAlterDatabaseCreateHiveFirst)
    FEATURE_FLAG_SETTER(EnableDataShardVolatileTransactions)
    FEATURE_FLAG_SETTER(EnableTopicDiskSubDomainQuota)
    FEATURE_FLAG_SETTER(EnableScriptExecutionOperations)
    FEATURE_FLAG_SETTER(EnableExternalDataSources)
    FEATURE_FLAG_SETTER(EnableForceImmediateEffectsExecution)
    FEATURE_FLAG_SETTER(EnableTempTables)
    FEATURE_FLAG_SETTER(EnableChangefeedDynamoDBStreamsFormat)
    FEATURE_FLAG_SETTER(EnableChangefeedDebeziumJsonFormat)
    FEATURE_FLAG_SETTER(EnableUniqConstraint)
    FEATURE_FLAG_SETTER(EnableUuidAsPrimaryKey)
    FEATURE_FLAG_SETTER(EnableTablePgTypes)
    FEATURE_FLAG_SETTER(EnableServerlessExclusiveDynamicNodes)
    FEATURE_FLAG_SETTER(EnableAccessServiceV2Interface)
    FEATURE_FLAG_SETTER(EnableAddColumsWithDefaults)
    FEATURE_FLAG_SETTER(EnableReplaceIfExistsForExternalEntities)
    FEATURE_FLAG_SETTER(EnableCMSRequestPriorities)
    FEATURE_FLAG_SETTER(EnableTableDatetime64)
    FEATURE_FLAG_SETTER(EnableResourcePools)
    FEATURE_FLAG_SETTER(EnableChangefeedsOnIndexTables)
    FEATURE_FLAG_SETTER(EnableBackupService)
    FEATURE_FLAG_SETTER(EnableGranularTimecast)
    FEATURE_FLAG_SETTER(EnableTieringInColumnShard)
    FEATURE_FLAG_SETTER(EnableMetadataObjectsOnServerless)
    FEATURE_FLAG_SETTER(EnableOlapCompression)
    FEATURE_FLAG_SETTER(EnableParameterizedDecimal)
    FEATURE_FLAG_SETTER(EnableFollowerStats)
    FEATURE_FLAG_SETTER(EnableChecksumsExport)
    FEATURE_FLAG_SETTER(EnableReplication)
    FEATURE_FLAG_SETTER(EnableAsyncIndexReplication)
    FEATURE_FLAG_SETTER(EnableStrictUserManagement)
    FEATURE_FLAG_SETTER(EnableDatabaseAdmin)
    FEATURE_FLAG_SETTER(EnablePermissionsExport)
    FEATURE_FLAG_SETTER(EnableLocalDBBtreeIndex)
    FEATURE_FLAG_SETTER(EnableSharedMetadataAccessorCache)
    FEATURE_FLAG_SETTER(EnableSystemNamesProtection)
    FEATURE_FLAG_SETTER(EnableRealSystemViewPaths)
    FEATURE_FLAG_SETTER(EnableDataShardWriteAlwaysVolatile)
    FEATURE_FLAG_SETTER(EnableStreamingQueries)
    FEATURE_FLAG_SETTER(EnableSecureScriptExecutions)
    FEATURE_FLAG_SETTER(EnableSkipConflictCheckForTopicsInTransaction)
    FEATURE_FLAG_SETTER(EnableTopicMessageLevelParallelism)
    FEATURE_FLAG_SETTER(EnableTopicAutopartitioningForReplication)
    FEATURE_FLAG_SETTER(EnableAccessToIndexImplTables)
    FEATURE_FLAG_SETTER(EnableIndexMaterialization)
    FEATURE_FLAG_SETTER(EnableTopicsSqlIoOperations)
    FEATURE_FLAG_SETTER(EnableDataShardSplitHistogramSorting)
    FEATURE_FLAG_SETTER(EnableDataShardSplitKeySelection)
    FEATURE_FLAG_SETTER(EnableDataShardSplitHistogramOmission)
    FEATURE_FLAG_SETTER(EnableCsDictionaryEncoding)
    FEATURE_FLAG_SETTER(EnableDataShardDetailedMetrics)
    FEATURE_FLAG_SETTER(EnableTopicDeferredPublish)
    FEATURE_FLAG_SETTER(TransferInternalDataDecompression)
<<<<<<< HEAD
<<<<<<< HEAD
=======
    FEATURE_FLAG_SETTER(EnableCdcAggregator)
    FEATURE_FLAG_SETTER(EnableCdcKeyRangeHeartbeats)
>>>>>>> 487440ad49e (feat schemeshard : create key range CDC topics for replication streams (#60824))
=======
    FEATURE_FLAG_SETTER(EnableCdcKeyRangePartitioning)
>>>>>>> 9f765f354fa (refactor cdc : rename CDC stream heartbeat mode to partitioning mode (#61339))
    #undef FEATURE_FLAG_SETTER
};

} // NKikimr
