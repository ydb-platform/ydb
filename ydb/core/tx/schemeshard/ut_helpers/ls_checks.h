#pragma once

#include <ydb/public/api/protos/ydb_table.pb.h>

#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/protos/flat_tx_scheme.pb.h>
#include <ydb/core/protos/follower_group.pb.h>
#include <ydb/core/protos/replication.pb.h>
#include <ydb/core/protos/subdomains.pb.h>
#include <ydb/core/scheme/scheme_pathid.h>
#include <ydb/core/testlib/actors/test_runtime.h>

#include <functional>

namespace NSchemeShardUT_Private {

using NKikimr::TOwnerId;
using NKikimr::TLocalPathId;
using NKikimr::TPathId;

struct TPathVersion {
    TPathId PathId = TPathId();
    ui64 Version = Max<ui64>();
};

struct TApplyIfUnit : TPathVersion {
    std::vector<NKikimrSchemeOp::EPathType> PathTypes;

    TApplyIfUnit() {}

    TApplyIfUnit(const TPathVersion& pathVersion) {
        PathId = pathVersion.PathId;
        Version = pathVersion.Version;
    }

    TApplyIfUnit(TPathVersion&& pathVersion) {
        PathId = std::move(pathVersion.PathId);
        Version = std::move(pathVersion.Version);
    }
};

using TApplyIf = TVector<TApplyIfUnit>;

using TUserAttrs = TVector<std::pair<TString, TString>>;

namespace NLs {
    using TCheckFunc = std::function<void (const NKikimrScheme::TEvDescribeSchemeResult&)>;

    TCheckFunc ExtractVolumeConfig(NKikimrBlockStore::TVolumeConfig* config);
    TCheckFunc CheckMountToken(const TString& name, const TString& expectedOwner);

    TCheckFunc UserAttrsEqual(TUserAttrs attrs);
    TCheckFunc UserAttrsHas(TUserAttrs attrs);
    TCheckFunc PathVersionEqual(ui64 expectedVersion);
    TCheckFunc PathVersionOneOf(TSet<ui64> versions);

    TCheckFunc PathsInsideDomain(ui64 count);
    TCheckFunc PQPartitionsInsideDomain(ui64 count);
    TCheckFunc PQGroupsInsideDomain(ui64 count);
    TCheckFunc TopicReservedStorage(ui64 expected);
    TCheckFunc TopicAccountSize(ui64 expected);
    TCheckFunc TopicAccountSizeGE(ui64 expected);
    TCheckFunc TopicUsedReserveSize(ui64 expected);
    TCheckFunc PathsInsideDomainOneOf(TSet<ui64> variants);
    TCheckFunc ShardsInsideDomain(ui64 count);
    TCheckFunc ShardsInsideDomainOneOf(TSet<ui64> variants);
    TCheckFunc DomainLimitsIs(ui64 maxPaths, ui64 maxShards, ui64 maxPQPartitions = 0);
    TCheckFunc SchemeLimits(const NKikimrSubDomains::TSchemeLimits& expected);

    TCheckFunc FreezeStateEqual(NKikimrSchemeOp::EFreezeState expectedState);


    void NotInSubdomain(const NKikimrScheme::TEvDescribeSchemeResult& record);
    void InSubdomain(const NKikimrScheme::TEvDescribeSchemeResult& record);
    void SubdomainWithNoEmptyStoragePools(const NKikimrScheme::TEvDescribeSchemeResult& record);

    TCheckFunc IsSubDomain(const TString& name);
    TCheckFunc SubDomainVersion(ui64 descrVersion);
    TCheckFunc StoragePoolsEqual(TSet<TString> poolNames);
    TCheckFunc DomainCoordinators(TVector<ui64> coordinators);
    TCheckFunc DomainMediators(TVector<ui64> mediators);
    TCheckFunc DomainSchemeshard(ui64 domainSchemeshardId);
    TCheckFunc DomainHive(ui64 domainHiveId);
    TCheckFunc DomainKey(ui64 pathId, ui64 schemeshardId);
    TCheckFunc DomainKey(TPathId pathId);
    TCheckFunc DomainSettings(ui32 planResolution, ui32 timeCastBucketsPerMediator);
    TCheckFunc DatabaseSizeIs(ui64 bytes);

    TCheckFunc IsExternalSubDomain(const TString& name);
    void InExternalSubdomain(const NKikimrScheme::TEvDescribeSchemeResult& record);
    TCheckFunc ExtractTenantSchemeshard(ui64* tenantSchemeShardId);
    TCheckFunc ExtractTenantSysViewProcessor(ui64* tenantSVPId);
    TCheckFunc ExtractTenantStatisticsAggregator(ui64* tenantSAId);
    TCheckFunc ExtractTenantWasmCompileController(ui64* tenantWCCId);
    TCheckFunc ExtractDomainHive(ui64* domainHiveId);
    TCheckFunc ExtractChildren(TVector<TString>* children);

    void NotFinished(const NKikimrScheme::TEvDescribeSchemeResult& record);
    void Finished(const NKikimrScheme::TEvDescribeSchemeResult& record);
    TCheckFunc CreatedAt(ui64 txId);


    TCheckFunc PathIdEqual(TPathId pathId);
    TCheckFunc PathIdEqual(ui64 pathId);
    TCheckFunc PathStringEqual(const TString& path);
    void NoChildren(const NKikimrScheme::TEvDescribeSchemeResult& record);
    TCheckFunc ChildrenCount(ui32 count);
    TCheckFunc ChildrenCount(ui32 count, NKikimrSchemeOp::EPathState pathState);
    void PathNotExist(const NKikimrScheme::TEvDescribeSchemeResult& record);
    void PathExist(const NKikimrScheme::TEvDescribeSchemeResult& record);
    void PathRedirected(const NKikimrScheme::TEvDescribeSchemeResult& record);


    void IsTable(const NKikimrScheme::TEvDescribeSchemeResult& record);
    void IsColumnTable(const NKikimrScheme::TEvDescribeSchemeResult& record);
    void IsExternalTable(const NKikimrScheme::TEvDescribeSchemeResult& record);
    void IsExternalDataSource(const NKikimrScheme::TEvDescribeSchemeResult& record);
    void IsView(const NKikimrScheme::TEvDescribeSchemeResult& record);
    void IsResourcePool(const NKikimrScheme::TEvDescribeSchemeResult& record);
    void IsBackupCollection(const NKikimrScheme::TEvDescribeSchemeResult& record);
    void IsSysView(const NKikimrScheme::TEvDescribeSchemeResult& record);
    void IsSecret(const NKikimrScheme::TEvDescribeSchemeResult& record);
    void IsStreamingQuery(const NKikimrScheme::TEvDescribeSchemeResult& record);
    void IsDirectory(const NKikimrScheme::TEvDescribeSchemeResult& record);
    void IsReplication(const NKikimrScheme::TEvDescribeSchemeResult& record);
    void IsTransfer(const NKikimrScheme::TEvDescribeSchemeResult& record);
    void IsTestShardSet(const NKikimrScheme::TEvDescribeSchemeResult& record);
    void CheckPathType(const NKikimrScheme::TEvDescribeSchemeResult& record, const NKikimrSchemeOp::EPathType pathType);
    TCheckFunc CheckColumns(const TString& name, const TSet<TString>& columns, const TSet<TString>& droppedColumns, const TSet<TString> keyColumns, bool strictCount = false);
    TCheckFunc CheckColumnType(const ui64 columnIndex, const TString& columnTypename);
    void CheckBoundaries(const NKikimrScheme::TEvDescribeSchemeResult& record);
    TCheckFunc PartitionCount(ui32 count);
    // Checks the explicit PartitionsCount field (unlike PartitionCount,
    // which checks the size of the TablePartitions list)
    TCheckFunc TablePartitionCount(ui64 count);
    TCheckFunc PartitionKeys(TVector<TString> lastShardKeys);
    // Checks if the serialized representation of an expected boundary is a prefix of the actual one.
    // Similar to PartitionKeys check, but does not require you to pass split boundaries in a serialized form.
    template <typename T>
    TCheckFunc SplitBoundaries(TVector<T>&& expectedBoundaries);
    TCheckFunc FollowerCount(ui32 count);
    TCheckFunc CrossDataCenterFollowerCount(ui32 count);
    TCheckFunc AllowFollowerPromotion(bool val);
    TCheckFunc FollowerGroups(const TVector<NKikimrHive::TFollowerGroup>& followerGroup = TVector<NKikimrHive::TFollowerGroup>{});
    TCheckFunc SizeToSplitEqual(ui32 size);
    TCheckFunc MinPartitionsCountEqual(ui32 count);
    void HasMinPartitionsCount(const NKikimrScheme::TEvDescribeSchemeResult& record);
    void NoMinPartitionsCount(const NKikimrScheme::TEvDescribeSchemeResult& record);
    TCheckFunc MaxPartitionsCountEqual(ui32 count);
    void HasMaxPartitionsCount(const NKikimrScheme::TEvDescribeSchemeResult& record);
    void NoMaxPartitionsCount(const NKikimrScheme::TEvDescribeSchemeResult& record);
    TCheckFunc MinTopicPartitionsCountEqual(ui32 count);
    TCheckFunc MaxTopicPartitionsCountEqual(ui32 count);
    TCheckFunc PartitioningByLoadStatus(bool status);
    TCheckFunc ColumnFamiliesCount(ui32 size);
    TCheckFunc ColumnFamiliesHas(ui32 familyId);
    TCheckFunc ColumnFamiliesHas(ui32 familyId, const TString& familyName);
    TCheckFunc KeyBloomFilterStatus(bool status);
    TCheckFunc HasTtlEnabled(const TString& columnName, const TDuration& expireAfter,
        NKikimrSchemeOp::TTTLSettings::EUnit columnUnit = NKikimrSchemeOp::TTTLSettings::UNIT_AUTO);
    TCheckFunc HasTtlDisabled();
    TCheckFunc IsBackupTable(bool value);
    TCheckFunc IsRestoreTable(bool value);
    TCheckFunc ReplicationMode(NKikimrSchemeOp::TTableReplicationConfig::EReplicationMode mode);
    TCheckFunc ReplicationState(NKikimrReplication::TReplicationState::StateCase state);

    TCheckFunc HasColumnTableSchemaPreset(const TString& presetName);
    TCheckFunc HasColumnTableSchemaVersion(ui64 schemaVersion);
    TCheckFunc HasColumnTableTtlSettingsVersion(ui64 ttlSettingsVersion);
    TCheckFunc HasColumnTableTtlSettingsEnabled(const TString& columnName, const TDuration& expireAfter);
    TCheckFunc HasColumnTableTtlSettingsDisabled();
    TCheckFunc HasColumnTableTtlSettingsTier(const TString& columnName, const TDuration& evictAfter, const std::optional<TString>& storageName);

    TCheckFunc CheckPartCount(const TString& name, ui32 partCount, ui32 maxParts, ui32 tabletCount, ui32 groupCount,
                              NKikimrSchemeOp::EPathState pathState = NKikimrSchemeOp::EPathState::EPathStateNoChanges);
    TCheckFunc CheckPQAlterVersion (const TString& name, ui64 alterVersion);
    TCheckFunc ColumnTableIndexesCount(ui32 count);
    TCheckFunc IndexesCount(ui32 count);
    TCheckFunc CheckPathState(NKikimrSchemeOp::EPathState pathState = NKikimrSchemeOp::EPathState::EPathStateNoChanges);

    TCheckFunc IndexType(NKikimrSchemeOp::EIndexType type);
    TCheckFunc IndexState(NKikimrSchemeOp::EIndexState state);
    TCheckFunc IndexKeys(const TVector<TString>& keyNames);
    TCheckFunc IndexDataColumns(const TVector<TString>& dataColumnNames);

    TCheckFunc KMeansTreeDescription(Ydb::Table::VectorIndexSettings_Metric metric,
                                     Ydb::Table::VectorIndexSettings_VectorType vectorType,
                                     ui32 vectorDimension,
                                     ui32 clusters,
                                     ui32 levels
                                  );

    TCheckFunc SpecializedIndexDescription(const TString& proto);

    TCheckFunc SequenceName(const TString& name);
    TCheckFunc SequenceIncrement(i64 increment);
    TCheckFunc SequenceMaxValue(i64 maxValue);
    TCheckFunc SequenceMinValue(i64 minValue);
    TCheckFunc SequenceCycle(bool cycle);
    TCheckFunc SequenceStartValue(i64 startValue);
    TCheckFunc SequenceCache(ui64 cache);

    TCheckFunc StreamMode(NKikimrSchemeOp::ECdcStreamMode mode);
    TCheckFunc StreamFormat(NKikimrSchemeOp::ECdcStreamFormat format);
    TCheckFunc StreamState(NKikimrSchemeOp::ECdcStreamState state);
    TCheckFunc StreamVirtualTimestamps(bool value);
    TCheckFunc StreamUserSIDs(bool value);
    TCheckFunc StreamTraceIds(bool value);
    TCheckFunc StreamResolvedTimestamps(const TDuration& value);
    TCheckFunc StreamSchemaChanges(bool value);
    TCheckFunc StreamAwsRegion(const TString& value);
    TCheckFunc StreamInitialScanProgress(ui32 total, ui32 completed);
<<<<<<< HEAD
=======
    TCheckFunc StreamPartitioningMode(NKikimrSchemeOp::ECdcStreamPartitioningMode mode);
    TCheckFunc StreamHasAggregatorTabletId(bool value);
>>>>>>> 9f765f354fa (refactor cdc : rename CDC stream heartbeat mode to partitioning mode (#61339))
    TCheckFunc RetentionPeriod(const TDuration& value);
    TCheckFunc ConsumerExist(const TString& name);
    TCheckFunc ConsumersSize(ui64 size);

    TCheckFunc HasBackupInFly(ui64 txId);
    void NoBackupInFly(const NKikimrScheme::TEvDescribeSchemeResult& record);
    TCheckFunc BackupHistoryCount(ui64 count);

    TCheckFunc HasGroup(const TString& group, const TSet<TString> members);
    TCheckFunc HasNoGroup(const TString& group);
    TCheckFunc HasOwner(const TString& owner);
    TCheckFunc HasRight(const TString& right);
    TCheckFunc HasNoRight(const TString& right);
    TCheckFunc HasEffectiveRight(const TString& right);
    TCheckFunc HasNoEffectiveRight(const TString& right);

    TCheckFunc KesusConfigIs(ui64 self_check_period_millis, ui64 session_grace_period_millis);
    TCheckFunc DatabaseQuotas(ui64 dataStreamShards);
    TCheckFunc SharedHive(ui64 sharedHiveId);
    TCheckFunc ServerlessComputeResourcesMode(NKikimrSubDomains::EServerlessComputeResourcesMode serverlessComputeResourcesMode);

    TCheckFunc IncrementalBackup(bool flag);

    TCheckFunc CheckMultiColumnStatistics(const TString& name, const TVector<TString>& columns, const TVector<NKikimrSchemeOp::EMultiColumnStatisticsType>& types);
    TCheckFunc CheckColumnTableMultiColumnStatistics(const TString& name, const TVector<TString>& columns, const TVector<NKikimrSchemeOp::EMultiColumnStatisticsType>& types);

    struct TInverseTag {
        bool Value = false;
    };

    void HasOffloadConfigBase(const NKikimrScheme::TEvDescribeSchemeResult& record, const TString* const config, TInverseTag inverse);
    inline TCheckFunc HasOffloadConfig(TString config) {
        return [config] (const NKikimrScheme::TEvDescribeSchemeResult& record) {
            return HasOffloadConfigBase(record, config ? &config : nullptr, {});
        };
    }
    inline void HasNotOffloadConfig(const NKikimrScheme::TEvDescribeSchemeResult& record) { return HasOffloadConfigBase(record, nullptr, {.Value = true}); }

    template<class TCheck>
    void PerformAllChecks(const NKikimrScheme::TEvDescribeSchemeResult& result, TCheck&& check) {
        check(result);
    }

    template<class TCheck, class... TArgs>
    void PerformAllChecks(const NKikimrScheme::TEvDescribeSchemeResult& result, TCheck&& check, TArgs&&... args) {
        check(result);
        PerformAllChecks(result, args...);
    }

    template<class... TArgs>
    TCheckFunc All(TArgs&&... args) {
        return [=] (const NKikimrScheme::TEvDescribeSchemeResult& result) {
            return PerformAllChecks(result, args...);
        };
    }

}
}
