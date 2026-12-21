#pragma once
#include <ydb/core/protos/flat_scheme_op.pb.h>

#include <ydb/core/tx/columnshard/data_accessor/abstract/constructor.h>
#include <ydb/core/tx/columnshard/engines/storage/optimizer/abstract/optimizer.h>
#include <ydb/core/tx/schemeshard/olap/common/common.h>

#include <ydb/library/accessor/accessor.h>

#include <set>

namespace NKikimr::NSchemeShard {

class TOlapOptionsUpdate {
private:
    YDB_ACCESSOR(bool, SchemeNeedActualization, false);
    YDB_ACCESSOR_DEF(std::optional<bool>, TieringNeedActualization);
    YDB_ACCESSOR_DEF(std::optional<TString>, ScanReaderPolicyName);
    YDB_ACCESSOR_DEF(std::optional<TString>, CompactionResourcePool);
    YDB_ACCESSOR_DEF(std::optional<bool>, DeduplicationEnabled);
    YDB_ACCESSOR_DEF(std::optional<bool>, CacheBlobsAfterWrite);
    YDB_ACCESSOR_DEF(std::optional<bool>, InsertOptionsBuildIndexesEnabled);
    YDB_ACCESSOR_DEF(std::optional<ui64>, InsertOptionsBuildIndexesMinBlobBytes);
    YDB_ACCESSOR_DEF(NOlap::NStorageOptimizer::TOptimizerPlannerConstructorContainer, CompactionPlannerConstructor);
    YDB_ACCESSOR_DEF(NOlap::NDataAccessorControl::TMetadataManagerConstructorContainer, MetadataManagerConstructor);
    // option names as they came in the request, checked when the update is applied
    YDB_READONLY_DEF(std::set<TString>, ResetOptions);
public:
    bool Parse(const NKikimrSchemeOp::TAlterColumnTableSchema& alterRequest, IErrorCollector& errors) {
        SchemeNeedActualization = alterRequest.GetOptions().GetSchemeNeedActualization();
        if (alterRequest.GetOptions().HasTieringNeedActualization()) {
            TieringNeedActualization = alterRequest.GetOptions().GetTieringNeedActualization();
        }

        if (alterRequest.GetOptions().HasScanReaderPolicyName()) {
            ScanReaderPolicyName = alterRequest.GetOptions().GetScanReaderPolicyName();
        }
        if (alterRequest.GetOptions().HasCompactionResourcePool()) {
            CompactionResourcePool = alterRequest.GetOptions().GetCompactionResourcePool();
            if (CompactionResourcePool->empty()) {
                errors.AddError(NKikimrScheme::StatusInvalidParameter, "COMPACTION_RESOURCE_POOL must be nonempty");
                return false;
            }
        }
        if (alterRequest.GetOptions().HasDeduplicationEnabled()) {
            DeduplicationEnabled = alterRequest.GetOptions().GetDeduplicationEnabled();
        }
        if (alterRequest.GetOptions().HasCacheBlobsAfterWrite()) {
            CacheBlobsAfterWrite = alterRequest.GetOptions().GetCacheBlobsAfterWrite();
        }
        if (alterRequest.GetOptions().HasMetadataManagerConstructor()) {
            auto container = NOlap::NDataAccessorControl::TMetadataManagerConstructorContainer::BuildFromProto(alterRequest.GetOptions().GetMetadataManagerConstructor());
            if (container.IsFail()) {
                errors.AddError(container.GetErrorMessage());
                return false;
            }
            MetadataManagerConstructor = container.DetachResult();
        }
        if (alterRequest.GetOptions().HasCompactionPlannerConstructor()) {
            auto container = NOlap::NStorageOptimizer::TOptimizerPlannerConstructorContainer::BuildFromProto(alterRequest.GetOptions().GetCompactionPlannerConstructor());
            if (container.IsFail()) {
                errors.AddError(container.GetErrorMessage());
                return false;
            }
            CompactionPlannerConstructor = container.DetachResult();
        }
        if (alterRequest.GetOptions().HasInsertOptions()) {
            const auto& optionsProto = alterRequest.GetOptions().GetInsertOptions();
            if (optionsProto.HasBuildIndexesEnabled()) {
                InsertOptionsBuildIndexesEnabled = optionsProto.GetBuildIndexesEnabled();
            }
            if (optionsProto.HasBuildIndexesMinBlobBytes()) {
                InsertOptionsBuildIndexesMinBlobBytes = optionsProto.GetBuildIndexesMinBlobBytes();
            }
        }
        for (const auto& option : alterRequest.GetOptions().GetResetOptions()) {
            ResetOptions.emplace(option);
        }
        return true;
    }
    void SerializeToProto(NKikimrSchemeOp::TAlterColumnTableSchema& alterRequest) const {
        alterRequest.MutableOptions()->SetSchemeNeedActualization(SchemeNeedActualization);
        if (TieringNeedActualization) {
            alterRequest.MutableOptions()->SetTieringNeedActualization(*TieringNeedActualization);
        }

        if (ScanReaderPolicyName) {
            alterRequest.MutableOptions()->SetScanReaderPolicyName(*ScanReaderPolicyName);
        }
        if (CompactionResourcePool) {
            alterRequest.MutableOptions()->SetCompactionResourcePool(*CompactionResourcePool);
        }
        if (DeduplicationEnabled) {
            alterRequest.MutableOptions()->SetDeduplicationEnabled(*DeduplicationEnabled);
        }
        if (CacheBlobsAfterWrite) {
            alterRequest.MutableOptions()->SetCacheBlobsAfterWrite(*CacheBlobsAfterWrite);
        }
        if (CompactionPlannerConstructor.HasObject()) {
            CompactionPlannerConstructor.SerializeToProto(*alterRequest.MutableOptions()->MutableCompactionPlannerConstructor());
        }
        if (MetadataManagerConstructor.HasObject()) {
            MetadataManagerConstructor.SerializeToProto(*alterRequest.MutableOptions()->MutableMetadataManagerConstructor());
        }
        if (InsertOptionsBuildIndexesEnabled || InsertOptionsBuildIndexesMinBlobBytes) {
            auto& options = *alterRequest.MutableOptions()->MutableInsertOptions();
            if (InsertOptionsBuildIndexesEnabled) {
                options.SetBuildIndexesEnabled(*InsertOptionsBuildIndexesEnabled);
            }
            if (InsertOptionsBuildIndexesMinBlobBytes) {
                options.SetBuildIndexesMinBlobBytes(*InsertOptionsBuildIndexesMinBlobBytes);
            }
        }
        for (const auto& option : ResetOptions) {
            alterRequest.MutableOptions()->AddResetOptions(option);
        }
    }
};
}
