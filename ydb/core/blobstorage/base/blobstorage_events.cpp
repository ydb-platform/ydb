#include "blobstorage_events.h"
#include <ydb/core/protos/blobstorage_distributed_config.pb.h>

#include <ydb/library/protobuf_printer/security_printer.h>

namespace NKikimr {

    NKikimrBlobStorage::TConfigRequest RedactConfigRequest(NKikimrBlobStorage::TConfigRequest request) {
        ClearSensitiveFields(request, true);
        return request;
    }

    TString TEvBlobStorage::TEvControllerConfigRequest::ToString() const {
        return EventPBBaseToString(ToStringHeader(), RedactConfigRequest(Record.GetRequest()).ShortDebugString());
    }


    TEvNodeWardenStorageConfig::TEvNodeWardenStorageConfig(std::shared_ptr<const NKikimrBlobStorage::TStorageConfig> config,
            bool selfManagementEnabled, TBridgeInfo::TPtr bridgeInfo,
            std::shared_ptr<const NKikimrBlobStorage::TStorageConfig> committedConfig)
        : Config(std::move(config))
        , SelfManagementEnabled(selfManagementEnabled)
        , BridgeInfo(std::move(bridgeInfo))
        , CommittedConfig(std::move(committedConfig))
    {}

    TEvNodeWardenStorageConfig::~TEvNodeWardenStorageConfig()
    {}

    TEvInterpileAssimilate::TEvInterpileAssimilate(const TBlobStorageGroupInfo& info, std::optional<ui64> skipBlocksUpTo,
            std::optional<std::tuple<ui64, ui8>> skipBarriersUpTo, std::optional<TLogoBlobID> skipBlobsUpTo,
            bool ignoreDecommitState, bool reverse) {
        info.GroupID.CopyToProto(&Record, &NKikimrBlobStorage::TEvInterpileAssimilate::SetGroupId);
        Record.SetGroupGeneration(info.GroupGeneration);
        if (skipBlocksUpTo) {
            Record.SetSkipBlocksUpTo(*skipBlocksUpTo);
        }
        if (skipBarriersUpTo) {
            const auto& [tabletId, channel] = *skipBarriersUpTo;
            auto *key = Record.MutableSkipBarriersUpTo();
            key->SetTabletId(tabletId);
            key->SetChannel(channel);
        }
        if (skipBlobsUpTo) {
            LogoBlobIDFromLogoBlobID(*skipBlobsUpTo, Record.MutableSkipBlobsUpTo());
        }
        Record.SetIgnoreDecommitState(ignoreDecommitState);
        Record.SetReverse(reverse);
    }

    std::unique_ptr<TEvBlobStorage::TEvAssimilate> TEvInterpileAssimilate::MakeRequest() const {
        std::optional<ui64> skipBlocksUpTo;
        if (Record.HasSkipBlocksUpTo()) {
            skipBlocksUpTo.emplace(Record.GetSkipBlocksUpTo());
        }
        std::optional<std::tuple<ui64, ui8>> skipBarriersUpTo;
        if (Record.HasSkipBarriersUpTo()) {
            const auto& key = Record.GetSkipBarriersUpTo();
            skipBarriersUpTo.emplace(key.GetTabletId(), key.GetChannel());
        }
        std::optional<TLogoBlobID> skipBlobsUpTo;
        if (Record.HasSkipBlobsUpTo()) {
            skipBlobsUpTo.emplace(LogoBlobIDFromLogoBlobID(Record.GetSkipBlobsUpTo()));
        }
        auto request = NActors::MakeEventUnique<TEvBlobStorage::TEvAssimilate>(skipBlocksUpTo, skipBarriersUpTo,
            skipBlobsUpTo, Record.GetIgnoreDecommitState(), Record.GetReverse());
        request->ForceGroupGeneration = Record.GetGroupGeneration();
        return request;
    }

    TEvInterpileAssimilateResult::TEvInterpileAssimilateResult(const TEvBlobStorage::TEvAssimilateResult& result,
            bool reverse) {
        Record.SetStatus(result.Status);
        if (result.ErrorReason) {
            Record.SetErrorReason(result.ErrorReason);
        }

        for (const auto& block : result.Blocks) {
            auto *pb = Record.AddBlocks();
            pb->SetTabletId(block.TabletId);
            pb->SetBlockedGeneration(block.BlockedGeneration);
        }

        for (const auto& barrier : result.Barriers) {
            auto *pb = Record.AddBarriers();
            pb->SetTabletId(barrier.TabletId);
            pb->SetChannel(barrier.Channel);
            for (const bool hard : {false, true}) {
                const auto& value = hard ? barrier.Hard : barrier.Soft;
                if (value.RecordGeneration || value.PerGenerationCounter || value.CollectGeneration || value.CollectStep) {
                    auto *item = hard ? pb->MutableHard() : pb->MutableSoft();
                    item->SetRecordGeneration(value.RecordGeneration);
                    item->SetPerGenerationCounter(value.PerGenerationCounter);
                    item->SetCollectGeneration(value.CollectGeneration);
                    item->SetCollectStep(value.CollectStep);
                }
            }
        }

        std::array<ui64, 3> last = {0, 0, 0};
        for (const auto& blob : result.Blobs) {
            auto *pb = Record.AddBlobs();
            const ui64 *raw = blob.Id.GetRaw();
#define DIFF(INDEX, NAME) \
            if (raw[INDEX] != last[INDEX]) { \
                const ui64 delta = reverse ? last[INDEX] - raw[INDEX] : raw[INDEX] - last[INDEX]; \
                if (delta >> 49) { /* it's gonna be 8 bytes or more on the wire */ \
                    pb->SetRaw##NAME(raw[INDEX]); \
                } else { \
                    pb->SetDiff##NAME(delta); \
                } \
                last[INDEX] = raw[INDEX]; \
            }
            DIFF(0, X1)
            DIFF(1, X2)
            DIFF(2, X3)
#undef DIFF
            if (blob.Keep) {
                pb->SetKeep(true);
            }
            if (blob.DoNotKeep) {
                pb->SetDoNotKeep(true);
            }
            if (!blob.HasData) {
                pb->SetNoData(true);
            }
        }
    }

    std::unique_ptr<TEvBlobStorage::TEvAssimilateResult> TEvInterpileAssimilateResult::MakeResult(bool reverse) const {
        using TResult = TEvBlobStorage::TEvAssimilateResult;
        auto result = NActors::MakeEventUnique<TResult>(Record.GetStatus(), Record.GetErrorReason());
        result->ReplyBytes = Record.ByteSizeLong();

        for (const auto& block : Record.GetBlocks()) {
            result->Blocks.push_back({
                .TabletId = block.GetTabletId(),
                .BlockedGeneration = block.GetBlockedGeneration(),
            });
        }

        for (const auto& barrier : Record.GetBarriers()) {
            auto parse = [](const auto& pb) {
                return TResult::TBarrier::TValue{
                    .RecordGeneration = pb.GetRecordGeneration(),
                    .PerGenerationCounter = pb.GetPerGenerationCounter(),
                    .CollectGeneration = pb.GetCollectGeneration(),
                    .CollectStep = pb.GetCollectStep(),
                };
            };
            result->Barriers.push_back({
                .TabletId = barrier.GetTabletId(),
                .Channel = static_cast<ui8>(barrier.GetChannel()),
                .Soft = parse(barrier.GetSoft()),
                .Hard = parse(barrier.GetHard()),
            });
        }

        std::array<ui64, 3> last = {0, 0, 0};
        for (const auto& blob : Record.GetBlobs()) {
#define UNWRAP(INDEX, NAME) \
            if (blob.HasRaw##NAME()) { \
                last[INDEX] = blob.GetRaw##NAME(); \
            } else if (reverse) { \
                last[INDEX] -= blob.GetDiff##NAME(); \
            } else { \
                last[INDEX] += blob.GetDiff##NAME(); \
            }
            UNWRAP(0, X1)
            UNWRAP(1, X2)
            UNWRAP(2, X3)
#undef UNWRAP
            result->Blobs.push_back({
                .Id = TLogoBlobID(last.data()),
                .Keep = blob.GetKeep(),
                .DoNotKeep = blob.GetDoNotKeep(),
                .HasData = !blob.GetNoData(),
            });
        }

        return result;
    }

} // NKikimr
