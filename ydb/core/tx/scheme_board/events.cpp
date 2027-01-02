#include <library/cpp/blockcodecs/core/codecs.h>

#include <util/string/join.h>

#include "helpers.h"
#include "opaque_path_description.h"
#include "events.h"
#include "events_schemeshard.h"
#include "events_internal.h"

namespace NKikimr::NSchemeBoard {

namespace {

constexpr size_t MinCompressedDescriptionSize = 4 * 1024;
// A remote subscriber still receives a raw TEvNotify. Allow room beyond the
// fields shared with TEvUpdate for the Strong flag and TClusterState.
constexpr size_t NotifyMetadataAllowance = 64;

const NBlockCodecs::ICodec& PathDescriptionCodec() {
    static const auto* codec = NBlockCodecs::Codec("lz4-fast14-safe");
    return *codec;
}

//NOTE: MakeOpaquePathDescription moves out DescribeSchemeResultSerialized from TEvUpdate message.
// It cannot be used twice on the same message.
//
// This code would be much simpler without backward compatibility support.
// Consider removing compatibility support at version stable-25-1.
TOpaquePathDescription MakeOpaquePathDescription(::NKikimrSchemeBoard::TEvUpdate& update) {
    // PathSubdomainPathId's absence is a marker that input message was sent
    // from the older populator implementation

    // Move out elements out of the repeated field.
    // Mark field as empty to prevent subsequent extraction attempts
    TString data;
    auto* field = update.MutableDescribeSchemeResultSerialized();
    if (field->size() == 1) {
        data = std::move(*field->begin());
    } else {
        data = JoinRange("", field->begin(), field->end());
    }
    field->Clear();

    if (update.HasPathSubdomainPathId()) {
        return TOpaquePathDescription{
            .DescribeSchemeResultSerialized = std::move(data),
            //NOTE: unsuccessful describe results cannot be here, by design
            .Status = NKikimrScheme::StatusSuccess,
            .PathId = TPathId(update.GetPathOwnerId(), update.GetLocalPathId()),
            .Path = update.GetPath(),
            .PathVersion = update.GetPathDirEntryPathVersion(),
            .SubdomainPathId = TPathId::FromProto(update.GetPathSubdomainPathId()),
            .PathAbandonedTenantsSchemeShards = TSet<ui64>(
                update.GetPathAbandonedTenantsSchemeShards().begin(),
                update.GetPathAbandonedTenantsSchemeShards().end()
            )
        };

    } else {
        google::protobuf::Arena arena;
        const auto* proto = DeserializeDescribeSchemeResult(data, &arena);

        return TOpaquePathDescription{
            .DescribeSchemeResultSerialized = std::move(data),
            //NOTE: unsuccessful describe results cannot be here, by design
            .Status = NKikimrScheme::StatusSuccess,
            .PathId = NSchemeBoard::GetPathId(*proto),
            .Path = proto->GetPath(),
            .PathVersion = NSchemeBoard::GetPathVersion(*proto),
            .SubdomainPathId = NSchemeBoard::GetDomainId(*proto),
            .PathAbandonedTenantsSchemeShards = NSchemeBoard::GetAbandonedSchemeShardIds(*proto)
        };
    }
}

}  // anonymous namespace

// NInternalEvents::TEvUpdate
//

bool NInternalEvents::TEvUpdate::TryCompressPathDescription() {
    // Older producers may supply multiple protobuf fragments in the raw field.
    if (Record.DescribeSchemeResultSerializedSize() != 1) {
        return false;
    }

    const auto& raw = Record.GetDescribeSchemeResultSerialized(0);
    const auto size = raw.size();
    if (size < MinCompressedDescriptionSize || !Record.HasPathSubdomainPathId()
        || CalculateSerializedSize() > NActors::EventMaxByteSize - NotifyMetadataAllowance)
    {
        return false;
    }

    TString compressed = PathDescriptionCodec().Encode(raw);
    if (compressed.size() >= size) {
        return false;
    }

    Record.MutableDescribeSchemeResultSerialized()->DeleteSubrange(0, 1);
    Record.SetDescribeSchemeResultLz4(TString(compressed.data(), compressed.size()));
    InvalidateCachedByteSize();
    return true;
}

bool NInternalEvents::TEvUpdate::TryDecompressPathDescription() {
    if (!Record.HasDescribeSchemeResultLz4()) {
        return true;
    }
    if (!Record.HasLocalPathId() || Record.GetIsDeletion()
        || !Record.HasPathSubdomainPathId() || Record.DescribeSchemeResultSerializedSize())
    {
        return false;
    }

    const auto& compressed = Record.GetDescribeSchemeResultLz4();
    const auto& codec = PathDescriptionCodec();
    TString raw;
    try {
        const size_t size = codec.DecompressedLength(compressed);
        if (!size || size > NActors::EventMaxByteSize - NotifyMetadataAllowance) {
            return false;
        }
        raw = codec.Decode(compressed);
    } catch (const yexception&) {
        return false;
    }

    Record.ClearDescribeSchemeResultLz4();
    Record.AddDescribeSchemeResultSerialized(std::move(raw));
    InvalidateCachedByteSize();
    return true;
}

void NInternalEvents::TEvUpdate::PreferPathDescriptionDelta(
        const NKikimrSchemeBoard::TPathDescriptionDelta& delta, size_t fullWireSize)
{
    if (fullWireSize > NActors::EventMaxByteSize - NotifyMetadataAllowance) {
        return;
    }
    const size_t payloadSize = Record.HasDescribeSchemeResultLz4()
        ? Record.GetDescribeSchemeResultLz4().size()
        : Record.GetDescribeSchemeResultSerialized(0).size();
    // Account for the extra tag and length of the delta envelope.
    constexpr size_t EnvelopeAllowance = 8;
    if (delta.ByteSizeLong() + EnvelopeAllowance >= payloadSize) {
        return;
    }
    if (Record.HasDescribeSchemeResultLz4()) {
        TString compressed;
        compressed.swap(*Record.MutableDescribeSchemeResultLz4());
        Record.ClearDescribeSchemeResultLz4();
    } else {
        Record.MutableDescribeSchemeResultSerialized()->DeleteSubrange(0, 1);
    }
    *Record.MutablePathDescriptionDelta() = delta;
    InvalidateCachedByteSize();
}

bool NInternalEvents::TEvUpdate::TryRestorePathDescription(TStringBuf base) {
    if (Record.HasDescribeSchemeResultLz4() || Record.DescribeSchemeResultSerializedSize()
        || !Record.GetNeedAck() || Record.GetIsDeletion() || Record.HasDeletedLocalPathIds()
        || Record.HasMigratedLocalPathIds() || !Record.HasPathSubdomainPathId())
    {
        return false;
    }
    TString restored;
    if (!TryApplyPathDescriptionDelta(base, Record.GetPathDescriptionDelta(), restored)) {
        return false;
    }
    Record.ClearPathDescriptionDelta();
    Record.AddDescribeSchemeResultSerialized(std::move(restored));
    InvalidateCachedByteSize();
    return CalculateSerializedSize() <= NActors::EventMaxByteSize - NotifyMetadataAllowance;
}

TOpaquePathDescription NInternalEvents::TEvUpdate::ExtractPathDescription() {
    return MakeOpaquePathDescription(Record);
}

// NInternalEvents::TEvUpdateBuilder
//

NInternalEvents::TEvUpdateBuilder::TEvUpdateBuilder(const ui64 owner, const ui64 generation) {
    Record.SetOwner(owner);
    Record.SetGeneration(generation);
}

NInternalEvents::TEvUpdateBuilder::TEvUpdateBuilder(const ui64 owner, const ui64 generation, const TPathId& pathId) {
    Record.SetOwner(owner);
    Record.SetGeneration(generation);
    Record.SetPathOwnerId(pathId.OwnerId);
    Record.SetLocalPathId(pathId.LocalPathId);
    Record.SetIsDeletion(true);
}

NInternalEvents::TEvUpdateBuilder::TEvUpdateBuilder(
    const ui64 owner,
    const ui64 generation,
    const TOpaquePathDescription& pathDescription,
    const bool isDeletion
) {
    Record.SetOwner(owner);
    Record.SetGeneration(generation);
    Record.SetIsDeletion(isDeletion);

    Record.SetPath(pathDescription.Path);
    Record.SetPathOwnerId(pathDescription.PathId.OwnerId);
    Record.SetLocalPathId(pathDescription.PathId.LocalPathId);

    Record.SetPathDirEntryPathVersion(pathDescription.PathVersion);
    pathDescription.SubdomainPathId.ToProto(Record.MutablePathSubdomainPathId());

    Record.MutablePathAbandonedTenantsSchemeShards()->Assign(
        pathDescription.PathAbandonedTenantsSchemeShards.begin(),
        pathDescription.PathAbandonedTenantsSchemeShards.end()
    );
}

void NInternalEvents::TEvUpdateBuilder::SetDescribeSchemeResultSerialized(const TString& serialized) {
    Record.AddDescribeSchemeResultSerialized(serialized);
}

void NInternalEvents::TEvUpdateBuilder::SetDescribeSchemeResultSerialized(TString&& serialized) {
    Record.AddDescribeSchemeResultSerialized(std::move(serialized));
}

// NInternalEvents::TEvNotifyBuilder
//

NInternalEvents::TEvNotifyBuilder::TEvNotifyBuilder(const TString& path, const bool isDeletion /*= false*/) {
    Record.SetPath(path);
    Record.SetIsDeletion(isDeletion);
}

NInternalEvents::TEvNotifyBuilder::TEvNotifyBuilder(const TPathId& pathId, const bool isDeletion /*= false*/) {
    Record.SetPathOwnerId(pathId.OwnerId);
    Record.SetLocalPathId(pathId.LocalPathId);
    Record.SetIsDeletion(isDeletion);
}

NInternalEvents::TEvNotifyBuilder::TEvNotifyBuilder(const TString& path, const TPathId& pathId, const bool isDeletion /*= false*/) {
    Record.SetPath(path);
    Record.SetPathOwnerId(pathId.OwnerId);
    Record.SetLocalPathId(pathId.LocalPathId);
    Record.SetIsDeletion(isDeletion);
}

void NInternalEvents::TEvNotifyBuilder::SetPathDescription(const TOpaquePathDescription& pathDescription, bool includeDescription) {
    if (includeDescription) {
        Record.SetDescribeSchemeResultSerialized(pathDescription.DescribeSchemeResultSerialized);
    }
    pathDescription.SubdomainPathId.ToProto(Record.MutablePathSubdomainPathId());
    Record.MutablePathAbandonedTenantsSchemeShards()->Assign(
        pathDescription.PathAbandonedTenantsSchemeShards.begin(),
        pathDescription.PathAbandonedTenantsSchemeShards.end()
    );
}

// NInternalEvents::TEvNotify
//

template <typename T>
TStringBuilder& PrintPathVersion(TStringBuilder& out, const T& record) {
    return out
        << " Version: " << NSchemeBoard::GetPathVersion(record)
    ;
}

template <>
TString NInternalEvents::PrintPath(const IEventBase* ev, const NKikimrSchemeBoard::TEvNotify& record) {
    auto out = TStringBuilder() << ev->ToStringHeader() << " {";
    PrintPath(out, record);
    PrintPathVersion(out, record);
    return out << " }";
}

// NSchemeshardEvents::TEvUpdateAck
//

TString NSchemeshardEvents::TEvUpdateAck::ToString() const {
    auto out = TStringBuilder() << ToStringHeader() << " {";
    NInternalEvents::PrintOwnerGeneration(out, Record);
    return out
        << " PathId: " << GetPathId()
        << " Version: " << Record.GetVersion()
    << " }";
}

} // NKikimr::NSchemeBoard
