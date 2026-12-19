#include "helpers.h"

#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/protos/subdomains.pb.h>
#include <ydb/core/util/pb.h>
#include <ydb/library/actors/core/event_pb.h>

#include <contrib/libs/protobuf/src/google/protobuf/util/json_util.h>
#include <google/protobuf/io/coded_stream.h>

#include <util/digest/city.h>
#include <util/string/join.h>

namespace NKikimr {
namespace NSchemeBoard {

TActorId MakeInterconnectProxyId(const ui32 nodeId) {
    return TActivationContext::InterconnectProxy(nodeId);
}

// NKikimrScheme::TEvDescribeSchemeResult
//

ui64 GetPathVersion(const NKikimrScheme::TEvDescribeSchemeResult& record) {
    if (!record.HasPathDescription()) {
        return 0;
    }

    const auto& pathDescription = record.GetPathDescription();
    if (!pathDescription.HasSelf()) {
        return 0;
    }

    const auto& self = pathDescription.GetSelf();
    if (!self.HasPathVersion()) {
        return 0;
    }

    return self.GetPathVersion();
}

// Object path-id is determined from TDescribeSchemeResult with backward compatibility support.
// DescribeSchemeResult.PathOwnerId should be used.
// DescribeSchemeResult.PathDescription.Self.SchemeshardId is deprecated.
// DescribeSchemeResult.PathOwnerId takes preference.
TPathId GetPathId(const NKikimrScheme::TEvDescribeSchemeResult &record) {
    if (record.HasPathId() && record.HasPathOwnerId()) {
        return TPathId(record.GetPathOwnerId(), record.GetPathId());
    }

    // for compatibility look deeper if PathOwnerId hasn't been set
    if (!record.HasPathDescription()) {
        return TPathId();
    }

    const auto& pathDescription = record.GetPathDescription();
    if (!pathDescription.HasSelf()) {
        return TPathId();
    }

    const auto& self = pathDescription.GetSelf();

    return TPathId(self.GetSchemeshardId(), self.GetPathId());
}

TDomainId GetDomainId(const NKikimrScheme::TEvDescribeSchemeResult &record) {
    if (!record.HasPathDescription()) {
        return TDomainId();
    }

    const auto& pathDescription = record.GetPathDescription();
    if (!pathDescription.HasDomainDescription()) {
        return TDomainId();
    }

    const auto& domainKey = pathDescription.GetDomainDescription().GetDomainKey();

    return TDomainId::FromDomainKey(domainKey);
}

TSet<ui64> GetAbandonedSchemeShardIds(const NKikimrScheme::TEvDescribeSchemeResult &record) {
    if (!record.HasPathDescription()) {
        return {};
    }

    const auto& pathDescription = record.GetPathDescription();
    return TSet<ui64>(
        pathDescription.GetAbandonedTenantsSchemeShards().begin(),
        pathDescription.GetAbandonedTenantsSchemeShards().end()
    );
}

// NKikimrSchemeBoard::TEvUpdate
//

ui64 GetPathVersion(const NKikimrSchemeBoard::TEvUpdate& record) {
    return record.GetPathDirEntryPathVersion();
}

TSet<ui64> GetAbandonedSchemeShardIds(const NKikimrSchemeBoard::TEvUpdate& record) {
    return TSet<ui64>(
        record.GetPathAbandonedTenantsSchemeShards().begin(),
        record.GetPathAbandonedTenantsSchemeShards().end()
    );
}

// NKikimrSchemeBoard::TEvNotify
//

ui64 GetPathVersion(const NKikimrSchemeBoard::TEvNotify& record) {
    return record.GetVersion();
}

NSchemeBoard::TDomainId GetDomainId(const NKikimrSchemeBoard::TEvNotify& record) {
    return TPathId::FromProto(record.GetPathSubdomainPathId());
}

TSet<ui64> GetAbandonedSchemeShardIds(const NKikimrSchemeBoard::TEvNotify& record) {
    return TSet<ui64>(
        record.GetPathAbandonedTenantsSchemeShards().begin(),
        record.GetPathAbandonedTenantsSchemeShards().end()
    );
}

// Assorted methods
//
TIntrusivePtr<TEventSerializedData> SerializeEvent(IEventBase* ev) {
    TAllocChunkSerializer serializer;
    Y_ABORT_UNLESS(ev->SerializeToArcadiaStream(&serializer));
    return serializer.Release(ev->CreateSerializationInfo(false));
}

void MultiSend(const TVector<const TActorId*>& recipients, const TActorId& sender, TAutoPtr<IEventBase> ev, ui32 flags, ui64 cookie) {
    auto buffer = SerializeEvent(ev.Get());
    for (const TActorId* recipient : recipients) {
        TlsActivationContext->Send(new IEventHandle(
            ev->Type(), flags, *recipient, sender, buffer, cookie
        ));
    }
}

// Work with TEvDescribeSchemeResult and its parts
//

namespace {

constexpr size_t MinDeltaSize = 4096;
constexpr size_t MinCopiedBytes = 16;
constexpr size_t MaxDeltaParts = 9;
constexpr size_t MaxDeltaResultSize = NActors::EventMaxByteSize - 1024;

// The first PathDescription contains the pre-serialized table blocks. The
// following regular DescribeSchemeResult can contain a second PathDescription
// with other metadata. Preserve the original wire bytes of both.
TStringBuf GetLeadingMessage(TStringBuf input, ui32 field) {
    if (input.empty() || input.size() > MaxDeltaResultSize) {
        return {};
    }
    google::protobuf::io::CodedInputStream stream(
        reinterpret_cast<const ui8*>(input.data()), static_cast<int>(input.size()));
    constexpr ui32 LengthDelimitedWireType = 2;
    const ui32 expectedTag = (field << 3) | LengthDelimitedWireType;
    ui32 length = 0;
    if (stream.ReadTag() != expectedTag || !stream.ReadVarint32(&length)) {
        return {};
    }
    const size_t offset = stream.CurrentPosition();
    if (length > input.size() - offset) {
        return {};
    }
    return input.SubStr(offset, length);
}

void AddLiteral(NKikimrSchemeBoard::TPathDescriptionDelta& delta, TStringBuf bytes) {
    if (bytes) {
        auto* literal = delta.AddParts()->MutableLiteral();
        literal->assign(bytes.data(), bytes.size());
    }
}

void AddCopy(NKikimrSchemeBoard::TPathDescriptionDelta& delta, TStringBuf base, TStringBuf bytes) {
    auto* part = delta.AddParts();
    part->SetBaseOffset(bytes.data() - base.data());
    part->SetBaseLength(bytes.size());
}

void AddChangedSection(
        NKikimrSchemeBoard::TPathDescriptionDelta& delta,
        TStringBuf base, TStringBuf before, TStringBuf after)
{
    const size_t commonSize = Min(before.size(), after.size());
    size_t prefix = 0;
    while (prefix < commonSize && before[prefix] == after[prefix]) {
        ++prefix;
    }
    size_t suffix = 0;
    while (suffix < commonSize - prefix && before[before.size() - 1 - suffix] == after[after.size() - 1 - suffix]) {
        ++suffix;
    }
    if (prefix < MinCopiedBytes) {
        prefix = 0;
    }
    if (suffix < MinCopiedBytes) {
        suffix = 0;
    }

    if (prefix) {
        AddCopy(delta, base, before.Head(prefix));
    }
    AddLiteral(delta, after.SubStr(prefix, after.size() - prefix - suffix));
    if (suffix) {
        AddCopy(delta, base, before.Tail(before.size() - suffix));
    }
}

} // anonymous namespace

bool TryBuildPathDescriptionDelta(
        TStringBuf base, TStringBuf current, NKikimrSchemeBoard::TPathDescriptionDelta& delta)
{
    delta.Clear();
    if (base.size() < MinDeltaSize || current.size() < MinDeltaSize || current.size() > MaxDeltaResultSize) {
        return false;
    }

    constexpr auto pathField = NKikimrScheme::TEvDescribeSchemeResult::kPathDescriptionFieldNumber;
    constexpr auto tableField = NKikimrSchemeOp::TPathDescription::kTableFieldNumber;
    const auto beforePath = GetLeadingMessage(base, pathField);
    const auto afterPath = GetLeadingMessage(current, pathField);
    if (!beforePath || !afterPath) {
        return false;
    }

    const auto beforeTable = GetLeadingMessage(beforePath, tableField);
    const auto afterTable = GetLeadingMessage(afterPath, tableField);
    if (bool(beforeTable) != bool(afterTable)) {
        return false;
    }

    const size_t afterPathOffset = afterPath.data() - current.data();
    if (afterTable) {
        AddLiteral(delta, current.Head(afterTable.data() - current.data()));
        AddChangedSection(delta, base, beforeTable, afterTable);
        AddChangedSection(delta, base,
            beforePath.Tail(beforeTable.end() - beforePath.data()),
            afterPath.Tail(afterTable.end() - afterPath.data()));
    } else {
        AddLiteral(delta, current.Head(afterPathOffset));
        AddChangedSection(delta, base, beforePath, afterPath);
    }
    AddLiteral(delta, current.Tail(afterPathOffset + afterPath.size()));
    delta.SetResultSize(current.size());
    delta.SetResultHash(CityHash64(current.data(), current.size()));
    if (delta.ByteSizeLong() >= current.size()) {
        delta.Clear();
        return false;
    }
    return true;
}

bool TryApplyPathDescriptionDelta(
        TStringBuf base, const NKikimrSchemeBoard::TPathDescriptionDelta& delta, TString& current)
{
    const size_t resultSize = delta.GetResultSize();
    if (!delta.HasResultHash() || resultSize < MinDeltaSize || resultSize > MaxDeltaResultSize
        || !delta.PartsSize() || delta.PartsSize() > MaxDeltaParts)
    {
        return false;
    }
    size_t remaining = resultSize;
    bool hasCopy = false;
    for (const auto& part : delta.GetParts()) {
        const size_t offset = part.GetBaseOffset();
        const size_t length = part.HasLiteral() ? part.GetLiteral().size() : part.GetBaseLength();
        if (!length || length > remaining) {
            return false;
        }
        if (part.HasLiteral()) {
            if (part.HasBaseOffset() || part.HasBaseLength()) {
                return false;
            }
        } else {
            if (!part.HasBaseOffset() || offset > base.size() || length > base.size() - offset) {
                return false;
            }
            hasCopy = true;
        }
        remaining -= length;
    }
    if (remaining || !hasCopy) {
        return false;
    }
    TString result;
    result.reserve(resultSize);
    for (const auto& part : delta.GetParts()) {
        if (part.HasLiteral()) {
            result += part.GetLiteral();
        } else {
            result.append(base.data() + part.GetBaseOffset(), part.GetBaseLength());
        }
    }
    if (CityHash64(result.data(), result.size()) != delta.GetResultHash()) {
        return false;
    }
    current = std::move(result);
    return true;
}

TString SerializeDescribeSchemeResult(const NKikimrScheme::TEvDescribeSchemeResult& proto) {
    TString serialized;
    Y_PROTOBUF_SUPPRESS_NODISCARD proto.SerializeToString(&serialized);
    return serialized;
}

TString SerializeDescribeSchemeResult(const TString& preSerializedPart, const NKikimrScheme::TEvDescribeSchemeResult& protoPart) {
    return Join("", preSerializedPart, SerializeDescribeSchemeResult(protoPart));
}

NKikimrScheme::TEvDescribeSchemeResult DeserializeDescribeSchemeResult(const TString& serialized) {
    NKikimrScheme::TEvDescribeSchemeResult result;
    Y_ABORT_UNLESS(ParseFromStringNoSizeLimit(result, serialized));
    return result;
}

NKikimrScheme::TEvDescribeSchemeResult* DeserializeDescribeSchemeResult(const TString& serialized, google::protobuf::Arena* arena) {
    auto* proto = google::protobuf::Arena::CreateMessage<NKikimrScheme::TEvDescribeSchemeResult>(arena);
    Y_ABORT_UNLESS(ParseFromStringNoSizeLimit(*proto, serialized));
    return proto;
}

TString JsonFromDescribeSchemeResult(const TString& serialized) {
    using namespace google::protobuf::util;

    google::protobuf::Arena arena;
    const auto* proto = DeserializeDescribeSchemeResult(serialized, &arena);

    JsonPrintOptions opts;
    opts.preserve_proto_field_names = true;

    TString json;
    MessageToJsonString(*proto, &json, opts);

    return json;
}

TClusterState::TClusterState(const NKikimrSchemeBoard::TClusterState& proto)
    : Generation(proto.GetGeneration())
    , Guid(proto.GetGuid())
{}

TClusterState::TClusterState(const TStateStorageInfo* info)
    : Generation(info ? info->ClusterStateGeneration : 0)
    , Guid(info ? info->ClusterStateGuid : 0)
{}

void TClusterState::ToProto(NKikimrSchemeBoard::TClusterState& proto) const {
    proto.SetGeneration(Generation);
    proto.SetGuid(Guid);
}

TClusterState::operator bool() const {
    return Generation || Guid;
}

void TClusterState::Out(IOutputStream& out) const {
    out << std::format("{{Generation: {}, GUID: {}}}", Generation, Guid);
}

bool TClusterState::operator==(const TClusterState& other) const {
    return Generation == other.Generation
        && Guid == other.Guid;
}

} // NSchemeBoard
} // NKikimr
