#pragma once

#include "schemeshard_identificators.h"

#include <ydb/core/base/row_version.h>
#include <ydb/core/base/tablet_types.h>
#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/protos/flat_tx_scheme.pb.h>
#include <ydb/core/protos/subdomains.pb.h>
#include <ydb/core/protos/table_metrics_settings.pb.h>
#include <ydb/core/tablet_flat/flat_cxx_database.h>

#include <util/generic/fwd.h>

namespace NKikimr::NSchemeShard {

// Concept for TEventBase::TPtr
template <class TEvPtr>
concept EventBasePtr = requires { typename TEvPtr::TValueType; } && std::is_base_of_v<IEventHandle, typename TEvPtr::TValueType>;

// Deduce TEventType from its own TEventType::TPtr.
template <EventBasePtr TEvPtr>
struct EventTypeFromTEvPtr {
    // TEventType::TPtr is TAutoPtr<TEventHandle*<TEventType>>.
    // Retrieve TEventType through return type of TEventHandle*::Get().
    using type = typename std::remove_pointer<decltype(std::declval<typename TEvPtr::TValueType>().Get())>::type;
    // It would help if TEventHandle* had an explicit type alias to wrapped TEventType
};

struct TSchemeLimits {
    // Used for backward compatability in case of old databases without explicit limits
    static constexpr ui64 MaxPathsCompat = 200*1000;
    static constexpr ui64 MaxObjectsInBackup = 10*1000;

    // path
    ui64 MaxDepth = 32;
    ui64 MaxPaths = MaxObjectsInBackup;
    ui64 MaxChildrenInDir = 100*1000;
    ui64 MaxAclBytesSize = 10 << 10;
    ui64 MaxPathElementLength = 255;
    TString ExtraPathSymbolsAllowed = "!\"#$%&'()*+,-.:;<=>?@[\\]^_`{|}~";

    // table
    ui64 MaxTableColumns = 200;
    ui64 MaxColumnTableColumns = 10000;
    ui64 MaxTableColumnNameLength = 255;
    ui64 MaxTableKeyColumns = 30;
    ui64 MaxTableIndices = 20;
    ui64 MaxTableCdcStreams = 5;
    ui64 MaxTiers = 36;
    ui64 MaxShards = 200*1000; // In each database
    ui64 MaxShardsInPath = 35*1000; // In each path in database
    ui64 MaxConsistentCopyTargets = MaxObjectsInBackup;

    // pq group
    ui64 MaxPQPartitions = 1000000;

    // export & import
    // Successful history does not consume the ordinary quota up to these limits.
    // Further successful operations count towards MaxExports/MaxImports as well,
    // bounding the total without preventing in-flight operations from completing.
    static constexpr ui64 MaxSuccessfulExports = 100;
    static constexpr ui64 MaxSuccessfulImports = 100;
    ui64 MaxExports = 10;
    ui64 MaxImports = 10;

    ui64 GetMaxTieringRules() const {
        return MaxTiers < Max<ui64>() ? MaxTiers + 1 : MaxTiers;
    }

    static TSchemeLimits FromProto(const NKikimrSubDomains::TSchemeLimits& proto);
    void MergeFromProto(const NKikimrSubDomains::TSchemeLimits& proto);
    NKikimrSubDomains::TSchemeLimits AsProto() const;
};

using ETabletType = TTabletTypes;

struct TVirtualTimestamp
    : public TRowVersion
{
    using TRowVersion::TRowVersion;

    TVirtualTimestamp(TStepId step, TTxId txId)
        : TRowVersion(step.GetValue(), txId.GetValue())
    {}

    bool Empty() const {
        return !bool(Step);
    }

    explicit operator bool () const {
        return !Empty();
    }

    TStepId GetStep() const {
        return TStepId(Step);
    }

    void SetStep(TStepId step) {
        Step = step.GetValue();
    }

    TTxId GetTxId() const {
        return TTxId(TxId);
    }

    void SetTxId(TTxId txid) {
        TxId = txid.GetValue();
    }

    bool operator<(const TVirtualTimestamp& ts) const {
        Y_DEBUG_ABORT_UNLESS(Step, "Comparing with unset timestamp");
        Y_DEBUG_ABORT_UNLESS(ts.Step, "Comparing with unset timestamp");
        return static_cast<const TRowVersion&>(*this) < ts;
    }

    TString ToString() const {
        if (Empty()) {
            return "unset";
        }

        return TStringBuilder()
                << "[" << Step << ":" <<  TxId << "]";
    }
};

enum class ETableColumnDefaultKind : ui32 {
    None = 0,
    FromSequence = 1,
    FromLiteral = 2,
    FromExpression = 3,
};

enum class EAttachChildResult : ui32 {
    Undefined = 0,

    AttachedAsOnlyOne,

    AttachedAsNewerDeleted,
    RejectAsOlderDeleted,

    AttachedAsActual,
    RejectAsDeleted,

    AttachedAsNewerActual,
    RejectAsOlderActual,

    AttachedAsCreatedActual,
    RejectAsInactive,

    AttachedAsOlderUnCreated,
    RejectAsNewerUnCreated
};

using EServerlessComputeResourcesMode = NKikimrSubDomains::EServerlessComputeResourcesMode;

using ETablesMetricsLevel = NKikimrSchemeOp::TTableDetailedMetricsSettings::EMetricsLevel;

struct TTempDirsState {

    struct TRetryState {
        bool IsScheduled = false;
        NMonotonic::TMonotonic LastRetryAt = TMonotonic::Zero();
        TDuration CurrentDelay = TDuration::Zero();
        ui32 RetryNumber = 0;
    };

    struct TNodeState {
        THashSet<TActorId> Owners;
        TRetryState RetryState;
    };

    THashMap<TActorId, THashSet<TPathId>> TempDirsByOwner; // OwnerActorId -> [ TPathId ]
    THashMap<ui32, TNodeState> NodeStates; // NodeId -> TNodeState
};

struct TTempDirInfo {
    TString WorkingDir;
    TString Name;
    TActorId TempDirOwnerActorId;
};

enum class EShredStatus : ui32 {
    UNSPECIFIED = 0,
    COMPLETED = 1,
    IN_PROGRESS = 2,
    IN_PROGRESS_BSC = 3,
};

}
