#include "kqp_buffer_lookup_actor.h"

#include "kqp_write_stats.h"

#include <ydb/core/kqp/tracing/kqp_query_rendering.h>
#include <ydb/core/kqp/tracing/kqp_shard_rendering.h>
#include <ydb/core/base/tablet_pipecache.h>
#include <ydb/core/kqp/common/kqp_locks_tli_helpers.h>
#include <ydb/core/kqp/gateway/kqp_gateway.h>
#include <ydb/core/kqp/runtime/kqp_read_iterator_common.h>
#include <ydb/core/kqp/runtime/kqp_stream_lookup_worker.h>
#include <ydb/core/tx/scheme_cache/scheme_cache.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/wilson_ids/wilson.h>
#include <ydb/library/yql/dq/actors/compute/dq_compute_actor_log.h>
#include <yql/essentials/public/issue/yql_issue_message.h>

#include <unordered_set>
#include <utility>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::KQP_COMPUTE


namespace NKikimr {
namespace NKqp {

namespace {

class TKqpBufferLookupActor : public NActors::TActorBootstrapped<TKqpBufferLookupActor>, public IKqpBufferTableLookup {
private:
    struct TEvPrivate {
        enum EEv {
            EvRetryRead = EventSpaceBegin(TKikimrEvents::ES_PRIVATE),
            EvSchemeCacheRequestTimeout
        };

        struct TEvSchemeCacheRequestTimeout : public TEventLocal<TEvSchemeCacheRequestTimeout, EvSchemeCacheRequestTimeout> {
        };

        struct TEvRetryRead : public TEventLocal<TEvRetryRead, EvRetryRead> {
            explicit TEvRetryRead(ui64 readId, ui64 lastSeqNo)
                : ReadId(readId)
                , LastSeqNo(lastSeqNo) {
            }

            const ui64 ReadId;
            const ui64 LastSeqNo;
        };
    };

    struct TLookupState {
        std::unique_ptr<TKqpStreamLookupWorker> Worker;
        ui64 ReadsInflight = 0;
        ui64 LookupColumnsCount = 0;
        std::optional<NKikimrDataEvents::TMvccSnapshot> MvccSnapshot;

        bool IsUniqueCheck = false;
        bool FailOnUniqueCheck = false;
        NWilson::TSpan Span;
        TShardReadTrace ShardReadTrace;

        bool IsAllReadsFinished() const {
            return ReadsInflight == 0;
        }
    };

    struct TShardState {
        bool HasPipe = false;
        std::unordered_set<ui64> PendingRequests;
    };

    struct TReadState {
        const ui64 LookupCookie;
        const ui64 ShardId;
        ui64 LastSeqNo = 0;
        const bool IsUniqueCheck;
        const bool FailOnUniqueCheck;
        bool Blocked = false;

        ui64 RetryAttempts = 0;
    };

public:
    TKqpBufferLookupActor(TKqpBufferTableLookupSettings&& settings)
        : Settings(std::move(settings))
        , Partitioning(Settings.TxManager->GetTableMeta(Settings.TableId).InitialPartitioning)
        , LogPrefix(TStringBuilder() << "Table: `" << Settings.TablePath << "` (" << Settings.TableId << "), "
            << "SessionActorId: " << Settings.SessionActorId) {
    }

    ~TKqpBufferLookupActor() {
        ClearAllWorkerResults();
    }

    void Bootstrap() {
        YDB_LOG_DEBUG("Starting buffer lookup actor",
            {"logPrefix", this->LogPrefix});

        Settings.Counters->StreamLookupActorsCount->Inc();
        Become(&TKqpBufferLookupActor::StateFunc);
    }

    static constexpr char ActorName[] = "KQP_BUFFER_LOOKUP_ACTOR";

    void PassAway() final {
        Settings.Counters->StreamLookupActorsCount->Dec();

        ClearAllWorkerResults();
        EndQueryTraceSpan(LookupActorSpan, Ydb::StatusIds::STATUS_CODE_UNSPECIFIED);

        for (const auto& [readId, state] : ReadIdToState) {
            Settings.Counters->SentIteratorCancels->Inc();
            auto cancel = MakeHolder<TEvDataShard::TEvReadCancel>();
            cancel->Record.SetReadId(readId);
            Send(PipeCacheId, new TEvPipeCache::TEvForward(cancel.Release(), state.ShardId, false));
        }
        ReadIdToState.clear();

        Unlink();

        TActorBootstrapped<TKqpBufferLookupActor>::PassAway();
    }

    void Terminate() override {
        PassAway();
    }

    void Unlink() override {
        YDB_LOG_ENSURE(ReadIdToState.empty());
        EndQueryTraceSpan(LookupActorSpan, Ydb::StatusIds::SUCCESS);

        if (!std::exchange(LinkedPipeCache, false)) {
            return;
        }
        ShardToState = {};
        Send(PipeCacheId, new TEvPipeCache::TEvUnlink(0));
    }

    STFUNC(StateFunc) {
        try {
            switch (ev->GetTypeRewrite()) {
                hFunc(TEvTxProxySchemeCache::TEvResolveKeySetResult, Handle);
                hFunc(TEvDataShard::TEvReadResult, Handle);
                hFunc(TEvPipeCache::TEvDeliveryProblem, Handle);
                hFunc(TEvPrivate::TEvRetryRead, Handle);
            default:
                RuntimeError(
                    NYql::NDqProto::StatusIds::INTERNAL_ERROR,
                    NYql::TIssuesIds::KIKIMR_INTERNAL_ERROR,
                    TStringBuilder() << "Unexpected event: " << ev->GetTypeRewrite());
            }
        } catch (const NKikimr::TMemoryLimitExceededException& e) {
            RuntimeError(
                NYql::NDqProto::StatusIds::PRECONDITION_FAILED,
                NYql::TIssuesIds::KIKIMR_PRECONDITION_FAILED,
                "Memory limit exceeded at stream lookup");
        } catch (const yexception& e) {
            RuntimeError(
                NYql::NDqProto::StatusIds::INTERNAL_ERROR,
                NYql::TIssuesIds::KIKIMR_INTERNAL_ERROR,
                e.what());
        }
    }

    void SetLookupSettings(
            ui64 cookie,
            size_t lookupKeyPrefix,
            TConstArrayRef<NKikimrKqp::TKqpColumnMetadataProto> keyColumns,
            TConstArrayRef<NKikimrKqp::TKqpColumnMetadataProto> lookupColumns,
            const std::optional<NKikimrDataEvents::TMvccSnapshot>& mvccSnapshot,
            const NWilson::TTraceId& traceId) override {
        if (!LookupActorSpan) {
            LookupActorSpan = MakeQueryPhaseTraceSpan(TWilsonKqp::LookupActor,
                NWilson::TTraceId(traceId), {
                    .Name = "Buffer lookup actor",
                    .Phase = "BufferLookup",
                    .ActorType = "TKqpBufferLookupActor",
                    .Component = "KqpBufferLookup",
                    .PeerActorType = "DataShard",
                });
        }
        TLookupSettings settings {
            .TablePath = Settings.TablePath,
            .TableId = Settings.TableId,
            .Database = Settings.Database,
            .PoolId = Settings.PoolId,

            .AllowNullKeysPrefixSize = 0,
            .KeepRowsOrder = false,
            .LookupStrategy = NKqpProto::EStreamLookupStrategy::LOOKUP,

            .KeyColumns = {},
            .InputColumns = {},
            .Columns = {},
        };

        if (KeyColumnTypes.empty()) {
            for (const auto& keyColumn : keyColumns) {
                NScheme::TTypeInfo typeInfo = NScheme::TypeInfoFromProto(keyColumn.GetTypeId(), keyColumn.GetTypeInfo());
                KeyColumnTypes.push_back(typeInfo);
            }
        } else {
            YDB_LOG_ENSURE(KeyColumnTypes.size() == keyColumns.size());
        }

        {
            settings.KeyColumns.reserve(keyColumns.size());
            i32 keyOrder = 0;
            for (const auto& keyColumn : keyColumns) {
                NScheme::TTypeInfo typeInfo = NScheme::TypeInfoFromProto(keyColumn.GetTypeId(), keyColumn.GetTypeInfo());
                settings.KeyColumns.emplace(
                    keyColumn.GetName(),
                    TSysTables::TTableColumnInfo{
                        keyColumn.GetName(),
                        keyColumn.GetId(),
                        typeInfo,
                        keyColumn.GetTypeInfo().GetPgTypeMod(),
                        keyOrder++
                    }
                );
            }
        }

        {
            YDB_LOG_ENSURE(lookupKeyPrefix <= keyColumns.size());
            settings.InputColumns.reserve(lookupKeyPrefix);
            for (size_t index = 0; index < lookupKeyPrefix; ++index) {
                const auto& keyColumn = keyColumns.at(index);
                NScheme::TTypeInfo typeInfo = NScheme::TypeInfoFromProto(keyColumn.GetTypeId(), keyColumn.GetTypeInfo());
                settings.InputColumns.push_back(
                    TSysTables::TTableColumnInfo{
                        keyColumn.GetName(),
                        keyColumn.GetId(),
                        typeInfo,
                        keyColumn.GetTypeInfo().GetPgTypeMod(),
                        static_cast<i32>(index)
                    }
                );
            }
        }

        {
            settings.Columns.reserve(keyColumns.size() + lookupColumns.size());
            for (size_t index = 0; index < keyColumns.size(); ++index) {
                const auto& keyColumn = keyColumns.at(index);
                NScheme::TTypeInfo typeInfo = NScheme::TypeInfoFromProto(keyColumn.GetTypeId(), keyColumn.GetTypeInfo());
                settings.Columns.push_back(
                    TSysTables::TTableColumnInfo{
                        keyColumn.GetName(),
                        keyColumn.GetId(),
                        typeInfo,
                        keyColumn.GetTypeInfo().GetPgTypeMod(),
                    }
                );
            }
            for (const auto& lookupColumn : lookupColumns) {
                NScheme::TTypeInfo typeInfo = NScheme::TypeInfoFromProto(lookupColumn.GetTypeId(), lookupColumn.GetTypeInfo());
                settings.Columns.push_back(
                    TSysTables::TTableColumnInfo{
                        lookupColumn.GetName(),
                        lookupColumn.GetId(),
                        typeInfo,
                        lookupColumn.GetTypeInfo().GetPgTypeMod(),
                    }
                );
            }
        }

        YDB_LOG_ENSURE(CookieToLookupState.emplace(
                cookie,
                TLookupState{
                    .Worker = CreateLookupWorker(std::move(settings), Settings.TypeEnv, Settings.HolderFactory),
                    .ReadsInflight = 0,
                    .LookupColumnsCount = lookupColumns.size(),
                    .MvccSnapshot = mvccSnapshot,
                }
            ).second);
    }

    void AddLookupTask(ui64 cookie, const std::vector<TConstArrayRef<TCell>>& keys) override {
        AddTask(cookie, keys, false, false);
    }

    void AddUniqueCheckTask(ui64 cookie, const std::vector<TConstArrayRef<TCell>>& keys, bool immediateFail) override {
        AddTask(cookie, keys, true, immediateFail);
    }

    void AddTask(ui64 cookie, const std::vector<TConstArrayRef<TCell>>& keys, bool isUnique, bool immediateFail) {
        auto& state = CookieToLookupState.at(cookie);
        auto& worker = state.Worker;

        YDB_LOG_ENSURE(state.ReadsInflight == 0);
        YDB_LOG_ENSURE(state.Worker->AllRowsProcessed());

        // A unique-index check with only unchanged or NULL keys still appears in table_access.
        HasTableAccess = true;
        state.IsUniqueCheck = isUnique;
        state.FailOnUniqueCheck = immediateFail;

        for (const auto& key : keys) {
            worker->AddInputRow(key);
        }

        if (!Partitioning) {
            if (!state.Worker->AllRowsProcessed()) {
                PendingResolves.insert(cookie);
            }
            return;
        }

        StartLookupTask(cookie, state, isUnique, immediateFail);
    }

    void StartLookupTask(ui64 cookie, TLookupState& state, bool isUnique, bool uniqueFailOnRead) {
        auto& worker = state.Worker;
        worker->BuildRequests(Partitioning, ReadId);

        while(true) {
            auto [shardId, read] = worker->PopNextRequest();
            if (!read) {
                break;
            }

            // A re-resolve continues the same batch, even when no requests remain in flight.
            if (!state.ReadsInflight && !state.Span) {
                state.Span = LookupActorSpan.CreateChild(TWilsonKqp::LookupActor, "Check rows");
            }
            ++state.ReadsInflight;
            StartTableRead(cookie, shardId, isUnique, uniqueFailOnRead, std::move(read));
        }
    }

    void FinishTask(ui64 cookie) override {
        YDB_LOG_ENSURE(!PendingResolves.contains(cookie) && CookieToLookupState.at(cookie).ReadsInflight == 0);
        TGuard<NMiniKQL::TScopedAlloc> allocGuard(*Settings.Alloc);
        CookieToLookupState.at(cookie).Worker->ClearResults(Settings.Alloc->Ref());
        YDB_LOG_ENSURE(CookieToLookupState.erase(cookie) == 1);
    }

    bool HasResult(ui64 cookie) override {
        const auto& state = CookieToLookupState.at(cookie);
        return !PendingResolves.contains(cookie) && state.ReadsInflight == 0 && !state.Worker->AllRowsProcessed();
    }

    bool IsEmpty(ui64 cookie) override {
        const auto& state = CookieToLookupState.at(cookie);
        return !PendingResolves.contains(cookie) && state.ReadsInflight == 0 && state.Worker->AllRowsProcessed();
    }

    void ExtractResult(ui64 cookie, std::function<void(TConstArrayRef<TCell>)>&& callback) override {
        YDB_LOG_ENSURE(HasResult(cookie) || IsEmpty(cookie));
        auto& state = CookieToLookupState.at(cookie);
        auto& worker = state.Worker;

        const auto stats = worker->ReadAllResult(callback);
        ReadRowsCount += stats.ReadRowsCount;
        ReadBytesCount += stats.ReadBytesCount;
        YDB_LOG_ENSURE(worker->AllRowsProcessed());
    }

    TTableId GetTableId() const override {
        return Settings.TableId;
    }

    const TVector<NScheme::TTypeInfo>& GetKeyColumnTypes() const override {
        return KeyColumnTypes;
    }

    ui32 LookupColumnsCount(ui64 cookie) const override {
        return CookieToLookupState.at(cookie).LookupColumnsCount;
    }

    void StartTableRead(ui64 cookie, ui64 shardId, bool isUniqueCheck, bool failOnUniqueCheck, THolder<TEvDataShard::TEvRead> request) {
        Settings.Counters->CreatedIterators->Inc();
        auto& record = request->Record;

        auto& lookupState = CookieToLookupState.at(cookie);
        auto& worker = lookupState.Worker;

        YDB_LOG_DEBUG("Starting table read for buffer lookup",
            {"logPrefix", this->LogPrefix},
            {"table", worker->GetTablePath()},
            {"readId", record.GetReadId()},
            {"shardId", shardId});

        if (lookupState.MvccSnapshot) {
            record.MutableSnapshot()->SetStep(lookupState.MvccSnapshot->GetStep());
            record.MutableSnapshot()->SetTxId(lookupState.MvccSnapshot->GetTxId());
        }

        YDB_LOG_ENSURE(Settings.LockTxId && Settings.LockNodeId);
        record.SetLockTxId(Settings.LockTxId);
        record.SetLockNodeId(Settings.LockNodeId);

        record.SetLockMode((isUniqueCheck && Settings.LockMode == NKikimrDataEvents::OPTIMISTIC_SNAPSHOT_ISOLATION)
            ? NKikimrDataEvents::OPTIMISTIC // Workaround for Snapshot Isolation with Unique Index
            : Settings.LockMode);
        if (Settings.QuerySpanId) {
            record.SetQuerySpanId(Settings.QuerySpanId);
        }

        YDB_LOG_ENSURE(!failOnUniqueCheck || isUniqueCheck);

        if (failOnUniqueCheck) {
            record.SetTotalRowsLimit(1);
        }

        auto defaultSettings = GetDefaultReadSettings()->Record;
        record.SetMaxRows(defaultSettings.GetMaxRows());
        record.SetMaxBytes(defaultSettings.GetMaxBytes());
        record.SetResultFormat(NKikimrDataEvents::FORMAT_CELLVEC);

        YDB_LOG_DEBUG("Sending EvRead request for buffer lookup",
            {"logPrefix", this->LogPrefix},
            {"shardId", shardId},
            {"readId", record.GetReadId()},
            {"tablePath", worker->GetTablePath()},
            {"snapshotTxId", record.GetSnapshot().GetTxId()},
            {"step", record.GetSnapshot().GetStep()},
            {"lockTxId", record.GetLockTxId()},
            {"lockNodeId", record.GetLockNodeId()});

        auto& shardState = ShardToState[shardId];

        const bool needToCreatePipe = !shardState.HasPipe;

        const auto readId = record.GetReadId();

        Send(PipeCacheId,
            new TEvPipeCache::TEvForward(
                request.Release(),
                shardId,
                TEvPipeCache::TEvForwardOptions{
                    .AutoConnect = needToCreatePipe,
                    .Subscribe = needToCreatePipe,
                }),
            IEventHandle::FlagTrackDelivery,
            0,
            lookupState.ShardReadTrace.Start(lookupState.Span, shardId, readId));

        shardState.HasPipe = true;
        LinkedPipeCache = true;

        YDB_LOG_ENSURE(shardState.PendingRequests.insert(readId).second);
        YDB_LOG_ENSURE(ReadIdToState.emplace(
            readId,
            TReadState {
                .LookupCookie = cookie,
                .ShardId = shardId,
                .LastSeqNo = 0,
                .IsUniqueCheck = isUniqueCheck,
                .FailOnUniqueCheck = failOnUniqueCheck,
                .Blocked = false,
            }).second);
    }

    void Handle(TEvDataShard::TEvReadResult::TPtr& ev) {
        const auto& record = ev->Get()->Record;

        auto readIt = ReadIdToState.find(record.GetReadId());
        if (readIt == ReadIdToState.end() || readIt->second.Blocked) {
            YDB_LOG_DEBUG("Dropping read because it is already completed or blocked",
                {"logPrefix", this->LogPrefix},
                {"readId", record.GetReadId()});
            return;
        }

        auto& read = readIt->second;
        const auto shardId = read.ShardId;
        const auto cookie = read.LookupCookie;

        auto& lookupState = CookieToLookupState.at(cookie);
        lookupState.ShardReadTrace.ReadResult(lookupState.Span, shardId, ev->Sender.NodeId(),
            record.GetReadId(), record.GetRowCount(), record.GetStatus().GetCode(), record.GetFinished());

        auto& shardState = ShardToState.at(shardId);

        YDB_LOG_ENSURE(lookupState.Worker);
        YDB_LOG_ENSURE(lookupState.ReadsInflight > 0);

        // A Read Committed lookup without locks has nothing to validate at commit.
        // Registering it could leave an obsolete PREPARE target after a split.
        if (Settings.LockMode != NKikimrDataEvents::PESSIMISTIC_NONE
                || !record.GetTxLocks().empty() || !record.GetBrokenTxLocks().empty()) {
            Settings.TxManager->AddShard(shardId, false, lookupState.Worker->GetTablePath());
            Settings.TxManager->AddAction(shardId, IKqpTransactionManager::EAction::READ);
        }
        Settings.TxManager->AddParticipantNode(ev->Sender.NodeId());

        TStringBuilder txLocks;
        for (const auto& lock : record.GetTxLocks()) {
            txLocks << lock.ShortDebugString();
        }

        TStringBuilder brokenTxLocks;
        for (const auto& lock : record.GetBrokenTxLocks()) {
            brokenTxLocks << lock.ShortDebugString();
        }

        YDB_LOG_DEBUG("Received TEvReadResult for buffer lookup",
            {"logPrefix", this->LogPrefix},
            {"shardID", shardId},
            {"tablePath", lookupState.Worker->GetTablePath()},
            {"readId", record.GetReadId()},
            {"currentReadId", ReadId},
            {"seqNo", record.GetSeqNo()},
            {"status", Ydb::StatusIds::StatusCode_Name(record.GetStatus().GetCode())},
            {"finished", record.GetFinished()},
            {"rowCount", record.GetRowCount()},
            {"txLocks", txLocks},
            {"brokenTxLocks", brokenTxLocks});

        if (!record.GetBrokenTxLocks().empty()) {
            BrokenLocksCount += record.GetBrokenTxLocks().size();
            Settings.TxManager->SetError(shardId);
            if (record.HasDeferredVictimQuerySpanId()) {
                Settings.TxManager->SetVictimQuerySpanId(record.GetDeferredVictimQuerySpanId());
            } else {
                SetVictimQuerySpanIdFromBrokenLocks(shardId, record.GetBrokenTxLocks(), Settings.TxManager);
            }
            RuntimeError(NYql::NDqProto::StatusIds::ABORTED,
                NYql::TIssuesIds::KIKIMR_LOCKS_INVALIDATED,
                MakeLockInvalidatedMessage(Settings.TxManager, lookupState.Worker->GetTablePath()));
            return;
        }

        for (const auto& lock : record.GetTxLocks()) {
            if (!Settings.TxManager->AddLock(shardId, lock, Settings.QuerySpanId)) {
                RuntimeError(NYql::NDqProto::StatusIds::ABORTED,
                    NYql::TIssuesIds::KIKIMR_LOCKS_INVALIDATED,
                    MakeLockInvalidatedMessage(Settings.TxManager, lookupState.Worker->GetTablePath()));
                return;
            }
        }

        auto getIssues = [&record]() {
            NYql::TIssues issues;
            NYql::IssuesFromMessage(record.GetStatus().GetIssues(), issues);
            return issues;
        };

        switch (record.GetStatus().GetCode()) {
            case Ydb::StatusIds::SUCCESS:
                break;
            case Ydb::StatusIds::NOT_FOUND:
            {
                YDB_LOG_DEBUG("Received NOT_FOUND status from datashard",
                    {"logPrefix", this->LogPrefix},
                    {"tablet", shardId},
                    {"issues", getIssues().ToOneLineString()});
                if (!RetryTableRead(record.GetReadId(), false)) {
                    return RuntimeError(
                        NYql::NDqProto::StatusIds::UNAVAILABLE,
                        NYql::TIssuesIds::KIKIMR_TEMPORARILY_UNAVAILABLE,
                        TStringBuilder() << "Table: `"
                            << lookupState.Worker->GetTablePath() << "` not found.",
                        getIssues());
                }
                return;
            }
            case Ydb::StatusIds::OVERLOADED: {
                YDB_LOG_DEBUG("Received OVERLOADED status from datashard",
                    {"logPrefix", this->LogPrefix},
                    {"tablet", shardId},
                    {"issues", getIssues().ToOneLineString()});
                const std::optional<TDuration> throttleDelay = record.HasThrottleDelayMs()
                    ? std::make_optional(TDuration::MilliSeconds(record.GetThrottleDelayMs()))
                    : std::nullopt;
                if (!RetryTableRead(record.GetReadId(), false, throttleDelay)) {
                    return RuntimeError(
                        NYql::NDqProto::StatusIds::OVERLOADED,
                        NYql::TIssuesIds::KIKIMR_OVERLOADED,
                        TStringBuilder() << "Table: `"
                            << lookupState.Worker->GetTablePath() << "` retry limit exceeded.",
                        getIssues());
                }
                return;
            }
            case Ydb::StatusIds::INTERNAL_ERROR: {
                YDB_LOG_DEBUG("Received INTERNAL_ERROR status from datashard",
                    {"logPrefix", this->LogPrefix},
                    {"tablet", shardId},
                    {"issues", getIssues().ToOneLineString()});
                if (!RetryTableRead(record.GetReadId(), true)) {
                    return RuntimeError(
                        NYql::NDqProto::StatusIds::INTERNAL_ERROR,
                        NYql::TIssuesIds::KIKIMR_INTERNAL_ERROR,
                        TStringBuilder() << "Table: `"
                            << lookupState.Worker->GetTablePath() << "` retry limit exceeded.",
                        getIssues());
                }
                return;
            }
            case Ydb::StatusIds::GENERIC_ERROR:
                return RuntimeError(
                    NYql::NDqProto::StatusIds::GENERIC_ERROR,
                    NYql::TIssuesIds::DEFAULT_ERROR,
                    "Read request failed",
                    getIssues());
            case Ydb::StatusIds::PRECONDITION_FAILED:
                return RuntimeError(
                    NYql::NDqProto::StatusIds::PRECONDITION_FAILED,
                    NYql::TIssuesIds::KIKIMR_PRECONDITION_FAILED,
                    "Read precondition failed",
                    getIssues());
            default: {
                return RuntimeError(
                        NYql::NDqProto::StatusIds::ABORTED,
                        NYql::TIssuesIds::KIKIMR_OPERATION_ABORTED,
                        "Read request aborted",
                        getIssues());
            }
        }

        Settings.Counters->DataShardIteratorMessages->Inc();
        if (record.GetStatus().GetCode() != Ydb::StatusIds::SUCCESS) {
            Settings.Counters->DataShardIteratorFails->Inc();
        }

        YDB_LOG_ENSURE(read.LastSeqNo < record.GetSeqNo());
        read.LastSeqNo = record.GetSeqNo();

        // Save values before potentially erasing the read state
        const bool failOnUniqueCheck = read.FailOnUniqueCheck;
        const bool finished = record.GetFinished();

        if (finished) {
            --lookupState.ReadsInflight;
            YDB_LOG_ENSURE(ShardToState.at(shardId).PendingRequests.erase(readIt->first) == 1);
            ReadIdToState.erase(readIt);
        } else {
            YDB_LOG_ENSURE(record.HasContinuationToken());
            NKikimrTxDataShard::TReadContinuationToken continuationToken;
            YDB_LOG_ENSURE(continuationToken.ParseFromString(record.GetContinuationToken()));
            YDB_LOG_ENSURE(!continuationToken.HasLastProcessedKey()); // can't read more than 1 row per range

            Settings.Counters->SentIteratorAcks->Inc();
            THolder<TEvDataShard::TEvReadAck> request(new TEvDataShard::TEvReadAck());
            request->Record.SetReadId(record.GetReadId());
            request->Record.SetSeqNo(record.GetSeqNo());

            auto defaultSettings = GetDefaultReadAckSettings()->Record;
            request->Record.SetMaxRows(defaultSettings.GetMaxRows());
            request->Record.SetMaxBytes(defaultSettings.GetMaxBytes());

            const bool needToCreatePipe = !shardState.HasPipe;

            Send(PipeCacheId,
                new TEvPipeCache::TEvForward(
                    request.Release(), shardId, TEvPipeCache::TEvForwardOptions{
                        .AutoConnect = needToCreatePipe,
                        .Subscribe = needToCreatePipe,
                    }),
                IEventHandle::FlagTrackDelivery,
                0,
                lookupState.Span.GetTraceId());

            shardState.HasPipe = true;
            LinkedPipeCache = true;
            YDB_LOG_DEBUG("Sent TEvReadAck to datashard",
                {"logPrefix", this->LogPrefix},
                {"shard", shardId});
        }

        if (failOnUniqueCheck && record.GetRowCount() != 0) {
            return RuntimeError(
                    NYql::NDqProto::StatusIds::PRECONDITION_FAILED,
                    NYql::TIssuesIds::KIKIMR_PRECONDITION_FAILED,
                    "Conflict with existing key.");
        }

        {
            const auto guard = Settings.TypeEnv.BindAllocator();
            lookupState.Worker->AddResult(TStreamLookupShardReadResult(
                shardId, THolder<TEventHandle<TEvDataShard::TEvReadResult>>(ev.Release()), &guard.GetMutex()->Ref()
            ));
        }

        if (lookupState.ReadsInflight == 0 && !PendingResolves.contains(cookie)) {
            FinishLookupTrace(lookupState, Ydb::StatusIds::SUCCESS);
            Settings.Callbacks->OnLookupTaskFinished(cookie, Settings.TableId.PathId);
        }
    }

    void Handle(TEvPipeCache::TEvDeliveryProblem::TPtr& ev) {
        YDB_LOG_DEBUG("Received TEvDeliveryProblem from datashard",
            {"logPrefix", this->LogPrefix},
            {"tablet", ev->Get()->TabletId});
        auto* shard = ShardToState.FindPtr(ev->Get()->TabletId);
        if (!shard) {
            // A delivery notification can arrive after the statement unlinked this pipe.
            return;
        }
        shard->HasPipe = false;
        // An immediate retry may register a new request on the same pipe.
        const TVector<ui64> toRetry(shard->PendingRequests.begin(), shard->PendingRequests.end());
        for (const auto readId : toRetry) {
            Settings.Counters->IteratorDeliveryProblems->Inc();
            if (!RetryTableRead(readId, true)) {
                return RuntimeError(
                    NYql::NDqProto::StatusIds::UNAVAILABLE,
                    NYql::TIssuesIds::KIKIMR_TEMPORARILY_UNAVAILABLE,
                    TStringBuilder() << "Table: `" << Settings.TablePath << "` retry limit exceeded.",
                    {});
            }
        }
    }

    void Handle(TEvPrivate::TEvRetryRead::TPtr& ev) {
        const ui64 failedReadId = ev->Get()->ReadId;
        auto readIt = ReadIdToState.find(failedReadId);
        if (readIt == ReadIdToState.end()) {
            YDB_LOG_DEBUG("Received retry request for already finished/non-existing read",
                {"logPrefix", this->LogPrefix},
                {"readId", failedReadId});
            return;
        }

        auto& failedRead = readIt->second;
        auto& lookupState = CookieToLookupState.at(failedRead.LookupCookie);
        YQL_ENSURE(!failedRead.Blocked || failedRead.LastSeqNo == ev->Get()->LastSeqNo);
        if (failedRead.LastSeqNo <= ev->Get()->LastSeqNo) {
            DoRetryTableRead(failedReadId, lookupState, failedRead);
        }
    }

    bool RetryTableRead(const ui64 failedReadId, bool allowInstantRetry, std::optional<TDuration> throttleDelay = std::nullopt) {
        auto& failedRead = ReadIdToState.at(failedReadId);
        auto& lookupState = CookieToLookupState.at(failedRead.LookupCookie);
        YDB_LOG_DEBUG("Retrying table read for buffer lookup",
            {"logPrefix", this->LogPrefix},
            {"table", lookupState.Worker->GetTablePath()},
            {"failedReadId", failedReadId},
            {"shardId", failedRead.ShardId});
        YDB_LOG_ENSURE(ShardToState.at(failedRead.ShardId).PendingRequests.erase(failedReadId) == 1);
        failedRead.Blocked = true;

        TDuration delay;
        if (!throttleDelay) {
            if (failedRead.RetryAttempts >= MaxShardRetries()) {
                YDB_LOG_DEBUG("Retry limit exceeded, resolving table shards",
                    {"logPrefix", this->LogPrefix},
                    {"table", lookupState.Worker->GetTablePath()},
                    {"failedReadId", failedReadId},
                    {"shardId", failedRead.ShardId});
                return HandleReadRetryExceeded(failedReadId, lookupState);
            }
            ++failedRead.RetryAttempts;
            delay = CalcDelay(failedRead.RetryAttempts, allowInstantRetry);
        } else {
            delay = *throttleDelay;
        }

        if (delay == TDuration::Zero()) {
            DoRetryTableRead(failedReadId, lookupState, failedRead);
        } else {
            TlsActivationContext->Schedule(
                delay, new IEventHandle(SelfId(), SelfId(), new TEvPrivate::TEvRetryRead(failedReadId, failedRead.LastSeqNo))
            );
        }

        return true;
    }

    void DoRetryTableRead(const ui64 failedReadId, TLookupState& lookupState, TReadState& failedRead) {
        YDB_LOG_ENSURE(failedRead.Blocked);
        lookupState.ShardReadTrace.Retry(lookupState.Span, failedRead.ShardId, failedReadId);
        --lookupState.ReadsInflight;
        const auto guard = Settings.TypeEnv.BindAllocator();
        lookupState.Worker->RebuildRequest(failedRead.ShardId, failedReadId, ReadId);
        while(true) {
            auto [shardId, request] = lookupState.Worker->PopNextRequest();
            if (!request)  {
                break;
            }

            const ui64 newReadId = request->Record.GetReadId();
            ++lookupState.ReadsInflight;
            StartTableRead(failedRead.LookupCookie, failedRead.ShardId, failedRead.IsUniqueCheck, failedRead.FailOnUniqueCheck, std::move(request));
            ReadIdToState.at(newReadId).RetryAttempts = failedRead.RetryAttempts;
        }
        ReadIdToState.erase(failedReadId);
    }

    bool HandleReadRetryExceeded(ui64 failedReadId, TLookupState& lookupState) {
        lookupState.ShardReadTrace.Retry(lookupState.Span, ReadIdToState.at(failedReadId).ShardId, failedReadId);
        --lookupState.ReadsInflight;
        const auto guard = Settings.TypeEnv.BindAllocator();
        lookupState.Worker->ResetRowsProcessing(failedReadId);
        PendingResolves.insert(ReadIdToState.at(failedReadId).LookupCookie);
        ReadIdToState.erase(failedReadId);
        return ResolveTableShards(lookupState.Span);
    }

    bool ResolveTableShards(const NWilson::TSpan& span) {
        if (ResolveShardsInProgress) {
            return true;
        }

        if (++TotalResolveShardsAttempts > MaxShardResolves()) {
            return false;
        }

        YDB_LOG_DEBUG("Resolve table shards",
            {"logPrefix", this->LogPrefix},
            {"table", Settings.TablePath});
        ResolveShardsInProgress = true;

        Partitioning.reset();

        auto request = MakeHolder<NSchemeCache::TSchemeCacheRequest>();
        request->DatabaseName = Settings.Database;

        TVector<TCell> minusInf(KeyColumnTypes.size());
        TVector<TCell> plusInf;
        TTableRange range(minusInf, true, plusInf, true, false);

        request->ResultSet.emplace_back(MakeHolder<TKeyDesc>(Settings.TableId, range, TKeyDesc::ERowOperation::Read,
            KeyColumnTypes, TVector<TKeyDesc::TColumnOp>{}));

        Settings.Counters->IteratorsShardResolve->Inc();

        Send(MakeSchemeCacheID(), new TEvTxProxySchemeCache::TEvResolveKeySet(request), 0, 0, span.GetTraceId());
        return true;
    }

    void Handle(TEvTxProxySchemeCache::TEvResolveKeySetResult::TPtr& ev) {
        YDB_LOG_DEBUG("Received TEvResolveKeySetResult",
            {"logPrefix", this->LogPrefix},
            {"table", Settings.TablePath});
        if (!ResolveShardsInProgress) {
            return;
        }
        ResolveShardsInProgress = false;
        if (ev->Get()->Request->ErrorCount > 0) {
            TString errorMsg = TStringBuilder() << "Failed to get partitioning for table: " << Settings.TablePath;
            return RuntimeError(
                NYql::NDqProto::StatusIds::SCHEME_ERROR,
                NYql::TIssuesIds::KIKIMR_SCHEME_MISMATCH,
                errorMsg);
        }

        auto& resultSet = ev->Get()->Request->ResultSet;
        YQL_ENSURE(resultSet.size() == 1, "Expected one result for range [NULL, +inf)");
        Partitioning = resultSet[0].KeyDescription->Partitioning;

        ProcessResolveResult();
    }

    void ProcessResolveResult() {
        for (ui64 cookie : std::exchange(PendingResolves, {})) {
            auto& state = CookieToLookupState.at(cookie);
            const auto guard = Settings.TypeEnv.BindAllocator();
            StartLookupTask(cookie, state, state.IsUniqueCheck, state.FailOnUniqueCheck);

            if (state.ReadsInflight == 0) {
                RuntimeError(
                    NYql::NDqProto::StatusIds::INTERNAL_ERROR,
                    NYql::TIssuesIds::KIKIMR_INTERNAL_ERROR,
                    TStringBuilder() << "Table: `" << Settings.TablePath
                        << "` re-resolve dispatched no read requests.");
                return;
            }
        }
    }

    void RuntimeError(
            NYql::NDqProto::StatusIds::StatusCode statusCode,
            NYql::EYqlIssueCode id,
            const TString& message,
            const NYql::TIssues& subIssues = {}) {
        for (auto& [_, state] : CookieToLookupState) {
            FinishLookupTrace(state, Ydb::StatusIds::GENERIC_ERROR, &message);
        }
        if (LookupActorSpan) {
            LookupActorSpan.EndError(message);
        }
        Settings.Callbacks->OnLookupError(statusCode, id, message, subIssues);
    }

    void FinishLookupTrace(TLookupState& state, Ydb::StatusIds::StatusCode status, const TString* errorMessage = nullptr) {
        if (state.Span) {
            state.ShardReadTrace.Finish(state.Span);
            if (errorMessage) {
                state.Span.EndError(*errorMessage);
            } else {
                EndQueryTraceSpan(state.Span, status);
            }
        }
        // A span suppressed by the verbosity level still owns its trace context.
        state.Span = {};
    }

    void FillStats(TWriteStatsAccumulator& stats) override {
        if (std::exchange(HasTableAccess, false)) {
            auto& table = stats.Table(Settings.TablePath);
            table.SetReadRows(table.GetReadRows() + std::exchange(ReadRowsCount, 0));
            table.SetReadBytes(table.GetReadBytes() + std::exchange(ReadBytesCount, 0));
        }
        if (BrokenLocksCount) {
            auto& locks = stats.LockStats();
            locks.SetBrokenAsVictim(locks.GetBrokenAsVictim() + std::exchange(BrokenLocksCount, 0));
        }
    }

private:
    void ClearAllWorkerResults() {
        YDB_LOG_ENSURE(Settings.Alloc);
        TGuard<NMiniKQL::TScopedAlloc> allocGuard(*Settings.Alloc);
        for (auto& [cookie, state] : CookieToLookupState) {
            FinishLookupTrace(state, Ydb::StatusIds::STATUS_CODE_UNSPECIFIED);
            if (state.Worker) {
                state.Worker->ClearResults(Settings.Alloc->Ref());
            }
        }
        CookieToLookupState.clear();
    }

    TKqpBufferTableLookupSettings Settings;
    TPartitioning::TCPtr Partitioning;
    const TString LogPrefix;
    TVector<NScheme::TTypeInfo> KeyColumnTypes;

    // A disconnected shard may still have a subscription to release at the statement boundary.
    bool LinkedPipeCache = false;
    const TActorId PipeCacheId = NKikimr::MakePipePerNodeCacheID(false);

    THashMap<ui64, TLookupState> CookieToLookupState;
    THashMap<ui64, TShardState> ShardToState;
    THashSet<ui64> PendingResolves;
    THashMap<ui64, TReadState> ReadIdToState;

    ui64 ReadId = 0;

    ui64 TotalResolveShardsAttempts = 0;
    bool ResolveShardsInProgress = false;

    // stats
    bool HasTableAccess = false;
    ui64 ReadRowsCount = 0;
    ui64 ReadBytesCount = 0;
    ui64 BrokenLocksCount = 0;

    NWilson::TSpan LookupActorSpan;
};

}

std::pair<IKqpBufferTableLookup*, NActors::IActor*> CreateKqpBufferTableLookup(TKqpBufferTableLookupSettings&& settings) {
    auto* ptr = new TKqpBufferLookupActor(std::move(settings));
    return {ptr, ptr};
}

}
}
