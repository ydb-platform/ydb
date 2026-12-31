#include <ydb/core/grpc_services/base/base.h>

#include "rpc_common/rpc_common.h"
#include "service_table.h"

#include <ydb/core/base/row_version.h>
#include <ydb/core/kqp/common/stats/ru_calc.h>
#include <ydb/core/scheme/scheme_tabledefs.h>
#include <ydb/core/tx/datashard/read_table_scan.h>
#include <ydb/core/tx/schemeshard/schemeshard.h>
#include <ydb/core/tx/tx_proxy/upload_rows_common_impl.h>
#include <ydb/core/ydb_convert/ydb_convert.h>

#include <yql/essentials/parser/pg_wrapper/interface/type_desc.h>
#include <yql/essentials/public/issue/protos/issue_id.pb.h>
#include <yql/essentials/public/udf/udf_types.h>
#include <yql/essentials/minikql/dom/yson.h>
#include <yql/essentials/minikql/dom/json.h>
#include <yql/essentials/utils/utf8.h>
#include <yql/essentials/public/decimal/yql_decimal.h>

#include <yql/essentials/types/binary_json/write.h>
#include <yql/essentials/types/dynumber/dynumber.h>

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/proto/accessor.h>

#include <util/generic/algorithm.h>
#include <util/string/vector.h>
#include <util/generic/size_literals.h>

#include <optional>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::RPC_REQUEST

namespace NKikimr::NGRpcService {

using namespace NActors;
using namespace Ydb;

namespace {

struct RequestedKeyColumn {
    TString Name;
    Ydb::Type Type;
};

struct TShardReadState {
    std::vector<TOwnedCellVec> Keys;
    size_t AttemptStart = 0;
    size_t FirstUnprocessedQuery = 0;
    std::optional<TRowVersion> Snapshot;
    bool HasPartialResults = false;
    ui64 ReadAttempt = 0;
    Ydb::StatusIds::StatusCode Status = Ydb::StatusIds::STATUS_CODE_UNSPECIFIED;
    TActorId TabletActor;
};

}

namespace {

auto GetRequestedKeyColumns(const Ydb::Table::ReadRowsRequest& proto) {
    const auto& type = proto.Getkeys().Gettype();
    const auto& rowFields = type.Getlist_type().Getitem().Getstruct_type().Getmembers();

    std::vector<RequestedKeyColumn> result;
    result.reserve(rowFields.size());
    for (const auto& rowField: rowFields) {
        const auto& name = rowField.Getname();
        const auto& typeInProto = rowField.type().has_optional_type() ?
                    rowField.type().optional_type().item() : rowField.type();

        result.push_back({name, typeInProto});
    }
    return result;
}

auto GetRequestedResultColumns(const Ydb::Table::ReadRowsRequest& proto) {
    const auto& columns = proto.Getcolumns();

    std::vector<TString> result;
    result.reserve(columns.size());
    for (const auto& column: columns) {
        result.emplace_back(column);
    }
    return result;
}

} // namespace

using TEvReadRowsRequest = TGrpcRequestNoOperationCall<Ydb::Table::ReadRowsRequest, Ydb::Table::ReadRowsResponse>;

class TReadRowsRPC : public TActorBootstrapped<TReadRowsRPC> {
    using TThis = TReadRowsRPC;
    using TBase = TActorBootstrapped<TReadRowsRPC>;

    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::GRPC_REQ;
    }

    static constexpr TDuration DEFAULT_TIMEOUT = TDuration::Seconds(60);
public:
    explicit TReadRowsRPC(IRequestNoOpCtx* request)
        : Request(request)
        , TablePath(Request->NormalizePath(GetProto()->path()))
        , PipeCache(MakePipePerNodeCacheID(true))
        , Span(TWilsonGrpc::RequestActor, Request->GetWilsonTraceId(), "ReadRowsRpc")
    {}

    bool BuildSchema(NSchemeCache::TSchemeCacheNavigate* resolveNamesResult, TString& errorMessage) {
        Y_ABORT_UNLESS(resolveNamesResult);

        const auto& entry = resolveNamesResult->ResultSet.front();
        const auto requestedResultColumnNames = GetRequestedResultColumns(*GetProto());
        const bool disablePgCompatibility = AppData()->FeatureFlags.GetDisablePgCompatibility();

        THashSet<TString> keyColumnNamesInSchema;
        THashMap<TString, const NKikimr::TSysTables::TTableColumnInfo*> nameToColumn;
        for (const auto& [colId, colInfo] : entry.Columns) {
            if (colInfo.IsBuildInProgress) {
                continue;
            }
            nameToColumn[colInfo.Name] = &colInfo;

            const i32 keyOrder = colInfo.KeyOrder;
            if (keyOrder != -1) {
                Y_ABORT_UNLESS(keyOrder >= 0);
                keyColumnNamesInSchema.insert(colInfo.Name);
            }
        }

        if (!PrepareRequestedKeyColumns(keyColumnNamesInSchema,
                                        nameToColumn,
                                        entry.NotNullColumns,
                                        disablePgCompatibility,
                                        errorMessage))
        {
            return false;
        }

        if (!PrepareRequestedResultColumns(nameToColumn,
                                           errorMessage))
        {
            return false;
        }

        if (disablePgCompatibility) {
            const auto* pgColumn = FindIfPtr(RequestedColumnsMeta, [](const auto& column) {
                return column.Type.GetTypeId() == NScheme::NTypeIds::Pg;
            });
            if (pgColumn) {
                errorMessage = Sprintf("PostgreSQL compatibility is disabled for column '%s'", pgColumn->Name.c_str());
                return false;
            }
        }

        return true;
    }

    bool PrepareRequestedKeyColumns(const THashSet<TString>& keyColumnNamesInSchema,
                                    const THashMap<TString, const NKikimr::TSysTables::TTableColumnInfo*>& nameToColumn,
                                    const THashSet<TString>& notNullColumns,
                                    bool disablePgCompatibility,
                                    TString& errorMessage)
    {
        auto keyColumnsLeft = keyColumnNamesInSchema;
        KeyColumnPositions.resize(keyColumnNamesInSchema.size());

        const auto requestedColumns = GetRequestedKeyColumns(*GetProto());

        for (size_t pos = 0; pos < requestedColumns.size(); ++pos) {
            const auto& [name, typeInProto] = requestedColumns[pos];
            const auto* colInfoPtr = nameToColumn.Value(name, nullptr);
            if (!colInfoPtr) {
                errorMessage = Sprintf("Unknown key column: %s", name.c_str());
                return false;
            }
            const auto& colInfo = *colInfoPtr;

            if (disablePgCompatibility && (typeInProto.has_pg_type() || colInfo.PType.GetTypeId() == NScheme::NTypeIds::Pg)) {
                errorMessage = Sprintf("PostgreSQL compatibility is disabled for column '%s'", name.c_str());
                return false;
            }

            TString columnTypeName = NScheme::TypeName(colInfo.PType, colInfo.PTypeMod);

            TString parseProtoError;
            NScheme::TTypeInfoMod inTypeInfoMod;
            if (!NScheme::TypeInfoFromProto(typeInProto, inTypeInfoMod, parseProtoError)){
                errorMessage = Sprintf("Type parse error for column %s: %s",
                    name.c_str(), parseProtoError.c_str());
                return false;
            }
            const NScheme::TTypeInfo& inTypeInfo = inTypeInfoMod.TypeInfo;

            TString inTypeName = NScheme::TypeName(inTypeInfo, inTypeInfo.GetPgTypeMod(colInfo.PTypeMod));

            if (inTypeInfo != colInfo.PType) {
                errorMessage = Sprintf("Type mismatch, got type %s for column %s, but expected %s",
                    inTypeName.c_str(), name.c_str(), columnTypeName.c_str());
                return false;
            }

            i32 pgTypeMod = -1;
            if (typeInProto.has_pg_type()) {
                if (!colInfo.PTypeMod.empty() && NPg::TypeDescNeedsCoercion(inTypeInfo.GetPgTypeDesc())) {
                    if (inTypeInfoMod.TypeMod != colInfo.PTypeMod) {
                        errorMessage = Sprintf("Typemod mismatch, got type %s for column %s, type mod %s, but expected %s",
                            inTypeName.c_str(), name.c_str(), inTypeInfoMod.TypeMod.c_str(), colInfo.PTypeMod.c_str());
                        return false;
                    }

                    const auto result = NPg::BinaryTypeModFromTextTypeMod(inTypeInfoMod.TypeMod, inTypeInfo.GetPgTypeDesc());
                    if (result.Error) {
                        errorMessage = Sprintf("Invalid typemod %s, got type %s for column %s, error %s",
                           inTypeInfoMod.TypeMod.c_str(), inTypeName.c_str(), name.c_str(), result.Error->c_str());
                        return false;
                    }
                    pgTypeMod = result.Typmod;
                }
            }

            KeyColumnTypes.resize(Max<size_t>(KeyColumnTypes.size(), colInfo.KeyOrder + 1));
            KeyColumnTypes[colInfo.KeyOrder] = colInfo.PType;

            bool notNull = notNullColumns.contains(colInfo.Name);
            KeyColumnPositions[colInfo.KeyOrder] = NTxProxy::TFieldDescription{colInfo.Id, colInfo.Name, static_cast<ui32>(pos), colInfo.PType, pgTypeMod, notNull};
            keyColumnsLeft.erase(colInfo.Name);
        }

        if (!keyColumnsLeft.empty()) {
            errorMessage = Sprintf("Missing key columns: %s", JoinSeq(", ", keyColumnsLeft).c_str());
            return false;
        }

        return true;
    }

    bool PrepareRequestedResultColumns(const THashMap<TString, const NKikimr::TSysTables::TTableColumnInfo*>& nameToColumn,
                                       TString& errorMessage)
    {
        const auto requestedColumnNames = GetRequestedResultColumns(*GetProto());
        if (requestedColumnNames.empty())
        {
            for (const auto& [name, colInfoPtr] : nameToColumn) {
                RequestedColumnsMeta.emplace_back(*colInfoPtr);
            }
            // sort per schema column order
            std::sort(RequestedColumnsMeta.begin(), RequestedColumnsMeta.end(), [](const auto& a, const auto& b) { return a.Id < b.Id; });
        }
        else
        {
            for (const auto& name : requestedColumnNames) {
                const auto* colInfoPtr = nameToColumn.Value(name, nullptr);
                if (!colInfoPtr) {
                    errorMessage = Sprintf("Unknown result column: %s", name.c_str());
                    return false;
                }

                RequestedColumnsMeta.emplace_back(*colInfoPtr);
            }
        }

        return true;
    }

    bool CreateKeysToRead() {
        TMemoryPool valueDataPool(256);
        const auto& keys = GetProto()->Getkeys().Getvalue().Getitems();

        for (const auto& r : keys) {
            valueDataPool.Clear();

            TVector<TCell> keyCells;
            TString errorMessage;
            if (!FillCellsFromProto(keyCells, KeyColumnPositions, r, errorMessage, valueDataPool)) {
                ReplyWithError(Ydb::StatusIds::BAD_REQUEST, "can't read values from proto " + errorMessage);
                return false;
            }

            TConstArrayRef<TCell> keyVec(keyCells);
            KeysToRead.emplace_back(keyVec);
        }

        return true;
    }

    const Ydb::Table::ReadRowsRequest* GetProto() {
        return TEvReadRowsRequest::GetProtoRequest(Request.get());
    }

    Ydb::Table::ReadRowsResponse* CreateResponse() {
        return google::protobuf::Arena::CreateMessage<Ydb::Table::ReadRowsResponse>(Request->GetArena());
    }

    TString GetDatabase() {
        return Request->GetDatabaseName().GetOrElse("");
    }

    const TString& GetTable() {
        return TablePath;
    }

    bool CheckAccess(NSchemeCache::TSchemeCacheNavigate* resolveNamesResult, TString& errorMessage) {
        if (Request->GetSerializedToken().empty())
            return true;

        NACLib::TUserToken userToken(Request->GetSerializedToken());
        const ui32 access = NACLib::EAccessRights::SelectRow;
        if (!resolveNamesResult) {
            TStringStream explanation;
            explanation << "Access denied for " << userToken.GetUserSID()
                        << " path '" << GetProto()->path()
                        << "' has not been resolved yet";

            errorMessage = explanation.Str();
            return false;
        }
        for (const NSchemeCache::TSchemeCacheNavigate::TEntry& entry : resolveNamesResult->ResultSet) {
            if (entry.Status == NSchemeCache::TSchemeCacheNavigate::EStatus::Ok
                && entry.SecurityObject != nullptr
                && !entry.SecurityObject->CheckAccess(access, userToken))
            {
                TStringStream explanation;
                explanation << "Access denied for " << userToken.GetUserSID()
                            << " with access " << NACLib::AccessRightsToString(access)
                            << " to path '" << GetProto()->path() << "'";

                errorMessage = explanation.Str();
                return false;
            }
        }
        return true;
    }

    void FindMinMaxKeys() {
        for (const auto& key : KeysToRead) {
            if (MinKey.empty()) {
                // Only for the first key
                MinKey = key;
                MaxKey = key;
            } else {
                // For all next keys
                if (CompareTypedCellVectors(key.data(), MinKey.data(),
                                            KeyColumnTypes.data(),
                                            key.size(), MinKey.size()) < 0)
                {
                    MinKey = key;
                } else if (CompareTypedCellVectors(key.data(), MaxKey.data(),
                                                   KeyColumnTypes.data(),
                                                   key.size(), MaxKey.size()) > 0)
                {
                    MaxKey = key;
                }
            }
        }
    }

    void Bootstrap(const NActors::TActorContext& ctx) {
        StartTime = TAppData::TimeProvider->Now();
        if (!ResolveTable()) {
            return;
        }

        auto clientTimeout = Request->GetDeadline() - ctx.Now();
        TimeoutTimerActorId = CreateLongTimer(ctx, std::min(clientTimeout, DEFAULT_TIMEOUT), IEventHandle::Create(ctx.SelfID, ctx.SelfID, NActors::NewEvent<TEvents::TEvWakeup>()));
        Become(&TThis::MainState);

        YDB_LOG_DEBUG("TReadRowsRPC bootstrapped");

        auto selfId = ctx.SelfID;
        auto* actorSystem = ctx.ActorSystem();
        auto clientLostCb = [selfId, actorSystem]() {
            actorSystem->Send(selfId, NActors::NewEvent<TRpcServices::TEvForgetOperation>());
        };

        Request->SetFinishAction(std::move(clientLostCb));
    }

    bool ResolveTable() {
        NSchemeCache::TSchemeCacheNavigate::TEntry entry;
        entry.Path = ::NKikimr::SplitPath(GetTable());
        if (entry.Path.empty()) {
            ReplyWithError(Ydb::StatusIds::SCHEME_ERROR, "Invalid table path specified");
            return false;
        }
        entry.Operation = NSchemeCache::TSchemeCacheNavigate::OpTable;
        entry.SyncVersion = false;
        entry.ShowPrivatePath = false;
        auto request = std::make_unique<NSchemeCache::TSchemeCacheNavigate>();
        request->DatabaseName = GetDatabase();
        request->ResultSet.emplace_back(entry);
        Send(MakeSchemeCacheID(), NActors::NewEvent<TEvTxProxySchemeCache::TEvNavigateKeySet>(TAutoPtr(request.release())), 0, 0, Span.GetTraceId());
        return true;
    }

    void Handle(TEvTxProxySchemeCache::TEvNavigateKeySetResult::TPtr& ev) {
        const auto& request = *ev->Get()->Request;

        Y_ABORT_UNLESS(request.ResultSet.size() == 1);
        const auto& entry = request.ResultSet.front();

        YDB_LOG_DEBUG("TEvNavigateKeySetResult",
            {"ownerId", OwnerId},
            {"tableId", TableId});
        switch (entry.Status) {
            case NSchemeCache::TSchemeCacheNavigate::EStatus::Ok:
                break;
            case NSchemeCache::TSchemeCacheNavigate::EStatus::LookupError:
            case NSchemeCache::TSchemeCacheNavigate::EStatus::RedirectLookupError:
                return ReplyWithError(Ydb::StatusIds::UNAVAILABLE, Sprintf("Table '%s' unavaliable", GetTable().c_str()));
            case NSchemeCache::TSchemeCacheNavigate::EStatus::AccessDenied:
                return ReplyWithError(Ydb::StatusIds::UNAUTHORIZED, Sprintf("Access denied to table '%s'", GetTable().c_str()));
            case NSchemeCache::TSchemeCacheNavigate::EStatus::PathNotTable:
            case NSchemeCache::TSchemeCacheNavigate::EStatus::PathNotPath:
            case NSchemeCache::TSchemeCacheNavigate::EStatus::TableCreationNotComplete:
            case NSchemeCache::TSchemeCacheNavigate::EStatus::PathErrorUnknown:
                return ReplyWithError(Ydb::StatusIds::SCHEME_ERROR, Sprintf("Unknown table '%s'", GetTable().c_str()));
            case NSchemeCache::TSchemeCacheNavigate::EStatus::RootUnknown:
                return ReplyWithError(Ydb::StatusIds::SCHEME_ERROR, Sprintf("Unknown database for table '%s'", GetTable().c_str()));
            case NSchemeCache::TSchemeCacheNavigate::EStatus::Unknown:
                return ReplyWithError(Ydb::StatusIds::GENERIC_ERROR, Sprintf("Unknown error on table '%s'", GetTable().c_str()));
        }

        OwnerId = entry.Self->Info.GetSchemeshardId();
        TableId = entry.Self->Info.GetPathId();

        if (entry.TableId.IsSystemView() || entry.Kind == NSchemeCache::TSchemeCacheNavigate::KindSysView) {
            return ReplyWithError(Ydb::StatusIds::SCHEME_ERROR,
                Sprintf("Table '%s' is a system view. ReadRows is not supported.", GetTable().c_str()));
        }

        auto& resolveNamesResult = ev->Get()->Request;

        YDB_LOG_DEBUG("TReadRowsRPC going to create keys to read from proto",
            {"proto", GetProto()->DebugString()});

        TString errorMessage;
        if (!CheckAccess(resolveNamesResult.Get(), errorMessage)) {
            return ReplyWithError(Ydb::StatusIds::UNAUTHORIZED, errorMessage);
        }
        const auto& keys = GetProto()->Getkeys().Getvalue().Getitems();
        if (keys.empty()) {
            return ReplyWithError(Ydb::StatusIds::BAD_REQUEST, "no keys are found in request's proto");
        }

        if (!BuildSchema(resolveNamesResult.Get(), errorMessage)) {
            return ReplyWithError(Ydb::StatusIds::SCHEME_ERROR, errorMessage);
        }
        if (entry.Kind != NSchemeCache::TSchemeCacheNavigate::KindTable) {
            return ReplyWithError(Ydb::StatusIds::SCHEME_ERROR,
                Sprintf("Table '%s': ReadRows is not supported for this table kind.", GetTable().c_str()));
        }

        if (!CreateKeysToRead()) {
            return;
        }

        ResolveShards(resolveNamesResult.Get());
    }

    void ResolveShards(NSchemeCache::TSchemeCacheNavigate* resolveNamesResult) {
        auto& entry = resolveNamesResult->ResultSet.front();

        // We are going to request only key columns
        TVector<TKeyDesc::TColumnOp> columns;
        for (const auto& [colId, colInfo] : entry.Columns) {
            if (colInfo.KeyOrder != -1) {
                TKeyDesc::TColumnOp op = { colInfo.Id, TKeyDesc::EColumnOperation::Set, colInfo.PType, 0, 0 };
                columns.push_back(op);
            }
        }
        FindMinMaxKeys();
        TTableRange range(MinKey, true, MaxKey, true, false);
        auto keyRange = MakeHolder<TKeyDesc>(entry.TableId, range, TKeyDesc::ERowOperation::Read, KeyColumnTypes, columns);

        auto request = std::make_unique<NSchemeCache::TSchemeCacheRequest>();
        request->DatabaseName = GetDatabase();
        request->ResultSet.emplace_back(std::move(keyRange));
        Send(MakeSchemeCacheID(), NActors::NewEvent<TEvTxProxySchemeCache::TEvResolveKeySet>(TAutoPtr(request.release())), 0, 0, Span.GetTraceId());
    }

    void CreateShardToKeysMapping(TKeyDesc* keyRange) {
        auto &partitions = keyRange->GetPartitions();
        for (auto& key : KeysToRead) {
            auto it = std::lower_bound(partitions.begin(), partitions.end(), key,
                [&](const auto& partition, const auto& key) {
                        const auto& range = *partition.Range;
                        const int cmp = CompareBorders<true, false>(range.EndKeyPrefix.GetCells(), key,
                                range.IsInclusive || range.IsPoint, true, KeyColumnTypes);
                        return (cmp < 0);
                });
            Y_ABORT_UNLESS(it != partitions.end());
            ShardIdToReadState[it->ShardId].Keys.emplace_back(std::move(key));
        }
    }

    void Handle(TEvTxProxySchemeCache::TEvResolveKeySetResult::TPtr& ev) {
        TEvTxProxySchemeCache::TEvResolveKeySetResult *msg = ev->Get();
        auto& resolvePartitionsResult = msg->Request;

        if (resolvePartitionsResult->ErrorCount > 0) {
            return ReplyWithError(Ydb::StatusIds::SCHEME_ERROR, Sprintf("Unknown table '%s'", GetTable().c_str()));
        }
        if (resolvePartitionsResult->ResultSet.size() != 1) {
            return ReplyWithError(Ydb::StatusIds::SCHEME_ERROR, Sprintf("unexpected ResultSet.size() != 1 for table '%s'", GetTable().c_str()));
        }
        auto keyRange = resolvePartitionsResult->ResultSet[0].KeyDescription.Get();

        CreateShardToKeysMapping(keyRange);
        for (auto& [shardId, state] : ShardIdToReadState) {
            SendRead(shardId, state);
        }
    }

    void SendRead(ui64 shardId, TShardReadState& readState) {
        readState.AttemptStart = readState.FirstUnprocessedQuery;
        readState.TabletActor = {};
        const auto& keys = readState.Keys;
        auto request = std::make_unique<TEvDataShard::TEvRead>();
        auto& record = request->Record;

        // the ReadId field is used as a cookie to distinguish responses from different datashards
        record.SetReadId(shardId);
        record.MutableTableId()->SetOwnerId(OwnerId);
        record.MutableTableId()->SetTableId(TableId);

        for (const auto& meta: RequestedColumnsMeta) {
            record.AddColumns(meta.Id);
        }

        record.SetResultFormat(::NKikimrDataEvents::FORMAT_CELLVEC);
        if (readState.Snapshot) {
            readState.Snapshot->ToProto(record.MutableSnapshot());
        }

        for (size_t i = readState.AttemptStart; i < keys.size(); ++i) {
            request->Keys.emplace_back(TSerializedCellVec::Serialize(keys[i]));
        }

        YDB_LOG_DEBUG("TReadRowsRPC send TEvRead shardId",
            {"shardId", shardId},
            {"keysSize", keys.size()});
        Send(PipeCache, new TEvPipeCache::TEvForward(request.release(), shardId, true, ++readState.ReadAttempt),
            IEventHandle::FlagTrackDelivery, 0, Span.GetTraceId());
        ++ReadsInFlight;
    }

    void RestartShardReadWithoutSnapshot(ui64 shardId, TShardReadState& state) {
        std::erase_if(EvReadResults, [&](const auto& result) {
            return result->Record.GetReadId() == shardId;
        });
        state.Snapshot.reset();
        state.FirstUnprocessedQuery = 0;
        state.HasPartialResults = false;
        SendRead(shardId, state);
    }

    void Handle(const TEvDataShard::TEvReadResult::TPtr& ev) {
        const auto* msg = ev->Get();

        --ReadsInFlight;

        if (msg->Record.HasStatus()) {
            // ReadRows can reply with the following statuses:
            // * SUCCESS
            // * INTERNAL_ERROR -- a schema change prevents retries, or MaxRetries is reached
            // * OVERLOADED -- client will retry it with backoff
            // * ABORTED -- code is used for all other DataShard errors

            const auto& status = msg->Record.GetStatus();
            auto statusCode = status.GetCode();
            const auto issues = status.GetIssues();

            ui64 shardId = msg->Record.GetReadId();

            auto it = ShardIdToReadState.find(shardId);
            if (it == ShardIdToReadState.end()) {
                TStringStream ss;
                ss << "Got unknown shardId from TEvReadResult# " << shardId << ", status# " << statusCode;
                return ReplyWithError(statusCode, ss.Str(), &issues);
            }

            switch (statusCode) {
            case Ydb::StatusIds::SUCCESS:
                break;
            case Ydb::StatusIds::INTERNAL_ERROR: {
                if (AnyOf(issues, [](const auto& issue) {
                        return issue.issue_code() == NYql::TIssuesIds::KIKIMR_SCHEMA_CHANGED;
                    })) {
                    it->second.Status = statusCode;
                    return ReplyWithError(statusCode, "DataShard rejected ReadRows due to a schema change", &issues);
                }
                ++Retries;
                if (Retries >= MaxTotalRetries) {
                    TStringStream ss;
                    ss << "Reached MaxRetries count for DataShard# " << shardId << ", status# " << statusCode;
                    it->second.Status = statusCode;
                    ReplyWithError(statusCode, ss.Str(), &issues);
                } else {
                    auto& state = it->second;
                    if (state.HasPartialResults && !state.Snapshot) {
                        // Older replies can omit the snapshot. Restart this
                        // shard so a new replica cannot mix versions.
                        RestartShardReadWithoutSnapshot(shardId, state);
                    } else {
                        SendRead(shardId, state);
                    }
                }
                return;
            }
            case Ydb::StatusIds::PRECONDITION_FAILED:
                if (it->second.Snapshot && Retries + 1 < MaxTotalRetries) {
                    // This replica cannot serve the pinned snapshot. No
                    // rows have been returned to the caller yet.
                    ++Retries;
                    return RestartShardReadWithoutSnapshot(shardId, it->second);
                }
                [[fallthrough]];
            case Ydb::StatusIds::OVERLOADED:
                [[fallthrough]];
            default: {
                TStringStream ss;
                ss << "Failed to read from ds# " << shardId << ", status# " << statusCode;
                if (statusCode != Ydb::StatusIds::OVERLOADED) {
                    statusCode = Ydb::StatusIds::ABORTED;
                }
                it->second.Status = statusCode;
                return ReplyWithError(statusCode, ss.Str(), &issues);
            }
            }
            auto& state = it->second;
            if (state.Snapshot && msg->Record.HasSnapshot()
                    && *state.Snapshot != TRowVersion::FromProto(msg->Record.GetSnapshot())) {
                return ReplyWithError(Ydb::StatusIds::ABORTED, "DataShard changed the snapshot during ReadRows");
            }
            if (!msg->Record.HasFinished() || !msg->Record.GetFinished()) {
                state.TabletActor = ev->Sender;
                // We should have received continuation token if read is not finished.
                TMaybe<TString> continuationToken = msg->Record.GetContinuationToken();

                Y_ABORT_UNLESS(continuationToken);

                NKikimrTxDataShard::TReadContinuationToken token;
                Y_ABORT_UNLESS(token.ParseFromString(*continuationToken), "Failed to parse continuation token");

                // The token is relative to the key list sent in this attempt.
                if (!state.HasPartialResults && msg->Record.HasSnapshot()) {
                    state.Snapshot = TRowVersion::FromProto(msg->Record.GetSnapshot());
                }
                state.HasPartialResults = true;
                const auto offset = token.GetFirstUnprocessedQuery();
                if (offset >= state.Keys.size() - state.AttemptStart) {
                    return ReplyWithError(Ydb::StatusIds::INTERNAL_ERROR, "DataShard returned an invalid ReadRows continuation offset");
                }
                state.FirstUnprocessedQuery = state.AttemptStart + offset;
                ReadsInFlight++;
            } else {
                // Read for this shard has finished
                it->second.Status = statusCode;
            }
        }
        YDB_LOG_DEBUG("TReadRowsRPC TEvReadResult",
            {"rowsCount", msg->GetRowsCount()});

        EvReadResults.emplace_back(ev->Release().Release());

        if (ReadsInFlight == 0) {
            SendResult(Ydb::StatusIds::SUCCESS, "");
        }
    }

    bool FillResultRows(Ydb::Table::ReadRowsResponse* response, TString& error) {
        auto *resultSet = response->Mutableresult_set();
        resultSet->set_format(Ydb::ResultSet::FORMAT_VALUE);

        NKqp::TProgressStatEntry stats;
        auto& ioStats = stats.ReadIOStat;

        resultSet->mutable_columns()->Reserve(RequestedColumnsMeta.size());

        size_t rowsCount = 0;
        for (const auto& result : EvReadResults) {
            rowsCount += result->GetRowsCount();
        }
        resultSet->mutable_rows()->Reserve(rowsCount);

        const auto getPgTypeFromColMeta = [](const auto &colMeta) {
            return NYdb::TPgType(NPg::PgTypeNameFromTypeDesc(colMeta.Type.GetPgTypeDesc()),
                                 colMeta.PTypeMod);
        };

        const auto getTypeFromColMeta = [&](const auto &colMeta) {
            const NScheme::TTypeInfo& typeInfo = colMeta.Type;
            switch (typeInfo.GetTypeId()) {
            case NScheme::NTypeIds::Pg: {
                return NYdb::TTypeBuilder().Pg(getPgTypeFromColMeta(colMeta)).Build();
            }
            case NScheme::NTypeIds::Decimal: {
                return NYdb::TTypeBuilder().Decimal(NYdb::TDecimalType(
                        typeInfo.GetDecimalType().GetPrecision(),
                        typeInfo.GetDecimalType().GetScale()))
                    .Build();
            }
            default :{
                return NYdb::TTypeBuilder()
                    .Primitive((NYdb::EPrimitiveType)typeInfo.GetTypeId())
                    .Build();
            }
            }
        };

        TVector<NScheme::TTypeInfo> requestedColumnTypes;
        requestedColumnTypes.reserve(RequestedColumnsMeta.size());
        for (const auto& colMeta : RequestedColumnsMeta) {
            requestedColumnTypes.emplace_back(colMeta.Type);
            const auto type = getTypeFromColMeta(colMeta);
            auto* col = resultSet->Addcolumns();
            if (colMeta.IsNotNullColumn || colMeta.Type.GetTypeId() == NScheme::NTypeIds::Pg) { // pg type in nullable itself
                *col->mutable_type() = NYdb::TProtoAccessor::GetProto(type);
            } else {
                *col->mutable_type()->mutable_optional_type()->mutable_item() = NYdb::TProtoAccessor::GetProto(type);
            }
            *col->mutable_name() = colMeta.Name;
        }

        for (auto& result : EvReadResults) {
            for (size_t i = 0; i < result->GetRowsCount(); ++i) {
                const auto row = result->GetCells(i);
                TString serializationError;
                if (!NDataShard::AddRowToYdbResultSet(
                        *resultSet, requestedColumnTypes, row, serializationError))
                {
                    error = TStringBuilder()
                        << "Failed to serialize ReadRows result: " << serializationError;
                    return false;
                }

                ui64 sz = 0;
                for (size_t columnIndex = 0; columnIndex < RequestedColumnsMeta.size(); ++columnIndex) {
                    YDB_LOG_DEBUG("TReadRowsRPC",
                        {"name", RequestedColumnsMeta[columnIndex].Name});
                    sz += row[columnIndex].Size();
                }
                ioStats.Rows++;
                ioStats.Bytes += sz;
            }
        }

        RuCost = NKqp::NRuCalc::CalcRequestUnit(stats);
        YDB_LOG_DEBUG("TReadRowsRPC created ReadRowsResponse",
            {"response", response->DebugString()});
        return true;
    }

    void SendResult(Ydb::StatusIds::StatusCode status, const TString& errorMsg,
        const ::google::protobuf::RepeatedPtrField<Ydb::Issue::IssueMessage>* issues = nullptr)
    {
        auto* resp = CreateResponse();
        resp->set_status(status);
        if (!errorMsg.empty() || issues) {
            const NYql::TIssue& issue = MakeIssue(NKikimrIssues::TIssuesIds::DEFAULT_ERROR, errorMsg);
            auto* protoIssue = resp->add_issues();
            NYql::IssueToMessage(issue, protoIssue);
            if (issues) {
                for (auto& i : *issues) {
                    *resp->add_issues() = i;
                }
            }
        }

        if (status == Ydb::StatusIds::SUCCESS) {
            TString serializationError;
            if (!FillResultRows(resp, serializationError)) {
                status = Ydb::StatusIds::INTERNAL_ERROR;
                resp->set_status(status);
                resp->clear_result_set();

                const NYql::TIssue& issue = MakeIssue(
                    NKikimrIssues::TIssuesIds::DEFAULT_ERROR, serializationError);
                NYql::IssueToMessage(issue, resp->add_issues());
            } else {
                Request->SetRuHeader(RuCost);
            }
        }

        YDB_LOG_DEBUG("TReadRowsRPC sent result");
        Request->Reply(resp, status);
        PassAway();
    }

    void CancelReads() {
        TStringStream ss;
        ss << "TReadRowsRPC CancelReads, shardIds# [";

        bool hasActiveReads = false;

        for (const auto& [shardId, state] : ShardIdToReadState) {
            if (state.Status != Ydb::StatusIds::STATUS_CODE_UNSPECIFIED) {
                // Read has already finished for this shard
                continue;
            }
            auto request = std::make_unique<TEvDataShard::TEvReadCancel>();
            auto& record = request->Record;
            record.SetReadId(shardId); // shardId is also a readId
            if (state.TabletActor) {
                Send(state.TabletActor, request.release(), 0, 0, Span.GetTraceId());
            } else {
                Send(PipeCache, new TEvPipeCache::TEvForward(request.release(), shardId,
                    {.AutoConnect = false, .Subscribe = false}), IEventHandle::FlagTrackDelivery, 0, Span.GetTraceId());
            }
            ss << shardId << ", ";
            hasActiveReads = true;
        }

        ss << "]";

        if (hasActiveReads) {
            YDB_LOG_WARN(ss.Str());
        }
    }

    void HandleTimeout(TEvents::TEvWakeup::TPtr&) {
        TString errorMessage = TStringBuilder() << "ReadRows from table " << GetTable()
            << " timed out, duration: " << (TAppData::TimeProvider->Now() - StartTime).Seconds() << " sec\n";

        auto errorLog = TStringBuilder() << "ShardIdToReadState: {";
        ui64 rowsRequested = 0;
        bool first = true;
        for (const auto& [shardId, readState] : ShardIdToReadState) {
            if (!first) {
                errorLog << ", ";
            }
            first = false;
            errorLog << "{"
                << " ShardId: " << shardId
                << " Status: " << readState.Status
                << " ContinuationToken: " << readState.FirstUnprocessedQuery
            << " }";

            rowsRequested += readState.Keys.size();
        }
        errorLog << "}\n";

        ui64 rowsRead = 0;
        for (auto& result : EvReadResults) {
            rowsRead += result->GetRowsCount();
        }

        errorLog << "ReadsInFlight: " << ReadsInFlight << '\n';
        errorLog << "Retries: " << Retries << '\n';
        errorLog << "Rows requested: " << rowsRequested << '\n';
        errorLog << "Rows read: " << rowsRead << '\n';
        errorLog << "Estimated RuCost: " << RuCost << '\n';
        ReplyWithError(Ydb::StatusIds::TIMEOUT, errorMessage, nullptr, &errorLog);
    }

    void HandleForget(TRpcServices::TEvForgetOperation::TPtr& ev) {
        Y_UNUSED(ev);

        ReplyWithError(Ydb::StatusIds::CANCELLED, TStringBuilder() << "ReadRows from table " << GetTable()
            << " cancelled, because client disconnected");
    }

    void ReplyWithError(const Ydb::StatusIds::StatusCode& status, const TString& errorMsg,
        const ::google::protobuf::RepeatedPtrField<Ydb::Issue::IssueMessage>* issues = nullptr, const TString* logAppendix = nullptr)
    {
        CancelReads();
        auto message = TStringBuilder() << "TReadRowsRPC ReplyWithError: " << errorMsg;
        if (logAppendix) {
            message << *logAppendix;
        }
        YDB_LOG_ERROR(message);
        SendResult(status, errorMsg, issues);
    }

    void Handle(TEvents::TEvUndelivered::TPtr&) {
        return ReplyWithError(Ydb::StatusIds::INTERNAL_ERROR, "Internal error: pipe cache is not available, the cluster might not be configured properly");
    }

    void Handle(TEvPipeCache::TEvDeliveryProblem::TPtr& ev) {
        const auto& problem = *ev->Get();
        const auto it = ShardIdToReadState.find(problem.TabletId);
        if (it == ShardIdToReadState.end() || it->second.ReadAttempt != ev->Cookie
                || it->second.Status != Ydb::StatusIds::STATUS_CODE_UNSPECIFIED) {
            return;
        }
        if (problem.NotDelivered) {
            it->second.Status = Ydb::StatusIds::UNAVAILABLE;
        } else if (problem.TabletActor) {
            it->second.TabletActor = problem.TabletActor;
        }
        return ReplyWithError(Ydb::StatusIds::UNAVAILABLE, TStringBuilder() << "Failed to connect to shard " << problem.TabletId);
    }

    void PassAway() override {
        Send(PipeCache, NActors::NewEvent<TEvPipeCache::TEvUnlink>(0));
        if (TimeoutTimerActorId) {
            Send(TimeoutTimerActorId, new TEvents::TEvPoisonPill());
        }
        Span.EndOk();
        TBase::PassAway();
    }

    STFUNC(MainState) {
        YDB_LOG_DEBUG("TReadRowsRPC",
            {"got", ev->GetTypeName()});
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvTxProxySchemeCache::TEvNavigateKeySetResult, Handle);
            hFunc(TEvTxProxySchemeCache::TEvResolveKeySetResult, Handle);
            hFunc(TEvDataShard::TEvReadResult, Handle);

            hFunc(TEvents::TEvUndelivered, Handle);
            hFunc(TEvPipeCache::TEvDeliveryProblem, Handle);

            hFunc(TEvents::TEvWakeup, HandleTimeout);
            hFunc(TRpcServices::TEvForgetOperation, HandleForget);
        }
    }

private:
    std::unique_ptr<IRequestNoOpCtx> Request;
    const TString TablePath;
    TInstant StartTime;
    TActorId TimeoutTimerActorId;
    TActorId PipeCache;
    std::vector<TOwnedCellVec> KeysToRead;
    TOwnedCellVec MinKey;
    TOwnedCellVec MaxKey;
    ui64 RuCost = 0;

    // Scheme
    TVector<NTxProxy::TFieldDescription> KeyColumnPositions;
    TVector<NScheme::TTypeInfo> KeyColumnTypes;
    struct TColumnMeta {
        TColumnMeta(const TSysTables::TTableColumnInfo& colInfo)
            : Id(colInfo.Id)
            , Name(colInfo.Name)
            , Type(colInfo.PType)
            , PTypeMod(colInfo.PTypeMod)
            , IsNotNullColumn(colInfo.IsNotNullColumn)
        {
        }

        ui32 Id;
        TString Name;
        NScheme::TTypeInfo Type;
        TString PTypeMod;
        bool IsNotNullColumn;
    };
    TVector<TColumnMeta> RequestedColumnsMeta;

    std::map<ui64, TShardReadState> ShardIdToReadState;
    std::vector<std::unique_ptr<TEvDataShard::TEvReadResult>> EvReadResults;
    // TEvRead interface
    ui64 ReadsInFlight = 0;
    ui64 OwnerId = 0;
    ui64 TableId = 0;

    ui64 Retries = 0;
    const ui64 MaxTotalRetries = 5;

    NWilson::TSpan Span;
};

 void DoReadRowsRequest(std::unique_ptr<IRequestNoOpCtx> p, const IFacilityProvider& f) {
    f.RegisterActor(new TReadRowsRPC(p.release()));
}

template<>
IActor* TEvReadRowsRequest::CreateRpcActor(NKikimr::NGRpcService::IRequestNoOpCtx* msg) {
    return new TReadRowsRPC(msg);
}

} // namespace NKikimr::NGRpcService
