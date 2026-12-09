#include "datashard_distributed_erase.h"
#include "datashard_impl.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/base/fulltext.h>
#include <ydb/core/base/table_index.h>
#include <ydb/core/base/tablet_pipecache.h>
#include <ydb/library/services/services.pb.h>
#include <ydb/core/tx/scheme_cache/scheme_cache.h>
#include <ydb/core/tx/tx_proxy/proxy.h>
#include <ydb/core/tx/tx.h>
#include <ydb/core/tx/datashard/build_index/vector_resolve_actor.h>
#include <ydb/core/tx/sequenceproxy/public/events.h>
#include <ydb/library/aclib/aclib.h>
#include <ydb/library/json_index/json_index.h>

#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>
#include <ydb/library/actors/core/log.h>

#include <yql/essentials/public/udf/udf_types.h>

#include <algorithm>

#include <util/generic/bitmap.h>
#include <util/generic/hash_set.h>
#include <util/generic/ptr.h>
#include <util/string/builder.h>

#include <utility>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::TX_DATASHARD

namespace NKikimr {
namespace NDataShard {

// Hard safety limit for a single distributed erase proposal. Unlike the scan's
// soft BatchMaxBytes heuristic this must never be exceeded: the transaction is
// sent to another shard as one interconnect message.
constexpr ui64 MaxDistributedEraseTxBytes = 16 * 1024 * 1024;

class TDistEraser: public TActorBootstrapped<TDistEraser> {
    using TEvResponse = NKikimrTxDataShard::TEvEraseRowsResponse;
    using TNavigate = NSchemeCache::TSchemeCacheNavigate;
    using TEvNavigate = TEvTxProxySchemeCache::TEvNavigateKeySet;
    using TResolve = NSchemeCache::TSchemeCacheRequest;
    using TEvResolve = TEvTxProxySchemeCache::TEvResolveKeySet;
    using TPostingLookupRows = TVector<std::pair<TSerializedCellVec, ui32>>;

    class TTableInfo {
        template <typename T, typename TExtractor>
        static TVector<T> MakeKeyColumnSmth(const TNavigate::TEntry& entry, TExtractor extractor) {
            TVector<T> result;

            for (const auto& [_, column] : entry.Columns) {
                if (column.KeyOrder < 0) {
                    continue;
                }

                if (result.size() <= static_cast<ui32>(column.KeyOrder)) {
                    result.resize(column.KeyOrder + 1);
                }

                result[column.KeyOrder] = extractor(column);
            }

            return result;
        }

        static TKeyMap MakeSelfKeyMap(const TNavigate::TEntry& entry) {
            return MakeKeyColumnSmth<std::pair<ui32, ui32>>(entry, [](auto column) {
                return std::make_pair(column.Id, column.Id);
            });
        }

        static TVector<NScheme::TTypeInfo> MakeKeyColumnTypes(const TNavigate::TEntry& entry) {
            return MakeKeyColumnSmth<NScheme::TTypeInfo>(entry, [](auto column) {
                return column.PType;
            });
        }

        static TSerializedTableRange GetFullRange(ui32 keyColumnsCount) {
            TVector<TCell> fromValues(keyColumnsCount);
            TVector<TCell> toValues;
            return TSerializedTableRange(fromValues, true, toValues, false);
        }

        static THolder<TKeyDesc> MakeKeyDesc(const TNavigate::TEntry& entry) {
            const TVector<NScheme::TTypeInfo> keyColumnTypes = MakeKeyColumnTypes(entry);
            return MakeHolder<TKeyDesc>(
                entry.TableId,
                GetFullRange(keyColumnTypes.size()).ToTableRange(),
                TKeyDesc::ERowOperation::Erase,
                keyColumnTypes,
                TVector<TKeyDesc::TColumnOp>()
            );
        }

    public:
        explicit TTableInfo(const TNavigate::TEntry& entry, const TKeyMap& keyMap)
            : KeyMap(keyMap ? keyMap : MakeSelfKeyMap(entry))
            , KeyDesc(MakeKeyDesc(entry))
        {
        }

        const TKeyMap& GetKeyMap() const {
            return KeyMap;
        }

        THolder<TKeyDesc> TakeKeyDesc() {
            return std::move(KeyDesc);
        }

        void SetKeyDesc(THolder<TKeyDesc> keyDesc) {
            KeyDesc = std::move(keyDesc);
        }

        const TKeyDesc* GetKeyDesc() const {
            return KeyDesc.Get();
        }

    public:
        uintptr_t ToUserDataHandle() {
            return reinterpret_cast<uintptr_t>(this);
        }

        static TTableInfo& FromUserDataHandle(uintptr_t userData) {
            return *reinterpret_cast<TTableInfo*>(userData);
        }

    private:
        const TKeyMap KeyMap;
        THolder<TKeyDesc> KeyDesc;

    }; // TTableInfo

    class TShardKeys {
    public:
        void Add(TString&& key, size_t row) {
            Keys.emplace_back(std::move(key));
            PresentRows.Set(row);
        }

        void AddVectorPosting(ui64 parent, ui32 mainRow, const TString& mainKey) {
            if (VectorPostingKeys.empty() || VectorPostingKeys.back().GetMainRowIndex() != mainRow) {
                auto& group = VectorPostingKeys.emplace_back();
                group.SetMainRowIndex(mainRow);
                group.SetMainKey(mainKey);
            }
            VectorPostingKeys.back().AddParents(parent);
        }

        TVector<TString>& GetKeys() {
            return Keys;
        }

        const TDynBitMap& GetPresentRows() const {
            return PresentRows;
        }

        auto& GetVectorPostingKeys() {
            return VectorPostingKeys;
        }

    private:
        TVector<TString> Keys;
        TDynBitMap PresentRows;
        TVector<NKikimrTxDataShard::TDistributedEraseTransaction::TVectorPostingKeys> VectorPostingKeys;
    }; // TShardKeys

    // Resolution of main table rows into posting clusters for one vector index.
    struct TVectorResolveState {
        size_t Index = 0;
        NActors::TActorId ResolverId;
        ui64 RequestId = 0;
        bool InFlight = false;
        bool LookingUpPostings = false;
        TVector<TString> Vectors;
        TVector<ui32> EmptyStringRows;
        TVector<TSerializedCellVec> Prefixes;
        TVector<TVector<NTableIndex::NKMeans::TClusterId>> Clusters;
        // Main table key cells in the posting key order, per request row.
        TVector<TSerializedCellVec> MainKeys;
    };

    void Reply(TEvResponse::EStatus status = TEvResponse::OK, const TString& error = TString()) {
        if (status == TEvResponse::OK) {
            YDB_LOG_DEBUG("[DistEraser] Reply",
                {"selfId", SelfId()},
                {"txId", TxId},
                {"status", status},
                {"error", error});
        } else {
            YDB_LOG_ERROR("[DistEraser] Reply",
                {"selfId", SelfId()},
                {"txId", TxId},
                {"status", status},
                {"error", error});
        }

        auto response = MakeHolder<TEvDataShard::TEvEraseRowsResponse>();
        auto& record = response->Record;
        record.SetStatus(status);
        record.SetErrorDescription(error);

        Send(ReplyTo, std::move(response));
        PassAway();
    }

    void SchemeError(const TString& error) {
        Reply(TEvResponse::SCHEME_ERROR, error);
    }

    void BadRequest(const TString& error) {
        Reply(TEvResponse::BAD_REQUEST, error);
    }

    void ExecError(const TString& error) {
        Reply(TEvResponse::EXEC_ERROR, error);
    }

    void CoordinatorDeclined(const TString& error) {
        Reply(TEvResponse::COORDINATOR_DECLINED, error);
    }

    void CoordinatorUnknown(const TString& error) {
        Reply(TEvResponse::COORDINATOR_UNKNOWN, error);
    }

    void ShardUnknown(const TString& error) {
        Reply(TEvResponse::SHARD_UNKNOWN, error);
    }

    void DeliveryProblem() {
        Reply(TEvResponse::UNKNOWN, "Unexpected delivery problem");
    }

    template <typename T>
    bool CheckNotEmpty(const TAutoPtr<T>& result, const TStringBuf marker) {
        if (result) {
            return true;
        }

        SchemeError(TStringBuilder() << "Empty result from scheme cache at '" << marker << "'");
        return false;
    }

    template <typename T>
    bool CheckEntriesCount(const TAutoPtr<T>& result, const TStringBuf marker, ui32 expected) {
        if (result->ResultSet.size() == expected) {
            return true;
        }

        SchemeError(TStringBuilder() << "Entries count mismatch at '" << marker << "'"
            << ": expected# " << expected
            << ", actual# " << result->ResultSet.size()
            << ", result# " << result->ToString(*AppData()->TypeRegistry));
        return false;
    }

    static bool IsSucceeded(TNavigate::EStatus status) {
        return status == TNavigate::EStatus::Ok;
    }

    static bool IsSucceeded(TResolve::EStatus status) {
        return status == TResolve::EStatus::OkData;
    }

    static TTableId GetTableId(const TNavigate::TEntry& entry) {
        return entry.TableId;
    }

    static TTableId GetTableId(const TResolve::TEntry& entry) {
        return entry.KeyDescription->TableId;
    }

    template <typename T>
    bool CheckEntrySucceeded(const T& entry, const TStringBuf marker) {
        if (IsSucceeded(entry.Status)) {
            return true;
        }

        SchemeError(TStringBuilder() << "Failed to resolve table at '" << marker << "'"
            << ": tableId# " << GetTableId(entry)
            << ", status# " << entry.Status);
        return false;
    }

    static TNavigate::TEntry MakeNavigateEntry(const TTableId& tableId) {
        TNavigate::TEntry entry;
        entry.RequestType = TNavigate::TEntry::ERequestType::ByTableId;
        entry.TableId = tableId;
        entry.Operation = TNavigate::OpTable;
        entry.ShowPrivatePath = true;
        return entry;
    }

    void AddTableInfo(const TNavigate::TEntry& entry, const TKeyMap& keyMap = {}) {
        Y_DEBUG_ABORT_UNLESS(!TableInfos.contains(entry.TableId));
        TableInfos.emplace(entry.TableId, TTableInfo(entry, keyMap));
    }

    static ui64 GetShardId(const TTableRange& range, const TKeyDesc* keyDesc) {
        Y_ENSURE(range.Point);
        Y_ENSURE(!keyDesc->GetPartitions().empty());

        TVector<TKeyDesc::TPartitionInfo>::const_iterator it = LowerBound(
            keyDesc->GetPartitions().begin(), keyDesc->GetPartitions().end(), true,
            [&](const TKeyDesc::TPartitionInfo& partition, bool) {
                const int compares = CompareBorders<true, false>(
                    partition.Range->EndKeyPrefix.GetCells(), range.From,
                    partition.Range->IsInclusive || partition.Range->IsPoint,
                    range.InclusiveFrom || range.Point, keyDesc->KeyColumnTypes
                );

                return (compares < 0);
            }
        );

        Y_ENSURE(it != keyDesc->GetPartitions().end());
        return it->ShardId;
    }

    void CancelProposal(ui64 exceptShardId = 0) {
        for (const ui64 shardId : Shards) {
            if (shardId == exceptShardId) {
                continue;
            }

            YDB_LOG_DEBUG("[DistEraser] Cancel proposal",
                {"selfId", SelfId()},
                {"txId", TxId},
                {"shard", shardId});

            auto cancel = MakeHolder<TEvDataShard::TEvCancelTransactionProposal>(TxId);
            Send(LeaderPipeCache, new TEvPipeCache::TEvForward(cancel.Release(), shardId, false));
        }
    }

    /// Allocate tx id

    void AllocateTxId() {
        YDB_LOG_DEBUG("[DistEraser] AllocateTxId",
            {"selfId", SelfId()});

        Send(MakeTxProxyID(), new TEvTxUserProxy::TEvAllocateTxId);
        Become(&TThis::StateAllocateTxId);
    }

    STATEFN(StateAllocateTxId) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvTxUserProxy::TEvAllocateTxIdResult, Handle);
        default:
            return StatePrepareBase(ev);
        }
    }

    void Handle(TEvTxUserProxy::TEvAllocateTxIdResult::TPtr& ev) {
        YDB_LOG_DEBUG("[DistEraser] Handle TEvTxUserProxy::TEvAllocateTxIdResult",
            {"selfId", SelfId()});

        TxId = ev->Get()->TxId;
        LeaderPipeCache = ev->Get()->Services.LeaderPipeCache;
        Mon = ev->Get()->TxProxyMon;

        ResolveTables();
    }

    /// Resolve tables

    void ResolveTables() {
        YDB_LOG_DEBUG("[DistEraser] Resolve tables",
            {"selfId", SelfId()},
            {"txId", TxId});

        auto request = MakeHolder<TNavigate>();
        request->DatabaseName = DatabaseName;
        request->ResultSet.emplace_back(MakeNavigateEntry(MainTableId));
        for (const auto& [tableId, _] : Indexes) {
            request->ResultSet.emplace_back(MakeNavigateEntry(tableId));
        }
        for (const auto& index : VectorIndexes) {
            request->ResultSet.emplace_back(MakeNavigateEntry(index.TableId));
        }
        for (const auto& index : FulltextIndexes) {
            request->ResultSet.emplace_back(MakeNavigateEntry(index.TableId));
            if (index.DocsTable) {
                request->ResultSet.emplace_back(MakeNavigateEntry(index.DocsTable->TableId));
            }
            if (index.StatsTable) {
                request->ResultSet.emplace_back(MakeNavigateEntry(index.StatsTable->TableId));
            }
        }

        Send(MakeSchemeCacheID(), new TEvNavigate(request.Release()));
        Become(&TThis::StateResolveTables);
    }

    STATEFN(StateResolveTables) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvTxProxySchemeCache::TEvNavigateKeySetResult, Handle);
        default:
            return StatePrepareBase(ev);
        }
    }

    void Handle(TEvTxProxySchemeCache::TEvNavigateKeySetResult::TPtr& ev) {
        const auto& request = ev->Get()->Request;
        const TStringBuf marker = "ResolveTables";

        YDB_LOG_DEBUG("[DistEraser] Handle TEvTxProxySchemeCache::TEvNavigateKeySetResult",
            {"selfId", SelfId()},
            {"request", (request ? request->ToString(*AppData()->TypeRegistry) : "nullptr")});

        if (!CheckNotEmpty(request, marker)) {
            return;
        }

        if (!CheckEntriesCount(request, marker, 1 /* main */ + Indexes.size() + VectorIndexes.size() + FulltextTableCount())) {
            return;
        }

        // main
        {
            const auto& entry = request->ResultSet.at(0);
            if (!CheckEntrySucceeded(entry, marker)) {
                return;
            }

            if (entry.TableId.PathId != MainTableId.PathId) {
                return SchemeError(TStringBuilder() << "Main table's path id mismatch"
                    << ": expected# " << MainTableId.PathId
                    << ", actual# " << entry.TableId.PathId
                    << ", entry# " << entry.ToString());
            }

            if (entry.TableId.SchemaVersion != MainTableId.SchemaVersion) {
                return SchemeError(TStringBuilder() << "Main table's schema version mismatch"
                    << ": expected# " << MainTableId.SchemaVersion
                    << ", actual# " << entry.TableId.SchemaVersion
                    << ", entry# " << entry.ToString());
            }

            ui32 nIndexes = 0;
            for (const auto& index : entry.Indexes) {
                if (index.GetType() == NKikimrSchemeOp::EIndexTypeGlobalAsync) {
                    continue;
                }

                const auto tableId = TTableId(index.GetPathOwnerId(), index.GetLocalPathId(), index.GetSchemaVersion());
                switch (index.GetState()) {
                case NKikimrSchemeOp::EIndexStateReady:
                case NKikimrSchemeOp::EIndexStateWriteOnly:
                case NKikimrSchemeOp::EIndexStateNotReady:
                    break;
                case NKikimrSchemeOp::EIndexStateInvalid:
                    return SchemeError(TStringBuilder() << "Invalid index state"
                        << ": tableId# " << tableId
                        << ", name# " << index.GetName());
                default:
                    return SchemeError(TStringBuilder() << "Unknown index state"
                        << ": tableId# " << tableId
                        << ", name# " << index.GetName()
                        << ", state# " << static_cast<ui32>(index.GetState()));
                }

                // Keep in sync with TSchemeShard::TTxRunConditionalErase::FillVectorIndexes
                if (index.GetType() == NKikimrSchemeOp::EIndexTypeGlobalVectorKmeansTree
                    && index.GetState() != NKikimrSchemeOp::EIndexStateReady)
                {
                    return SchemeError(TStringBuilder() << "Rejecting unfinished vector index"
                        << ": tableId# " << tableId
                        << ", name# " << index.GetName()
                        << ", state# " << static_cast<ui32>(index.GetState()));
                }

                // Keep in sync with TSchemeShard::TTxRunConditionalErase::FillFulltextIndexes
                if (index.GetType() == NKikimrSchemeOp::EIndexTypeGlobalFulltextCompact
                    || index.GetType() == NKikimrSchemeOp::EIndexTypeGlobalFulltextCompactRelevance
                    || index.GetType() == NKikimrSchemeOp::EIndexTypeGlobalJsonCompact)
                {
                    if (index.GetState() == NKikimrSchemeOp::EIndexStateNotReady) {
                        return SchemeError(TStringBuilder() << "Rejecting NotReady fulltext index"
                            << ": tableId# " << tableId
                            << ", name# " << index.GetName()
                            << ", state# " << static_cast<ui32>(index.GetState()));
                    }
                }

                ++nIndexes;
            }

            if (nIndexes != Indexes.size() + VectorIndexes.size() + FulltextIndexes.size()) {
                return SchemeError(TStringBuilder() << "Indexes count mismatch"
                    << ": expected# " << Indexes.size() + VectorIndexes.size() + FulltextIndexes.size()
                    << ", actual# " << nIndexes
                    << ", entry# " << entry.ToString());
            }

            AddTableInfo(entry);
        }

        // indexes
        THashSet<TTableId> indexesSeen;

        for (ui32 i = 1; i <= Indexes.size() + VectorIndexes.size() + FulltextTableCount(); ++i) {
            const auto& entry = request->ResultSet.at(i);
            if (!CheckEntrySucceeded(entry, marker)) {
                return;
            }

            if (!indexesSeen.insert(entry.TableId).second) {
                return SchemeError(TStringBuilder() << "Duplicate index"
                    << ": tableId# " << entry.TableId
                    << ", path# " << JoinPath(entry.Path));
            }

            if (auto it = Indexes.find(entry.TableId); it != Indexes.end()) {
                AddTableInfo(entry, it->second);
            } else if (auto it = VectorIndexByTableId.find(entry.TableId); it != VectorIndexByTableId.end()) {
                AddTableInfo(entry, VectorIndexes.at(it->second).KeyMap);
            } else if (FulltextTables.contains(entry.TableId)) {
                // Fulltext tables are never erased by key; they are only needed to
                // route precomputed writes to their shards.
                AddTableInfo(entry);
            } else {
                return SchemeError(TStringBuilder() << "Unknown index"
                    << " (probably schema version mismatch)"
                    << ": tableId# " << entry.TableId
                    << ", path# " << JoinPath(entry.Path));
            }
        }

        if (indexesSeen.size() != Indexes.size() + VectorIndexes.size() + FulltextTableCount()) {
            return SchemeError(TStringBuilder() << "Incomplete indexes"
                << ": expected# " << Indexes.size() + VectorIndexes.size() + FulltextTableCount()
                << ", actual# " << indexesSeen.size());
        }

        NSchemeCache::TDomainInfo::TPtr domainInfo;
        for (const auto& entry : request->ResultSet) {
            if (!entry.DomainInfo) {
                return SchemeError(TStringBuilder() << "Empty domain info"
                    << ": entry# " << entry.ToString());
            }

            if (!domainInfo) {
                domainInfo = entry.DomainInfo;
                continue;
            }

            if (domainInfo->DomainKey != entry.DomainInfo->DomainKey) {
                return SchemeError(TStringBuilder() << "Failed locality check"
                    << ": expected# " << domainInfo->DomainKey
                    << ", actual# " << entry.DomainInfo->DomainKey
                    << ", entry# " << entry.ToString());
            }
        }

        Y_ENSURE(TxId);
        SelectedCoordinator = domainInfo->Coordinators.Select(TxId);

        ResolveKeys();
    }

    /// Resolve keys

    void ResolveKeys() {
        YDB_LOG_DEBUG("[DistEraser] Resolve keys",
            {"selfId", SelfId()},
            {"txId", TxId});

        Y_ENSURE(!TableInfos.empty());

        auto request = MakeHolder<TResolve>();
        request->DatabaseName = DatabaseName;

        for (auto& [_, info] : TableInfos) {
            auto& entry = request->ResultSet.emplace_back(info.TakeKeyDesc());
            entry.Access = NACLib::EAccessRights::EraseRow;
            entry.UserData = info.ToUserDataHandle();
        }

        Send(MakeSchemeCacheID(), new TEvResolve(request.Release()));
        Become(&TThis::StateResolveKeys);

        ResolvingKeys = true;
    }

    STATEFN(StateResolveKeys) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvTxProxySchemeCache::TEvResolveKeySetResult, Handle);
        default:
            return StatePrepareBase(ev);
        }
    }

    void Handle(TEvTxProxySchemeCache::TEvResolveKeySetResult::TPtr& ev) {
        ResolvingKeys = false;

        if (Cancelled) {
            return PassAway();
        }

        const auto& request = ev->Get()->Request;
        const TStringBuf marker = "ResolveKeys";

        YDB_LOG_DEBUG("[DistEraser] Handle TEvTxProxySchemeCache::TEvResolveKeySetResult",
            {"selfId", SelfId()},
            {"request", (request ? request->ToString(*AppData()->TypeRegistry) : "nullptr")});

        if (!CheckNotEmpty(request, marker)) {
            return;
        }

        if (!CheckEntriesCount(request, marker, TableInfos.size())) {
            return;
        }

        for (ui32 i = 0; i < request->ResultSet.size(); ++i) {
            auto& entry = request->ResultSet.at(i);
            if (!CheckEntrySucceeded(entry, marker)) {
                return;
            }

            if (entry.KeyDescription->GetPartitions().empty()) {
                return SchemeError(TStringBuilder() << "Empty partitions list"
                    << ": entry# " << entry.ToString(*AppData()->TypeRegistry));
            }

            auto& info = TTableInfo::FromUserDataHandle(entry.UserData);
            info.SetKeyDesc(std::move(entry.KeyDescription));
        }

        if (Request) {
            Handle(Request);
        } else {
            Become(&TThis::StateAwaitRequest);
        }
    }

    /// Process request

    STATEFN(StateAwaitRequest) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvDataShard::TEvEraseRowsRequest, Handle);
            cFunc(TEvents::TEvPoison::EventType, PassAway);
        }
    }

    void Store(TEvDataShard::TEvEraseRowsRequest::TPtr& ev) {
        YDB_LOG_DEBUG("[DistEraser] Store TEvDataShard::TEvEraseRowsRequest",
            {"selfId", SelfId()});
        Request = ev;
    }

    void Handle(TEvDataShard::TEvEraseRowsRequest::TPtr& ev) {
        YDB_LOG_DEBUG("[DistEraser] Handle TEvDataShard::TEvEraseRowsRequest",
            {"selfId", SelfId()});

        Request = ev;

        const auto& record = Request->Get()->Record;

        switch (record.GetConditionCase()) {
        case NKikimrTxDataShard::TEvEraseRowsRequest::kExpiration:
        case NKikimrTxDataShard::TEvEraseRowsRequest::kVectorExpiration:
            break;
        default:
            return BadRequest(TStringBuilder() << "Unknown condition"
                << ": condition# " << static_cast<ui32>(record.GetConditionCase()));
        }

        if (!record.KeyColumnsSize()) {
            return Reply(TEvResponse::OK);
        }
        if (!VectorIndexes.empty() && (!record.HasVectorExpiration() || !record.HasVectorScanBoundary())) {
            return BadRequest("Vector erase requires a scan boundary");
        }

        KeyColumnIdToIdx.clear();
        for (ui32 i = 0; i < record.KeyColumnIdsSize(); ++i) {
            Y_DEBUG_ABORT_UNLESS(!KeyColumnIdToIdx.contains(record.GetKeyColumnIds(i)));
            KeyColumnIdToIdx.emplace(record.GetKeyColumnIds(i), i);
        }

        TVector<ui32> indexColumnIds;
        {
            Y_ENSURE(TableInfos.contains(MainTableId));
            const auto& mainTableInfo = TableInfos.at(MainTableId);

            THashSet<ui32> mainTableKeys;
            for (const auto& [_, id] : mainTableInfo.GetKeyMap()) {
                Y_DEBUG_ABORT_UNLESS(!mainTableKeys.contains(id));
                mainTableKeys.insert(id);
            }

            THashSet<ui32> seen;
            auto addIndexColumn = [&](ui32 id) {
                if (!mainTableKeys.contains(id) && seen.insert(id).second) {
                    indexColumnIds.push_back(id);
                }
            };

            for (const auto& id : record.GetKeyColumnIds()) {
                addIndexColumn(id);
            }

            // Vector index columns are needed both to check that the row has not
            // changed since the scan and to resolve the row into posting clusters.
            for (const auto& index : VectorIndexes) {
                addIndexColumn(index.EmbeddingColumnId);
                for (const ui32 id : index.PrefixColumnIds) {
                    addIndexColumn(id);
                }
            }

            for (const ui32 id : indexColumnIds) {
                if (!KeyColumnIdToIdx.contains(id)) {
                    return BadRequest(TStringBuilder() << "Index column is absent"
                        << ": columnId# " << id);
                }
            }
        }

        Keys.clear();
        VectorResolveStates.assign(VectorIndexes.size(), TVectorResolveState());
        for (size_t i = 0; i < VectorIndexes.size(); ++i) {
            VectorResolveStates[i].Index = i;
        }

        TVector<TString> indexColumnValues(Reserve(record.KeyColumnsSize()));
        for (ui32 i = 0; i < record.KeyColumnsSize(); ++i) {
            const auto& serializedKey = record.GetKeyColumns(i);

            TSerializedCellVec keyCells;
            if (!TSerializedCellVec::TryParse(serializedKey, keyCells)) {
                return BadRequest(TStringBuilder() << "Cannot parse key"
                    << ": serialized# " << serializedKey);
            }

            for (const auto& [tableId, info] : TableInfos) {
                if (VectorIndexByTableId.contains(tableId)
                    || FulltextTables.contains(tableId))
                {
                    continue;
                }

                TVector<TCell> cells(Reserve(info.GetKeyMap().size()));
                for (const auto& [_, id] : info.GetKeyMap()) {
                    if (!KeyColumnIdToIdx.contains(id)) {
                        return BadRequest(TStringBuilder() << "Key column is absent"
                            << ": tableId# " << tableId
                            << ", columnId# " << id);
                    }

                    cells.push_back(keyCells.GetCells()[KeyColumnIdToIdx.at(id)]);
                }

                const ui64 shardId = GetShardId(TTableRange(cells), info.GetKeyDesc());

                auto it = Keys[tableId].find(shardId);
                if (it == Keys[tableId].end()) {
                    it = Keys[tableId].emplace(shardId, TShardKeys()).first;
                }

                it->second.Add(TSerializedCellVec::Serialize(cells), i);
            }

            for (auto& state : VectorResolveStates) {
                const auto& index = VectorIndexes[state.Index];

                TVector<TCell> mainCells(Reserve(index.KeyMap.size()));
                for (const auto& [_, id] : index.KeyMap) {
                    if (!KeyColumnIdToIdx.contains(id)) {
                        return BadRequest(TStringBuilder() << "Key column is absent"
                            << ": tableId# " << index.TableId
                            << ", columnId# " << id);
                    }

                    mainCells.push_back(keyCells.GetCells()[KeyColumnIdToIdx.at(id)]);
                }
                state.MainKeys.emplace_back(mainCells);

                const TCell& embedding = keyCells.GetCells()[KeyColumnIdToIdx.at(index.EmbeddingColumnId)];
                if (embedding.IsNull() || !embedding.Size()) {
                    state.Vectors.emplace_back();
                    if (!embedding.IsNull()) {
                        state.EmptyStringRows.push_back(i);
                    }
                } else {
                    state.Vectors.emplace_back(embedding.Data(), embedding.Size());
                }

                if (!index.PrefixColumnIds.empty()) {
                    TVector<TCell> prefixCells(Reserve(index.PrefixColumnIds.size()));
                    for (const ui32 id : index.PrefixColumnIds) {
                        prefixCells.push_back(keyCells.GetCells()[KeyColumnIdToIdx.at(id)]);
                    }
                    state.Prefixes.emplace_back(prefixCells);
                }
            }

            TVector<TCell> indexCells(Reserve(indexColumnIds.size()));
            for (const ui32 id : indexColumnIds) {
                indexCells.push_back(keyCells.GetCells()[KeyColumnIdToIdx.at(id)]);
            }
            indexColumnValues.push_back(TSerializedCellVec::Serialize(indexCells));
        }

        Y_ENSURE(Keys.contains(MainTableId));
        if (Keys.at(MainTableId).size() > 1) {
            return ExecError(TStringBuilder() << "Too many main table's shards"
                << ": tableId# " << MainTableId
                << ", expected# " << 1
                << ", actual# " << Keys.at(MainTableId).size());
        }

        IndexColumnIds = std::move(indexColumnIds);
        IndexColumnValues = std::move(indexColumnValues);

        if (VectorResolveStates.empty()) {
            return StartProposal();
        }

        return StartVectorResolve();
    }

    bool GetKeyColumnCell(ui32 columnId, const TSerializedCellVec& keyCells, TCell& cell) const {
        auto it = KeyColumnIdToIdx.find(columnId);
        if (it == KeyColumnIdToIdx.end() || it->second >= keyCells.GetCells().size()) {
            return false;
        }

        cell = keyCells.GetCells()[it->second];
        return true;
    }

    static bool MakeDocIdCell(ui32 typeId, const TCell& cell, ui64& docId, TCell& docIdCell) {
        if (cell.IsNull()) {
            return false;
        }

        switch (typeId) {
        case NScheme::NTypeIds::Uint64:
            docId = cell.AsValue<ui64>();
            docIdCell = TCell::Make(docId);
            return true;
        case NScheme::NTypeIds::Int64: {
            const i64 value = cell.AsValue<i64>();
            docId = static_cast<ui64>(value);
            docIdCell = TCell::Make(value);
            return true;
        }
        case NScheme::NTypeIds::Uint32:
            docId = cell.AsValue<ui32>();
            docIdCell = TCell::Make(static_cast<ui32>(docId));
            return true;
        case NScheme::NTypeIds::Int32: {
            const i32 value = cell.AsValue<i32>();
            docId = static_cast<ui64>(value);
            docIdCell = TCell::Make(value);
            return true;
        }
        default:
            return false;
        }
    }

    // Builds one write transaction per affected table shard. Each expired document
    // contributes a negative delta segment per token, so postings are deleted
    // without touching existing segments. Relevance indexes also erase the docs
    // row and decrement the stats counters. Every write is confirmed by the main
    // table transaction through RowIndex.
    bool BuildFulltextTxs(const NKikimrTxDataShard::TEvEraseRowsRequest& record, ui64 mainShardId,
            THashMap<ui64, NKikimrTxDataShard::TDistributedEraseTransaction>& txs,
            THashSet<ui64>& shards)
    {
        struct TTargetTable {
            TTableId TableId;
            TVector<ui32> KeyColumnIds;
            TVector<ui32> ValueColumnIds;
        };

        THashMap<ui64, TTableId> shardToTable;

        auto getTx = [&](const TTargetTable& table, ui64 shardId,
                NKikimrTxDataShard::TDistributedEraseTransaction*& result) -> bool
        {
            if (shardId == mainShardId) {
                ExecError(TStringBuilder() << "Fulltext table is co-located with the main table"
                    << ": tableId# " << table.TableId
                    << ", shard# " << shardId);
                return false;
            }

            if (auto it = shardToTable.find(shardId); it != shardToTable.end()) {
                if (it->second != table.TableId) {
                    ExecError(TStringBuilder() << "Multiple tables on the same shard"
                        << ": shard# " << shardId);
                    return false;
                }

                result = &txs.at(shardId);
                return true;
            }

            auto& tx = txs[shardId];
            if (tx.HasEraseRowsRequest() || tx.WritesSize()) {
                ExecError(TStringBuilder() << "Table shares a shard with another table"
                    << ": shard# " << shardId);
                return false;
            }

            shardToTable.emplace(shardId, table.TableId);

            auto& request = *tx.MutableEraseRowsRequest();
            request.SetTableId(table.TableId.PathId.LocalPathId);
            request.SetSchemaVersion(table.TableId.SchemaVersion);
            for (const ui32 columnId : table.KeyColumnIds) {
                request.AddKeyColumnIds(columnId);
            }
            for (const ui32 columnId : table.ValueColumnIds) {
                tx.AddWriteColumnIds(columnId);
            }
            tx.AddDependencies()->SetShardId(mainShardId);

            result = &tx;
            shards.insert(shardId);
            return true;
        };

        for (size_t indexPos = 0; indexPos < FulltextIndexes.size(); ++indexPos) {
            const auto& index = FulltextIndexes[indexPos];
            const auto* postingInfo = TableInfos.FindPtr(index.TableId);
            if (!postingInfo || !postingInfo->GetKeyDesc()) {
                ExecError(TStringBuilder() << "Fulltext index is not resolved"
                    << ": tableId# " << index.TableId);
                return false;
            }

            const TTargetTable postingTable{
                index.TableId, index.KeyColumnIds, {index.AddedColumnId, index.SegmentColumnId}};

            const TTableInfo* docsInfo = nullptr;
            if (index.DocsTable) {
                docsInfo = TableInfos.FindPtr(index.DocsTable->TableId);
                if (!docsInfo || !docsInfo->GetKeyDesc()) {
                    ExecError(TStringBuilder() << "Fulltext docs table is not resolved"
                        << ": tableId# " << index.DocsTable->TableId);
                    return false;
                }
            }

            const TTableInfo* statsInfo = nullptr;
            if (index.StatsTable) {
                statsInfo = TableInfos.FindPtr(index.StatsTable->TableId);
                if (!statsInfo || !statsInfo->GetKeyDesc()) {
                    ExecError(TStringBuilder() << "Fulltext stats table is not resolved"
                        << ": tableId# " << index.StatsTable->TableId);
                    return false;
                }
            }

            const ui64 gen = indexPos < FulltextGens.size() ? FulltextGens[indexPos] : 0;
            if (!gen) {
                ExecError(TStringBuilder() << "Fulltext generation is not allocated"
                    << ": tableId# " << index.TableId);
                return false;
            }

            struct TTokenGroup {
                THashMap<ui64, std::pair<ui32, ui32>> Docs; // doc id -> (freq, row index)
            };
            THashMap<TString, TTokenGroup> tokenGroups;

            for (ui32 i = 0; i < record.KeyColumnsSize(); ++i) {
                TSerializedCellVec keyCells;
                if (!TSerializedCellVec::TryParse(record.GetKeyColumns(i), keyCells)) {
                    ExecError(TStringBuilder() << "Cannot parse key"
                        << ": serialized# " << record.GetKeyColumns(i));
                    return false;
                }

                TCell textCell;
                if (!GetKeyColumnCell(index.TextColumnId, keyCells, textCell)) {
                    ExecError(TStringBuilder() << "Fulltext text column is absent"
                        << ": tableId# " << index.TableId
                        << ", columnId# " << index.TextColumnId);
                    return false;
                }

                TCell docIdCell;
                ui64 docId = 0;
                TCell docIdValue;
                if (!GetKeyColumnCell(index.DocIdColumnId, keyCells, docIdValue)
                    || !MakeDocIdCell(index.DocIdTypeId, docIdValue, docId, docIdCell))
                {
                    ExecError(TStringBuilder() << "Cannot read fulltext doc id"
                        << ": tableId# " << index.TableId
                        << ", columnId# " << index.DocIdColumnId);
                    return false;
                }

                TVector<TCell> prefixCells(Reserve(index.PrefixColumnIds.size()));
                for (const ui32 columnId : index.PrefixColumnIds) {
                    TCell cell;
                    if (!GetKeyColumnCell(columnId, keyCells, cell)) {
                        ExecError(TStringBuilder() << "Fulltext prefix column is absent"
                            << ": tableId# " << index.TableId
                            << ", columnId# " << columnId);
                        return false;
                    }
                    prefixCells.push_back(cell);
                }

                TVector<TString> tokens;
                if (!textCell.IsNull()) {
                    const TStringBuf text(textCell.Data(), textCell.Size());
                    switch (index.TextTypeId) {
                    case NScheme::NTypeIds::Json: {
                        TString error;
                        tokens = NJsonIndex::TokenizeJson(text, error);
                        if (!error.empty()) {
                            ExecError(TStringBuilder() << "Cannot tokenize JSON"
                                << ": tableId# " << index.TableId
                                << ", error# " << error);
                            return false;
                        }
                        break;
                    }
                    case NScheme::NTypeIds::JsonDocument:
                        tokens = NJsonIndex::TokenizeBinaryJson(text);
                        break;
                    default:
                        if (index.Settings.columns().empty()) {
                            ExecError(TStringBuilder() << "Fulltext index has no columns"
                                << ": tableId# " << index.TableId);
                            return false;
                        }
                        tokens = NFulltext::Analyze(text, index.Settings.columns().at(0).analyzers());
                        break;
                    }
                }

                // Match the compact index writer: the document length counts all
                // analyzed tokens, including the empty KEYWORD token.
                const ui32 docTokens = tokens.size();

                THashMap<TString, ui32> tokenFreqs;
                for (const auto& token : tokens) {
                    ++tokenFreqs[token];
                }

                for (const auto& [token, freq] : tokenFreqs) {
                    TVector<TCell> groupKeyCells(Reserve(prefixCells.size() + 1));
                    for (const auto& cell : prefixCells) {
                        groupKeyCells.push_back(cell);
                    }
                    groupKeyCells.push_back(TCell(token.data(), token.size()));

                    auto& group = tokenGroups[TSerializedCellVec::Serialize(groupKeyCells)];
                    group.Docs[docId] = {freq, i};
                }

                if (index.DocsTable) {
                    TVector<TCell> key(Reserve(1));
                    key.push_back(docIdCell);

                    const ui64 shardId = GetShardId(TTableRange(key), docsInfo->GetKeyDesc());

                    NKikimrTxDataShard::TDistributedEraseTransaction* tx = nullptr;
                    if (!getTx({index.DocsTable->TableId, index.DocsTable->KeyColumnIds, {}}, shardId, tx)) {
                        return false;
                    }

                    auto& row = *tx->AddWrites();
                    row.SetRowIndex(i);
                    row.SetOperation(NKikimrTxDataShard::TDistributedWriteRow::ROW_OP_ERASE);
                    row.SetKeyColumns(TSerializedCellVec::Serialize(key));
                }

                if (index.StatsTable) {
                    TVector<TCell> key(Reserve(Max<size_t>(prefixCells.size(), 1)));
                    if (prefixCells.empty()) {
                        key.push_back(TCell::Make(ui32(0))); // __ydb_id
                    } else {
                        for (const auto& cell : prefixCells) {
                            key.push_back(cell);
                        }
                    }

                    const ui64 shardId = GetShardId(TTableRange(key), statsInfo->GetKeyDesc());

                    NKikimrTxDataShard::TDistributedEraseTransaction* tx = nullptr;
                    if (!getTx({index.StatsTable->TableId, index.StatsTable->KeyColumnIds,
                            index.StatsTable->ValueColumnIds}, shardId, tx))
                    {
                        return false;
                    }

                    auto& row = *tx->AddWrites();
                    row.SetRowIndex(i);
                    row.SetOperation(NKikimrTxDataShard::TDistributedWriteRow::ROW_OP_UPSERT_INCREMENT);
                    row.SetKeyColumns(TSerializedCellVec::Serialize(key));

                    TVector<TCell> value(Reserve(2));
                    value.push_back(TCell::Make(ui64(0) - 1)); // doc count
                    value.push_back(TCell::Make(ui64(0) - docTokens)); // total length
                    row.SetValueColumns(TSerializedCellVec::Serialize(value));
                }
            }

            // One segment per (prefix, token) and generation. max_id is set to
            // Max<docid>: it is only an upper bound, so the key does not depend
            // on the document set and stays valid when unconfirmed documents are
            // filtered out on execution.
            const bool signedDocId = IsSignedDocIdType(index.DocIdTypeId);

            for (auto& [groupKey, group] : tokenGroups) {
                TSerializedCellVec groupCells;
                if (!TSerializedCellVec::TryParse(groupKey, groupCells)) {
                    ExecError(TStringBuilder() << "Cannot parse fulltext segment key"
                        << ": tableId# " << index.TableId);
                    return false;
                }

                TVector<std::pair<ui64, std::pair<ui32, ui32>>> docs(Reserve(group.Docs.size()));
                for (const auto& [docId, info] : group.Docs) {
                    docs.emplace_back(docId, info);
                }
                std::sort(docs.begin(), docs.end(), [signedDocId](const auto& a, const auto& b) {
                    return signedDocId
                        ? static_cast<i64>(a.first) < static_cast<i64>(b.first)
                        : a.first < b.first;
                });

                NFulltext::TDeltaWriter delta;
                delta.Reset(index.WithFreq, signedDocId);

                TVector<ui32> rowIndexes(Reserve(docs.size()));
                for (const auto& [docId, info] : docs) {
                    delta.Add(docId, info.first);
                    rowIndexes.push_back(info.second);
                }

                TCell maxIdCell;
                if (!MakeMaxDocIdCell(index.DocIdTypeId, maxIdCell)) {
                    ExecError(TStringBuilder() << "Unsupported fulltext doc id type"
                        << ": tableId# " << index.TableId
                        << ", typeId# " << index.DocIdTypeId);
                    return false;
                }

                TVector<TCell> key(Reserve(groupCells.GetCells().size() + 2));
                for (const auto& cell : groupCells.GetCells()) {
                    key.push_back(cell);
                }
                key.push_back(TCell::Make(static_cast<NTableIndex::NFulltext::TGen>(gen)));
                key.push_back(maxIdCell);

                const ui64 shardId = GetShardId(TTableRange(key), postingInfo->GetKeyDesc());

                NKikimrTxDataShard::TDistributedEraseTransaction* tx = nullptr;
                if (!getTx(postingTable, shardId, tx)) {
                    return false;
                }

                auto& row = *tx->AddWrites();
                row.SetOperation(NKikimrTxDataShard::TDistributedWriteRow::ROW_OP_UPSERT_SEGMENT);
                row.SetKeyColumns(TSerializedCellVec::Serialize(key));

                TVector<TCell> value(Reserve(2));
                value.push_back(TCell::Make(false));
                value.push_back(TCell(reinterpret_cast<const char*>(delta.GetBuf().data()), delta.GetBuf().size()));
                row.SetValueColumns(TSerializedCellVec::Serialize(value));

                for (const ui32 rowIndex : rowIndexes) {
                    row.AddRowIndexes(rowIndex);
                }
            }
        }

        return true;
    }

    // Segments are written with generations allocated from the per-index
    // __ydb_gen_sequence, so they must be requested asynchronously before the
    // transactions are proposed.
    void StartProposal() {
        GenRequestsPending = 0;

        for (size_t i = 0; i < FulltextIndexes.size(); ++i) {
            const auto& index = FulltextIndexes[i];
            if (index.GenSequencePath.empty()) {
                continue;
            }

            ++GenRequestsPending;
            Send(NSequenceProxy::MakeSequenceProxyServiceID(),
                new NSequenceProxy::TEvSequenceProxy::TEvNextVal(DatabaseName, index.GenSequencePath),
                0, i);
        }

        if (!GenRequestsPending) {
            ProposeKeys();
            return;
        }

        Become(&TThis::StateAllocateGens);
    }

    STATEFN(StateAllocateGens) {
        switch (ev->GetTypeRewrite()) {
            hFunc(NSequenceProxy::TEvSequenceProxy::TEvNextValResult, HandleGenAllocated);
            cFunc(TEvents::TEvPoison::EventType, PassAway);
        }
    }

    void HandleGenAllocated(NSequenceProxy::TEvSequenceProxy::TEvNextValResult::TPtr& ev) {
        if (Cancelled) {
            return;
        }

        const size_t indexPos = static_cast<size_t>(ev->Cookie);
        if (indexPos >= FulltextIndexes.size() || !GenRequestsPending) {
            return;
        }

        if (ev->Get()->Status != Ydb::StatusIds::SUCCESS) {
            return ExecError(TStringBuilder() << "Cannot allocate fulltext generation"
                << ": tableId# " << FulltextIndexes[indexPos].TableId
                << ", issues# " << ev->Get()->Issues.ToOneLineString());
        }

        FulltextGens[indexPos] = static_cast<ui64>(ev->Get()->Value);
        if (--GenRequestsPending) {
            return;
        }

        ProposeKeys();
    }

    void ProposeKeys() {
        const auto& record = Request->Get()->Record;

        const ui64 mainShardId = Keys.at(MainTableId).begin()->first;

        THashMap<ui64, NKikimrTxDataShard::TDistributedEraseTransaction> fulltextTxs;
        THashSet<ui64> fulltextShards;
        if (!BuildFulltextTxs(record, mainShardId, fulltextTxs, fulltextShards)) {
            return;
        }

        THashSet<ui64> dependents;
        for (const auto& [tableId, shards] : Keys) {
            if (tableId == MainTableId) {
                continue;
            }

            for (const auto& [shardId, _] : shards) {
                dependents.insert(shardId);
            }
        }
        for (const ui64 shardId : fulltextShards) {
            dependents.insert(shardId);
        }
        dependents.erase(mainShardId);

        THashMap<ui64, NKikimrTxDataShard::TDistributedEraseTransaction> txs;

        for (auto& [tableId, data] : Keys) {
            Y_ENSURE(TableInfos.contains(tableId));
            const auto& keyMap = TableInfos.at(tableId).GetKeyMap();
            const auto vectorIt = VectorIndexByTableId.find(tableId);

            for (auto& kv : data) {
                const ui64 shardId = kv.first;
                auto& shardKeys = kv.second;
                auto& tx = txs[shardId];

                if (tx.HasEraseRowsRequest()) {
                    return ExecError(TStringBuilder() << "Multiple erase tables on the same shard"
                        << ": shard# " << shardId);
                }

                auto& request = *tx.MutableEraseRowsRequest();
                request.SetTableId(tableId.PathId.LocalPathId);
                request.SetSchemaVersion(tableId.SchemaVersion);

                if (vectorIt != VectorIndexByTableId.end()) {
                    request.AddKeyColumnIds(VectorIndexes.at(vectorIt->second).ParentColumnId);
                }

                for (const auto& [id, _] : keyMap) {
                    request.AddKeyColumnIds(id);
                }

                Y_ENSURE(shardKeys.GetKeys().size() == shardKeys.GetPresentRows().Count(), "Rows count mismatch"
                    << ": expected# " << shardKeys.GetKeys().size()
                    << ", actual# " << shardKeys.GetPresentRows().Count());

                for (TString& key : shardKeys.GetKeys()) {
                    request.AddKeyColumns(std::move(key));
                }
                for (auto& group : shardKeys.GetVectorPostingKeys()) {
                    *tx.AddVectorPostingKeys() = std::move(group);
                }

                switch (record.GetConditionCase()) {
                case NKikimrTxDataShard::TEvEraseRowsRequest::kExpiration:
                    request.MutableExpiration()->CopyFrom(record.GetExpiration());
                    break;
                case NKikimrTxDataShard::TEvEraseRowsRequest::kVectorExpiration:
                    request.MutableVectorExpiration()->CopyFrom(record.GetVectorExpiration());
                    if (tableId == MainTableId) {
                        request.MutableVectorScanBoundary()->CopyFrom(record.GetVectorScanBoundary());
                    }
                    break;
                default:
                    Y_ENSURE(false, "Unknown condition: " << static_cast<ui32>(record.GetConditionCase()));
                }

                if (tableId == MainTableId) {
                    for (const ui64 dependentShardId : dependents) {
                        tx.AddDependents()->SetShardId(dependentShardId);
                    }

                    for (const auto& id : IndexColumnIds) {
                        tx.AddIndexColumnIds(id);
                    }

                    for (auto& value : IndexColumnValues) {
                        tx.AddIndexColumns(std::move(value));
                    }
                } else {
                    auto& dependency = *tx.AddDependencies();
                    dependency.SetShardId(mainShardId);
                    if (!tx.VectorPostingKeysSize()) {
                        dependency.SetPresentRows(SerializeBitMap(shardKeys.GetPresentRows()));
                    }
                }
            }
        }

        for (auto& [shardId, fulltextTx] : fulltextTxs) {
            auto [it, inserted] = txs.emplace(shardId, std::move(fulltextTx));
            if (!inserted) {
                return ExecError(TStringBuilder() << "Multiple transactions on the same shard"
                    << ": shard# " << shardId);
            }
        }

        // Check every participant before sending anything: an oversized tx must
        // not leave already proposed transactions on other shards.
        for (const auto& [shardId, tx] : txs) {
            const ui64 txBytes = tx.ByteSizeLong();
            if (txBytes > MaxDistributedEraseTxBytes) {
                return Reply(TEvResponse::BATCH_TOO_LARGE, TStringBuilder() << "Distributed erase transaction is too big"
                    << ": shard# " << shardId
                    << ", size# " << txBytes
                    << ", limit# " << MaxDistributedEraseTxBytes);
            }
        }

        for (auto& [shardId, tx] : txs) {
            YDB_LOG_DEBUG("[DistEraser] Propose tx",
                {"selfId", SelfId()},
                {"txId", TxId},
                {"shard", shardId},
                {"keys", tx.GetEraseRowsRequest().KeyColumnsSize()},
                {"writes", tx.WritesSize()},
                {"dependents", tx.DependentsSize()},
                {"dependencies", tx.DependenciesSize()});

            auto propose = MakeHolder<TEvDataShard::TEvProposeTransaction>(
                NKikimrTxDataShard::TX_KIND_DISTRIBUTED_ERASE, SelfId(), TxId, tx.SerializeAsString()
            );

            Send(LeaderPipeCache, new TEvPipeCache::TEvForward(propose.Release(), shardId, true));

            Y_DEBUG_ABORT_UNLESS(!Shards.contains(shardId));
            Shards.insert(shardId);

            Y_DEBUG_ABORT_UNLESS(!PendingPrepare.contains(shardId));
            PendingPrepare.insert(shardId);
        }

        Become(&TThis::StatePropose);
    }

    void StartVectorResolve() {
        VectorResolvesRemaining = 0;

        for (const auto& index : VectorIndexes) {
            const auto& info = TableInfos.at(index.TableId);
            if (info.GetKeyMap().size() + 1 != info.GetKeyDesc()->KeyColumnTypes.size()) {
                return ExecError(TStringBuilder() << "Unexpected vector index key layout"
                    << ": tableId# " << index.TableId
                    << ", mappedKeys# " << info.GetKeyMap().size()
                    << ", keyColumns# " << info.GetKeyDesc()->KeyColumnTypes.size());
            }
        }

        for (auto& state : VectorResolveStates) {
            const auto& index = VectorIndexes[state.Index];

            bool hasVectors = false;
            for (const auto& vector : state.Vectors) {
                if (!vector.empty()) {
                    hasVectors = true;
                    break;
                }
            }

            state.Clusters.resize(state.MainKeys.size());
            if (!hasVectors && index.PrefixColumnNames.empty() && state.EmptyStringRows.empty()) {
                continue;
            }

            NBuildIndex::TVectorResolveSettings settings;
            settings.DatabaseName = DatabaseName;
            settings.LevelTablePath = index.LevelTablePath;
            settings.PrefixTablePath = index.PrefixTablePath;
            settings.PrefixColumns = index.PrefixColumnNames;
            settings.IndexSettings = index.Settings;
            settings.OverlapClusters = index.OverlapClusters;
            settings.OverlapRatio = index.OverlapRatio;
            settings.CheckPostingKeys = true;
            settings.MinimumPrefixSnapshot = Request->Get()->VectorPostingReadFloor;

            state.ResolverId = RegisterWithSameMailbox(NBuildIndex::CreateVectorResolveActor(settings));
            state.RequestId = NextVectorResolveRequestId++;

            auto request = MakeHolder<NBuildIndex::TEvVectorResolveRequest>();
            request->RequestId = state.RequestId;
            request->Vectors = state.Vectors;
            request->Prefixes = state.Prefixes;
            request->NoNewPrefixes = true;

            YDB_LOG_DEBUG("[DistEraser] Resolve vector index",
                {"selfId", SelfId()},
                {"tableId", index.TableId.PathId.LocalPathId},
                {"rows", state.Vectors.size()});

            state.InFlight = true;
            ++VectorResolvesRemaining;
            Send(state.ResolverId, request.Release());
        }

        if (!VectorResolvesRemaining) {
            BuildVectorKeys();
            return StartProposal();
        }

        Become(&TThis::StateResolveVectors);
    }

    void HandleVectorResolve(NBuildIndex::TEvVectorResolveResponse::TPtr& ev) {
        if (Cancelled) {
            return;
        }

        auto* msg = ev->Get();

        TVectorResolveState* state = nullptr;
        for (auto& candidate : VectorResolveStates) {
            if (candidate.InFlight && candidate.RequestId == msg->RequestId) {
                state = &candidate;
                break;
            }
        }

        if (!state) {
            return;
        }

        state->InFlight = false;
        if (!msg->Success) {
            return ExecError(TStringBuilder() << "Cannot resolve vector index rows"
                << ": index# " << VectorIndexes[state->Index].TableId
                << ", issues# " << msg->Issues.ToString());
        }

        if (msg->Clusters.size() != state->MainKeys.size() || msg->NeedsPostingLookup.size() != state->MainKeys.size()) {
            return ExecError(TStringBuilder() << "Vector index rows count mismatch"
                << ": index# " << VectorIndexes[state->Index].TableId
                << ", expected# " << state->MainKeys.size()
                << ", actual# " << msg->Clusters.size());
        }

        state->Clusters = std::move(msg->Clusters);
        for (ui32 row : state->EmptyStringRows) {
            if (state->Clusters[row].empty()) {
                msg->NeedsPostingLookup[row] = true;
            }
        }

        TPostingLookupRows lookupRows;
        for (ui32 row = 0; row < msg->NeedsPostingLookup.size(); ++row) {
            if (msg->NeedsPostingLookup[row]) {
                lookupRows.emplace_back(state->MainKeys[row], row);
            }
        }
        if (!lookupRows.empty()) {
            return LookupVectorPostings(*state, std::move(lookupRows));
        }
        FinishVectorResolve();
    }

    void LookupVectorPostings(TVectorResolveState& state, TPostingLookupRows lookupRows) {
        const auto& index = VectorIndexes[state.Index];
        if (index.PostingTablePath.empty() || index.PostingKeyColumns.size() != index.KeyMap.size() + 1) {
            return SchemeError(TStringBuilder() << "Missing vector posting table description: " << index.TableId);
        }
        if (!PostingReader) {
            PostingReader = RegisterWithSameMailbox(NBuildIndex::CreateTableRangeReader(NBuildIndex::VectorTtlReadRetryLimit));
        }

        auto request = MakeHolder<NBuildIndex::TEvReadTableRangeRequest>();
        request->RequestId = state.RequestId;
        request->DatabaseName = DatabaseName;
        request->TablePath = index.PostingTablePath;
        request->Columns = index.PostingKeyColumns;
        request->FromKey = TSerializedCellVec(TVector<TCell>(index.PostingKeyColumns.size()));
        request->MinimumSnapshot = Request->Get()->VectorPostingReadFloor;
        const auto& postingTypes = TableInfos.at(index.TableId).GetKeyDesc()->KeyColumnTypes;
        auto compare = [types = TVector<NScheme::TTypeInfo>(postingTypes.begin() + 1, postingTypes.end())](
            TConstArrayRef<TCell> lhs, TConstArrayRef<TCell> rhs)
        {
            return CompareTypedCellVectors(lhs.data(), rhs.data(), types.data(), types.size());
        };
        std::sort(lookupRows.begin(), lookupRows.end(), [&](const auto& lhs, const auto& rhs) {
            return compare(lhs.first.GetCells(), rhs.first.GetCells()) < 0;
        });

        // The posting PK begins with the cluster id. Match by its suffix, and
        // keep only the row number and cluster id instead of buffering the table.
        request->ProjectRow = [rows = std::move(lookupRows), compare = std::move(compare)](
            TConstArrayRef<TCell> cells, TOwnedCellVecBatch& result)
        {
            const auto key = cells.Slice(1);
            const auto it = std::lower_bound(rows.begin(), rows.end(), key, [&](const auto& row, TConstArrayRef<TCell> value) {
                return compare(row.first.GetCells(), value) < 0;
            });
            if (it != rows.end() && compare(it->first.GetCells(), key) == 0) {
                const TCell matched[] = {TCell::Make(it->second), cells.front()};
                result.Append(matched);
            }
        };
        state.LookingUpPostings = true;
        Send(PostingReader, request.Release());
    }

    void HandleVectorPostings(NBuildIndex::TEvReadTableRangeResponse::TPtr& ev) {
        if (Cancelled) {
            return;
        }
        const auto& response = *ev->Get();
        for (auto& state : VectorResolveStates) {
            if (!state.LookingUpPostings || response.RequestId != state.RequestId) {
                continue;
            }
            if (!response.Success || response.PathId != VectorIndexes[state.Index].TableId.PathId) {
                return SchemeError(TStringBuilder() << "Cannot read vector postings for " << VectorIndexes[state.Index].TableId
                    << ": " << response.Issues.ToString());
            }
            for (const auto& batch : response.ProjectedBatches) {
                for (const auto& cells : batch) {
                    state.Clusters.at(cells[0].AsValue<ui32>()).push_back(cells[1].AsValue<ui64>());
                }
            }
            state.LookingUpPostings = false;
            return FinishVectorResolve();
        }
    }

    void FinishVectorResolve() {
        if (--VectorResolvesRemaining) {
            return;
        }

        BuildVectorKeys();
        return StartProposal();
    }

    void BuildVectorKeys() {
        for (const auto& state : VectorResolveStates) {
            const auto& index = VectorIndexes[state.Index];
            const auto& info = TableInfos.at(index.TableId);

            Y_ENSURE(state.Clusters.size() == state.MainKeys.size());

            for (size_t row = 0; row < state.Clusters.size(); ++row) {
                const auto& mainKey = state.MainKeys[row];
                TVector<TCell> cells(1);
                cells.insert(cells.end(), mainKey.GetCells().begin(), mainKey.GetCells().end());
                for (const auto cluster : state.Clusters[row]) {
                    cells.front() = TCell::Make(cluster);

                    const ui64 shardId = GetShardId(TTableRange(cells), info.GetKeyDesc());

                    auto it = Keys[index.TableId].find(shardId);
                    if (it == Keys[index.TableId].end()) {
                        it = Keys[index.TableId].emplace(shardId, TShardKeys()).first;
                    }

                    it->second.AddVectorPosting(cluster, static_cast<ui32>(row), mainKey.GetBuffer());
                }
            }
        }
    }

    /// Propose

    STATEFN(StatePropose) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvDataShard::TEvProposeTransactionResult, HandlePropose);
            hFunc(TEvPipeCache::TEvDeliveryProblem, HandlePropose);
        default:
            return StateExecuteBase(ev);
        }
    }

    void HandlePropose(TEvDataShard::TEvProposeTransactionResult::TPtr& ev) {
        const auto* msg = ev->Get();

        const ui64 shardId = msg->GetOrigin();
        if (!PendingPrepare.contains(shardId)) {
            return;
        }

        const auto status = msg->GetStatus();
        YDB_LOG_DEBUG("[DistEraser] HandlePropose TEvDataShard::TEvProposeTransactionResult",
            {"selfId", SelfId()},
            {"txId", TxId},
            {"shard", shardId},
            {"status", static_cast<ui32>(status)});

        auto error = [&](TEvResponse::EStatus code, const TStringBuf header) {
            return Reply(code, TStringBuilder() << header
                << ": reason# " << msg->GetError()
                << ", txId# " << TxId
                << ", shard# " << shardId);
        };

        switch (status) {
            case NKikimrTxDataShard::TEvProposeTransactionResult::PREPARED: {
                Mon->TxResultPrepared->Inc();

                const auto& record = msg->Record;

                AggrMinStep = Max(AggrMinStep, record.GetMinStep());
                AggrMaxStep = Min(AggrMaxStep, record.GetMaxStep());

                const auto& domainCoordinators = record.GetDomainCoordinators();
                const auto privateCoordinators = TVector<ui64>(domainCoordinators.begin(), domainCoordinators.end());
                const ui64 privateCoordinator = TCoordinators(privateCoordinators).Select(TxId);

                if (!SelectedCoordinator) {
                    SelectedCoordinator = privateCoordinator;
                }

                if (!SelectedCoordinator || SelectedCoordinator != privateCoordinator) {
                    CancelProposal();
                    Mon->TxResultAborted->Inc();
                    return CoordinatorUnknown(TStringBuilder() << "Unable to choose coordinator"
                        << ": txId# " << TxId
                        << ", shard# " << shardId
                        << ", selectCoordinator# " << SelectedCoordinator
                        << ", privateCoordinator# " << privateCoordinator);
                }

                PendingPrepare.erase(shardId);
                if (PendingPrepare) {
                    return;
                }

                return RegisterPlan();
            }
            case NKikimrTxDataShard::TEvProposeTransactionResult::COMPLETE:
                CancelProposal();
                Mon->TxResultComplete->Inc();
                return ExecError(TStringBuilder() << "Unexpected COMPLETE result"
                    << ": txId# " << TxId
                    << ", shard# " << shardId);
            case NKikimrTxDataShard::TEvProposeTransactionResult::ERROR:
                CancelProposal(shardId);
                Mon->TxResultError->Inc();
                return error(TEvResponse::SHARD_NOT_AVAILABLE, TStringBuf("Not available"));
            case NKikimrTxDataShard::TEvProposeTransactionResult::ABORTED:
                Mon->TxResultAborted->Inc();
                return error(TEvResponse::SHARD_ABORTED, TStringBuf("Aborted"));
            case NKikimrTxDataShard::TEvProposeTransactionResult::TRY_LATER:
                CancelProposal(shardId);
                Mon->TxResultShardTryLater->Inc();
                return error(TEvResponse::SHARD_TRY_LATER, TStringBuf("Try later"));
            case NKikimrTxDataShard::TEvProposeTransactionResult::OVERLOADED:
                CancelProposal(shardId);
                Mon->TxResultShardOverloaded->Inc();
                return error(TEvResponse::SHARD_OVERLOADED, TStringBuf("Overloaded"));
            case NKikimrTxDataShard::TEvProposeTransactionResult::EXEC_ERROR:
                Mon->TxResultExecError->Inc();
                return error(TEvResponse::SHARD_EXEC_ERROR, TStringBuf("Execution error"));
            case NKikimrTxDataShard::TEvProposeTransactionResult::RESULT_UNAVAILABLE:
                Mon->TxResultResultUnavailable->Inc();
                return error(TEvResponse::SHARD_RESULT_UNAVAILABLE, TStringBuf("Result unavailable"));
            case NKikimrTxDataShard::TEvProposeTransactionResult::CANCELLED:
                Mon->TxResultCancelled->Inc();
                return error(TEvResponse::SHARD_CANCELLED, TStringBuf("Cancelled"));
            case NKikimrTxDataShard::TEvProposeTransactionResult::BAD_REQUEST:
                Mon->TxResultCancelled->Inc();
                return error(TEvResponse::SHARD_CANCELLED, TStringBuf("Bad request"));
            default:
                CancelProposal();
                Mon->TxResultFatal->Inc();
                return ShardUnknown(TStringBuilder() << "Unexpected status"
                    << ": reason# " << msg->GetError()
                    << ", txId# " << TxId
                    << ", shard# " << shardId);
        }
    }

    void HandlePropose(TEvPipeCache::TEvDeliveryProblem::TPtr& ev) {
        const auto* msg = ev->Get();

        const ui64 shardId = msg->TabletId;
        if (!PendingPrepare.contains(shardId)) {
            return;
        }

        CancelProposal(shardId);
        Mon->ClientConnectedError->Inc();

        if (msg->NotDelivered) {
            return Reply(TEvResponse::SHARD_NOT_AVAILABLE, TStringBuilder() << "Could not deliver program"
                << ": txId# " << TxId
                << ", shard# " << shardId);
        } else {
            return ShardUnknown(TStringBuilder() << "Tx state unknown"
                << ": reason# " << "lost pipe while waiting for reply (propose)"
                << ", txId# " << TxId
                << ", shard# " << shardId);
        }
    }

    /// Plan

    void RegisterPlan() {
        Y_ENSURE(SelectedCoordinator);

        YDB_LOG_DEBUG("[DistEraser] Register plan",
            {"selfId", SelfId()},
            {"txId", TxId},
            {"minStep", AggrMinStep},
            {"maxStep", AggrMaxStep});

        auto propose = MakeHolder<TEvTxProxy::TEvProposeTransaction>(
            SelectedCoordinator, TxId, 0, AggrMinStep, AggrMaxStep);

        auto& affectedSet = *propose->Record.MutableTransaction()->MutableAffectedSet();
        affectedSet.Reserve(Shards.size());

        for (const ui64 shardId : Shards) {
            auto& x = *affectedSet.Add();
            x.SetTabletId(shardId);
            x.SetFlags(1 << 1 /* AffectedWrite */);

            Y_DEBUG_ABORT_UNLESS(!PendingResult.contains(shardId));
            PendingResult.insert(shardId);
        }

        Send(LeaderPipeCache, new TEvPipeCache::TEvForward(propose.Release(), SelectedCoordinator, true));
        Become(&TThis::StatePlan);
    }

    STATEFN(StatePlan) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvTxProxy::TEvProposeTransactionStatus, HandlePlan);
            hFunc(TEvDataShard::TEvProposeTransactionResult, HandlePlan);
            hFunc(TEvPipeCache::TEvDeliveryProblem, HandlePlan);
        default:
            return StateExecuteBase(ev);
        }
    }

    void HandlePlan(TEvTxProxy::TEvProposeTransactionStatus::TPtr& ev) {
        const auto status = ev->Get()->GetStatus();
        YDB_LOG_DEBUG("[DistEraser] Handle TEvTxProxy::TEvProposeTransactionStatus",
            {"selfId", SelfId()},
            {"txId", TxId},
            {"status", static_cast<ui32>(status)});

        switch (status) {
        case TEvTxProxy::TEvProposeTransactionStatus::EStatus::StatusAccepted:
            Mon->ClientTxStatusAccepted->Inc();
            break;
        case TEvTxProxy::TEvProposeTransactionStatus::EStatus::StatusProcessed:
            Mon->ClientTxStatusProcessed->Inc();
            break;
        case TEvTxProxy::TEvProposeTransactionStatus::EStatus::StatusConfirmed:
            Mon->ClientTxStatusConfirmed->Inc();
            break;
        case TEvTxProxy::TEvProposeTransactionStatus::EStatus::StatusPlanned:
            Mon->ClientTxStatusPlanned->Inc();
            break;
        case TEvTxProxy::TEvProposeTransactionStatus::EStatus::StatusOutdated:
        case TEvTxProxy::TEvProposeTransactionStatus::EStatus::StatusDeclined:
        case TEvTxProxy::TEvProposeTransactionStatus::EStatus::StatusDeclinedNoSpace:
        case TEvTxProxy::TEvProposeTransactionStatus::EStatus::StatusRestarting: // TODO: retry
            CancelProposal();
            [[fallthrough]];
        default:
            Mon->ClientTxStatusCoordinatorDeclined->Inc();
            return CoordinatorDeclined(TStringBuilder() << "Tx failed to plan"
                << ": reason# " << "declined by coodinator"
                << ", txId# " << TxId
                << ", status# " << static_cast<ui32>(status));
        }
    }

    void HandlePlan(TEvDataShard::TEvProposeTransactionResult::TPtr& ev) {
        const auto* msg = ev->Get();

        const ui64 shardId = msg->GetOrigin();
        if (!PendingResult.contains(shardId)) {
            return;
        }

        const auto status = msg->GetStatus();
        YDB_LOG_DEBUG("[DistEraser] HandlePlan TEvDataShard::TEvProposeTransactionResult",
            {"selfId", SelfId()},
            {"txId", TxId},
            {"shard", shardId},
            {"status", static_cast<ui32>(status)});

        auto error = [&](TEvResponse::EStatus code, const TStringBuf header) {
            return Reply(code, TStringBuilder() << header
                << ": reason# " << msg->GetError()
                << ", txId# " << TxId
                << ", shard# " << shardId);
        };

        switch (status) {
            case NKikimrTxDataShard::TEvProposeTransactionResult::COMPLETE: {
                Mon->PlanClientTxResultComplete->Inc();

                PendingResult.erase(shardId);
                if (PendingResult) {
                    return;
                }

                return Reply();
            }
            case NKikimrTxDataShard::TEvProposeTransactionResult::ABORTED:
                Mon->PlanClientTxResultAborted->Inc();
                return error(TEvResponse::SHARD_ABORTED, TStringBuf("Aborted"));
            case NKikimrTxDataShard::TEvProposeTransactionResult::RESULT_UNAVAILABLE:
                Mon->PlanClientTxResultResultUnavailable->Inc();
                return error(TEvResponse::SHARD_RESULT_UNAVAILABLE, TStringBuf("Result unavailable"));
            case NKikimrTxDataShard::TEvProposeTransactionResult::CANCELLED:
                Mon->PlanClientTxResultCancelled->Inc();
                return error(TEvResponse::SHARD_CANCELLED, TStringBuf("Cancelled"));
            default:
                Mon->PlanClientTxResultExecError->Inc();
                return error(TEvResponse::SHARD_EXEC_ERROR, TStringBuf("Unexpected status"));
        }
    }

    void HandlePlan(TEvPipeCache::TEvDeliveryProblem::TPtr& ev) {
        const auto* msg = ev->Get();

        if (SelectedCoordinator == msg->TabletId) {
            if (msg->NotDelivered) {
                Mon->PlanCoordinatorDeclined->Inc();
                return CoordinatorDeclined(TStringBuilder() << "Tx failed to plan"
                    << ": reason# " << "not delivered to coordinator"
                    << ", txId# " << TxId
                    << ", coordinator# " << msg->TabletId);
            } else {
                Mon->PlanClientDestroyed->Inc();
                return CoordinatorUnknown(TStringBuilder() << "Tx state unknown"
                    << ": reason# " << "delivery problem to coordinator"
                    << ", txId# " << TxId
                    << ", coordinator# " << msg->TabletId);
            }
        }

        if (PendingResult.contains(msg->TabletId)) {
            Mon->ClientConnectedError->Inc();
            return ShardUnknown(TStringBuilder() << "Tx state unknown"
                << ": reason# " << "lost pipe while waiting for reply (plan)"
                << ", txId# " << TxId
                << ", shard# " << msg->TabletId);
        }
    }

    void PassAway() override {
        Cancelled = true;

        for (auto& state : VectorResolveStates) {
            if (state.ResolverId) {
                Send(std::exchange(state.ResolverId, TActorId()), new TEvents::TEvPoisonPill());
            }
        }
        if (PostingReader) {
            Send(std::exchange(PostingReader, TActorId()), new TEvents::TEvPoisonPill());
        }

        if (ResolvingKeys) {
            return;
        }

        IActor::PassAway();
    }

public:
    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::DISTRIBUTED_ERASE_ROWS_ACTOR;
    }

    TDistEraser(const TActorId& replyTo, const TString& databaseName, const TTableId& mainTableId,
            const TIndexes& indexes, const TVectorIndexes& vectorIndexes,
            const TFulltextIndexes& fulltextIndexes)
        : ReplyTo(replyTo)
        , DatabaseName(databaseName)
        , MainTableId(mainTableId)
        , Indexes(indexes)
        , VectorIndexes(vectorIndexes)
        , FulltextIndexes(fulltextIndexes)
        , Cancelled(false)
        , ResolvingKeys(false)
        , TxId(0)
        , SelectedCoordinator(0)
        , AggrMinStep(0)
        , AggrMaxStep(Max<ui64>())
    {
        for (size_t i = 0; i < VectorIndexes.size(); ++i) {
            Y_DEBUG_ABORT_UNLESS(!VectorIndexByTableId.contains(VectorIndexes[i].TableId));
            VectorIndexByTableId.emplace(VectorIndexes[i].TableId, i);
        }
        for (size_t i = 0; i < FulltextIndexes.size(); ++i) {
            FulltextTables.insert(FulltextIndexes[i].TableId);
            if (FulltextIndexes[i].DocsTable) {
                FulltextTables.insert(FulltextIndexes[i].DocsTable->TableId);
            }
            if (FulltextIndexes[i].StatsTable) {
                FulltextTables.insert(FulltextIndexes[i].StatsTable->TableId);
            }
        }

        FulltextGens.resize(FulltextIndexes.size(), 0);
    }

    void Bootstrap() {
        AllocateTxId();
    }

    STATEFN(StatePrepareBase) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvDataShard::TEvEraseRowsRequest, Store);
            cFunc(TEvents::TEvPoison::EventType, PassAway);
        }
    }

    STATEFN(StateExecuteBase) {
        switch (ev->GetTypeRewrite()) {
            cFunc(TEvents::TEvUndelivered::EventType, DeliveryProblem);
            cFunc(TEvents::TEvPoison::EventType, PassAway);
        }
    }

    STATEFN(StateResolveVectors) {
        switch (ev->GetTypeRewrite()) {
            hFunc(NBuildIndex::TEvVectorResolveResponse, HandleVectorResolve);
            hFunc(NBuildIndex::TEvReadTableRangeResponse, HandleVectorPostings);
            cFunc(TEvents::TEvPoison::EventType, PassAway);
        default:
            return StatePrepareBase(ev);
        }
    }

private:
    const TActorId ReplyTo;
    const TString DatabaseName;
    const TTableId MainTableId;
    const TIndexes Indexes;
    const TVectorIndexes VectorIndexes;
    const TFulltextIndexes FulltextIndexes;
    THashMap<TTableId, size_t> VectorIndexByTableId;
    THashSet<TTableId> FulltextTables;
    TVector<ui64> FulltextGens;
    size_t GenRequestsPending = 0;

    size_t FulltextTableCount() const {
        size_t count = FulltextIndexes.size();
        for (const auto& index : FulltextIndexes) {
            count += index.DocsTable ? 1 : 0;
            count += index.StatsTable ? 1 : 0;
        }
        return count;
    }

    bool Cancelled;
    bool ResolvingKeys;

    ui64 TxId;
    TActorId LeaderPipeCache;
    TIntrusivePtr<NTxProxy::TTxProxyMon> Mon;

    THashMap<TTableId, TTableInfo> TableInfos;
    TEvDataShard::TEvEraseRowsRequest::TPtr Request;

    // Built while handling the request, completed by the vector resolution.
    THashMap<TTableId, THashMap<ui64, TShardKeys>> Keys;
    TVector<ui32> IndexColumnIds;
    TVector<TString> IndexColumnValues;
    THashMap<ui32, ui32> KeyColumnIdToIdx;
    TVector<TVectorResolveState> VectorResolveStates;
    TActorId PostingReader;
    size_t VectorResolvesRemaining = 0;
    ui64 NextVectorResolveRequestId = 1;

    THashSet<ui64> Shards;
    THashSet<ui64> PendingPrepare;
    THashSet<ui64> PendingResult;

    ui64 SelectedCoordinator;
    ui64 AggrMinStep;
    ui64 AggrMaxStep;

}; // TDistEraser

bool FilterCompactSegment(const NKikimrTxDataShard::TDistributedWriteRow& row,
        const TDynBitMap& confirmedRows, bool withFreq, bool sign,
        TSerializedCellVec& valueCells)
{
    if (row.RowIndexesSize() == 0 || valueCells.GetCells().size() != 2) {
        return false;
    }

    const TCell addedCell = valueCells.GetCells()[0];
    const TCell segmentCell = valueCells.GetCells()[1];

    NFulltext::TDeltaReader reader(
        TConstArrayRef<ui8>(reinterpret_cast<const ui8*>(segmentCell.Data()), segmentCell.Size()),
        withFreq, sign);

    TVector<std::pair<ui64, ui32>> kept;
    ui64 docId = 0;
    ui32 freq = 0;
    size_t pos = 0;
    while (reader.Read(docId, freq)) {
        if (pos >= static_cast<size_t>(row.RowIndexesSize())) {
            // Malformed row: the segment has more documents than row indexes.
            // Skip it rather than write documents we cannot confirm.
            return false;
        }
        const ui32 rowIndex = row.GetRowIndexes(static_cast<int>(pos++));
        if (confirmedRows.Test(rowIndex)) {
            kept.emplace_back(docId, freq);
        }
    }

    if (kept.empty()) {
        return false;
    }

    if (kept.size() == static_cast<size_t>(row.RowIndexesSize())) {
        return true;
    }

    NFulltext::TDeltaWriter writer;
    writer.Reset(withFreq, sign);
    for (const auto& [id, f] : kept) {
        writer.Add(id, f);
    }

    TVector<TCell> value(Reserve(2));
    value.push_back(TCell(addedCell.Data(), addedCell.Size()));
    value.push_back(TCell(reinterpret_cast<const char*>(writer.GetBuf().data()), writer.GetBuf().size()));
    valueCells = TSerializedCellVec(value);

    return true;
}

IActor* CreateDistributedEraser(const TActorId& replyTo, const TString& databaseName,
    const TTableId& mainTableId, const TIndexes& indexes, const TVectorIndexes& vectorIndexes,
    const TFulltextIndexes& fulltextIndexes) {
    return new TDistEraser(replyTo, databaseName, mainTableId, indexes, vectorIndexes, fulltextIndexes);
}

} // NDataShard
} // NKikimr

#undef YDB_LOG_THIS_FILE_COMPONENT
