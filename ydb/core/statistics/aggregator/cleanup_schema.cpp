#include "cleanup_schema.h"

#include <ydb/core/base/tablet_pipecache.h>
#include <ydb/core/tx/scheme_cache/scheme_cache.h>
#include <ydb/core/tx/schemeshard/schemeshard.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/services/services.pb.h>

#include <util/generic/is_in.h>
#include <util/string/cast.h>
#include <util/string/join.h>
#include <util/string/split.h>

namespace NKikimr::NStat {

    bool TCleanupTableSchema::IsObsolete(ui32 statType, TStringBuf columnTags) const {
        // Preserve table-level rows, internal keys and formats written by newer binaries.
        if (columnTags.empty()) {
            return false;
        }
        size_t count = 0;
        bool missingColumn = false;
        for (const auto& token : StringSplitter(columnTags).Split(',')) {
            const auto text = token.Token();
            ui32 id;
            if (!TryFromString(text, id) || ToString(id) != text) {
                return false;
            }
            ++count;
            missingColumn |= !ColumnIds.contains(id);
        }
        const auto type = static_cast<EStatType>(statType);
        switch (type) {
            case EStatType::SIMPLE_COLUMN:
            case EStatType::EQ_WIDTH_HISTOGRAM:
                return count == 1 && missingColumn;
            case EStatType::COUNT_MIN_SKETCH:
                if (count == 1) {
                    return missingColumn;
                }
                [[fallthrough]];
            case EStatType::EQ_HEIGHT_HISTOGRAM:
                return missingColumn || !MultiColumnKeys.contains({type, TString(columnTags)});
            default:
                return false;
        }
    }

    namespace {

        namespace TEvSchemeShard = NSchemeShard::TEvSchemeShard;
        using TNavigate = NSchemeCache::TSchemeCacheNavigate;

        bool MatchesDescribeId(const NKikimrScheme::TEvDescribeSchemeResult& record, TPathId pathId) {
            const auto& self = record.GetPathDescription().GetSelf();
            // DescribeScheme switched from Self.SchemeshardId/PathId to the top-level
            // pair. Like SchemeBoard, accept a complete identity in either location.
            const bool identified = (record.HasPathOwnerId() && record.HasPathId()) || (self.HasSchemeshardId() && self.HasPathId());
            return identified &&
                   (!record.HasPathOwnerId() || record.GetPathOwnerId() == pathId.OwnerId) &&
                   (!record.HasPathId() || record.GetPathId() == pathId.LocalPathId) &&
                   (!self.HasSchemeshardId() || self.GetSchemeshardId() == pathId.OwnerId) &&
                   (!self.HasPathId() || self.GetPathId() == pathId.LocalPathId);
        }

        bool MayBeExistingPrefix(const NKikimrScheme::TEvDescribeSchemeResult& record, TPathId pathId) {
            const auto& prefix = record.GetLastExistedPrefixDescription().GetSelf();
            if (prefix.HasPathId() && record.HasLastExistedPrefixPathId() && prefix.GetPathId() != record.GetLastExistedPrefixPathId()) {
                return true;
            }
            if (!prefix.HasPathId() && !record.HasLastExistedPrefixPathId()) {
                return record.HasLastExistedPrefixDescription() || record.HasLastExistedPrefixPath();
            }
            const auto localId = prefix.HasPathId() ? prefix.GetPathId() : record.GetLastExistedPrefixPathId();
            return localId == pathId.LocalPathId && (!prefix.HasSchemeshardId() || prefix.GetSchemeshardId() == pathId.OwnerId);
        }

        // A declared statistic owns its physical key even when ANALYZE currently
        // skips its collection. Several definitions can own the same key.
        bool ReadOwners(const auto& schema, const auto& definitions, TCleanupTableSchema& result) {
            THashMap<TStringBuf, ui32> ids;
            for (const auto& column : schema.GetColumns()) {
                if (!column.HasId() || !column.HasName() || !ids.emplace(column.GetName(), column.GetId()).second ||
                    !result.ColumnIds.insert(column.GetId()).second) {
                    return false;
                }
            }
            TVector<ui32> primaryKey;
            for (const auto& name : schema.GetKeyColumnNames()) {
                auto* id = ids.FindPtr(name);
                if (!id) {
                    return false;
                }
                primaryKey.push_back(*id);
            }
            if (primaryKey.empty()) {
                return false;
            }
            // Automatic and named PK histograms share one key, even after automatic collection stops.
            result.MultiColumnKeys.emplace(EStatType::EQ_HEIGHT_HISTOGRAM, JoinSeq(",", primaryKey));
            for (const auto& def : definitions) {
                const auto& types = def.GetTypes();
                const auto tags = JoinSeq(",", def.GetColumnIds());
                if (types.empty() || IsIn(types, NKikimrSchemeOp::COUNT_MIN_SKETCH)) {
                    result.MultiColumnKeys.emplace(EStatType::COUNT_MIN_SKETCH, tags);
                }
                if (types.empty() || IsIn(types, NKikimrSchemeOp::EQ_HEIGHT_HISTOGRAM)) {
                    result.MultiColumnKeys.emplace(EStatType::EQ_HEIGHT_HISTOGRAM, tags);
                }
            }
            return true;
        }

        bool ReadTable(const NKikimrSchemeOp::TPathDescription& path, TCleanupTableSchema& result) {
            if (path.HasTable()) {
                const auto& table = path.GetTable();
                result.TableVersion = result.SchemaVersion = table.GetTableSchemaVersion();
                return ReadOwners(table, table.GetMultiColumnStatistics(), result);
            }
            const auto& table = path.GetColumnTableDescription();
            result.TableVersion = path.GetSelf().GetVersion().GetColumnTableVersion();
            result.SchemaVersion = table.GetSchema().GetVersion();
            return table.HasSchema() && ReadOwners(table.GetSchema(), table.GetMultiColumnStatistics(), result);
        }

        class TCleanupDescribeActor: public TActorBootstrapped<TCleanupDescribeActor> {
        public:
            static constexpr auto ActorActivityType() {
                return NKikimrServices::TActivity::STATISTICS_CLEANUP_DESCRIBE;
            }

            TCleanupDescribeActor(TActorId replyTo, ui64 schemeShardId, TPathId pathId, bool schemeShardDeleted)
                : ReplyTo(replyTo)
                , SchemeShardId(schemeShardId)
                , PathId(pathId)
                , RootRequest(pathId == TPathId(schemeShardId, NSchemeShard::RootPathId))
                , Request(schemeShardDeleted ? ERequest::DeletedTablet : ERequest::Describe)
            {
            }

            void Bootstrap() {
                Become(&TThis::StateWork);
                Schedule(TDuration::Seconds(30), new TEvents::TEvWakeup());
                if (Request == ERequest::DeletedTablet) {
                    ResolveOwner(Request);
                } else {
                    SendDescribeRequest();
                }
            }

        private:
            const TActorId ReplyTo;
            ui64 SchemeShardId;
            const TPathId PathId;
            const bool RootRequest;
            // A SchemeCache request remembers why the leader could not describe the path.
            enum class ERequest {
                Describe,
                Redirect,
                MissingPath,
                DeletedTablet,
            };
            ERequest Request;
            std::unique_ptr<TEvStatisticsCleanupDescribeResult> Response = std::make_unique<TEvStatisticsCleanupDescribeResult>();
            bool Rerouted = false;

            void Finish(ECleanupDescribeStatus status = ECleanupDescribeStatus::Unavailable) {
                Response->Status = status;
                Response->SchemeShardId = SchemeShardId;
                Response->PathId = PathId;
                Send(ReplyTo, Response.release());
                PassAway();
            }

            void PassAway() override {
                Send(MakePipePerNodeCacheID(EPipePerNodeCache::Persistent), new TEvPipeCache::TEvUnlink(0));
                IActor::PassAway();
            }

            void SendDescribeRequest() {
                Request = ERequest::Describe;
                auto request = std::make_unique<TEvSchemeShard::TEvDescribeScheme>(PathId);
                auto& options = *request->Record.MutableOptions();
                options.SetShowPrivateTable(true);
                options.SetReturnChildren(false);
                options.SetReturnPartitionConfig(false);
                options.SetReturnPartitioningInfo(false);
                options.SetReturnRangeKey(false);
                Send(MakePipePerNodeCacheID(EPipePerNodeCache::Persistent),
                     new TEvPipeCache::TEvForward(request.release(), SchemeShardId), 0, SchemeShardId);
            }

            // A tablet which used to own a path can be gone after a migration.
            // Consult the public schema routing before treating it as a retired path.
            void ResolveOwner(ERequest reason) {
                if (RootRequest) {
                    // Its tracked tables may have moved to another SchemeShard.
                    return Finish(ECleanupDescribeStatus::Root);
                }
                Request = reason;
                auto request = std::make_unique<TNavigate>();
                auto& entry = request->ResultSet.emplace_back();
                entry.TableId = PathId;
                entry.RequestType = TNavigate::TEntry::ERequestType::ByTableId;
                entry.Operation = TNavigate::OpTable;
                entry.ShowPrivatePath = true;
                entry.SyncVersion = true;
                Send(MakeSchemeCacheID(), new TEvTxProxySchemeCache::TEvNavigateKeySet(request.release()));
            }

            void Handle(TEvSchemeShard::TEvDescribeSchemeResult::TPtr& ev) {
                if (Request != ERequest::Describe || ev->Cookie != SchemeShardId) {
                    return;
                }
                const auto& record = ev->Get()->GetRecord();
                if (!record.HasStatus() || !MatchesDescribeId(record, PathId)) {
                    return Finish();
                }
                switch (record.GetStatus()) {
                    case NKikimrScheme::StatusRedirectDomain:
                        return ResolveOwner(ERequest::Redirect);
                    case NKikimrScheme::StatusPathDoesNotExist:
                        // A column table under DROP is still its own last existing prefix until commit.
                        if (MayBeExistingPrefix(record, PathId)) {
                            return Finish();
                        }
                        return ResolveOwner(ERequest::MissingPath);
                    case NKikimrScheme::StatusSuccess:
                        break;
                    default:
                        return Finish();
                }
                const auto& path = record.GetPathDescription();
                if (RootRequest) {
                    if (path.GetDomainDescription().HasDatabaseSchemaVersion()) {
                        Response->DatabaseSchemaVersion = path.GetDomainDescription().GetDatabaseSchemaVersion();
                    }
                    return Finish(ECleanupDescribeStatus::Root);
                }
                if (path.GetSelf().GetCreateFinished() && ReadTable(path, Response->Schema)) {
                    return Finish(ECleanupDescribeStatus::Table);
                }
                Finish();
            }

            void Handle(TEvTxProxySchemeCache::TEvNavigateKeySetResult::TPtr& ev) {
                if (Request == ERequest::Describe) {
                    return;
                }
                const auto& entries = ev->Get()->Request->ResultSet;
                if (entries.size() != 1 || entries.front().TableId.PathId != PathId) {
                    return Finish();
                }
                const auto& entry = entries.front();
                if (entry.Status == TNavigate::EStatus::PathErrorUnknown && Request != ERequest::Redirect) {
                    return Finish(ECleanupDescribeStatus::NotFound);
                }
                if (entry.Status != TNavigate::EStatus::Ok || !entry.DomainInfo) {
                    return Finish();
                }
                const ui64 owner = entry.DomainInfo->ExtractSchemeShard();
                if (owner == SchemeShardId && Request == ERequest::MissingPath) {
                    // Drop publication may be disabled. The same leader already confirmed absence.
                    return Finish(ECleanupDescribeStatus::NotFound);
                }
                if (!owner || owner == SchemeShardId || Rerouted) {
                    return Finish();
                }
                Rerouted = true;
                SchemeShardId = owner;
                SendDescribeRequest();
            }

            void Handle(TEvPipeCache::TEvDeliveryProblem::TPtr& ev) {
                if (Request != ERequest::Describe || ev->Get()->TabletId != SchemeShardId) {
                    return;
                }
                if (ev->Get()->IsDeleted) {
                    Response->DeletedSchemeShards.push_back(SchemeShardId);
                    ResolveOwner(ERequest::DeletedTablet);
                } else {
                    Finish();
                }
            }

            STRICT_STFUNC(StateWork,
                          hFunc(TEvSchemeShard::TEvDescribeSchemeResult, Handle);
                          hFunc(TEvPipeCache::TEvDeliveryProblem, Handle);
                          hFunc(TEvTxProxySchemeCache::TEvNavigateKeySetResult, Handle);
                          sFunc(TEvents::TEvWakeup, Finish);
                          sFunc(TEvents::TEvPoison, PassAway);)
        };

    } // namespace

    IActor* CreateStatisticsCleanupDescribe(TActorId replyTo, ui64 schemeShardId, TPathId pathId,
                                            bool schemeShardDeleted) {
        return new TCleanupDescribeActor(replyTo, schemeShardId, pathId, schemeShardDeleted);
    }

} // namespace NKikimr::NStat
