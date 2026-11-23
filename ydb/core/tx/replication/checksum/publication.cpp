#include "checksum_impl.h"

#include <ydb/core/base/counters.h>
#include <ydb/core/base/path.h>
#include <ydb/core/protos/change_exchange.pb.h>

#include <ydb/library/actors/core/actor_bootstrapped.h>

#include <util/generic/algorithm.h>
#include <yql/essentials/public/issue/yql_issue_message.h>

namespace NKikimr::NReplication::NChecksum {
namespace {

class TPublication: public TActorBootstrapped<TPublication> {
    using TNavigate = NSchemeCache::TSchemeCacheNavigate;
    enum class EPhase {
        Table,
        Topics,
        Checkpoint,
        Scan,
        Result
    };

    const TActorId Parent;
    TSettings Settings;
    THashSet<TString> RequestedFeeds;
    NKikimrChangeExchange::TCdcChecksumResult Result;
    EPhase Phase = EPhase::Table;
    TActorId Child;
    bool Cancelled = false;
    NMonitoring::TDynamicCounters::TCounterPtr ActivePublications;
    NMonitoring::TDynamicCounters::TCounterPtr Failures;

    void NavigateTable() {
        auto request = MakeHolder<TNavigate>();
        request->DatabaseName = Settings.Database;
        if (Settings.UserToken) {
            request->UserToken = MakeIntrusive<NACLib::TUserToken>(*Settings.UserToken);
        }
        auto& entry = request->ResultSet.emplace_back();
        entry.Path = SplitPath(Settings.Path);
        entry.Operation = TNavigate::OpTable;
        entry.Access = NACLib::SelectRow | NACLib::AlterSchema | NACLib::DescribeSchema;
        entry.SyncVersion = true;
        Phase = EPhase::Table;
        Send(MakeSchemeCacheID(), new TEvTxProxySchemeCache::TEvNavigateKeySet(request.Release()));
    }

    void NavigateTopics() {
        auto request = MakeHolder<TNavigate>();
        request->DatabaseName = Settings.Database;
        for (const auto& stream : Result.GetMeta().GetStreams()) {
            auto& entry = request->ResultSet.emplace_back();
            entry.Path = SplitPath(Settings.Path);
            entry.Path.push_back(stream.GetName());
            entry.Path.emplace_back("streamImpl");
            entry.Operation = TNavigate::OpTopic;
            entry.SyncVersion = entry.ShowPrivatePath = true;
        }
        Phase = EPhase::Topics;
        Send(MakeSchemeCacheID(), new TEvTxProxySchemeCache::TEvNavigateKeySet(request.Release()));
    }

    void Propose() {
        NKikimrTxUserProxy::TTransaction proposal;
        if (Settings.Snapshot) {
            Phase = EPhase::Result;
            auto* publish = proposal.MutablePublishChecksumResult();
            publish->SetTablePath(Settings.Path);
            *publish->MutableResult() = Result;
        } else {
            Phase = EPhase::Checkpoint;
            auto* snapshot = proposal.MutableCreateVolatileSnapshot();
            snapshot->AddTables()->SetTablePath(Settings.Path);
            auto* checkpoint = snapshot->MutableChecksumCheckpoint();
            *checkpoint->MutableMeta() = Result.GetMeta();
            checkpoint->SetDeadlineUs(Settings.Deadline.MicroSeconds());
        }
        Child = Register(ProposeChecksum(SelfId(), Settings, std::move(proposal)));
    }

    void Fail(Ydb::StatusIds::StatusCode status, const TString& reason) {
        Result.ClearChecksum();
        Result.SetStatus(status);
        Result.AddIssues()->set_message(reason);
        if (Settings.Snapshot && Phase != EPhase::Result) {
            return Propose();
        }
        Finish();
    }

    void Finish() {
        auto result = MakeHolder<TEvResult>();
        result->Status = Result.GetStatus();
        NYql::IssuesFromMessage(Result.GetIssues(), result->Issues);
        result->Checksum = Result.GetChecksum();
        Send(Parent, result.Release());
        PassAway();
    }

    void Handle(TEvTxProxySchemeCache::TEvNavigateKeySetResult::TPtr& ev) {
        const auto& entries = ev->Get()->Request->ResultSet;
        if (Phase == EPhase::Topics) {
            if (entries.size() != static_cast<size_t>(Result.GetMeta().StreamsSize())) {
                return Fail(Ydb::StatusIds::SCHEME_ERROR, "Missing changefeed topic metadata");
            }
            for (size_t i = 0; i < entries.size(); ++i) {
                const auto& entry = entries[i];
                auto& stream = *Result.MutableMeta()->MutableStreams(i);
                if (entry.Status != TNavigate::EStatus::Ok || !entry.PQGroupInfo) {
                    return Fail(Ydb::StatusIds::PRECONDITION_FAILED, "Selected changefeed topic disappeared");
                }
                const auto& desc = entry.PQGroupInfo->Description;
                const auto& config = desc.GetPQTabletConfig();
                if (config.HasPartitionStrategy() &&
                    config.GetPartitionStrategy().GetPartitionStrategyType() != NKikimrPQ::TPQTabletConfig::DISABLED) {
                    return Fail(Ydb::StatusIds::PRECONDITION_FAILED, "Checksum publication requires fixed topic partitions");
                }
                TVector<ui32> ids;
                for (const auto& partition : desc.GetPartitions()) {
                    if (partition.GetStatus() == NKikimrPQ::ETopicPartitionStatus::Active) {
                        ids.push_back(partition.GetPartitionId());
                    }
                }
                Sort(ids);
                if (ids.empty() || (Settings.Snapshot && (TPathId::FromProto(stream.GetTopicId()) != entry.TableId.PathId ||
                                                               !std::equal(ids.begin(), ids.end(), stream.GetPartitionIds().begin(),
                                                                   stream.GetPartitionIds().end())))) {
                    return Fail(Ydb::StatusIds::PRECONDITION_FAILED, "Selected changefeed partition layout changed");
                }
                entry.TableId.PathId.ToProto(stream.MutableTopicId());
                stream.MutablePartitionIds()->Assign(ids.begin(), ids.end());
            }
            return Propose();
        }
        if (Phase != EPhase::Table) {
            return;
        }
        if (entries.size() != 1 || entries.front().Status != TNavigate::EStatus::Ok) {
            return Fail(entries.size() == 1 && entries.front().Status == TNavigate::EStatus::AccessDenied
                            ? Ydb::StatusIds::UNAUTHORIZED
                            : Ydb::StatusIds::SCHEME_ERROR, "Cannot resolve checksum table");
        }
        const auto& table = entries.front();
        if (table.Kind != TNavigate::KindTable) {
            return Fail(Ydb::StatusIds::PRECONDITION_FAILED, "Checksum publication requires a user row table");
        }
        auto schema = GetChecksumSchema(table);
        if (!schema) {
            return Fail(Ydb::StatusIds::PRECONDITION_FAILED, "Table schema is changing");
        }
        if (Settings.Snapshot) {
            if (!Settings.TableId.HasSamePath(table.TableId) || Settings.Schema != schema) {
                return Fail(Ydb::StatusIds::PRECONDITION_FAILED, "Checksum table changed");
            }
            for (const auto& selected : Result.GetMeta().GetStreams()) {
                if (!AnyOf(table.CdcStreams, [&](const auto& stream) {
                        return TPathId::FromProto(stream.GetPathId()) == TPathId::FromProto(selected.GetPathId()) &&
                               stream.GetState() == NKikimrSchemeOp::ECdcStreamStateReady;
                    })) {
                    return Fail(Ydb::StatusIds::PRECONDITION_FAILED, "Selected changefeed changed");
                }
            }
        } else {
            Settings.Schema = std::move(schema);
            Settings.TableId = table.TableId;
            table.TableId.PathId.ToProto(Result.MutableMeta()->MutableTableId());
            for (const auto& stream : table.CdcStreams) {
                if (!RequestedFeeds.erase(stream.GetName())) {
                    continue;
                }
                if (stream.GetState() != NKikimrSchemeOp::ECdcStreamStateReady || stream.GetFormat() != NKikimrSchemeOp::ECdcStreamFormatJson) {
                    return Fail(Ydb::StatusIds::PRECONDITION_FAILED,
                        TStringBuilder() << "Selected changefeed must be ready and use native JSON: " << stream.GetName());
                }
                auto& selected = *Result.MutableMeta()->AddStreams();
                *selected.MutablePathId() = stream.GetPathId();
                selected.SetName(stream.GetName());
            }
            if (!RequestedFeeds.empty()) {
                return Fail(
                    Ydb::StatusIds::SCHEME_ERROR, TStringBuilder() << "Unknown changefeed on checksum table: " << *RequestedFeeds.begin());
            }
        }
        Result.MutableMeta()->SetTableSchemaVersion(table.TableId.SchemaVersion);
        NavigateTopics();
    }

    void Handle(TEvSnapshot::TPtr& ev) {
        if (ev->Sender != Child) {
            return;
        }
        Child = {};
        if (ev->Get()->Status != Ydb::StatusIds::SUCCESS) {
            if (Phase == EPhase::Result && Result.GetStatus() == Ydb::StatusIds::SUCCESS &&
                (ev->Get()->Status == Ydb::StatusIds::PRECONDITION_FAILED || ev->Get()->Status == Ydb::StatusIds::ABORTED)) {
                Result.ClearChecksum();
                Result.SetStatus(ev->Get()->Status);
                Result.AddIssues()->set_message("Checksum target changed before result publication");
                return Propose();
            }
            return Fail(ev->Get()->Status, "Cannot enqueue checksum control record");
        }
        if (Phase == EPhase::Result) {
            return Finish();
        }
        Settings.Snapshot = ev->Get()->Snapshot;
        Result.MutableMeta()->SetSnapshotStep(Settings.Snapshot.Step);
        Result.MutableMeta()->SetSnapshotTxId(Settings.Snapshot.TxId);
        if (Cancelled) {
            return Fail(Ydb::StatusIds::CANCELLED, "Checksum publication cancelled");
        }
        Phase = EPhase::Scan;
        Child = Register(CreateChecksum(SelfId(), Settings));
    }

    void Handle(TEvResult::TPtr& ev) {
        if (ev->Sender != Child) {
            return;
        }
        Child = {};
        Result.SetStatus(ev->Get()->Status);
        NYql::IssuesToMessage(ev->Get()->Issues, Result.MutableIssues());
        if (ev->Get()->Status != Ydb::StatusIds::SUCCESS) {
            return Propose();
        }
        *Result.MutableChecksum() = ev->Get()->Checksum;
        NavigateTable();
    }

    void PassAway() override {
        ActivePublications->Dec();
        if (Result.GetStatus() != Ydb::StatusIds::SUCCESS) {
            Failures->Inc();
        }
        if (Child && Phase == EPhase::Scan) {
            Send(Child, new TEvents::TEvPoison());
        }
        if (Settings.Snapshot) {
            DiscardSnapshot(TActivationContext::AsActorContext(), Settings.Database, Settings.Path, Settings.Snapshot);
        }
        TActorBootstrapped::PassAway();
    }

    void Cancel() {
        Cancelled = true;
        if (Phase == EPhase::Result || Phase == EPhase::Checkpoint) {
            return;
        }
        if (Phase == EPhase::Scan && Child) {
            Send(Child, new TEvents::TEvPoison());
        }
        Fail(Ydb::StatusIds::CANCELLED, "Checksum publication cancelled");
    }

public:
    TPublication(TActorId parent, TSettings settings, THashSet<TString> changefeeds)
        : Parent(parent)
        , Settings(std::move(settings))
        , RequestedFeeds(std::move(changefeeds))
    {
    }

    void Bootstrap() {
        const auto counters = GetServiceCounters(AppData()->Counters, "replication")->GetSubgroup("subsystem", "checksum_publication");
        ActivePublications = counters->GetCounter("ChecksumPublicationActive", false);
        Failures = counters->GetCounter("ChecksumPublicationFailures", true);
        ActivePublications->Inc();
        Become(&TThis::StateWork);
        if (RequestedFeeds.empty()) {
            return Fail(Ydb::StatusIds::BAD_REQUEST, "Checksum publication requires at least one named changefeed");
        }
        const auto now = TActivationContext::Now();
        if (Settings.Deadline <= now) {
            return Fail(Ydb::StatusIds::TIMEOUT, "Checksum deadline expired");
        }
        Result.MutableMeta()->SetAlgorithm(Settings.Algorithm);
        Schedule(Settings.Deadline - now, new TEvents::TEvWakeup());
        NavigateTable();
    }

    STATEFN(StateWork) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvTxProxySchemeCache::TEvNavigateKeySetResult, Handle);
            hFunc(TEvSnapshot, Handle);
            hFunc(TEvResult, Handle);
            cFunc(TEvents::TEvPoison::EventType, Cancel);
            case TEvents::TEvWakeup::EventType:
                return Fail(Ydb::StatusIds::TIMEOUT, "Checksum publication deadline expired");
        }
    }
};
}   // namespace

IActor* PublishChecksum(const TActorId& parent, TSettings settings, THashSet<TString> changefeeds) {
    return new TPublication(parent, std::move(settings), std::move(changefeeds));
}
}   // namespace NKikimr::NReplication::NChecksum
