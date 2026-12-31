#include "private_events.h"
#include "schema_poller.h"
#include "schema_sync.h"
#include "topic_mirror.h"

#include <ydb/core/base/path.h>
#include <ydb/core/testlib/actors/test_runtime.h>
#include <ydb/core/testlib/basics/appdata.h>
#include <ydb/core/tx/replication/ut_helpers/test_env.h>
#include <ydb/core/tx/replication/ut_helpers/test_table.h>
#include <ydb/core/tx/replication/ydb_proxy/ydb_proxy.h>
#include <ydb/library/actors/core/hfunc.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/algorithm.h>
#include <util/generic/deque.h>
#include <util/string/join.h>

namespace NKikimr::NReplication::NController {

namespace {

using EType = NYdb::NScheme::ESchemeEntryType;
using TResult = TEvPrivate::TEvSchemaRoundResult;

NYdb::NScheme::TSchemeEntry Entry(const TString& name, EType type, ui64 step = 1, ui64 txId = 1) {
    NYdb::NScheme::TSchemeEntry entry;
    entry.Name = name;
    entry.Type = type;
    entry.CreatedAt = NYdb::NScheme::TVirtualTimestamp(step, txId);
    return entry;
}

Ydb::Table::DescribeTableResult TableProto(bool withIndex) {
    Ydb::Table::DescribeTableResult desc;
    for (const auto* name : {"key", "value"}) {
        auto& column = *desc.add_columns();
        column.set_name(name);
        column.mutable_type()->mutable_optional_type()->mutable_item()->set_type_id(Ydb::Type::UINT32);
    }
    desc.add_primary_key("key");
    if (withIndex) {
        auto& index = *desc.add_indexes();
        index.set_name("by_value");
        index.add_index_columns("value");
        index.mutable_global_index();
    }
    return desc;
}

Ydb::Topic::DescribeTopicResult TopicProto(ui32 partitions,
        Ydb::Topic::AutoPartitioningStrategy strategy = Ydb::Topic::AUTO_PARTITIONING_STRATEGY_DISABLED)
{
    Ydb::Topic::DescribeTopicResult desc;
    desc.mutable_partitioning_settings()->mutable_auto_partitioning_settings()->set_strategy(strategy);
    for (ui32 i = 0; i < partitions; ++i) {
        auto& partition = *desc.add_partitions();
        partition.set_partition_id(i);
        partition.set_active(true);
    }
    return desc;
}

Ydb::Topic::DescribeTopicResult MergedTopicProto() {
    auto desc = TopicProto(3);
    for (ui32 i : {0, 1}) {
        desc.mutable_partitions(i)->set_active(false);
        desc.mutable_partitions(i)->add_child_partition_ids(2);
    }
    desc.mutable_partitions(2)->add_parent_partition_ids(0);
    desc.mutable_partitions(2)->add_parent_partition_ids(1);
    return desc;
}

Ydb::Topic::DescribeTopicResult SplitTopicProto() {
    auto desc = TopicProto(3, Ydb::Topic::AUTO_PARTITIONING_STRATEGY_SCALE_UP);
    desc.mutable_partitions(0)->set_active(false);
    desc.mutable_partitions(0)->add_child_partition_ids(1);
    desc.mutable_partitions(0)->add_child_partition_ids(2);
    desc.mutable_partitions(1)->add_parent_partition_ids(0);
    desc.mutable_partitions(2)->add_parent_partition_ids(0);
    return desc;
}

struct TProxyState {
    THashMap<TString, EType> Paths;
    THashMap<TString, std::vector<NYdb::NScheme::TSchemeEntry>> Dirs;
    THashMap<TString, Ydb::Table::DescribeTableResult> Tables;
    THashMap<TString, std::pair<TString, Ydb::Table::DescribeTableResult>> TablesBefore; // until that path is described successfully
    THashMap<TString, Ydb::Topic::DescribeTopicResult> Topics;
    THashMap<TString, ui64> Versions; // the database schema version in a path's entry
    THashMap<TString, std::pair<ui64, ui64>> CreatedAt; // step, txId of a path's entry; 1:1 when absent
    THashMap<TString, TString> BumpOnList; // listing this dir moves the version of that database
    THashMap<TString, std::pair<TString, std::pair<ui64, ui64>>> SwitchOnList; // listing this dir recreates that path
    THashMap<TString, std::pair<ui64, ui64>> ListedSelf; // a listing served by another database: its self entry
    THashMap<TString, TDeque<std::pair<ui64, ui64>>> DescribedAs; // a path's describes in turn, then CreatedAt
    THashMap<TString, TDeque<NYdb::EStatus>> Errors; // "<op>:<path>", consumed one per request
    THashSet<TString> Silent; // "<op>:<path>"
    THashSet<TString> ListedOnce; // full paths gone from their directory after its first listing
    THashMap<TString, std::vector<NYdb::NScheme::TSchemeEntry>> Relisted; // a directory on its later listings
    THashMap<TString, ui32> Calls; // "<op>:<path>"
    THashMap<TString, ui32> Described; // successful path describes
    THashMap<TString, TInstant> CallTimes; // "<op>:<path>", the last call
    TVector<TDuration> ClientTimeouts;
    std::optional<TDuration> ReplyDelay; // replies are held this long, to count concurrent requests
    ui32 Held = 0;
    ui32 MaxHeld = 0;

    std::optional<NYdb::EStatus> Inject(const TString& key) {
        ++Calls[key];
        auto it = Errors.find(key);
        if (it == Errors.end() || it->second.empty()) {
            return std::nullopt;
        }
        const auto status = it->second.front();
        it->second.pop_front();
        return status;
    }

    static NYdb::TStatus Status(NYdb::EStatus status) {
        NYdb::NIssue::TIssues issues;
        if (status != NYdb::EStatus::SUCCESS) {
            issues.AddIssue("injected");
        }
        return NYdb::TStatus(status, std::move(issues));
    }
};

class TMockProxy: public TActor<TMockProxy> {
    template <typename TResponse, typename TRequestPtr, typename... TArgs>
    void Reply(const TRequestPtr& ev, TArgs&&... args) {
        auto reply = std::make_unique<IEventHandle>(ev->Sender, SelfId(), new TResponse(std::forward<TArgs>(args)...),
            0, ev->Cookie);
        if (!State->ReplyDelay) {
            TActivationContext::Send(std::move(reply));
            return;
        }
        State->MaxHeld = Max(State->MaxHeld, ++State->Held);
        HeldReplies.push_back(std::move(reply));
        Schedule(*State->ReplyDelay, NActors::NewEvent<TEvents::TEvWakeup>());
    }

    void ReleaseOne() {
        Y_ABORT_UNLESS(!HeldReplies.empty());
        --State->Held;
        TActivationContext::Send(std::move(HeldReplies.front()));
        HeldReplies.pop_front();
    }

    void Handle(TEvYdbProxy::TEvDescribePathRequest::TPtr& ev) {
        const auto& path = std::get<0>(ev->Get()->GetArgs());
        State->ClientTimeouts.push_back(std::get<1>(ev->Get()->GetArgs()).ClientTimeout_);
        const auto key = "path:" + path;
        State->CallTimes[key] = TActivationContext::Now();
        if (State->Silent.contains(key)) {
            ++State->Calls[key];
            return;
        }
        auto status = State->Inject(key);
        if (!status && !State->Paths.contains(path)) {
            status = NYdb::EStatus::SCHEME_ERROR;
        }
        if (status) {
            return Reply<TEvYdbProxy::TEvDescribePathResponse>(ev, TProxyState::Status(*status),
                NYdb::NScheme::TSchemeEntry());
        }
        auto createdAt = State->CreatedAt.Value(path, std::make_pair<ui64, ui64>(1, 1));
        if (auto* next = State->DescribedAs.FindPtr(path); next && !next->empty()) {
            createdAt = next->front();
            next->pop_front();
        }
        auto entry = Entry(path, State->Paths.at(path), createdAt.first, createdAt.second);
        if (const auto* version = State->Versions.FindPtr(path)) {
            entry.Version = *version;
        }
        ++State->Described[path];
        Reply<TEvYdbProxy::TEvDescribePathResponse>(ev, TProxyState::Status(NYdb::EStatus::SUCCESS), std::move(entry));
    }

    void Handle(TEvYdbProxy::TEvListDirectoryRequest::TPtr& ev) {
        const auto& path = std::get<0>(ev->Get()->GetArgs());
        State->ClientTimeouts.push_back(std::get<1>(ev->Get()->GetArgs()).ClientTimeout_);
        const auto key = "list:" + path;
        State->CallTimes[key] = TActivationContext::Now();
        if (const auto* database = State->BumpOnList.FindPtr(path)) {
            ++State->Versions[*database];
        }
        if (const auto* other = State->SwitchOnList.FindPtr(path)) {
            State->CreatedAt[other->first] = other->second;
        }
        if (State->Silent.contains(key)) {
            return;
        }
        auto status = State->Inject(key);
        if (!status && !State->Dirs.contains(path) && !State->Paths.contains(path)) {
            status = NYdb::EStatus::SCHEME_ERROR;
        }
        if (status) {
            return Reply<TEvYdbProxy::TEvListDirectoryResponse>(ev, TProxyState::Status(*status),
                NYdb::NScheme::TSchemeEntry(), std::vector<NYdb::NScheme::TSchemeEntry>());
        }
        std::vector<NYdb::NScheme::TSchemeEntry> children;
        if (State->Calls[key] > 1 && State->Relisted.contains(path)) {
            children = State->Relisted.at(path);
        } else if (State->Dirs.contains(path)) {
            children = State->Dirs.at(path);
        } else {
            // A directory known only by its describable children, e.g. the database above the scope root.
            for (const auto& [child, type] : State->Paths) {
                if (ExtractParent(child) == TStringBuf(path) && child != path) {
                    const auto createdAt = State->CreatedAt.Value(child, std::make_pair<ui64, ui64>(1, 1));
                    children.push_back(Entry(TString(ExtractBase(child)), type, createdAt.first, createdAt.second));
                }
            }
        }
        if (State->Calls[key] > 1) {
            EraseIf(children, [&](const auto& child) {
                return State->ListedOnce.contains(TString(path) + "/" + TString(child.Name));
            });
        }
        const auto self = State->ListedSelf.Value(path, State->CreatedAt.Value(path, std::make_pair<ui64, ui64>(1, 1)));
        Reply<TEvYdbProxy::TEvListDirectoryResponse>(ev, TProxyState::Status(NYdb::EStatus::SUCCESS),
            Entry(path, EType::Directory, self.first, self.second), std::move(children));
    }

    void Handle(TEvYdbProxy::TEvDescribeTableRequest::TPtr& ev) {
        const auto& path = std::get<0>(ev->Get()->GetArgs());
        State->ClientTimeouts.push_back(std::get<1>(ev->Get()->GetArgs()).ClientTimeout_);
        const auto key = "table:" + path;
        State->CallTimes[key] = TActivationContext::Now();
        if (State->Silent.contains(key)) {
            ++State->Calls[key];
            return;
        }
        auto status = State->Inject(key);
        if (!status && !State->Tables.contains(path)) {
            status = NYdb::EStatus::SCHEME_ERROR;
        }
        auto desc = status ? Ydb::Table::DescribeTableResult() : State->Tables.at(path);
        const auto* before = State->TablesBefore.FindPtr(path);
        if (!status && before && !State->Described.Value(before->first, 0)) {
            desc = before->second;
        }
        Reply<TEvYdbProxy::TEvDescribeTableResponse>(ev,
            TProxyState::Status(status.value_or(NYdb::EStatus::SUCCESS)), std::move(desc),
            NYdb::NTable::TDescribeTableSettings());
    }

    void Handle(TEvYdbProxy::TEvDescribeTopicRequest::TPtr& ev) {
        const auto& path = std::get<0>(ev->Get()->GetArgs());
        State->ClientTimeouts.push_back(std::get<1>(ev->Get()->GetArgs()).ClientTimeout_);
        auto status = State->Inject("topic:" + path);
        if (status == NYdb::EStatus::SUCCESS) {
            status.reset(); // a queued SUCCESS answers with the description
        }
        if (!status && !State->Topics.contains(path)) {
            status = NYdb::EStatus::SCHEME_ERROR;
        }
        auto desc = status ? Ydb::Topic::DescribeTopicResult() : State->Topics.at(path);
        Reply<TEvYdbProxy::TEvDescribeTopicResponse>(ev,
            TProxyState::Status(status.value_or(NYdb::EStatus::SUCCESS)), std::move(desc));
    }

public:
    explicit TMockProxy(std::shared_ptr<TProxyState> state)
        : TActor(&TThis::StateWork)
        , State(std::move(state))
    {
    }

    STFUNC(StateWork) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvYdbProxy::TEvDescribePathRequest, Handle);
            hFunc(TEvYdbProxy::TEvListDirectoryRequest, Handle);
            hFunc(TEvYdbProxy::TEvDescribeTableRequest, Handle);
            hFunc(TEvYdbProxy::TEvDescribeTopicRequest, Handle);
            sFunc(TEvents::TEvWakeup, ReleaseOne);
        }
    }

private:
    std::shared_ptr<TProxyState> State;
    TDeque<std::unique_ptr<IEventHandle>> HeldReplies;
};

struct TFixture {
    TTestActorRuntime Runtime;
    std::shared_ptr<TProxyState> State = std::make_shared<TProxyState>();
    TActorId Parent;
    TActorId Proxy;
    TResult::TPtr Last;

    TFixture() {
        Runtime.Initialize(TAppPrepare().Unwrap());
        Runtime.SetScheduledEventFilter([](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>&, TDuration, TInstant&) {
            return false;
        });
        Parent = Runtime.AllocateEdgeActor();
        Proxy = Runtime.Register(new TMockProxy(State));

        State->Paths["/Root/app"] = EType::Directory;
        State->Dirs["/Root/app"] = {};
    }

    TSchemaRoundRequest Request(TVector<TSchemaRoundRequest::TKnown> known = {}) const {
        return TSchemaRoundRequest{
            .Roots = {{"/Root/app", "/Dst/app"}},
            .Known = std::move(known),
            .SourceDatabase = "/Root",
            .RequestTimeout = TDuration::Seconds(5),
        };
    }

    TSchemaRoundRequest TopicRequest(TVector<TSchemaRoundRequest::TKnown> known = {}) const {
        auto request = Request(std::move(known));
        request.FollowTopics = true;
        return request;
    }

    TActorId Start(TSchemaRoundRequest request) {
        return Runtime.Register(CreateSchemaPoller(Parent, 1, 7, Proxy, std::move(request)));
    }

    TResult* Run(TSchemaRoundRequest request) {
        Start(std::move(request));
        Last = Runtime.GrabEdgeEvent<TResult>(Parent);
        UNIT_ASSERT(Last);
        UNIT_ASSERT_VALUES_EQUAL(Last->Get()->ReplicationId, 1);
        UNIT_ASSERT_VALUES_EQUAL(Last->Get()->RoundId, 7);
        return Last->Get();
    }

    ui32 Calls(const TString& key) const {
        return State->Calls.Value(key, 0);
    }
};

const TResult::TSeenObject& FindTable(const TResult& result, const TString& path) {
    const auto it = FindIf(result.Objects, [&](const auto& t) { return t.SrcPath == path; });
    UNIT_ASSERT_C(it != result.Objects.end(), "table not seen: " << path);
    return *it;
}

const TResult::TSeenObject* FindSeen(const TResult& result, const TString& path) {
    const auto it = FindIf(result.Objects, [&](const auto& t) { return t.SrcPath == path; });
    return it == result.Objects.end() ? nullptr : &*it;
}

TVector<TString> Sorted(TVector<TString> paths) {
    Sort(paths);
    return paths;
}

const TResult::TGoneCheck& FindAbsent(const TResult& result, const TString& path) {
    const auto it = FindIf(result.Absent, [&](const auto& a) { return a.SrcPath == path; });
    UNIT_ASSERT_C(it != result.Absent.end(), "no gone check: " << path);
    return *it;
}

} // anonymous

Y_UNIT_TEST_SUITE(SchemaPoller) {
    Y_UNIT_TEST(PollingObserverAnswersWholeScope) {
        TPollingObserver observer;
        const ISchemaObserver& seam = observer;
        UNIT_ASSERT(seam.PathsToCheck().empty());
    }

    Y_UNIT_TEST(WalksNestedDirectories) {
        TFixture f;
        auto& s = *f.State;
        s.Dirs["/Root/app"] = {
            Entry("t1", EType::Table, 10, 101),
            Entry("sub", EType::Directory),
            Entry(".sys", EType::Directory),
            Entry(".tmp_table", EType::Table, 10, 900),
            Entry("db2", EType::SubDomain),
            Entry("topic", EType::Topic),
            Entry("inflight", EType::Table, 0, 105),
        };
        s.Dirs["/Root/app/sub"] = {
            Entry("t2", EType::Table, 11, 102),
            Entry("deeper", EType::Directory),
        };
        s.Dirs["/Root/app/sub/deeper"] = {
            Entry("t3", EType::Table, 12, 103),
        };
        s.Tables["/Root/app/t1"] = TableProto(true);
        s.Tables["/Root/app/sub/t2"] = TableProto(false);
        s.Tables["/Root/app/sub/deeper/t3"] = TableProto(false);

        auto result = f.Run(f.Request({{"/Root/app/sub/t2", "102"}}));
        UNIT_ASSERT_C(result->Success, result->Error);
        UNIT_ASSERT(result->Walked);
        UNIT_ASSERT(!result->Version);
        UNIT_ASSERT_VALUES_EQUAL(result->Objects.size(), 4);

        const auto& t1 = FindTable(*result, "/Root/app/t1");
        UNIT_ASSERT_VALUES_EQUAL(t1.DstPath, "/Dst/app/t1");
        UNIT_ASSERT_VALUES_EQUAL(t1.Identity, "101");
        UNIT_ASSERT(t1.Finished);
        UNIT_ASSERT_VALUES_EQUAL(t1.Targets.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(t1.Targets.at(0).Kind, TReplication::ETargetKind::Table);
        UNIT_ASSERT_VALUES_EQUAL(t1.Targets.at(0).Config->GetDstPath(), "/Dst/app/t1");
        UNIT_ASSERT_VALUES_EQUAL(t1.Targets.at(1).Kind, TReplication::ETargetKind::IndexTable);
        UNIT_ASSERT_VALUES_EQUAL(t1.Targets.at(1).Config->GetSrcPath(), "/Root/app/t1/by_value");
        UNIT_ASSERT_VALUES_EQUAL(t1.Targets.at(1).Config->GetDstPath(), "/Dst/app/t1/by_value/indexImplTable");

        const auto& t2 = FindTable(*result, "/Root/app/sub/t2");
        UNIT_ASSERT(t2.Finished);
        UNIT_ASSERT(t2.Targets.empty());
        UNIT_ASSERT_VALUES_EQUAL(f.Calls("table:/Root/app/sub/t2"), 0);

        const auto& t3 = FindTable(*result, "/Root/app/sub/deeper/t3");
        UNIT_ASSERT_VALUES_EQUAL(t3.DstPath, "/Dst/app/sub/deeper/t3");
        UNIT_ASSERT_VALUES_EQUAL(t3.Targets.size(), 1);

        const auto& inflight = FindTable(*result, "/Root/app/inflight");
        UNIT_ASSERT(!inflight.Finished);
        UNIT_ASSERT_VALUES_EQUAL(inflight.Identity, "105");
        UNIT_ASSERT(inflight.Targets.empty());
        UNIT_ASSERT_VALUES_EQUAL(f.Calls("table:/Root/app/inflight"), 0);

        UNIT_ASSERT_VALUES_EQUAL(result->ListedDirs.size(), 3);
        UNIT_ASSERT(result->ListedDirs.contains("/Root/app"));
        UNIT_ASSERT(result->ListedDirs.contains("/Root/app/sub"));
        UNIT_ASSERT(result->ListedDirs.contains("/Root/app/sub/deeper"));

        auto notReplicated = SrcPaths(result->NotReplicatedObjects);
        Sort(notReplicated);
        UNIT_ASSERT_VALUES_EQUAL(notReplicated, (TVector<TString>{"/Root/app/db2", "/Root/app/topic"}));
        UNIT_ASSERT_VALUES_EQUAL(f.Calls("list:/Root/app/db2"), 0);
        UNIT_ASSERT_VALUES_EQUAL(f.Calls("list:/Root/app/.sys"), 0);
        UNIT_ASSERT_VALUES_EQUAL(f.Calls("table:/Root/app/.tmp_table"), 0);
        UNIT_ASSERT(result->Absent.empty());
    }

    Y_UNIT_TEST(RequestsCarryTheRoundTimeout) {
        TFixture f;
        f.State->Dirs["/Root/app"] = {Entry("t", EType::Table, 1, 5)};
        f.State->Tables["/Root/app/t"] = TableProto(false);
        auto result = f.Run(f.Request());
        UNIT_ASSERT_C(result->Success, result->Error);
        UNIT_ASSERT(result->Walked);
        UNIT_ASSERT(f.State->ClientTimeouts.size() >= 3);
        for (const auto timeout : f.State->ClientTimeouts) {
            UNIT_ASSERT_VALUES_EQUAL(timeout, TDuration::Seconds(5));
        }
    }

    Y_UNIT_TEST(UnchangedVersionSkipsTheWalk) {
        TFixture f;
        f.State->Paths["/Root"] = EType::Directory;
        f.State->Versions["/Root"] = 42;
        f.State->Dirs["/Root/app"] = {Entry("t", EType::Table, 1, 5)};

        auto request = f.Request({{"/Root/app/gone", "3"}});
        request.SourceDatabaseIdentity = "1:1"; // stored by an earlier walk
        request.KnownVersion = 42;
        request.WalkDue = false;
        auto result = f.Run(std::move(request));
        UNIT_ASSERT_C(result->Success, result->Error);
        UNIT_ASSERT(!result->Walked);
        UNIT_ASSERT_VALUES_EQUAL(result->Version.value_or(0), 42);
        UNIT_ASSERT(result->Objects.empty());
        UNIT_ASSERT(result->Absent.empty());
        UNIT_ASSERT_VALUES_EQUAL(f.Calls("path:/Root"), 1);
        UNIT_ASSERT_VALUES_EQUAL(f.Calls("path:/Root/app"), 0);
        UNIT_ASSERT_VALUES_EQUAL(f.Calls("list:/Root/app"), 0);
    }

    Y_UNIT_TEST(ChangedVersionWalks) {
        TFixture f;
        f.State->Paths["/Root"] = EType::Directory;
        f.State->Versions["/Root"] = 43;
        auto request = f.Request();
        request.KnownVersion = 42;
        request.WalkDue = false;
        auto result = f.Run(std::move(request));
        UNIT_ASSERT_C(result->Success, result->Error);
        UNIT_ASSERT(result->Walked);
        UNIT_ASSERT_VALUES_EQUAL(result->Version.value_or(0), 43);
        UNIT_ASSERT_VALUES_EQUAL(f.Calls("list:/Root/app"), 1);
    }

    Y_UNIT_TEST(ThrottledVersionChangeSkipsTheWalk) {
        TFixture f;
        f.State->Paths["/Root"] = EType::Directory;
        f.State->Versions["/Root"] = 43;
        auto request = f.Request();
        request.SourceDatabaseIdentity = "1:1"; // stored by an earlier walk
        request.KnownVersion = 42;
        request.WalkDue = false;
        request.VersionWalkAllowed = false;
        auto result = f.Run(std::move(request));
        UNIT_ASSERT_C(result->Success, result->Error);
        UNIT_ASSERT(!result->Walked);
        // The new version is not reported, so the next allowed round still walks.
        UNIT_ASSERT_VALUES_EQUAL(result->Version.value_or(0), 42);
        UNIT_ASSERT_VALUES_EQUAL(f.Calls("list:/Root/app"), 0);
    }

    Y_UNIT_TEST(ThrottleDoesNotDelayDueWalk) {
        TFixture f;
        f.State->Paths["/Root"] = EType::Directory;
        f.State->Versions["/Root"] = 43;
        auto request = f.Request();
        request.KnownVersion = 42;
        request.WalkDue = true;
        request.VersionWalkAllowed = false;
        auto result = f.Run(std::move(request));
        UNIT_ASSERT(result->Walked);
        UNIT_ASSERT_VALUES_EQUAL(result->Version.value_or(0), 43);
        UNIT_ASSERT_VALUES_EQUAL(f.Calls("list:/Root/app"), 1);
    }

    Y_UNIT_TEST(DueWalkIgnoresVersion) {
        TFixture f;
        f.State->Paths["/Root"] = EType::Directory;
        f.State->Versions["/Root"] = 42;
        auto request = f.Request();
        request.KnownVersion = 42;
        request.WalkDue = true;
        auto result = f.Run(std::move(request));
        UNIT_ASSERT(result->Walked);
        UNIT_ASSERT_VALUES_EQUAL(f.Calls("list:/Root/app"), 1);
    }

    Y_UNIT_TEST(SourceWithoutVersionIsWalked) {
        TFixture f;
        f.State->Paths["/Root"] = EType::Directory;
        auto request = f.Request();
        request.KnownVersion = 42;
        request.WalkDue = false;
        auto result = f.Run(std::move(request));
        UNIT_ASSERT_C(result->Success, result->Error);
        UNIT_ASSERT(result->Walked);
        UNIT_ASSERT(!result->Version);

        f.State->Versions["/Root"] = 42;
        f.State->Errors["path:/Root"].push_back(NYdb::EStatus::UNAUTHORIZED);
        auto deniedRequest = f.Request();
        deniedRequest.KnownVersion = 42;
        deniedRequest.WalkDue = false;
        auto denied = f.Run(std::move(deniedRequest));
        UNIT_ASSERT_C(denied->Success, denied->Error);
        UNIT_ASSERT(denied->Walked);
        UNIT_ASSERT(!denied->Version);
    }

    Y_UNIT_TEST(SilentVersionDescribeIsWalked) {
        TFixture f;
        f.State->Paths["/Root"] = EType::Directory;
        f.State->Versions["/Root"] = 42;
        f.State->Silent.insert("path:/Root");
        auto request = f.Request();
        request.KnownVersion = 42;
        request.WalkDue = false;
        auto result = f.Run(std::move(request));
        UNIT_ASSERT_C(result->Success, result->Error);
        UNIT_ASSERT(result->Walked);
        UNIT_ASSERT_VALUES_EQUAL(f.Calls("list:/Root/app"), 1);
    }

    Y_UNIT_TEST(StoredVersionIsReadBeforeTheWalk) {
        TFixture f;
        f.State->Paths["/Root"] = EType::Directory;
        f.State->Versions["/Root"] = 42;
        f.State->BumpOnList["/Root/app"] = "/Root";
        auto request = f.Request();
        request.KnownVersion = 41;
        auto result = f.Run(std::move(request));
        UNIT_ASSERT(result->Walked);
        UNIT_ASSERT_VALUES_EQUAL(result->Version.value_or(0), 42);
        UNIT_ASSERT_VALUES_EQUAL(f.State->Versions["/Root"], 43);
    }

    Y_UNIT_TEST(LowerVersionAlsoWalks) {
        TFixture f;
        f.State->Paths["/Root"] = EType::Directory;
        f.State->Versions["/Root"] = 42;
        auto request = f.Request();
        request.KnownVersion = 43;
        request.WalkDue = false;
        auto result = f.Run(std::move(request));
        UNIT_ASSERT(result->Walked);
        UNIT_ASSERT_VALUES_EQUAL(result->Version.value_or(0), 42);
    }

    Y_UNIT_TEST(SourceDatabaseIdentityIsReported) {
        TFixture f;
        f.State->Paths["/Root"] = EType::Directory;
        f.State->CreatedAt["/Root"] = {100, 1};
        auto result = f.Run(f.Request());
        UNIT_ASSERT_C(result->Success, result->Error);
        UNIT_ASSERT_VALUES_EQUAL(result->SourceDatabaseIdentity, "100:1");

        // A root without a plan step does not tell clusters apart.
        f.State->CreatedAt["/Root"] = {0, 1};
        result = f.Run(f.Request());
        UNIT_ASSERT_C(result->Success, result->Error);
        UNIT_ASSERT_VALUES_EQUAL(result->SourceDatabaseIdentity, "");
    }

    Y_UNIT_TEST(SameDatabaseIdentityWalks) {
        TFixture f;
        f.State->Paths["/Root"] = EType::Directory;
        f.State->CreatedAt["/Root"] = {100, 1};
        f.State->Dirs["/Root/app"] = {Entry("t", EType::Table, 1, 5)};
        auto request = f.Request({{"/Root/app/t", "5"}});
        request.SourceDatabaseIdentity = "100:1";
        auto result = f.Run(std::move(request));
        UNIT_ASSERT_C(result->Success, result->Error);
        UNIT_ASSERT(result->Walked);
        UNIT_ASSERT_VALUES_EQUAL(result->Objects.size(), 1);
    }

    // YDBBUGS-1535: the endpoint reaches another database with the same paths.
    Y_UNIT_TEST(ForeignDatabaseFailsRound) {
        for (const auto& [step, txId] : {std::make_pair<ui64, ui64>(200, 1), std::make_pair<ui64, ui64>(0, 1)}) {
            TFixture f;
            f.State->Paths["/Root"] = EType::Directory;
            f.State->CreatedAt["/Root"] = {step, txId};
            f.State->Versions["/Root"] = 42;
            f.State->Dirs["/Root/app"] = {Entry("t", EType::Table, 1, 9)};
            f.State->Tables["/Root/app/t"] = TableProto(false);
            auto request = f.Request({{"/Root/app/t", "5"}});
            request.SourceDatabaseIdentity = "100:1";
            request.KnownVersion = 42;
            request.WalkDue = false;
            auto result = f.Run(std::move(request));
            UNIT_ASSERT(!result->Success);
            UNIT_ASSERT_STRING_CONTAINS(result->Error, "Source database identity changed");
            UNIT_ASSERT_STRING_CONTAINS(result->Error, "100:1");
            UNIT_ASSERT(result->SourceMismatch);
            UNIT_ASSERT(result->Objects.empty());
            UNIT_ASSERT(result->Absent.empty());
            UNIT_ASSERT_VALUES_EQUAL(f.Calls("path:/Root/app"), 0);
            UNIT_ASSERT_VALUES_EQUAL(f.Calls("list:/Root/app"), 0);
        }
    }

    Y_UNIT_TEST(ScopeRootIdentityIsReported) {
        TFixture f;
        f.State->Paths["/Root"] = EType::Directory;
        f.State->CreatedAt["/Root"] = {0, 1}; // a tenant root
        f.State->CreatedAt["/Root/app"] = {100, 7};
        auto result = f.Run(f.Request());
        UNIT_ASSERT_C(result->Success, result->Error);
        UNIT_ASSERT_VALUES_EQUAL(result->SourceDatabaseIdentity, "");
        UNIT_ASSERT_VALUES_EQUAL(result->SourceRootIdentities.Value("/Root/app", ""), "100:7");

        // With a database identity too, the roots are checked: they vouch for the listings below them.
        f.State->CreatedAt["/Root"] = {50, 1};
        auto request = f.Request();
        request.SourceDatabaseIdentity = "50:1";
        request.SourceRootIdentities = {{"/Root/app", "100:7"}};
        result = f.Run(std::move(request));
        UNIT_ASSERT_C(result->Success, result->Error);
        UNIT_ASSERT_VALUES_EQUAL(result->SourceRootIdentities.Value("/Root/app", ""), "100:7");
        request = f.Request();
        request.SourceDatabaseIdentity = "50:1";
        request.SourceRootIdentities = {{"/Root/app", "1:1"}};
        result = f.Run(std::move(request));
        UNIT_ASSERT(!result->Success);
        UNIT_ASSERT(result->SourceMismatch);
        UNIT_ASSERT_STRING_CONTAINS(result->Error, "Source root identity changed: /Root/app was created at 1:1, now at 100:7");
    }

    // YDBBUGS-1535 for a tenant: its root has no plan step, so the scope root is checked.
    Y_UNIT_TEST(ForeignScopeRootFailsRound) {
        for (const auto& [step, txId] : {std::make_pair<ui64, ui64>(200, 7), std::make_pair<ui64, ui64>(0, 1)}) {
            TFixture f;
            f.State->Paths["/Root"] = EType::Directory;
            f.State->CreatedAt["/Root"] = {0, 1};
            f.State->CreatedAt["/Root/app"] = {step, txId};
            f.State->Dirs["/Root/app"] = {Entry("t", EType::Table, 1, 9)};
            f.State->Tables["/Root/app/t"] = TableProto(false);
            auto request = f.Request({{"/Root/app/t", "5"}});
            request.SourceRootIdentities = {{"/Root/app", "100:7"}};
            auto result = f.Run(std::move(request));
            UNIT_ASSERT(!result->Success);
            UNIT_ASSERT_STRING_CONTAINS(result->Error, "Source root identity changed: /Root/app was created at 100:7");
            UNIT_ASSERT(result->Objects.empty());
            UNIT_ASSERT(result->Absent.empty());
            UNIT_ASSERT_VALUES_EQUAL(f.Calls("list:/Root/app"), 0);
        }
    }

    Y_UNIT_TEST(KnownDatabaseIdentityNeedsTheDescribe) {
        {
            TFixture f;
            f.State->Paths["/Root"] = EType::Directory;
            f.State->CreatedAt["/Root"] = {100, 1};
            f.State->Errors["path:/Root"].push_back(NYdb::EStatus::UNAUTHORIZED);
            auto request = f.Request();
            request.SourceDatabaseIdentity = "100:1";
            auto result = f.Run(std::move(request));
            UNIT_ASSERT(!result->Success);
            UNIT_ASSERT_STRING_CONTAINS(result->Error, "Cannot describe source database /Root");
            UNIT_ASSERT_VALUES_EQUAL(f.Calls("list:/Root/app"), 0);
        }
        {
            TFixture f;
            f.State->Paths["/Root"] = EType::Directory;
            f.State->CreatedAt["/Root"] = {100, 1};
            f.State->Silent.insert("path:/Root");
            auto request = f.Request();
            request.SourceDatabaseIdentity = "100:1";
            auto result = f.Run(std::move(request));
            UNIT_ASSERT(!result->Success);
            UNIT_ASSERT_STRING_CONTAINS(result->Error, "timeout");
            UNIT_ASSERT_VALUES_EQUAL(f.Calls("list:/Root/app"), 0);
        }
        {
            TFixture f;
            f.State->Paths["/Root"] = EType::Directory;
            f.State->CreatedAt["/Root"] = {100, 1};
            f.State->Errors["path:/Root"].push_back(NYdb::EStatus::UNAVAILABLE);
            auto request = f.Request();
            request.SourceDatabaseIdentity = "100:1";
            auto result = f.Run(std::move(request));
            UNIT_ASSERT_C(result->Success, result->Error);
            UNIT_ASSERT_VALUES_EQUAL(f.Calls("path:/Root"), 3); // a retry and the check after the walk
        }
    }

    // A tenant root has no plan step: its .sys directory tells tenants apart, also when the scope is the root itself.
    Y_UNIT_TEST(TenantRootScopeUsesSysDir) {
        auto setup = [](TFixture& f, ui64 sysStep) {
            f.State->Paths["/Root"] = EType::Directory;
            f.State->CreatedAt["/Root"] = {0, 1};
            f.State->Dirs["/Root"] = {Entry("t", EType::Table, 1, 9)};
            if (sysStep) {
                f.State->Paths["/Root/.sys"] = EType::Directory;
                f.State->CreatedAt["/Root/.sys"] = {sysStep, 5};
                f.State->Dirs["/Root"].push_back(Entry(".sys", EType::Directory, sysStep, 5));
            }
            f.State->Tables["/Root/t"] = TableProto(false);
        };
        auto request = [](TFixture& f) {
            auto request = f.Request({{"/Root/t", "9"}});
            request.Roots = {{"/Root", "/Dst"}};
            return request;
        };
        {
            TFixture f;
            setup(f, 300);
            auto result = f.Run(request(f));
            UNIT_ASSERT_C(result->Success, result->Error);
            UNIT_ASSERT_VALUES_EQUAL(result->SourceDatabaseIdentity, ".sys:300:5");
        }
        for (const ui64 sysStep : {400, 0}) {
            TFixture f;
            setup(f, sysStep);
            auto req = request(f);
            req.SourceDatabaseIdentity = ".sys:300:5";
            auto result = f.Run(std::move(req));
            UNIT_ASSERT(!result->Success);
            UNIT_ASSERT_STRING_CONTAINS(result->Error, "Source database identity changed: /Root/.sys was created at 300:5");
            UNIT_ASSERT_VALUES_EQUAL(f.Calls("list:/Root"), 0);
        }
    }

    // An idle poll must not store a new database identity before a walk checks the stored roots.
    Y_UNIT_TEST(NewDatabaseIdentityWalks) {
        for (const ui64 rootStep : {100, 300}) {
            TFixture f;
            f.State->Paths["/Root"] = EType::Directory;
            f.State->CreatedAt["/Root"] = {200, 1};
            f.State->Versions["/Root"] = 42;
            f.State->CreatedAt["/Root/app"] = {rootStep, 7};
            auto request = f.Request();
            request.SourceRootIdentities = {{"/Root/app", "100:7"}};
            request.KnownVersion = 42;
            request.WalkDue = false;
            auto result = f.Run(std::move(request));
            if (rootStep == 100) {
                UNIT_ASSERT_C(result->Success, result->Error);
                UNIT_ASSERT(result->Walked);
                UNIT_ASSERT_VALUES_EQUAL(result->SourceDatabaseIdentity, "200:1");
            } else {
                UNIT_ASSERT(!result->Success);
                UNIT_ASSERT_STRING_CONTAINS(result->Error, "Source root identity changed: /Root/app");
            }
        }
    }

    // The source switches after the identity check: the walk's listings are not trusted.
    Y_UNIT_TEST(SourceSwitchDuringWalkFailsRound) {
        {
            TFixture f;
            f.State->Paths["/Root"] = EType::Directory;
            f.State->CreatedAt["/Root"] = {100, 1};
            f.State->SwitchOnList["/Root/app"] = {"/Root", {200, 1}};
            f.State->Dirs["/Root/app"] = {Entry("t", EType::Table, 1, 9)};
            f.State->Tables["/Root/app/t"] = TableProto(false);
            auto request = f.Request({{"/Root/app/t", "5"}});
            request.SourceDatabaseIdentity = "100:1";
            auto result = f.Run(std::move(request));
            UNIT_ASSERT(!result->Success);
            UNIT_ASSERT_STRING_CONTAINS(result->Error, "Source database identity changed during the walk: /Root was created at 100:1, now at 200:1");
        }
        {
            TFixture f;
            f.State->Paths["/Root"] = EType::Directory;
            f.State->CreatedAt["/Root"] = {0, 1};
            f.State->CreatedAt["/Root/app"] = {100, 7};
            f.State->SwitchOnList["/Root/app"] = {"/Root/app", {200, 7}};
            f.State->Dirs["/Root/app"] = {Entry("t", EType::Table, 1, 9)};
            f.State->Tables["/Root/app/t"] = TableProto(false);
            auto request = f.Request({{"/Root/app/t", "5"}});
            request.SourceRootIdentities = {{"/Root/app", "100:7"}};
            auto result = f.Run(std::move(request));
            UNIT_ASSERT(!result->Success);
            UNIT_ASSERT_STRING_CONTAINS(result->Error, "Source listing of /Root/app is from another database: created at 100:7, listed at 200:7");
        }
    }

    // A→B→A: describes reach A, listings reach B; checks at both ends of the walk pass, the listings must not.
    Y_UNIT_TEST(ForeignListingBetweenChecksFailsRound) {
        auto setup = [](TFixture& f) {
            f.State->Paths["/Root"] = EType::Directory;
            f.State->CreatedAt["/Root"] = {100, 1};
            f.State->CreatedAt["/Root/app"] = {100, 7};
            f.State->Tables["/Root/app/t"] = TableProto(false);
            f.State->Tables["/Root/app/sub/t"] = TableProto(false);
        };
        auto request = [](TFixture& f, TVector<TSchemaRoundRequest::TKnown> known) {
            auto request = f.Request(std::move(known));
            request.SourceDatabaseIdentity = "100:1";
            request.SourceRootIdentities = {{"/Root/app", "100:7"}};
            return request;
        };
        {
            // B serves the scope root listing: another table at a known path.
            TFixture f;
            setup(f);
            f.State->ListedSelf["/Root/app"] = {200, 7};
            f.State->Dirs["/Root/app"] = {Entry("t", EType::Table, 1, 9)};
            auto result = f.Run(request(f, {{"/Root/app/t", "5"}}));
            UNIT_ASSERT(!result->Success);
            UNIT_ASSERT(result->SourceMismatch);
            UNIT_ASSERT_STRING_CONTAINS(result->Error, "Source listing of /Root/app is from another database: created at 100:7, listed at 200:7");
            UNIT_ASSERT(result->Objects.empty());
            UNIT_ASSERT_VALUES_EQUAL(f.Calls("path:/Root"), 1);
        }
        {
            // B serves a subdirectory listing: the parent listing vouches for the subdirectory.
            TFixture f;
            setup(f);
            f.State->Dirs["/Root/app"] = {Entry("sub", EType::Directory, 100, 8)};
            f.State->CreatedAt["/Root/app/sub"] = {100, 8};
            f.State->ListedSelf["/Root/app/sub"] = {200, 8};
            f.State->Dirs["/Root/app/sub"] = {Entry("t", EType::Table, 1, 9)};
            auto result = f.Run(request(f, {{"/Root/app/sub/t", "5"}}));
            UNIT_ASSERT(!result->Success);
            UNIT_ASSERT_STRING_CONTAINS(result->Error, "Source listing of /Root/app/sub is from another database: created at 100:8, listed at 200:8");
            UNIT_ASSERT(result->Objects.empty());

            // A's own listing passes.
            f.State->ListedSelf.clear();
            f.State->Calls.clear();
            result = f.Run(request(f, {{"/Root/app/sub/t", "9"}}));
            UNIT_ASSERT_C(result->Success, result->Error);
            UNIT_ASSERT_VALUES_EQUAL(result->Objects.size(), 1);
        }
        {
            // A tenant root scope: B's listing has its own .sys.
            TFixture f;
            f.State->Paths["/Root"] = EType::Directory;
            f.State->CreatedAt["/Root"] = {0, 1};
            f.State->Paths["/Root/.sys"] = EType::Directory;
            f.State->CreatedAt["/Root/.sys"] = {300, 5};
            f.State->Dirs["/Root"] = {Entry(".sys", EType::Directory, 400, 5), Entry("t", EType::Table, 1, 9)};
            f.State->Tables["/Root/t"] = TableProto(false);
            auto req = f.Request({{"/Root/t", "5"}});
            req.Roots = {{"/Root", "/Dst"}};
            req.SourceDatabaseIdentity = ".sys:300:5";
            auto result = f.Run(std::move(req));
            UNIT_ASSERT(!result->Success);
            UNIT_ASSERT_STRING_CONTAINS(result->Error, "Source listing of /Root is from another database: /Root/.sys was created at 300:5, now at 400:5");
            UNIT_ASSERT(result->Objects.empty());
        }
    }

    // A first walk that nothing identifies must not hand its objects to the controller.
    Y_UNIT_TEST(UnidentifiedSourceFailsFirstWalk) {
        auto setup = [](TFixture& f) {
            f.State->Paths["/Root"] = EType::Directory;
            f.State->CreatedAt["/Root"] = {0, 1};
            f.State->Paths["/Root/.sys"] = EType::Directory;
            f.State->CreatedAt["/Root/.sys"] = {300, 5};
            f.State->Dirs["/Root"] = {Entry("t", EType::Table, 1, 9)};
            f.State->Tables["/Root/t"] = TableProto(false);
        };
        auto request = [](TFixture& f) {
            auto request = f.Request();
            request.Roots = {{"/Root", "/Dst"}};
            return request;
        };
        {
            TFixture f;
            setup(f);
            f.State->Silent.insert("path:/Root/.sys");
            auto result = f.Run(request(f));
            UNIT_ASSERT(!result->Success);
            UNIT_ASSERT_STRING_CONTAINS(result->Error, "Cannot identify source database /Root");
            UNIT_ASSERT(result->Objects.empty());
        }
        {
            TFixture f;
            setup(f);
            for (int i = 0; i < 6; ++i) {
                f.State->Errors["path:/Root/.sys"].push_back(NYdb::EStatus::UNAVAILABLE);
            }
            auto result = f.Run(request(f));
            UNIT_ASSERT(!result->Success);
            UNIT_ASSERT_STRING_CONTAINS(result->Error, "Cannot identify source database /Root");
        }
        {
            // No .sys at all is an answer: such a source has no fence (residual).
            TFixture f;
            setup(f);
            f.State->Paths.erase("/Root/.sys");
            auto result = f.Run(request(f));
            UNIT_ASSERT_C(result->Success, result->Error);
            UNIT_ASSERT_VALUES_EQUAL(result->SourceDatabaseIdentity, "");
        }
    }

    // A domain root can get a plan step on its first ALTER SUBDOMAIN: .sys stays the identity it gave.
    Y_UNIT_TEST(SysDirIdentityKeptWhenRootGetsStep) {
        for (const ui64 sysStep : {300, 400}) {
            TFixture f;
            f.State->Paths["/Root"] = EType::Directory;
            f.State->CreatedAt["/Root"] = {500, 1};
            f.State->Paths["/Root/.sys"] = EType::Directory;
            f.State->CreatedAt["/Root/.sys"] = {sysStep, 5};
            auto request = f.Request();
            request.SourceDatabaseIdentity = ".sys:300:5";
            auto result = f.Run(std::move(request));
            if (sysStep == 300) {
                UNIT_ASSERT_C(result->Success, result->Error);
                UNIT_ASSERT_VALUES_EQUAL(result->SourceDatabaseIdentity, ".sys:300:5");
            } else {
                UNIT_ASSERT(!result->Success);
                UNIT_ASSERT_STRING_CONTAINS(result->Error, "Source database identity changed: /Root/.sys was created at 300:5, now at 400:5");
            }
        }
    }

    // A paused replication checks the stored identities for a waiting stream create, and lists nothing.
    Y_UNIT_TEST(VerifyOnlyChecksStoredIdentities) {
        for (const ui64 step : {100, 200}) {
            TFixture f;
            f.State->Paths["/Root"] = EType::Directory;
            f.State->CreatedAt["/Root"] = {step, 1};
            f.State->Versions["/Root"] = 43;
            auto request = f.Request({{"/Root/app/t", "5"}});
            request.SourceDatabaseIdentity = "100:1";
            request.KnownVersion = 42;
            request.VerifyOnly = true;
            auto result = f.Run(std::move(request));
            UNIT_ASSERT_VALUES_EQUAL(f.Calls("list:/Root/app"), 0);
            UNIT_ASSERT_VALUES_EQUAL(f.Calls("path:/Root/app"), 0);
            UNIT_ASSERT_VALUES_EQUAL(f.Calls("path:/Root/app/t"), 0);
            if (step == 100) {
                UNIT_ASSERT_C(result->Success, result->Error);
                UNIT_ASSERT(!result->Walked);
                UNIT_ASSERT(!result->Version);
            } else {
                UNIT_ASSERT(!result->Success);
                UNIT_ASSERT(result->SourceMismatch);
                UNIT_ASSERT_STRING_CONTAINS(result->Error, "Source database identity changed: /Root was created at 100:1, now at 200:1");
            }
        }
        {
            TFixture f;
            f.State->CreatedAt["/Root/app"] = {300, 7};
            auto request = f.Request();
            request.SourceRootIdentities = {{"/Root/app", "100:7"}};
            request.VerifyOnly = true;
            auto result = f.Run(std::move(request));
            UNIT_ASSERT(!result->Success);
            UNIT_ASSERT_STRING_CONTAINS(result->Error, "Source root identity changed: /Root/app was created at 100:7, now at 300:7");
            UNIT_ASSERT_VALUES_EQUAL(f.Calls("list:/Root/app"), 0);
        }
        {
            // The database still matches, but the scope root was replaced: the stored root is checked too.
            TFixture f;
            f.State->Paths["/Root"] = EType::Directory;
            f.State->CreatedAt["/Root"] = {100, 1};
            f.State->CreatedAt["/Root/app"] = {300, 7};
            auto request = f.Request();
            request.SourceDatabaseIdentity = "100:1";
            request.SourceRootIdentities = {{"/Root/app", "100:7"}};
            request.VerifyOnly = true;
            auto result = f.Run(std::move(request));
            UNIT_ASSERT(!result->Success);
            UNIT_ASSERT(result->SourceMismatch);
            UNIT_ASSERT_STRING_CONTAINS(result->Error, "Source root identity changed: /Root/app was created at 100:7, now at 300:7");
            UNIT_ASSERT_VALUES_EQUAL(f.Calls("path:/Root"), 1);
        }
        {
            // A catalog from before identities were stored has nothing to verify: no check, no success.
            TFixture f;
            f.State->Paths["/Root"] = EType::Directory;
            f.State->CreatedAt["/Root"] = {100, 1};
            auto request = f.Request({{"/Root/app/t", "5"}});
            request.VerifyOnly = true;
            auto result = f.Run(std::move(request));
            UNIT_ASSERT(!result->Success);
            UNIT_ASSERT_STRING_CONTAINS(result->Error, "No stored source identity to verify");
            UNIT_ASSERT(result->SourceDatabaseIdentity.empty());
            UNIT_ASSERT(result->SourceRootIdentities.empty());
        }
    }

    // A first walk ties the scope root to the database it identified: a root and listing from B do not count for A.
    Y_UNIT_TEST(FirstWalkTiesScopeRootToDatabase) {
        auto setup = [](TFixture& f) {
            f.State->Paths["/Root"] = EType::Directory;
            f.State->CreatedAt["/Root"] = {100, 1}; // A answers the database describe and its recheck
            f.State->CreatedAt["/Root/app"] = {200, 7}; // B answers the root describe and its listing
            f.State->Dirs["/Root/app"] = {Entry("t", EType::Table, 1, 9)};
            f.State->Tables["/Root/app/t"] = TableProto(false);
        };
        auto fails = [](TFixture& f, TSchemaRoundRequest request, const TString& error) {
            auto result = f.Run(std::move(request));
            UNIT_ASSERT(!result->Success);
            UNIT_ASSERT(result->SourceMismatch);
            UNIT_ASSERT_STRING_CONTAINS(result->Error, error);
            UNIT_ASSERT(result->Objects.empty());
            UNIT_ASSERT_VALUES_EQUAL(f.Calls("list:/Root/app"), 0);
        };
        const TString notInDatabase = "Source root /Root/app is not in the described database: described at 200:7, listed at 100:7";
        {
            // A lists the database: its app is another directory.
            TFixture f;
            setup(f);
            f.State->Dirs["/Root"] = {Entry("app", EType::Directory, 100, 7)};
            fails(f, f.Request({{"/Root/app/t", "5"}}), notInDatabase);

            // A stored root identity, with a database identity still to adopt, is tied the same way.
            auto request = f.Request({{"/Root/app/t", "5"}});
            request.SourceRootIdentities = {{"/Root/app", "200:7"}};
            fails(f, std::move(request), notInDatabase);
        }
        {
            // B lists the database too.
            TFixture f;
            setup(f);
            f.State->ListedSelf["/Root"] = {200, 1};
            f.State->Dirs["/Root"] = {Entry("app", EType::Directory, 200, 7)};
            fails(f, f.Request(), "Source listing of /Root is from another database: created at 100:1, listed at 200:1");
        }
        {
            // A tenant database: the .sys child of the listing ties it.
            TFixture f;
            setup(f);
            f.State->CreatedAt["/Root"] = {0, 1};
            f.State->Paths["/Root/.sys"] = EType::Directory;
            f.State->CreatedAt["/Root/.sys"] = {300, 5};
            f.State->Dirs["/Root"] = {Entry(".sys", EType::Directory, 400, 5), Entry("app", EType::Directory, 200, 7)};
            fails(f, f.Request(), "Source listing of /Root is from another database: /Root/.sys was created at 300:5, now at 400:5");
        }
        {
            // One database answers everything: the root identity is stored, and later walks need no ancestor listing.
            TFixture f;
            setup(f);
            f.State->Dirs["/Root"] = {Entry("app", EType::Directory, 200, 7)};
            auto result = f.Run(f.Request());
            UNIT_ASSERT_C(result->Success, result->Error);
            UNIT_ASSERT_VALUES_EQUAL(result->SourceDatabaseIdentity, "100:1");
            UNIT_ASSERT_VALUES_EQUAL(result->SourceRootIdentities.Value("/Root/app", ""), "200:7");
            UNIT_ASSERT_VALUES_EQUAL(result->Objects.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(f.Calls("list:/Root"), 1);

            auto request = f.Request();
            request.SourceDatabaseIdentity = "100:1";
            request.SourceRootIdentities = {{"/Root/app", "200:7"}};
            result = f.Run(std::move(request));
            UNIT_ASSERT_C(result->Success, result->Error);
            UNIT_ASSERT_VALUES_EQUAL(f.Calls("list:/Root"), 1);
        }
    }

    // Only listings tie a nested root to the database: an unlistable ancestor fails the round and names the grant.
    Y_UNIT_TEST(AncestorListingNeedsDescribeSchema) {
        TFixture f;
        f.State->Paths["/Root"] = EType::Directory;
        f.State->CreatedAt["/Root"] = {100, 1};
        f.State->Dirs["/Root"] = {Entry("team", EType::Directory, 100, 5)};
        f.State->Paths["/Root/team/src"] = EType::Directory;
        f.State->CreatedAt["/Root/team/src"] = {100, 7};
        f.State->Dirs["/Root/team/src"] = {};
        f.State->Errors["list:/Root/team"] = TDeque<NYdb::EStatus>(10, NYdb::EStatus::UNAUTHORIZED);

        auto request = f.Request();
        request.Roots = {{"/Root/team/src", "/Dst/src"}};
        auto result = f.Run(std::move(request));
        UNIT_ASSERT(!result->Success);
        UNIT_ASSERT(!result->SourceMismatch);
        UNIT_ASSERT_STRING_CONTAINS(result->Error, "Cannot list /Root/team to check source root /Root/team/src");
        UNIT_ASSERT_STRING_CONTAINS(result->Error, "Source root check needs DescribeSchema on /Root/team");
        UNIT_ASSERT_VALUES_EQUAL(f.Calls("list:/Root/team/src"), 0);
    }

    // A answers the database describe and its recheck; B, a tenant, the root describe and listing at the same path.
    Y_UNIT_TEST(DatabaseScopeRootWithoutStepIsMismatch) {
        TFixture f;
        f.State->Paths["/Root"] = EType::Directory;
        f.State->CreatedAt["/Root"] = {100, 1};
        f.State->DescribedAs["/Root"] = {{100, 1}, {0, 1}};
        f.State->ListedSelf["/Root"] = {0, 1};
        f.State->Dirs["/Root"] = {Entry("t", EType::Table, 1, 9)};
        f.State->Tables["/Root/t"] = TableProto(false);
        auto request = f.Request({{"/Root/t", "5"}});
        request.Roots = {{"/Root", "/Dst"}};
        auto result = f.Run(std::move(request));
        UNIT_ASSERT(!result->Success);
        UNIT_ASSERT(result->SourceMismatch);
        UNIT_ASSERT_STRING_CONTAINS(result->Error, "Source root /Root is not the described database: /Root was created at 100:1, now at unknown");
        UNIT_ASSERT(result->Objects.empty());
        UNIT_ASSERT_VALUES_EQUAL(f.Calls("list:/Root"), 0);
    }

    // The ancestor listing of an inner root records A's /Root/a before the outer root's describe comes from B.
    Y_UNIT_TEST(OverlappingRootsCompareDescribedIdentity) {
        TFixture f;
        f.State->Paths["/Root"] = EType::Directory;
        f.State->CreatedAt["/Root"] = {100, 1};
        f.State->Paths["/Root/a"] = EType::Directory;
        f.State->CreatedAt["/Root/a"] = {200, 5}; // B's describe
        f.State->ListedSelf["/Root/a"] = {100, 5};
        f.State->Dirs["/Root"] = {Entry("a", EType::Directory, 100, 5)};
        f.State->Dirs["/Root/a"] = {Entry("b", EType::Directory, 100, 6)};
        f.State->Paths["/Root/a/b"] = EType::Directory;
        f.State->CreatedAt["/Root/a/b"] = {100, 6};
        f.State->Dirs["/Root/a/b"] = {};
        f.State->Errors["path:/Root/a"] = {NYdb::EStatus::UNAVAILABLE}; // the outer describe answers after the listings
        auto request = f.Request();
        request.Roots = {{"/Root/a/b", "/Dst/b"}, {"/Root/a", "/Dst/a"}};
        auto result = f.Run(std::move(request));
        UNIT_ASSERT(!result->Success);
        UNIT_ASSERT(result->SourceMismatch);
        UNIT_ASSERT_STRING_CONTAINS(result->Error, "Source directory /Root/a answered as created at 100:5 and at 200:5");
        UNIT_ASSERT(result->SourceRootIdentities.empty());
    }

    // Sibling roots share one listing of their parent and are each checked against it.
    Y_UNIT_TEST(SiblingRootsShareAncestorListing) {
        auto setup = [](TFixture& f) {
            f.State->Paths["/Root"] = EType::Directory;
            f.State->CreatedAt["/Root"] = {100, 1};
            for (const auto* name : {"a", "b", "c"}) {
                const auto path = TString("/Root/") + name;
                f.State->Paths[path] = EType::Directory;
                f.State->CreatedAt[path] = {100, 10 + ui64(name[0] - 'a')};
                f.State->Dirs[path] = {};
            }
        };
        auto request = [](TFixture& f) {
            auto request = f.Request();
            request.Roots = {{"/Root/a", "/Dst/a"}, {"/Root/b", "/Dst/b"}, {"/Root/c", "/Dst/c"}};
            return request;
        };
        {
            TFixture f;
            setup(f);
            auto result = f.Run(request(f));
            UNIT_ASSERT_C(result->Success, result->Error);
            UNIT_ASSERT_VALUES_EQUAL(f.Calls("list:/Root"), 1);
            UNIT_ASSERT_VALUES_EQUAL(result->SourceRootIdentities.Value("/Root/c", ""), "100:12");
        }
        {
            // B describes c: the shared listing still checks it.
            TFixture f;
            setup(f);
            f.State->CreatedAt["/Root/c"] = {200, 12};
            f.State->ListedSelf["/Root/c"] = {200, 12};
            f.State->Dirs["/Root"] = {Entry("a", EType::Directory, 100, 10), Entry("b", EType::Directory, 100, 11),
                Entry("c", EType::Directory, 100, 12)};
            auto result = f.Run(request(f));
            UNIT_ASSERT(!result->Success);
            UNIT_ASSERT(result->SourceMismatch);
            UNIT_ASSERT_STRING_CONTAINS(result->Error, "Source root /Root/c is not in the described database: described at 200:12, listed at 100:12");
            UNIT_ASSERT_VALUES_EQUAL(f.Calls("list:/Root"), 1);
            UNIT_ASSERT_VALUES_EQUAL(f.Calls("list:/Root/c"), 0);
        }
    }

    Y_UNIT_TEST(VersionCoverage) {
        TFixture f;
        f.State->Paths["/Root"] = EType::Directory;
        f.State->Versions["/Root"] = 42;
        UNIT_ASSERT(f.Run(f.Request())->VersionCoversScope);

        f.State->Paths["/Root/db"] = EType::SubDomain;
        f.State->Dirs["/Root/db"] = {};
        auto nested = f.Request();
        nested.Roots = {{"/Root/db", "/Dst/db"}};
        UNIT_ASSERT(!f.Run(std::move(nested))->VersionCoversScope);

        auto outside = f.Request();
        outside.SourceDatabase = "/Other";
        f.State->Paths["/Other"] = EType::Directory;
        UNIT_ASSERT(!f.Run(std::move(outside))->VersionCoversScope);
    }

    Y_UNIT_TEST(EmptyRoot) {
        TFixture f;
        auto result = f.Run(f.Request());
        UNIT_ASSERT_C(result->Success, result->Error);
        UNIT_ASSERT(result->Objects.empty());
        UNIT_ASSERT(result->ListedDirs.contains("/Root/app"));
    }

    Y_UNIT_TEST(DatabaseRoot) {
        TFixture f;
        f.State->Paths["/Root/db"] = EType::SubDomain;
        f.State->Dirs["/Root/db"] = {Entry("t", EType::Table, 1, 5)};
        f.State->Tables["/Root/db/t"] = TableProto(false);

        auto request = f.Request();
        request.Roots = {{"/Root/db", "/Dst/db"}};
        auto result = f.Run(std::move(request));
        UNIT_ASSERT_C(result->Success, result->Error);
        UNIT_ASSERT_VALUES_EQUAL(FindTable(*result, "/Root/db/t").Targets.size(), 1);
    }

    Y_UNIT_TEST(KnownTableAbsentIsGone) {
        TFixture f;
        f.State->Dirs["/Root/app"] = {Entry("kept", EType::Table, 1, 5)};

        auto result = f.Run(f.Request({{"/Root/app/kept", "5"}, {"/Root/app/old", "4"}}));
        UNIT_ASSERT_C(result->Success, result->Error);
        UNIT_ASSERT_VALUES_EQUAL(result->Absent.size(), 1);
        UNIT_ASSERT(FindAbsent(*result, "/Root/app/old").Gone);
        UNIT_ASSERT_VALUES_EQUAL(f.Calls("path:/Root/app/old"), 1);
        UNIT_ASSERT_VALUES_EQUAL(f.Calls("path:/Root/app/kept"), 0);
        UNIT_ASSERT_VALUES_EQUAL(f.Calls("table:/Root/app/kept"), 0);
    }

    Y_UNIT_TEST(KnownTableUnderDroppedDirectoryIsGone) {
        TFixture f;
        auto result = f.Run(f.Request({{"/Root/app/dir/old", "4"}, {"/Outside/t", "1"}}));
        UNIT_ASSERT_C(result->Success, result->Error);
        UNIT_ASSERT_VALUES_EQUAL(result->Absent.size(), 1);
        UNIT_ASSERT(FindAbsent(*result, "/Root/app/dir/old").Gone);
        UNIT_ASSERT_VALUES_EQUAL(f.Calls("path:/Outside/t"), 0);
    }

    Y_UNIT_TEST(KnownTableStillDescribedIsNotGone) {
        TFixture f;
        f.State->Paths["/Root/app/old"] = EType::Table;

        auto result = f.Run(f.Request({{"/Root/app/old", "4"}}));
        UNIT_ASSERT_C(result->Success, result->Error);
        UNIT_ASSERT(!FindAbsent(*result, "/Root/app/old").Gone);
    }

    Y_UNIT_TEST(KnownTablePathTakenByAnotherKindIsGone) {
        for (const auto type : {EType::Directory, EType::ColumnTable, EType::Topic}) {
            TFixture f;
            f.State->Paths["/Root/app/old"] = type;
            f.State->Dirs["/Root/app"] = {Entry("old", type)};
            f.State->Dirs["/Root/app/old"] = {};

            auto result = f.Run(f.Request({{"/Root/app/old", "4"}}));
            UNIT_ASSERT_C(result->Success, result->Error);
            UNIT_ASSERT_C(FindAbsent(*result, "/Root/app/old").Gone, static_cast<int>(type));
        }
    }

    Y_UNIT_TEST(TransientDescribeErrorIsNotGone) {
        {
            TFixture f;
            f.State->Paths["/Root/app/old"] = EType::Table;
            f.State->Errors["path:/Root/app/old"] = {NYdb::EStatus::UNAVAILABLE, NYdb::EStatus::OVERLOADED};

            auto result = f.Run(f.Request({{"/Root/app/old", "4"}}));
            UNIT_ASSERT_C(result->Success, result->Error);
            UNIT_ASSERT(!FindAbsent(*result, "/Root/app/old").Gone);
            UNIT_ASSERT_VALUES_EQUAL(f.Calls("path:/Root/app/old"), 3);
        }
        {
            TFixture f;
            f.State->Errors["path:/Root/app/old"] = TDeque<NYdb::EStatus>(20, NYdb::EStatus::UNAVAILABLE);

            auto result = f.Run(f.Request({{"/Root/app/old", "4"}}));
            UNIT_ASSERT_C(result->Success, result->Error);
            UNIT_ASSERT(!FindAbsent(*result, "/Root/app/old").Gone);
            UNIT_ASSERT_STRING_CONTAINS(result->Error, "Cannot check /Root/app/old");
            UNIT_ASSERT(!result->VersionCoversScope);
        }
        {
            TFixture f;
            f.State->Errors["path:/Root/app/old"] = {NYdb::EStatus::UNAUTHORIZED};

            auto result = f.Run(f.Request({{"/Root/app/old", "4"}}));
            UNIT_ASSERT_C(result->Success, result->Error);
            UNIT_ASSERT(!FindAbsent(*result, "/Root/app/old").Gone);
            UNIT_ASSERT_STRING_CONTAINS(result->Error, "Cannot check /Root/app/old");
            UNIT_ASSERT(!result->VersionCoversScope);
        }
    }

    Y_UNIT_TEST(CheckKnownErrorKeepsTheRoundUnderStrictPolicy) {
        for (const auto& errors : {TDeque<NYdb::EStatus>{NYdb::EStatus::UNAUTHORIZED},
                                   TDeque<NYdb::EStatus>(20, NYdb::EStatus::UNAVAILABLE)}) {
            TFixture f;
            f.Runtime.GetAppData().ReplicationConfig.SetSchemaSyncErrorPolicy(
                NKikimrReplication::TReplicationDefaults::SCHEMA_SYNC_ERROR_POLICY_FAIL_REPLICATION);
            f.State->Paths["/Root"] = EType::Directory;
            f.State->Versions["/Root"] = 42;
            f.State->Paths["/Root/app/old"] = EType::Table;
            f.State->Dirs["/Root/app"] = {Entry("t", EType::Table, 1, 5)};
            f.State->Tables["/Root/app/t"] = TableProto(false);
            f.State->Errors["path:/Root/app/old"] = errors;

            auto result = f.Run(f.Request({{"/Root/app/old", "4"}}));
            UNIT_ASSERT_C(result->Success, result->Error);
            UNIT_ASSERT(!FindAbsent(*result, "/Root/app/old").Gone);
            UNIT_ASSERT_VALUES_EQUAL(FindTable(*result, "/Root/app/t").Targets.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(result->Error, "");
            UNIT_ASSERT_VALUES_EQUAL(result->Version.value_or(0), 42);
        }
    }

    // The SDK's own deadline on the last check attempt is handled like the local timer.
    Y_UNIT_TEST(CheckKnownDeadlineKeepsTheRoundPartial) {
        for (const bool strict : {false, true}) {
            TFixture f;
            if (strict) {
                f.Runtime.GetAppData().ReplicationConfig.SetSchemaSyncErrorPolicy(
                    NKikimrReplication::TReplicationDefaults::SCHEMA_SYNC_ERROR_POLICY_FAIL_REPLICATION);
            }
            f.State->Paths["/Root"] = EType::Directory;
            f.State->Versions["/Root"] = 42;
            f.State->Paths["/Root/app/old"] = EType::Table;
            f.State->Dirs["/Root/app"] = {Entry("t", EType::Table, 1, 5)};
            f.State->Tables["/Root/app/t"] = TableProto(false);
            f.State->Errors["path:/Root/app/old"] = TDeque<NYdb::EStatus>(6, NYdb::EStatus::CLIENT_DEADLINE_EXCEEDED);

            auto result = f.Run(f.Request({{"/Root/app/old", "4"}}));
            UNIT_ASSERT_VALUES_EQUAL(f.Calls("path:/Root/app/old"), 6);
            UNIT_ASSERT_C(result->Success, result->Error);
            UNIT_ASSERT(!FindAbsent(*result, "/Root/app/old").Gone);
            UNIT_ASSERT_VALUES_EQUAL(FindTable(*result, "/Root/app/t").Targets.size(), 1);
            if (strict) {
                // As before the policy existed: the round stays a full walk.
                UNIT_ASSERT_VALUES_EQUAL(result->Error, "");
                UNIT_ASSERT_VALUES_EQUAL(result->Version.value_or(0), 42);
                continue;
            }
            UNIT_ASSERT_STRING_CONTAINS(result->Error, "Cannot check /Root/app/old");
            UNIT_ASSERT(!FindAbsent(*result, "/Root/app/old").Gone);
            UNIT_ASSERT_VALUES_EQUAL(FindTable(*result, "/Root/app/t").Targets.size(), 1);
            UNIT_ASSERT(!result->Version);
            UNIT_ASSERT(!result->VersionCoversScope);
        }
    }

    Y_UNIT_TEST(TransientListingErrorIsRetried) {
        TFixture f;
        f.State->Dirs["/Root/app"] = {Entry("t", EType::Table, 1, 5)};
        f.State->Tables["/Root/app/t"] = TableProto(false);
        f.State->Errors["list:/Root/app"] = {NYdb::EStatus::UNAVAILABLE};
        f.State->Errors["table:/Root/app/t"] = {NYdb::EStatus::OVERLOADED};

        auto result = f.Run(f.Request());
        UNIT_ASSERT_C(result->Success, result->Error);
        UNIT_ASSERT_VALUES_EQUAL(FindTable(*result, "/Root/app/t").Targets.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(f.Calls("list:/Root/app"), 2);
        UNIT_ASSERT_VALUES_EQUAL(f.Calls("table:/Root/app/t"), 2);
    }

    Y_UNIT_TEST(FailedListingFailsRound) {
        {
            TFixture f;
            f.State->Dirs["/Root/app"] = {Entry("t", EType::Table, 1, 5), Entry("sub", EType::Directory)};
            f.State->Tables["/Root/app/t"] = TableProto(false);
            f.State->Errors["list:/Root/app/sub"] = {NYdb::EStatus::UNAUTHORIZED};

            auto result = f.Run(f.Request({{"/Root/app/sub/old", "1"}}));
            UNIT_ASSERT(!result->Success);
            UNIT_ASSERT_STRING_CONTAINS(result->Error, "/Root/app/sub");
            UNIT_ASSERT(result->Objects.empty());
            UNIT_ASSERT(result->Absent.empty());
            UNIT_ASSERT_VALUES_EQUAL(f.Calls("path:/Root/app/sub/old"), 0);
        }
        {
            TFixture f;
            f.State->Errors["list:/Root/app"] = TDeque<NYdb::EStatus>(20, NYdb::EStatus::UNAVAILABLE);

            auto result = f.Run(f.Request());
            UNIT_ASSERT(!result->Success);
            UNIT_ASSERT_STRING_CONTAINS(result->Error, "Cannot list /Root/app");
        }
    }

    Y_UNIT_TEST(SilentProxyFailsRoundOnTimeout) {
        for (const auto* key : {"path:/Root/app", "list:/Root/app", "path:/Root/app/old"}) {
            for (const bool strict : {false, true}) {
                TFixture f;
                if (strict) {
                    f.Runtime.GetAppData().ReplicationConfig.SetSchemaSyncErrorPolicy(
                        NKikimrReplication::TReplicationDefaults::SCHEMA_SYNC_ERROR_POLICY_FAIL_REPLICATION);
                }
                f.State->Dirs["/Root/app"] = {Entry("t", EType::Table, 1, 5)};
                f.State->Tables["/Root/app/t"] = TableProto(false);
                f.State->Silent.insert(key);

                auto result = f.Run(f.Request({{"/Root/app/old", "4"}}));
                if (!strict && TStringBuf(key) == "path:/Root/app/old") {
                    // A known object's check is per object: it stays, the round goes on.
                    UNIT_ASSERT_C(result->Success, result->Error);
                    UNIT_ASSERT(!FindAbsent(*result, "/Root/app/old").Gone);
                    UNIT_ASSERT_VALUES_EQUAL(FindTable(*result, "/Root/app/t").Targets.size(), 1);
                    UNIT_ASSERT(!result->VersionCoversScope);
                    continue;
                }
                UNIT_ASSERT_C(!result->Success, key);
                UNIT_ASSERT_STRING_CONTAINS(result->Error, "timeout");
            }
        }
    }

    Y_UNIT_TEST(DescribeTimeoutOfOneTableKeepsTheOthers) {
        TFixture f;
        f.State->Paths["/Root"] = EType::Directory;
        f.State->Versions["/Root"] = 42;
        f.State->Dirs["/Root/app"] = {
            Entry("a", EType::Table, 1, 5), Entry("b", EType::Table, 1, 6), Entry("slow", EType::Table, 1, 7)};
        for (const auto* name : {"a", "b", "slow"}) {
            f.State->Tables[TString("/Root/app/") + name] = TableProto(false);
        }
        f.State->Silent.insert("table:/Root/app/slow");

        auto result = f.Run(f.Request());
        UNIT_ASSERT_C(result->Success, result->Error);
        UNIT_ASSERT_VALUES_EQUAL(result->Objects.size(), 3);
        UNIT_ASSERT_VALUES_EQUAL(FindTable(*result, "/Root/app/a").Targets.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(FindTable(*result, "/Root/app/b").Targets.size(), 1);
        UNIT_ASSERT(FindTable(*result, "/Root/app/slow").Targets.empty());
        UNIT_ASSERT_STRING_CONTAINS(result->Error, "/Root/app/slow");
        UNIT_ASSERT(!result->Version);
        UNIT_ASSERT(!result->VersionCoversScope);
        UNIT_ASSERT_VALUES_EQUAL(f.Calls("table:/Root/app/slow"), 6); // the timeout is retried

        f.State->Silent.clear();
        auto complete = f.Run(f.Request());
        UNIT_ASSERT_C(complete->Success, complete->Error);
        UNIT_ASSERT(!complete->Error);
        UNIT_ASSERT_VALUES_EQUAL(FindTable(*complete, "/Root/app/slow").Targets.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(complete->Version.value_or(0), 42);
    }

    Y_UNIT_TEST(ExhaustedDescribeRetriesKeepTheObject) {
        TFixture f;
        f.State->Dirs["/Root/app"] = {Entry("t", EType::Table, 1, 5), Entry("topic", EType::Topic, 10, 20)};
        f.State->Tables["/Root/app/t"] = TableProto(false);
        f.State->Topics["/Root/app/topic"] = TopicProto(1);
        f.State->Errors["table:/Root/app/t"] = TDeque<NYdb::EStatus>(20, NYdb::EStatus::OVERLOADED);
        f.State->Errors["topic:/Root/app/topic"] = TDeque<NYdb::EStatus>(20, NYdb::EStatus::UNAVAILABLE);

        auto result = f.Run(f.TopicRequest());
        UNIT_ASSERT_C(result->Success, result->Error);
        UNIT_ASSERT(FindTable(*result, "/Root/app/t").Targets.empty());
        const auto& topic = FindTable(*result, "/Root/app/topic");
        UNIT_ASSERT(topic.Targets.empty());
        UNIT_ASSERT(!topic.Issue);
        UNIT_ASSERT(topic.Undescribed);
        UNIT_ASSERT(!result->VersionCoversScope);
        UNIT_ASSERT_VALUES_EQUAL(f.Calls("table:/Root/app/t"), 6);
        UNIT_ASSERT_VALUES_EQUAL(f.Calls("topic:/Root/app/topic"), 6);
    }

    // Only the listing reports a replacement of a known object and its describe never answers: nothing is decided.
    Y_UNIT_TEST(UndescribedReplacementKeepsTheKnownObject) {
        for (const bool topic : {false, true}) {
            TFixture f;
            const auto type = topic ? EType::Topic : EType::Table;
            f.State->Paths["/Root/app/obj"] = type;
            f.State->Dirs["/Root/app"] = {Entry("obj", type, 10, 40)};
            if (topic) {
                f.State->Errors["topic:/Root/app/obj"] = TDeque<NYdb::EStatus>(20, NYdb::EStatus::UNAVAILABLE);
            } else {
                f.State->Silent.insert("table:/Root/app/obj");
            }

            auto result = f.Run(f.TopicRequest({{"/Root/app/obj", "20",
                topic ? TReplication::ETargetKind::Topic : TReplication::ETargetKind::Table}}));
            UNIT_ASSERT_C(result->Success, result->Error);
            UNIT_ASSERT_STRING_CONTAINS(result->Error, "/Root/app/obj");
            UNIT_ASSERT_C(!FindSeen(*result, "/Root/app/obj"), "the listed replacement is taken for confirmed");
            UNIT_ASSERT(!FindAbsent(*result, "/Root/app/obj").Gone);
            UNIT_ASSERT(!result->VersionCoversScope);
        }
    }

    // Both the describe of the listed replacement and the check of the known object time out.
    Y_UNIT_TEST(ReplacementCheckTimeoutKeepsTheRound) {
        TFixture f;
        f.State->Paths["/Root/app/obj"] = EType::Table;
        f.State->Dirs["/Root/app"] = {Entry("obj", EType::Table, 10, 40), Entry("a", EType::Table, 1, 5)};
        f.State->Tables["/Root/app/a"] = TableProto(false);
        f.State->Silent.insert("table:/Root/app/obj");
        f.State->Silent.insert("path:/Root/app/obj");

        auto result = f.Run(f.Request({{"/Root/app/obj", "20"}}));
        UNIT_ASSERT_C(result->Success, result->Error);
        UNIT_ASSERT_VALUES_EQUAL(FindTable(*result, "/Root/app/a").Targets.size(), 1);
        UNIT_ASSERT(!FindSeen(*result, "/Root/app/obj"));
        UNIT_ASSERT(!FindAbsent(*result, "/Root/app/obj").Gone);
        UNIT_ASSERT(!result->VersionCoversScope);
        UNIT_ASSERT_VALUES_EQUAL(f.Calls("path:/Root/app/obj"), 6); // the timeout is retried
    }

    Y_UNIT_TEST(DescribeTimeoutFailsRoundUnderStrictPolicy) {
        TFixture f;
        f.Runtime.GetAppData().ReplicationConfig.SetSchemaSyncErrorPolicy(
            NKikimrReplication::TReplicationDefaults::SCHEMA_SYNC_ERROR_POLICY_FAIL_REPLICATION);
        f.State->Dirs["/Root/app"] = {Entry("a", EType::Table, 1, 5), Entry("slow", EType::Table, 1, 7)};
        for (const auto* name : {"a", "slow"}) {
            f.State->Tables[TString("/Root/app/") + name] = TableProto(false);
        }
        f.State->Silent.insert("table:/Root/app/slow");

        auto result = f.Run(f.Request());
        UNIT_ASSERT(!result->Success);
        UNIT_ASSERT_STRING_CONTAINS(result->Error, "Request timeout: /Root/app/slow");
        UNIT_ASSERT_VALUES_EQUAL(f.Calls("table:/Root/app/slow"), 1);
    }

    Y_UNIT_TEST(ExhaustedDescribeRetriesFailRoundUnderStrictPolicy) {
        for (const bool topic : {false, true}) {
            TFixture f;
            f.Runtime.GetAppData().ReplicationConfig.SetSchemaSyncErrorPolicy(
                NKikimrReplication::TReplicationDefaults::SCHEMA_SYNC_ERROR_POLICY_FAIL_REPLICATION);
            if (topic) {
                f.State->Dirs["/Root/app"] = {Entry("topic", EType::Topic, 10, 20)};
                f.State->Topics["/Root/app/topic"] = TopicProto(1);
                f.State->Errors["topic:/Root/app/topic"] = TDeque<NYdb::EStatus>(20, NYdb::EStatus::UNAVAILABLE);
            } else {
                f.State->Dirs["/Root/app"] = {Entry("t", EType::Table, 1, 5)};
                f.State->Tables["/Root/app/t"] = TableProto(false);
                f.State->Errors["table:/Root/app/t"] = TDeque<NYdb::EStatus>(20, NYdb::EStatus::OVERLOADED);
            }

            auto result = f.Run(f.TopicRequest());
            UNIT_ASSERT(!result->Success);
            UNIT_ASSERT_STRING_CONTAINS(result->Error, topic
                ? "Cannot describe topic /Root/app/topic" : "Cannot describe table /Root/app/t");
            UNIT_ASSERT_VALUES_EQUAL(f.Calls(topic ? "topic:/Root/app/topic" : "table:/Root/app/t"), 6);
        }
    }

    // A failed round waits for the calls still live, so the next round cannot overlap them.
    Y_UNIT_TEST(FailedRoundDrainsLiveCalls) {
        TFixture f;
        f.State->Dirs["/Root/app"] = {
            Entry("sub", EType::Directory), Entry("t2", EType::Table, 1, 6), Entry("t3", EType::Table, 1, 7)};
        for (const auto* name : {"t2", "t3"}) {
            f.State->Tables[TString("/Root/app/") + name] = TableProto(false);
        }
        // The listing of sub times out first; t3 goes out later, when t2's reply frees its slot.
        f.State->Silent.insert("list:/Root/app/sub");
        f.State->Silent.insert("table:/Root/app/t3");
        f.State->ReplyDelay = TDuration::Seconds(2);
        auto request = f.Request();
        request.MaxInflight = 2;

        auto result = f.Run(std::move(request));
        UNIT_ASSERT(!result->Success);
        UNIT_ASSERT_STRING_CONTAINS(result->Error, "/Root/app/sub");
        const auto t1 = f.State->CallTimes.at("list:/Root/app/sub");
        const auto t3 = f.State->CallTimes.at("table:/Root/app/t3");
        UNIT_ASSERT_C(t3 > t1, t1 << " " << t3);
        UNIT_ASSERT_C(f.Runtime.GetCurrentTime() >= t3 + TDuration::Seconds(5),
            f.Runtime.GetCurrentTime() << " " << t3);
    }

    Y_UNIT_TEST(RootIsNotDirectory) {
        TFixture f;
        f.State->Paths["/Root/app"] = EType::Table;

        auto result = f.Run(f.Request());
        UNIT_ASSERT(!result->Success);
        UNIT_ASSERT_STRING_CONTAINS(result->Error, "is not a directory");
        UNIT_ASSERT_VALUES_EQUAL(f.Calls("list:/Root/app"), 0);
    }

    Y_UNIT_TEST(MissingRootFailsRound) {
        TFixture f;
        f.State->Paths.erase("/Root/app");

        auto result = f.Run(f.Request());
        UNIT_ASSERT(!result->Success);
        UNIT_ASSERT_STRING_CONTAINS(result->Error, "Cannot describe root /Root/app");
    }

    Y_UNIT_TEST(ReCreatedTableIsDescribed) {
        TFixture f;
        f.State->Dirs["/Root/app"] = {Entry("t", EType::Table, 1, 9)};
        f.State->Tables["/Root/app/t"] = TableProto(false);

        auto result = f.Run(f.Request({{"/Root/app/t", "4"}}));
        UNIT_ASSERT_C(result->Success, result->Error);
        const auto& table = FindTable(*result, "/Root/app/t");
        UNIT_ASSERT_VALUES_EQUAL(table.Identity, "9");
        UNIT_ASSERT(!table.Targets.empty());
        UNIT_ASSERT(result->Absent.empty());
        UNIT_ASSERT_VALUES_EQUAL(f.Calls("table:/Root/app/t"), 1);
    }

    Y_UNIT_TEST(TableWithBuildingIndexWaits) {
        TFixture f;
        f.State->Dirs["/Root/app"] = {Entry("t", EType::Table, 1, 9), Entry("u", EType::Table, 1, 10)};
        f.State->Tables["/Root/app/t"] = TableProto(true);
        f.State->Tables["/Root/app/t"].mutable_indexes(0)->set_status(Ydb::Table::TableIndexDescription::STATUS_BUILDING);
        f.State->Tables["/Root/app/u"] = TableProto(true);
        f.State->Tables["/Root/app/u"].mutable_indexes(0)->mutable_global_async_index();
        f.State->Tables["/Root/app/u"].mutable_indexes(0)->set_status(Ydb::Table::TableIndexDescription::STATUS_BUILDING);

        auto result = f.Run(f.Request());
        UNIT_ASSERT_C(result->Success, result->Error);
        const auto& building = FindTable(*result, "/Root/app/t");
        UNIT_ASSERT(building.Targets.empty());
        UNIT_ASSERT_STRING_CONTAINS(building.Issue, "by_value");
        // The destination builds an async index itself.
        const auto& async = FindTable(*result, "/Root/app/u");
        UNIT_ASSERT_VALUES_EQUAL(async.Targets.size(), 1);
        UNIT_ASSERT(async.Issue.empty());

        // A followed table is not described again: a build started on it never reaches the round as an issue.
        result = f.Run(f.Request({{"/Root/app/t", "9"}}));
        UNIT_ASSERT_VALUES_EQUAL(f.Calls("table:/Root/app/t"), 1);
        UNIT_ASSERT(FindTable(*result, "/Root/app/t").Issue.empty());

        f.State->Tables["/Root/app/t"].mutable_indexes(0)->set_status(Ydb::Table::TableIndexDescription::STATUS_READY);
        result = f.Run(f.Request());
        UNIT_ASSERT_VALUES_EQUAL(FindTable(*result, "/Root/app/t").Targets.size(), 2);
    }

    Y_UNIT_TEST(TableDroppedBeforeDescribe) {
        {
            TFixture f;
            f.State->Dirs["/Root/app"] = {Entry("t", EType::Table, 1, 9), Entry("u", EType::Table, 1, 10)};
            f.State->Tables["/Root/app/u"] = TableProto(false);

            auto result = f.Run(f.Request());
            UNIT_ASSERT_C(result->Success, result->Error);
            UNIT_ASSERT_VALUES_EQUAL(result->Objects.size(), 1);
            UNIT_ASSERT(!FindTable(*result, "/Root/app/u").Targets.empty());
            UNIT_ASSERT(result->Absent.empty());
        }
        {
            TFixture f;
            f.State->Dirs["/Root/app"] = {Entry("t", EType::Table, 1, 9)};

            auto result = f.Run(f.Request({{"/Root/app/t", "4"}}));
            UNIT_ASSERT_C(result->Success, result->Error);
            UNIT_ASSERT(result->Objects.empty());
            UNIT_ASSERT(FindAbsent(*result, "/Root/app/t").Gone);
        }
        {
            TFixture f;
            f.State->Dirs["/Root/app"] = {Entry("t", EType::Table, 1, 9), Entry("u", EType::Table, 1, 10)};
            f.State->Tables["/Root/app/u"] = TableProto(false);
            f.State->Errors["table:/Root/app/t"] = {NYdb::EStatus::UNAUTHORIZED};

            auto result = f.Run(f.Request());
            UNIT_ASSERT_C(result->Success, result->Error);
            UNIT_ASSERT_VALUES_EQUAL(result->Objects.size(), 1);
            UNIT_ASSERT(!FindTable(*result, "/Root/app/u").Targets.empty());
            UNIT_ASSERT_VALUES_EQUAL(result->NotReplicatedObjects.size(), 1);
            const auto& skipped = result->NotReplicatedObjects.front();
            UNIT_ASSERT_VALUES_EQUAL(skipped.SrcPath, "/Root/app/t");
            UNIT_ASSERT_STRING_CONTAINS(skipped.Reason, "Cannot describe table: UNAUTHORIZED");
            UNIT_ASSERT(skipped.Kind == TReplication::ETargetKind::Table);
            UNIT_ASSERT_VALUES_EQUAL(skipped.SrcIdentity, "9");
        }
    }

    // Listed but not describable: the table is not replicated, its neighbours join and the next walk retries it.
    Y_UNIT_TEST(UnauthorizedTableDoesNotBlockNeighbour) {
        TFixture f;
        f.State->Paths["/Root"] = EType::Directory;
        f.State->Versions["/Root"] = 42;
        f.State->Dirs["/Root/app"] = {Entry("t1", EType::Table, 1, 5), Entry("t3", EType::Table, 1, 7)};
        f.State->Tables["/Root/app/t1"] = TableProto(false);
        f.State->Errors["table:/Root/app/t3"] = TDeque<NYdb::EStatus>(40, NYdb::EStatus::UNAUTHORIZED);

        auto request = f.Request({{"/Root/app/t1", "5"}});
        request.KnownVersion = 41;
        auto result = f.Run(std::move(request));
        UNIT_ASSERT_C(result->Success, result->Error);
        UNIT_ASSERT(IsIn(SrcPaths(result->NotReplicatedObjects), "/Root/app/t3"));
        UNIT_ASSERT_VALUES_EQUAL(result->Version.value_or(0), 42);

        f.State->Dirs["/Root/app"].push_back(Entry("t4", EType::Table, 1, 8));
        f.State->Tables["/Root/app/t4"] = TableProto(false);
        f.State->Versions["/Root"] = 43;
        request = f.Request({{"/Root/app/t1", "5"}});
        request.KnownVersion = 42;
        result = f.Run(std::move(request));
        UNIT_ASSERT_C(result->Success, result->Error);
        UNIT_ASSERT(!FindTable(*result, "/Root/app/t4").Targets.empty());
        UNIT_ASSERT(IsIn(SrcPaths(result->NotReplicatedObjects), "/Root/app/t3"));

        f.State->Errors.erase("table:/Root/app/t3");
        f.State->Tables["/Root/app/t3"] = TableProto(false);
        request = f.Request({{"/Root/app/t1", "5"}, {"/Root/app/t4", "8"}});
        request.WalkDue = true;
        result = f.Run(std::move(request));
        UNIT_ASSERT_C(result->Success, result->Error);
        UNIT_ASSERT(!FindTable(*result, "/Root/app/t3").Targets.empty());
        UNIT_ASSERT(result->NotReplicatedObjects.empty());
    }

    Y_UNIT_TEST(UnauthorizedDescribeFailsRoundUnderStrictPolicy) {
        for (const bool topic : {false, true}) {
            TFixture f;
            f.Runtime.GetAppData().ReplicationConfig.SetSchemaSyncErrorPolicy(
                NKikimrReplication::TReplicationDefaults::SCHEMA_SYNC_ERROR_POLICY_FAIL_REPLICATION);
            if (topic) {
                f.State->Dirs["/Root/app"] = {Entry("topic", EType::Topic, 10, 20)};
                f.State->Errors["topic:/Root/app/topic"] = {NYdb::EStatus::UNAUTHORIZED};
            } else {
                f.State->Dirs["/Root/app"] = {Entry("t", EType::Table, 1, 5)};
                f.State->Errors["table:/Root/app/t"] = {NYdb::EStatus::UNAUTHORIZED};
            }

            auto result = f.Run(f.TopicRequest());
            UNIT_ASSERT(!result->Success);
            UNIT_ASSERT_STRING_CONTAINS(result->Error, topic
                ? "Cannot describe topic /Root/app/topic" : "Cannot describe table /Root/app/t");
        }
    }

    Y_UNIT_TEST(VanishedTableKeepsTheNextRoundWalking) {
        TFixture f;
        f.State->Paths["/Root"] = EType::Directory;
        f.State->Versions["/Root"] = 42;
        f.State->Dirs["/Root/app"] = {Entry("t", EType::Table, 1, 9), Entry("u", EType::Table, 1, 10)};
        f.State->Tables["/Root/app/u"] = TableProto(false);

        auto request = f.Request();
        request.KnownVersion = 41;
        auto result = f.Run(std::move(request));
        UNIT_ASSERT_C(result->Success, result->Error);
        UNIT_ASSERT(result->Walked);
        UNIT_ASSERT_VALUES_EQUAL(result->Objects.size(), 1);
        UNIT_ASSERT(result->Indeterminate == THashSet<TString>{"/Root/app/t"});
        UNIT_ASSERT(!result->Version);
        UNIT_ASSERT(!result->VersionCoversScope);

        f.State->Tables["/Root/app/t"] = TableProto(false);
        auto complete = f.Run(f.Request());
        UNIT_ASSERT_VALUES_EQUAL(complete->Objects.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(complete->Version.value_or(0), 42);
        UNIT_ASSERT(complete->VersionCoversScope);
    }

    Y_UNIT_TEST(OverlappingRootsUseLongestMatch) {
        TFixture f;
        f.State->Paths["/Root/app/b"] = EType::Directory;
        f.State->Dirs["/Root/app"] = {Entry("b", EType::Directory), Entry("x", EType::Table, 1, 5)};
        f.State->Dirs["/Root/app/b"] = {Entry("t", EType::Table, 1, 6)};
        f.State->Tables["/Root/app/x"] = TableProto(false);
        f.State->Tables["/Root/app/b/t"] = TableProto(false);

        auto request = f.Request();
        request.Roots = {{"/Root/app", "/D1"}, {"/Root/app/b", "/D2"}};
        auto result = f.Run(std::move(request));
        UNIT_ASSERT_C(result->Success, result->Error);
        UNIT_ASSERT_VALUES_EQUAL(result->Objects.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(FindTable(*result, "/Root/app/x").DstPath, "/D1/x");
        UNIT_ASSERT_VALUES_EQUAL(FindTable(*result, "/Root/app/b/t").DstPath, "/D2/t");
        UNIT_ASSERT_VALUES_EQUAL(f.Calls("list:/Root/app/b"), 1);
    }

    Y_UNIT_TEST(InflightIsCapped) {
        TFixture f;
        constexpr ui32 tables = 50;
        TVector<TSchemaRoundRequest::TKnown> known;
        for (ui32 i = 0; i < tables; ++i) {
            const auto name = TStringBuilder() << "t" << i;
            f.State->Dirs["/Root/app"].push_back(Entry(name, EType::Table, 1, 100 + i));
            f.State->Tables["/Root/app/" + name] = TableProto(false);
            known.push_back({TStringBuilder() << "/Root/app/old" << i, "1"});
        }

        f.State->ReplyDelay = TDuration::MilliSeconds(10);

        auto request = f.Request(std::move(known));
        request.MaxInflight = 4;
        auto result = f.Run(std::move(request));
        UNIT_ASSERT_C(result->Success, result->Error);
        UNIT_ASSERT_VALUES_EQUAL(result->Objects.size(), tables);
        UNIT_ASSERT_VALUES_EQUAL(result->Absent.size(), tables);
        for (const auto& table : result->Objects) {
            UNIT_ASSERT(!table.Targets.empty());
        }
        UNIT_ASSERT_VALUES_EQUAL(f.State->MaxHeld, 4);
    }

    Y_UNIT_TEST(TopicsFollowed) {
        TFixture f;
        f.State->Dirs["/Root/app"] = {
            Entry("topic", EType::Topic, 10, 20),
            Entry("pq", EType::PqGroup, 10, 21),
            Entry("inflight", EType::Topic, 0, 22),
            Entry("t", EType::Table, 10, 23),
        };
        f.State->Topics["/Root/app/topic"] = TopicProto(3);
        f.State->Topics["/Root/app/pq"] = TopicProto(1);
        f.State->Tables["/Root/app/t"] = TableProto(false);

        auto result = f.Run(f.TopicRequest());
        UNIT_ASSERT_C(result->Success, result->Error);
        UNIT_ASSERT(result->NotReplicatedObjects.empty());
        UNIT_ASSERT_VALUES_EQUAL(result->Objects.size(), 4);

        const auto& topic = FindTable(*result, "/Root/app/topic");
        UNIT_ASSERT_VALUES_EQUAL(topic.Kind, TReplication::ETargetKind::Topic);
        UNIT_ASSERT_VALUES_EQUAL(topic.DstPath, "/Dst/app/topic");
        UNIT_ASSERT_VALUES_EQUAL(topic.Identity, "20");
        UNIT_ASSERT(topic.Finished);
        UNIT_ASSERT_VALUES_EQUAL(topic.PartitionCount, 3);
        UNIT_ASSERT_VALUES_EQUAL(topic.Targets.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(topic.Targets.at(0).Kind, TReplication::ETargetKind::Topic);
        UNIT_ASSERT_VALUES_EQUAL(topic.Targets.at(0).Config->GetSrcPath(), "/Root/app/topic");
        UNIT_ASSERT_VALUES_EQUAL(topic.Targets.at(0).Config->GetDstPath(), "/Dst/app/topic");

        const auto& pq = FindTable(*result, "/Root/app/pq");
        UNIT_ASSERT_VALUES_EQUAL(pq.Kind, TReplication::ETargetKind::Topic);
        UNIT_ASSERT_VALUES_EQUAL(pq.PartitionCount, 1);

        const auto& inflight = FindTable(*result, "/Root/app/inflight");
        UNIT_ASSERT_VALUES_EQUAL(inflight.Kind, TReplication::ETargetKind::Topic);
        UNIT_ASSERT(!inflight.Finished);
        UNIT_ASSERT(inflight.Targets.empty());
        UNIT_ASSERT_VALUES_EQUAL(f.Calls("topic:/Root/app/inflight"), 0);

        UNIT_ASSERT_VALUES_EQUAL(FindTable(*result, "/Root/app/t").Kind, TReplication::ETargetKind::Table);
    }

    Y_UNIT_TEST(TopicReplicationConsumerMarker) {
        TFixture f;
        f.State->Dirs["/Root/app"] = {Entry("federated", EType::Topic, 10, 20), Entry("plain", EType::Topic, 10, 21)};
        auto federated = TopicProto(1);
        federated.add_consumers()->set_name("shared/app");
        federated.add_consumers()->set_name("shared/c1");
        (*federated.mutable_attributes())["_ydb_replication_consumer"] = "shared/c1";
        f.State->Topics["/Root/app/federated"] = federated;
        auto plain = TopicProto(1);
        plain.add_consumers()->set_name("shared/c1");
        f.State->Topics["/Root/app/plain"] = plain;

        auto result = f.Run(f.TopicRequest());
        UNIT_ASSERT_C(result->Success, result->Error);
        const auto& marked = FindTable(*result, "/Root/app/federated");
        UNIT_ASSERT_VALUES_EQUAL(marked.ReplicationConsumer, "shared/c1");
        UNIT_ASSERT(IsTopicConsumerListed(marked.Streams, marked.ReplicationConsumer, "c1"));
        const auto& unmarked = FindTable(*result, "/Root/app/plain");
        UNIT_ASSERT_VALUES_EQUAL(unmarked.ReplicationConsumer, "");
        UNIT_ASSERT_VALUES_EQUAL(unmarked.Streams.size(), 1);
        UNIT_ASSERT(!IsTopicConsumerListed(unmarked.Streams, unmarked.ReplicationConsumer, "c1"));
    }

    Y_UNIT_TEST(NamedConsumerIsCheckedOnlyForNewTopicIdentities) {
        TFixture f;
        const TString path = "/Root/app/topic";
        f.State->Dirs["/Root/app"] = {Entry("topic", EType::Topic, 10, 20)};
        auto& topic = f.State->Topics[path];
        topic = TopicProto(1);
        topic.add_consumers()->set_name("reader");

        auto request = f.TopicRequest({{path, "20", TReplication::ETargetKind::Topic}});
        request.ConsumerName = "/shared/reader/";
        auto result = f.Run(request);
        UNIT_ASSERT_C(result->Success, result->Error);
        UNIT_ASSERT(FindTable(*result, path).Issue.empty());

        // A legacy mirror needs the full description to adopt its existing consumer.
        auto legacy = f.TopicRequest();
        legacy.LegacyTopics.insert(path);
        legacy.ConsumerName = request.ConsumerName;
        (*topic.mutable_attributes())["_ydb_replication_consumer"] = "reader";
        result = f.Run(legacy);
        UNIT_ASSERT_C(result->Success, result->Error);
        const auto& mirror = FindTable(*result, path);
        UNIT_ASSERT(mirror.Issue.empty());
        UNIT_ASSERT_VALUES_EQUAL(mirror.Targets.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(mirror.Streams, (TVector<TString>{"reader"}));
        UNIT_ASSERT_VALUES_EQUAL(mirror.ReplicationConsumer, "reader");

        // A topic recreated at the same path does not own the old target's consumer.
        topic.clear_attributes();
        f.State->Dirs["/Root/app"] = {Entry("topic", EType::Topic, 10, 21)};
        result = f.Run(request);
        UNIT_ASSERT_C(result->Success, result->Error);
        const auto& replacement = FindTable(*result, path);
        UNIT_ASSERT(replacement.Targets.empty());
        UNIT_ASSERT_STRING_CONTAINS(replacement.Issue, "CONSUMER '/shared/reader/' already exists");

        request.ConsumerName.clear();
        result = f.Run(request);
        UNIT_ASSERT_C(result->Success, result->Error);
        UNIT_ASSERT_VALUES_EQUAL(FindTable(*result, path).Targets.size(), 1);
    }

    Y_UNIT_TEST(TopicsNotReplicatedWithoutFollowTopics) {
        TFixture f;
        f.State->Dirs["/Root/app"] = {Entry("topic", EType::Topic, 10, 20), Entry("pq", EType::PqGroup, 10, 21)};
        f.State->Topics["/Root/app/topic"] = TopicProto(1);

        auto request = f.TopicRequest();
        request.FollowTopics = false;
        auto result = f.Run(std::move(request));
        UNIT_ASSERT_C(result->Success, result->Error);
        UNIT_ASSERT(result->Objects.empty());
        UNIT_ASSERT_VALUES_EQUAL(Sorted(SrcPaths(result->NotReplicatedObjects)), (TVector<TString>{"/Root/app/pq", "/Root/app/topic"}));
        UNIT_ASSERT(AllOf(result->NotReplicatedObjects, [](const auto& e) { return e.Kind == TReplication::ETargetKind::Topic && e.Reason == "Topics are not followed"; }));
        UNIT_ASSERT_VALUES_EQUAL(f.Calls("topic:/Root/app/topic"), 0);
    }

    Y_UNIT_TEST(IneligibleTopicNotReplicated) {
        TFixture f;
        f.State->Dirs["/Root/app"] = {
            Entry("auto", EType::Topic, 10, 20),
            Entry("split", EType::Topic, 10, 21),
            Entry("gap", EType::Topic, 10, 22),
            Entry("ok", EType::Topic, 10, 23),
        };
        f.State->Topics["/Root/app/auto"] = TopicProto(2, Ydb::Topic::AUTO_PARTITIONING_STRATEGY_SCALE_UP);
        f.State->Topics["/Root/app/split"] = SplitTopicProto();
        auto gap = TopicProto(2);
        gap.mutable_partitions(1)->set_partition_id(5);
        f.State->Topics["/Root/app/gap"] = gap;
        f.State->Topics["/Root/app/ok"] = TopicProto(1);

        auto result = f.Run(f.TopicRequest());
        UNIT_ASSERT_C(result->Success, result->Error);
        UNIT_ASSERT_VALUES_EQUAL(result->Objects.size(), 3);
        // The inactive parent is the only root. Neither active child is a new root.
        UNIT_ASSERT_VALUES_EQUAL(FindTable(*result, "/Root/app/split").PartitionCount, 1);
        UNIT_ASSERT_VALUES_EQUAL(FindTable(*result, "/Root/app/ok").PartitionCount, 1);
        UNIT_ASSERT_VALUES_EQUAL(FindTable(*result, "/Root/app/auto").PartitionCount, 2);
        UNIT_ASSERT_VALUES_EQUAL(SrcPaths(result->NotReplicatedObjects), (TVector<TString>{"/Root/app/gap"}));
        UNIT_ASSERT(result->Absent.empty());

        auto global = f.TopicRequest();
        global.RowConsistency = false;
        auto refused = f.Run(std::move(global));
        UNIT_ASSERT_C(refused->Success, refused->Error);
        UNIT_ASSERT(refused->Objects.empty());
        UNIT_ASSERT_VALUES_EQUAL(refused->NotReplicatedObjects.size(), 4);
    }

    // Connections a topic mirror cannot use; the round gets the reason from the replication.
    Y_UNIT_TEST(TopicMirrorSettingsRefuseUnusableConnections) {
        for (const auto* kind : {"static", "ca", "endpoint"}) {
            NKikimrReplication::TConnectionParams params;
            params.SetEndpoint("source:2135");
            params.SetDatabase("/Root");
            if (TStringBuf(kind) == "static") {
                params.MutableStaticCredentials()->SetUser("user");
                params.MutableStaticCredentials()->SetPassword("password");
            } else if (TStringBuf(kind) == "ca") {
                params.SetCaCert("cert");
            } else {
                params.ClearEndpoint();
            }
            UNIT_ASSERT_C(TTopicMirrorSettings(params, "/", "replication").Error, kind);
        }
        NKikimrReplication::TConnectionParams params;
        params.SetEndpoint("source:2135");
        params.SetDatabase("/Root");
        params.MutableOAuthToken()->SetToken("token");
        UNIT_ASSERT_VALUES_EQUAL(TTopicMirrorSettings(params, "/", "replication").Error, "");
    }

    Y_UNIT_TEST(TopicNotMirrorableIsNotReplicated) {
        {
            TFixture f;
            f.State->Dirs["/Root/app"] = {Entry("topic", EType::Topic, 10, 20), Entry("t", EType::Table, 10, 21)};
            f.State->Topics["/Root/app/topic"] = TopicProto(1);
            f.State->Tables["/Root/app/t"] = TableProto(false);

            auto& feed = *f.State->Tables.at("/Root/app/t").add_changefeeds();
            feed.set_name("feed");
            feed.set_state(Ydb::Table::ChangefeedDescription::STATE_ENABLED);
            feed.set_format(Ydb::Table::ChangefeedFormat::FORMAT_JSON);
            feed.set_mode(Ydb::Table::ChangefeedMode::MODE_UPDATES);

            auto request = f.TopicRequest();
            request.CdcOwner = TPathId(1, 2);
            request.TopicMirrorError = "cannot mirror";
            auto result = f.Run(std::move(request));
            UNIT_ASSERT_C(result->Success, result->Error);
            UNIT_ASSERT_VALUES_EQUAL(result->NotReplicatedObjects, (TVector<TNotReplicatedObject>{{"/Root/app/topic", "cannot mirror", TReplication::ETargetKind::Topic, "20"}}));
            UNIT_ASSERT_VALUES_EQUAL(result->Objects.size(), 1);
            const auto& table = FindTable(*result, "/Root/app/t");
            UNIT_ASSERT_VALUES_EQUAL(table.Kind, TReplication::ETargetKind::Table);
            UNIT_ASSERT_VALUES_EQUAL(table.Targets.size(), 1);
            UNIT_ASSERT(table.Targets.front().CdcStreams.empty());
            UNIT_ASSERT_VALUES_EQUAL(f.Calls("topic:/Root/app/topic"), 0);
        }

        TFixture f;
        f.State->Dirs["/Root/app"] = {Entry("topic", EType::Topic, 10, 20)};
        f.State->Topics["/Root/app/topic"] = TopicProto(1);
        auto result = f.Run(f.TopicRequest());
        UNIT_ASSERT_C(result->Success, result->Error);
        UNIT_ASSERT(result->NotReplicatedObjects.empty());
        UNIT_ASSERT(FindSeen(*result, "/Root/app/topic"));
    }

    // With EnableTopicReplication off, followed topics stay and new ones are not joined.
    Y_UNIT_TEST(NewTopicNotJoinedWhenTopicReplicationIsOff) {
        TFixture f;
        f.State->Dirs["/Root/app"] = {Entry("known", EType::Topic, 10, 20), Entry("fresh", EType::Topic, 10, 30)};
        f.State->Topics["/Root/app/known"] = TopicProto(1);
        f.State->Topics["/Root/app/fresh"] = TopicProto(1);
        auto request = f.TopicRequest({{"/Root/app/known", "20", TReplication::ETargetKind::Topic}});
        request.JoinNewTopics = false;

        auto result = f.Run(std::move(request));
        UNIT_ASSERT_C(result->Success, result->Error);
        UNIT_ASSERT(FindSeen(*result, "/Root/app/known"));
        UNIT_ASSERT(!FindSeen(*result, "/Root/app/fresh"));
        UNIT_ASSERT_VALUES_EQUAL(SrcPaths(result->NotReplicatedObjects), (TVector<TString>{"/Root/app/fresh"}));
        UNIT_ASSERT_VALUES_EQUAL(f.Calls("topic:/Root/app/fresh"), 0);
    }

    // With EnableTopicReplication off, a followed topic recreated at its path retires the old target.
    Y_UNIT_TEST(ReplacedTopicRetiredWhenTopicReplicationIsOff) {
        TFixture f;
        f.State->Dirs["/Root/app"] = {Entry("topic", EType::Topic, 10, 40)};
        f.State->Topics["/Root/app/topic"] = TopicProto(1);
        f.State->Paths["/Root/app/topic"] = EType::Topic; // a kind check alone would keep the old target
        auto request = f.TopicRequest({{"/Root/app/topic", "20", TReplication::ETargetKind::Topic}});
        request.JoinNewTopics = false;

        auto result = f.Run(std::move(request));
        UNIT_ASSERT_C(result->Success, result->Error);
        UNIT_ASSERT(!FindSeen(*result, "/Root/app/topic"));
        UNIT_ASSERT_VALUES_EQUAL(SrcPaths(result->NotReplicatedObjects), (TVector<TString>{"/Root/app/topic"}));
        UNIT_ASSERT(FindAbsent(*result, "/Root/app/topic").Gone);
        UNIT_ASSERT_VALUES_EQUAL(f.Calls("topic:/Root/app/topic"), 0);
    }

    Y_UNIT_TEST(KnownTopicIsDescribedEveryWalk) {
        TFixture f;
        f.State->Dirs["/Root/app"] = {Entry("topic", EType::Topic, 10, 20)};
        f.State->Topics["/Root/app/topic"] = TopicProto(2);
        const TVector<TSchemaRoundRequest::TKnown> known = {{"/Root/app/topic", "20", TReplication::ETargetKind::Topic}};

        auto result = f.Run(f.TopicRequest(known));
        UNIT_ASSERT_C(result->Success, result->Error);
        UNIT_ASSERT_VALUES_EQUAL(FindTable(*result, "/Root/app/topic").PartitionCount, 2);
        UNIT_ASSERT(result->Absent.empty());
        UNIT_ASSERT_VALUES_EQUAL(f.Calls("topic:/Root/app/topic"), 1);

        f.State->Topics["/Root/app/topic"] = TopicProto(5);
        result = f.Run(f.TopicRequest(known));
        UNIT_ASSERT_C(result->Success, result->Error);
        const auto& topic = FindTable(*result, "/Root/app/topic");
        UNIT_ASSERT_VALUES_EQUAL(topic.Identity, "20");
        UNIT_ASSERT_VALUES_EQUAL(topic.PartitionCount, 5);
        UNIT_ASSERT_VALUES_EQUAL(topic.Targets.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(f.Calls("topic:/Root/app/topic"), 2);
    }

    Y_UNIT_TEST(TopicDescribeErrors) {
        {
            TFixture f;
            f.State->Dirs["/Root/app"] = {Entry("topic", EType::Topic, 10, 20)};
            f.State->Topics["/Root/app/topic"] = TopicProto(1);
            f.State->Errors["topic:/Root/app/topic"] = {NYdb::EStatus::UNAVAILABLE};

            auto result = f.Run(f.TopicRequest());
            UNIT_ASSERT_C(result->Success, result->Error);
            UNIT_ASSERT_VALUES_EQUAL(FindTable(*result, "/Root/app/topic").PartitionCount, 1);
            UNIT_ASSERT_VALUES_EQUAL(f.Calls("topic:/Root/app/topic"), 2);
        }
        {
            TFixture f;
            f.State->Paths["/Root"] = EType::Directory;
            f.State->Versions["/Root"] = 42;
            f.State->Dirs["/Root/app"] = {Entry("topic", EType::Topic, 10, 20)};
            f.State->ListedOnce.insert("/Root/app/topic"); // dropped right after the walk listed it

            auto result = f.Run(f.TopicRequest({{"/Root/app/topic", "20", TReplication::ETargetKind::Topic}}));
            UNIT_ASSERT_C(result->Success, result->Error);
            UNIT_ASSERT(result->Objects.empty());
            UNIT_ASSERT(!result->Version);
            UNIT_ASSERT(FindAbsent(*result, "/Root/app/topic").Gone);
        }
        {
            TFixture f;
            f.State->Dirs["/Root/app"] = {Entry("topic", EType::Topic, 10, 20), Entry("other", EType::Topic, 10, 21)};
            f.State->Topics["/Root/app/other"] = TopicProto(1);
            f.State->Errors["topic:/Root/app/topic"] = {NYdb::EStatus::UNAUTHORIZED};

            auto result = f.Run(f.TopicRequest());
            UNIT_ASSERT_C(result->Success, result->Error);
            UNIT_ASSERT_VALUES_EQUAL(result->Objects.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(FindTable(*result, "/Root/app/other").Targets.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(result->NotReplicatedObjects.size(), 1);
            const auto& skipped = result->NotReplicatedObjects.front();
            UNIT_ASSERT_VALUES_EQUAL(skipped.SrcPath, "/Root/app/topic");
            UNIT_ASSERT_STRING_CONTAINS(skipped.Reason, "Cannot describe topic: UNAUTHORIZED");
            UNIT_ASSERT(skipped.Kind == TReplication::ETargetKind::Topic);
            UNIT_ASSERT_VALUES_EQUAL(skipped.SrcIdentity, "20");
        }
    }

    // A followed topic that lost its describe right stays present, undecided; it is never failed or dropped.
    Y_UNIT_TEST(KnownTopicLosingDescribeRightIsKept) {
        TFixture f;
        f.State->Paths["/Root"] = EType::Directory;
        f.State->Versions["/Root"] = 42;
        f.State->Dirs["/Root/app"] = {Entry("known", EType::Topic, 10, 20)};
        f.State->Errors["topic:/Root/app/known"] = TDeque<NYdb::EStatus>(40, NYdb::EStatus::UNAUTHORIZED);

        for (int round = 0; round < 2; ++round) {
            auto request = f.TopicRequest({{"/Root/app/known", "20", TReplication::ETargetKind::Topic}});
            request.KnownVersion = 41;
            auto result = f.Run(std::move(request));
            UNIT_ASSERT_C(result->Success, result->Error);
            UNIT_ASSERT_VALUES_EQUAL(result->Objects.size(), 1);
            const auto& topic = result->Objects[0];
            UNIT_ASSERT_VALUES_EQUAL(topic.SrcPath, "/Root/app/known");
            UNIT_ASSERT(topic.Undescribed);
            UNIT_ASSERT(topic.Targets.empty());
            UNIT_ASSERT_C(!topic.Issue, "no issue to fail the target with");
            UNIT_ASSERT(!result->Version);
            UNIT_ASSERT(result->NotReplicatedObjects.empty());
            UNIT_ASSERT(!AnyOf(result->Absent, [](const auto& a) { return a.SrcPath == "/Root/app/known"; }));
        }
    }

    // A target made before the catalog may follow the undescribable object: it stays seen, undescribed, for adoption to wait.
    Y_UNIT_TEST(UnauthorizedLegacyObjectStaysUndescribed) {
        for (const bool topic : {false, true}) {
            TFixture f;
            f.State->Paths["/Root"] = EType::Directory;
            f.State->Versions["/Root"] = 42;
            const TString path = topic ? "/Root/app/topic" : "/Root/app/t";
            f.State->Dirs["/Root/app"] = {topic ? Entry("topic", EType::Topic, 10, 20) : Entry("t", EType::Table, 1, 9)};
            f.State->Errors[(topic ? "topic:" : "table:") + path] = TDeque<NYdb::EStatus>(40, NYdb::EStatus::UNAUTHORIZED);

            auto request = f.TopicRequest();
            request.KnownVersion = 41;
            (topic ? request.LegacyTopics : request.LegacyTables).insert(path);
            auto result = f.Run(std::move(request));
            UNIT_ASSERT_C(result->Success, result->Error);
            UNIT_ASSERT_VALUES_EQUAL(result->Objects.size(), 1);
            const auto& object = result->Objects[0];
            UNIT_ASSERT_VALUES_EQUAL(object.SrcPath, path);
            UNIT_ASSERT(object.Undescribed);
            UNIT_ASSERT(object.Targets.empty());
            UNIT_ASSERT(!result->Version);
            UNIT_ASSERT(result->NotReplicatedObjects.empty());
        }
    }

    // Both listings show a replacement of a known table that this account cannot describe: the known table retires.
    Y_UNIT_TEST(UnauthorizedTableReplacementRetiresKnownTable) {
        TFixture f;
        f.State->Paths["/Root/app/t"] = EType::Table;
        f.State->Dirs["/Root/app"] = {Entry("t", EType::Table, 1, 9)};
        f.State->Errors["table:/Root/app/t"] = {NYdb::EStatus::UNAUTHORIZED};

        auto result = f.Run(f.Request({{"/Root/app/t", "4"}}));
        UNIT_ASSERT_C(result->Success, result->Error);
        UNIT_ASSERT(result->Objects.empty());
        UNIT_ASSERT(IsIn(SrcPaths(result->NotReplicatedObjects), "/Root/app/t"));
        UNIT_ASSERT(FindAbsent(*result, "/Root/app/t").Gone);
    }

    Y_UNIT_TEST(CheckKnownIsKindAware) {
        using EKind = TReplication::ETargetKind;
        struct TCase {
            EType Type;
            EKind Known;
            bool Gone;
        };
        for (const auto& c : TVector<TCase>{
            {EType::Topic, EKind::Topic, false},
            {EType::PqGroup, EKind::Topic, false},
            {EType::Table, EKind::Topic, true},
            {EType::Directory, EKind::Topic, true},
            {EType::Topic, EKind::Table, true},
            {EType::Table, EKind::Table, false},
        }) {
            TFixture f;
            f.State->Paths["/Root/app/old"] = c.Type;

            auto result = f.Run(f.TopicRequest({{"/Root/app/old", "4", c.Known}}));
            UNIT_ASSERT_C(result->Success, result->Error);
            UNIT_ASSERT_VALUES_EQUAL_C(FindAbsent(*result, "/Root/app/old").Gone, c.Gone,
                static_cast<int>(c.Type) << " " << c.Known);
        }
    }

    Y_UNIT_TEST(KnownPathHoldingIneligibleTopicIsChecked) {
        TFixture f;
        f.Runtime.GetAppData().FeatureFlags.SetEnableMirroredTopicSplitMerge(false);
        f.State->Paths["/Root/app/t"] = EType::Topic;
        f.State->Paths["/Root/app/topic"] = EType::Topic;
        f.State->Dirs["/Root/app"] = {Entry("t", EType::Topic, 10, 30), Entry("topic", EType::Topic, 10, 20)};
        f.State->Topics["/Root/app/t"] = SplitTopicProto();
        f.State->Topics["/Root/app/topic"] = SplitTopicProto();

        auto result = f.Run(f.TopicRequest({
            {"/Root/app/t", "5", TReplication::ETargetKind::Table},
            {"/Root/app/topic", "20", TReplication::ETargetKind::Topic},
        }));
        UNIT_ASSERT_C(result->Success, result->Error);
        UNIT_ASSERT(FindAbsent(*result, "/Root/app/t").Gone);
        // The known topic is still seen, with the reason it can no longer be followed.
        UNIT_ASSERT_VALUES_EQUAL(result->Objects.size(), 1);
        const auto& topic = result->Objects.front();
        UNIT_ASSERT_VALUES_EQUAL(topic.SrcPath, "/Root/app/topic");
        UNIT_ASSERT(topic.Targets.empty());
        UNIT_ASSERT_STRING_CONTAINS(topic.Issue, "split replay is disabled");
        UNIT_ASSERT(!IsIn(SrcPaths(result->NotReplicatedObjects), "/Root/app/topic"));
        UNIT_ASSERT(!AnyOf(result->Absent, [](const auto& a) { return a.SrcPath == "/Root/app/topic"; }));
    }

    static Ydb::Topic::DescribeTopicResult CreatedAt(Ydb::Topic::DescribeTopicResult desc, ui64 txId, ui64 step = 10) {
        desc.mutable_self()->mutable_created_at()->set_plan_step(step);
        desc.mutable_self()->mutable_created_at()->set_tx_id(txId);
        return desc;
    }

    // Dropped, re-created and split between walks: the replacement is skipped and the known topic retires.
    Y_UNIT_TEST(SkippedReplacementRetiresKnownTopic) {
        TFixture f;
        f.Runtime.GetAppData().FeatureFlags.SetEnableMirroredTopicSplitMerge(false);
        f.State->Paths["/Root/app/topic"] = EType::Topic;
        f.State->Dirs["/Root/app"] = {Entry("topic", EType::Topic, 10, 40)};
        f.State->Topics["/Root/app/topic"] = CreatedAt(SplitTopicProto(), 40);

        auto result = f.Run(f.TopicRequest({{"/Root/app/topic", "20", TReplication::ETargetKind::Topic}}));
        UNIT_ASSERT_C(result->Success, result->Error);
        UNIT_ASSERT(result->Objects.empty());
        UNIT_ASSERT(IsIn(SrcPaths(result->NotReplicatedObjects), "/Root/app/topic"));
        UNIT_ASSERT(FindAbsent(*result, "/Root/app/topic").Gone);
        UNIT_ASSERT_VALUES_EQUAL(f.Calls("path:/Root/app/topic"), 0);
    }

    // Listing and describe disagree on the topic at a path: neither side is trusted and the next poll walks again.
    void CheckIdentityMismatch(const TString& listed, const TString& described) {
        TFixture f;
        f.State->Paths["/Root"] = EType::Directory;
        f.State->Versions["/Root"] = 42;
        f.State->Paths["/Root/app/topic"] = EType::Topic;
        f.State->Dirs["/Root/app"] = {Entry("topic", EType::Topic, 10, FromString<ui64>(listed))};
        f.State->Topics["/Root/app/topic"] = CreatedAt(SplitTopicProto(), FromString<ui64>(described));

        auto request = f.TopicRequest({{"/Root/app/topic", "20", TReplication::ETargetKind::Topic}});
        request.KnownVersion = 41;
        auto result = f.Run(std::move(request));
        UNIT_ASSERT_C(result->Success, result->Error);
        UNIT_ASSERT(!result->Version);
        UNIT_ASSERT(!result->VersionCoversScope);
        UNIT_ASSERT(f.Calls("topic:/Root/app/topic") > 1);
        if (listed == "20") {
            // The verified listing still shows the followed topic: kept present, its partitions undecided.
            UNIT_ASSERT_VALUES_EQUAL(result->Objects.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(result->Objects[0].Identity, "20");
            UNIT_ASSERT_C(!result->Objects[0].Issue && result->Objects[0].Targets.empty(), "neither topic is decided on this round");
            UNIT_ASSERT_VALUES_EQUAL(f.Calls("path:/Root/app/topic"), 0);
        } else {
            UNIT_ASSERT_C(result->Objects.empty(), "neither topic is decided on this round");
            UNIT_ASSERT(!FindAbsent(*result, "/Root/app/topic").Gone);
        }
    }

    // A replacement created after the listing: its split is not the known topic's.
    Y_UNIT_TEST(DescribeOfReplacementIsNotBlamedOnKnownTopic) {
        CheckIdentityMismatch("20", "40");
    }

    // The scheme cache still describes the old topic after a re-create: the new one is not matched to the old target.
    Y_UNIT_TEST(StaleDescribeIsNotTakenForTheListedTopic) {
        CheckIdentityMismatch("40", "20");
    }

    // A describe served by another database with the same cluster-local TxId: its merge is not the listed topic's.
    Y_UNIT_TEST(DescribeFromAnotherDatabaseWithSameTxIdIsNotTrusted) {
        TFixture f;
        f.Runtime.GetAppData().FeatureFlags.SetEnableTopicSchemaReplication(true);
        f.Runtime.GetAppData().FeatureFlags.SetEnableMirroredTopicSplitMerge(true);
        f.State->Paths["/Root/app/topic"] = EType::Topic;
        f.State->Dirs["/Root/app"] = {Entry("topic", EType::Topic, 10, 20)};
        f.State->Topics["/Root/app/topic"] = CreatedAt(MergedTopicProto(), 20, 99);

        auto result = f.Run(f.TopicRequest({{"/Root/app/topic", "20", TReplication::ETargetKind::Topic}}));
        UNIT_ASSERT_C(result->Success, result->Error);
        UNIT_ASSERT_VALUES_EQUAL(result->Objects.size(), 1);
        UNIT_ASSERT_C(!result->Objects[0].Issue && result->Objects[0].Targets.empty(), "the topic is not decided on this round");
        UNIT_ASSERT(f.Calls("topic:/Root/app/topic") > 1);
        UNIT_ASSERT_VALUES_EQUAL(f.Calls("path:/Root/app/topic"), 0);

        f.State->Topics["/Root/app/topic"] = CreatedAt(MergedTopicProto(), 20, 10);
        result = f.Run(f.TopicRequest({{"/Root/app/topic", "20", TReplication::ETargetKind::Topic}}));
        UNIT_ASSERT_STRING_CONTAINS(FindTable(*result, "/Root/app/topic").Issue, "merges");
    }

    Y_UNIT_TEST(MergeOfKnownTopicIsReportedEvenWithSplitReplay) {
        TFixture f;
        f.Runtime.GetAppData().FeatureFlags.SetEnableTopicSchemaReplication(true);
        f.Runtime.GetAppData().FeatureFlags.SetEnableMirroredTopicSplitMerge(true);
        f.State->Dirs["/Root/app"] = {Entry("topic", EType::Topic, 10, 20)};
        f.State->Topics["/Root/app/topic"] = MergedTopicProto();

        auto result = f.Run(f.TopicRequest({{"/Root/app/topic", "20", TReplication::ETargetKind::Topic}}));
        UNIT_ASSERT_C(result->Success, result->Error);
        UNIT_ASSERT_STRING_CONTAINS(FindTable(*result, "/Root/app/topic").Issue, "merges");

        f.State->Topics["/Root/app/topic"] = SplitTopicProto();
        result = f.Run(f.TopicRequest({{"/Root/app/topic", "20", TReplication::ETargetKind::Topic}}));
        UNIT_ASSERT_VALUES_EQUAL(FindTable(*result, "/Root/app/topic").Issue, "");
        UNIT_ASSERT_VALUES_EQUAL(FindTable(*result, "/Root/app/topic").PartitionCount, 1);
    }

    // Listed but not describable: a new topic is not replicated and does not force a walk.
    Y_UNIT_TEST(InaccessibleTopicIsNotReplicated) {
        TFixture f;
        f.State->Paths["/Root"] = EType::Directory;
        f.State->Versions["/Root"] = 42;
        f.State->Dirs["/Root/app"] = {Entry("fresh", EType::Topic, 10, 30)};
        f.State->Errors["topic:/Root/app/fresh"] = {NYdb::EStatus::SCHEME_ERROR};

        auto request = f.TopicRequest();
        request.KnownVersion = 41;
        auto result = f.Run(std::move(request));
        UNIT_ASSERT_C(result->Success, result->Error);
        UNIT_ASSERT(IsIn(SrcPaths(result->NotReplicatedObjects), "/Root/app/fresh"));
        UNIT_ASSERT_VALUES_EQUAL(result->Version.value_or(0), 42);
    }

    // A serves the listings, B fails the describe and the path lookup: the followed topic stays present, undecided.
    Y_UNIT_TEST(ForeignDescribeErrorDoesNotFailKnownTopic) {
        TFixture f;
        f.State->Paths["/Root"] = EType::Directory;
        f.State->Versions["/Root"] = 42;
        f.State->Paths["/Root/app/known"] = EType::Topic;
        f.State->Dirs["/Root/app"] = {Entry("known", EType::Topic, 10, 20)};
        f.State->Errors["topic:/Root/app/known"] = TDeque<NYdb::EStatus>(40, NYdb::EStatus::SCHEME_ERROR);
        f.State->Errors["path:/Root/app/known"] = TDeque<NYdb::EStatus>(40, NYdb::EStatus::SCHEME_ERROR);

        // Two rounds: ApplyRound drops a target only after two rounds that miss it and find it gone.
        for (int round = 0; round < 2; ++round) {
            const auto describes = f.Calls("topic:/Root/app/known");
            auto request = f.TopicRequest({{"/Root/app/known", "20", TReplication::ETargetKind::Topic}});
            request.KnownVersion = 41;
            auto result = f.Run(std::move(request));
            UNIT_ASSERT_C(result->Success, result->Error);
            UNIT_ASSERT_VALUES_EQUAL(result->Objects.size(), 1);
            const auto& topic = result->Objects[0];
            UNIT_ASSERT_VALUES_EQUAL(topic.SrcPath, "/Root/app/known");
            UNIT_ASSERT_VALUES_EQUAL(topic.Identity, "20");
            UNIT_ASSERT(topic.Finished);
            UNIT_ASSERT_C(!topic.Issue, "no issue to fail the target with");
            UNIT_ASSERT(topic.Undescribed);
            UNIT_ASSERT(topic.Targets.empty());
            UNIT_ASSERT_VALUES_EQUAL(topic.PartitionCount, 0);
            UNIT_ASSERT(!result->Version);
            UNIT_ASSERT(!IsIn(SrcPaths(result->NotReplicatedObjects), "/Root/app/known"));
            UNIT_ASSERT(!AnyOf(result->Absent, [](const auto& a) { return a.SrcPath == "/Root/app/known"; }));
            UNIT_ASSERT(f.Calls("topic:/Root/app/known") > describes + 1);
        }
        UNIT_ASSERT_VALUES_EQUAL(f.Calls("path:/Root/app/known"), 0);
    }

    // Dropped before its describe and replaced before the confirmation: the error is not the followed topic's.
    Y_UNIT_TEST(ReplacedBeforeConfirmationIsNotBlamed) {
        TFixture f;
        f.State->Dirs["/Root/app"] = {Entry("topic", EType::Topic, 10, 20)};
        f.State->Relisted["/Root/app"] = {Entry("topic", EType::Topic, 10, 40)};
        f.State->Errors["topic:/Root/app/topic"] = {NYdb::EStatus::SCHEME_ERROR};

        auto result = f.Run(f.TopicRequest({{"/Root/app/topic", "20", TReplication::ETargetKind::Topic}}));
        UNIT_ASSERT_C(result->Success, result->Error);
        UNIT_ASSERT(result->Objects.empty());
        UNIT_ASSERT(FindAbsent(*result, "/Root/app/topic").Gone);
    }

    // Both listings show a replacement this account cannot describe: the known object is retired.
    Y_UNIT_TEST(InaccessibleReplacementRetiresKnownObject) {
        TFixture f;
        f.State->Paths["/Root/app/topic"] = EType::Topic;
        f.State->Dirs["/Root/app"] = {Entry("topic", EType::Topic, 10, 40)};
        f.State->Errors["topic:/Root/app/topic"] = {NYdb::EStatus::SCHEME_ERROR};
        f.State->Errors["path:/Root/app/topic"] = {NYdb::EStatus::UNAUTHORIZED}; // a path check could not tell

        auto result = f.Run(f.TopicRequest({{"/Root/app/topic", "20", TReplication::ETargetKind::Topic}}));
        UNIT_ASSERT_C(result->Success, result->Error);
        UNIT_ASSERT(result->Objects.empty());
        UNIT_ASSERT(IsIn(SrcPaths(result->NotReplicatedObjects), "/Root/app/topic"));
        UNIT_ASSERT(FindAbsent(*result, "/Root/app/topic").Gone);
        UNIT_ASSERT_VALUES_EQUAL(f.Calls("path:/Root/app/topic"), 0);
    }

    // Inaccessible topics of one directory are confirmed against a single fresh listing.
    Y_UNIT_TEST(InaccessibleSiblingsShareOneListing) {
        TFixture f;
        f.State->Dirs["/Root/app"] = {
            Entry("a", EType::Topic, 10, 31), Entry("b", EType::Topic, 10, 32), Entry("c", EType::Topic, 10, 33)};
        for (const auto* name : {"a", "b", "c"}) {
            f.State->Errors[TString("topic:/Root/app/") + name] = {NYdb::EStatus::SCHEME_ERROR};
        }

        auto result = f.Run(f.TopicRequest());
        UNIT_ASSERT_C(result->Success, result->Error);
        UNIT_ASSERT_VALUES_EQUAL(result->NotReplicatedObjects.size(), 3);
        UNIT_ASSERT_VALUES_EQUAL(f.Calls("list:/Root/app"), 2);
    }

    Y_UNIT_TEST(PathScopedRoundIsRefused) {
        TFixture f;
        auto request = f.Request();
        request.Paths = TPollingObserver().PathsToCheck();
        auto result = f.Run(std::move(request));
        UNIT_ASSERT_C(result->Success, result->Error);

        request = f.Request();
        request.Paths = {"/Root/app/t"};
        result = f.Run(std::move(request));
        UNIT_ASSERT(!result->Success);
        UNIT_ASSERT_STRING_CONTAINS(result->Error, "not supported");
    }

    Y_UNIT_TEST(PoisonDiesWithoutReply) {
        TFixture f;
        f.State->Silent.insert("list:/Root/app");

        ui32 replies = 0;
        auto observer = f.Runtime.AddObserver<TResult>([&](TResult::TPtr&) { ++replies; });

        const auto poller = f.Start(f.Request());
        f.Runtime.SimulateSleep(TDuration::Seconds(1));
        f.Runtime.Send(new IEventHandle(poller, f.Parent, new TEvents::TEvPoison()));
        f.Runtime.SimulateSleep(TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(replies, 0);
    }

    Y_UNIT_TEST(RealProxy) {
        using namespace NTestHelpers;

        TEnv env;
        env.GetRuntime().SetLogPriority(NKikimrServices::REPLICATION_CONTROLLER, NLog::PRI_TRACE);
        env.CreateTable("/Root", *MakeTableDescription(TTestTableDescription{
            .Name = "Table",
            .KeyColumns = {"key"},
            .Columns = {
                {.Name = "key", .Type = "Uint32"},
                {.Name = "value", .Type = "Uint32"},
            },
            .ReplicationConfig = Nothing(),
        }));

        env.GetRuntime().Register(CreateSchemaPoller(env.GetSender(), 1, 1, env.GetYdbProxy(), TSchemaRoundRequest{
            .Roots = {{"/Root", "/Root/Replicated"}},
            .Known = {{"/Root/Missing", "1"}},
        }));

        auto ev = env.GetRuntime().GrabEdgeEvent<TResult>(env.GetSender());
        const auto& result = *ev->Get();
        UNIT_ASSERT_C(result.Success, result.Error);
        const auto& table = FindTable(result, "/Root/Table");
        UNIT_ASSERT_VALUES_EQUAL(table.DstPath, "/Root/Replicated/Table");
        UNIT_ASSERT(table.Finished);
        UNIT_ASSERT(table.Identity != "0");
        UNIT_ASSERT_VALUES_EQUAL(table.Targets.size(), 1);
        UNIT_ASSERT(result.ListedDirs.contains("/Root"));
        UNIT_ASSERT(FindAbsent(result, "/Root/Missing").Gone);
        UNIT_ASSERT(FindIf(result.Objects, [](const auto& t) { return t.SrcPath.StartsWith("/Root/.sys"); })
            == result.Objects.end());
    }

    // Scan checks that time out while holding every slot free them for the queued one.
    Y_UNIT_TEST(ScanCheckTimeoutsSendQueuedRequests) {
        TFixture f;
        f.State->Paths["/Root"] = EType::Directory;
        f.State->Versions["/Root"] = 42;
        auto request = f.Request();
        request.KnownVersion = 42;
        request.WalkDue = false;
        request.MaxInflight = 2;
        request.SourceDatabaseIdentity = "1:1"; // stored: the unchanged version skips the walk
        for (ui32 i : {1, 2, 3}) {
            const TString path = TStringBuilder() << "/Root/app/t" << i;
            f.State->Silent.insert("table:" + path);
            request.ScanChecks.push_back({i, path, "cf"});
        }

        f.Start(std::move(request));
        auto ev = f.Runtime.GrabEdgeEvent<TResult>(f.Parent, TDuration::Seconds(60));
        UNIT_ASSERT_C(ev, "round stalled");
        UNIT_ASSERT_C(ev->Get()->Success, ev->Get()->Error);
        UNIT_ASSERT(ev->Get()->ScanDone.empty());
        UNIT_ASSERT_VALUES_EQUAL(f.Calls("path:/Root"), 1);
    }

    // A round that skips the walk confirms scans only from a source checked after them.
    Y_UNIT_TEST(SkippedWalkConfirmsScansOnlyFromCheckedSource) {
        auto setup = [](TFixture& f) {
            f.State->Paths["/Root"] = EType::Directory;
            f.State->Versions["/Root"] = 42;
            auto desc = TableProto(false);
            auto& cf = *desc.add_changefeeds();
            cf.set_name("cf");
            cf.set_state(Ydb::Table::ChangefeedDescription::STATE_ENABLED);
            f.State->Tables["/Root/app/t"] = desc;
        };
        auto request = [](TFixture& f) {
            auto request = f.Request();
            request.KnownVersion = 42;
            request.WalkDue = false;
            request.ScanChecks.push_back({1, "/Root/app/t", "cf"});
            return request;
        };
        {
            TFixture f;
            setup(f);
            f.State->DescribedAs["/Root"] = {{100, 1}, {200, 1}};
            auto req = request(f);
            req.SourceDatabaseIdentity = "100:1";
            auto result = f.Run(std::move(req));
            UNIT_ASSERT(!result->Success);
            UNIT_ASSERT(result->SourceMismatch);
            UNIT_ASSERT(result->ScanDone.empty());
        }
        {
            TFixture f;
            setup(f);
            f.State->CreatedAt["/Root"] = {100, 1};
            auto req = request(f);
            req.SourceDatabaseIdentity = "100:1";
            auto result = f.Run(std::move(req));
            UNIT_ASSERT_C(result->Success, result->Error);
            UNIT_ASSERT(!result->Walked);
            UNIT_ASSERT_VALUES_EQUAL(result->ScanDone, TVector<ui64>({1}));
            UNIT_ASSERT_VALUES_EQUAL(f.Calls("path:/Root"), 2);
        }
        {
            // Only a scope root is stored and a skipped walk does not check it.
            TFixture f;
            setup(f);
            f.State->CreatedAt["/Root"] = {0, 1};
            auto req = request(f);
            req.SourceRootIdentities = {{"/Root/app", "100:7"}};
            auto result = f.Run(std::move(req));
            UNIT_ASSERT_C(result->Success, result->Error);
            UNIT_ASSERT(!result->Walked);
            UNIT_ASSERT(result->ScanDone.empty());
            UNIT_ASSERT_VALUES_EQUAL(result->LastScanCheck, 1);
        }
    }

    // A scan answered before the opening identity check may come from another database: it confirms nothing.
    Y_UNIT_TEST(ScanChecksStartAfterOpeningIdentityCheck) {
        auto changefeed = [](Ydb::Table::ChangefeedDescription::State state) {
            auto desc = TableProto(false);
            auto& cf = *desc.add_changefeeds();
            cf.set_name("cf");
            cf.set_state(state);
            return desc;
        };
        for (const bool walk : {false, true}) {
            for (const bool verifyOnly : {false, true}) {
                if (walk && verifyOnly) {
                    continue;
                }
                TFixture f;
                f.State->Paths["/Root"] = EType::Directory;
                f.State->Versions["/Root"] = 42;
                f.State->CreatedAt["/Root"] = {100, 1};
                f.State->Tables["/Root/app/t"] = changefeed(Ydb::Table::ChangefeedDescription::STATE_INITIAL_SCAN);
                f.State->TablesBefore["/Root/app/t"] = {"/Root", changefeed(Ydb::Table::ChangefeedDescription::STATE_ENABLED)};
                auto request = f.Request();
                request.KnownVersion = 42;
                request.WalkDue = walk;
                request.VerifyOnly = verifyOnly;
                request.MaxInflight = 1;
                request.SourceDatabaseIdentity = "100:1";
                request.ScanChecks.push_back({1, "/Root/app/t", "cf"});
                auto result = f.Run(std::move(request));
                UNIT_ASSERT_C(result->Success, result->Error);
                UNIT_ASSERT_VALUES_EQUAL(result->Walked, walk);
                UNIT_ASSERT_C(result->ScanDone.empty(), "walk=" << walk << " verifyOnly=" << verifyOnly);
                UNIT_ASSERT_VALUES_EQUAL(result->LastScanCheck, 1);
                UNIT_ASSERT_VALUES_EQUAL(f.Calls("table:/Root/app/t"), 1);
            }
        }
    }

    // With only a scope root stored, a scan answered before that root's describe confirms nothing.
    Y_UNIT_TEST(ScanChecksStartAfterScopeRootIdentityCheck) {
        auto changefeed = [](Ydb::Table::ChangefeedDescription::State state) {
            auto desc = TableProto(false);
            auto& cf = *desc.add_changefeeds();
            cf.set_name("cf");
            cf.set_state(state);
            return desc;
        };
        for (const bool foreign : {true, false}) {
            TFixture f;
            f.State->Paths["/Root"] = EType::Directory;
            f.State->Versions["/Root"] = 42;
            f.State->CreatedAt["/Root"] = {0, 1};
            f.State->CreatedAt["/Root/app"] = {100, 7};
            if (foreign) {
                f.State->Tables["/Root/app/t"] = changefeed(Ydb::Table::ChangefeedDescription::STATE_INITIAL_SCAN);
                f.State->TablesBefore["/Root/app/t"] = {"/Root/app", changefeed(Ydb::Table::ChangefeedDescription::STATE_ENABLED)};
            } else {
                f.State->Tables["/Root/app/t"] = changefeed(Ydb::Table::ChangefeedDescription::STATE_ENABLED);
            }
            auto request = f.Request();
            request.KnownVersion = 42;
            request.WalkDue = true;
            request.MaxInflight = 1;
            request.SourceRootIdentities = {{"/Root/app", "100:7"}};
            request.ScanChecks.push_back({1, "/Root/app/t", "cf"});
            auto result = f.Run(std::move(request));
            UNIT_ASSERT_C(result->Success, result->Error);
            UNIT_ASSERT(result->Walked);
            UNIT_ASSERT(!result->SourceDatabaseIdentity);
            UNIT_ASSERT_VALUES_EQUAL(result->ScanDone, foreign ? TVector<ui64>() : TVector<ui64>({1}));
            UNIT_ASSERT_VALUES_EQUAL(result->LastScanCheck, 1);
            UNIT_ASSERT_VALUES_EQUAL(f.Calls("table:/Root/app/t"), 1);
        }
    }

    // A scan waits for its own scope root: another root's describe does not vouch for it.
    Y_UNIT_TEST(ScanChecksWaitForTheirOwnScopeRoot) {
        auto changefeed = [](Ydb::Table::ChangefeedDescription::State state) {
            auto desc = TableProto(false);
            auto& cf = *desc.add_changefeeds();
            cf.set_name("cf");
            cf.set_state(state);
            return desc;
        };
        for (const bool foreign : {true, false}) {
            TFixture f;
            f.State->Paths["/Root"] = EType::Directory;
            f.State->Versions["/Root"] = 42;
            f.State->CreatedAt["/Root"] = {0, 1};
            f.State->Paths["/Root/b"] = EType::Directory;
            f.State->Dirs["/Root/b"] = {};
            f.State->CreatedAt["/Root/app"] = {100, 7};
            f.State->CreatedAt["/Root/b"] = {200, 9};
            f.State->Errors["path:/Root/b"] = {NYdb::EStatus::UNAVAILABLE};
            f.State->Tables["/Root/app/t"] = changefeed(Ydb::Table::ChangefeedDescription::STATE_ENABLED);
            if (foreign) {
                f.State->Tables["/Root/b/t"] = changefeed(Ydb::Table::ChangefeedDescription::STATE_INITIAL_SCAN);
                f.State->TablesBefore["/Root/b/t"] = {"/Root/b", changefeed(Ydb::Table::ChangefeedDescription::STATE_ENABLED)};
            } else {
                f.State->Tables["/Root/b/t"] = changefeed(Ydb::Table::ChangefeedDescription::STATE_ENABLED);
            }
            auto request = f.Request();
            request.Roots.push_back({"/Root/b", "/Dst/b"});
            request.KnownVersion = 42;
            request.WalkDue = true;
            request.MaxInflight = 1;
            request.SourceRootIdentities = {{"/Root/app", "100:7"}, {"/Root/b", "200:9"}};
            request.ScanChecks.push_back({1, "/Root/app/t", "cf"});
            request.ScanChecks.push_back({2, "/Root/b/t", "cf"});
            auto result = f.Run(std::move(request));
            UNIT_ASSERT_C(result->Success, result->Error);
            UNIT_ASSERT(result->Walked);
            UNIT_ASSERT(!result->SourceDatabaseIdentity);
            UNIT_ASSERT_VALUES_EQUAL(f.Calls("path:/Root/b"), 3); // the failed describe, its retry and the recheck
            auto scanDone = result->ScanDone;
            Sort(scanDone);
            UNIT_ASSERT_VALUES_EQUAL(scanDone, foreign ? TVector<ui64>({1}) : TVector<ui64>({1, 2}));
            UNIT_ASSERT_VALUES_EQUAL(result->LastScanCheck, 2);
            UNIT_ASSERT_VALUES_EQUAL(f.Calls("table:/Root/b/t"), 1);
        }
    }

    // A nested root without a stored identity does not lift the fence of a stored root above it.
    Y_UNIT_TEST(ScanChecksWaitForEveryCoveringStoredRoot) {
        auto changefeed = [](Ydb::Table::ChangefeedDescription::State state) {
            auto desc = TableProto(false);
            auto& cf = *desc.add_changefeeds();
            cf.set_name("cf");
            cf.set_state(state);
            return desc;
        };
        for (const bool foreign : {true, false}) {
            TFixture f;
            f.State->Paths["/Root"] = EType::Directory;
            f.State->Versions["/Root"] = 42;
            f.State->CreatedAt["/Root"] = {0, 1};
            f.State->CreatedAt["/Root/app"] = {100, 7};
            f.State->Paths["/Root/app/b"] = EType::Directory;
            f.State->Dirs["/Root/app/b"] = {};
            if (foreign) {
                f.State->Tables["/Root/app/b/t"] = changefeed(Ydb::Table::ChangefeedDescription::STATE_INITIAL_SCAN);
                f.State->TablesBefore["/Root/app/b/t"] = {"/Root/app", changefeed(Ydb::Table::ChangefeedDescription::STATE_ENABLED)};
            } else {
                f.State->Tables["/Root/app/b/t"] = changefeed(Ydb::Table::ChangefeedDescription::STATE_ENABLED);
            }
            auto request = f.Request();
            request.Roots.push_back({"/Root/app/b", "/Dst/b"});
            request.KnownVersion = 42;
            request.WalkDue = true;
            request.MaxInflight = 1;
            request.SourceRootIdentities = {{"/Root/app", "100:7"}};
            request.ScanChecks.push_back({1, "/Root/app/b/t", "cf"});
            auto result = f.Run(std::move(request));
            UNIT_ASSERT_C(result->Success, result->Error);
            UNIT_ASSERT(result->Walked);
            UNIT_ASSERT(!result->SourceDatabaseIdentity);
            UNIT_ASSERT_VALUES_EQUAL(result->ScanDone, foreign ? TVector<ui64>() : TVector<ui64>({1}));
            UNIT_ASSERT_VALUES_EQUAL(result->LastScanCheck, 1);
            UNIT_ASSERT_VALUES_EQUAL(f.Calls("table:/Root/app/b/t"), 1);
        }
    }

    // A capped round checks the scans after the last one checked and wraps; confirmed targets leave the request.
    Y_UNIT_TEST(ScanChecksRotateUnderTheCap) {
        TFixture f;
        f.State->Paths["/Root"] = EType::Directory;
        f.State->Versions["/Root"] = 42;
        auto setScan = [&](ui32 i, bool done) {
            auto desc = TableProto(false);
            auto& cf = *desc.add_changefeeds();
            cf.set_name("cf");
            cf.set_state(done ? Ydb::Table::ChangefeedDescription::STATE_ENABLED
                : Ydb::Table::ChangefeedDescription::STATE_INITIAL_SCAN);
            f.State->Tables[TStringBuilder() << "/Root/app/t" << i] = desc;
        };
        TVector<TSchemaRoundRequest::TScanCheck> pending;
        for (ui32 i : {5, 3, 1, 4, 2}) {
            setScan(i, i != 3);
            pending.push_back({i, TStringBuilder() << "/Root/app/t" << i, "cf"});
        }

        ui64 cursor = 0;
        auto round = [&] {
            auto request = f.Request();
            request.KnownVersion = 42;
            request.WalkDue = false;
            request.MaxScanChecks = 2;
            request.ScanChecks = pending;
            request.ScanCheckAfter = cursor;
            auto* result = f.Run(std::move(request));
            UNIT_ASSERT_C(result->Success, result->Error);
            cursor = result->LastScanCheck;
            EraseIf(pending, [&](const auto& check) { return IsIn(result->ScanDone, check.TargetId); });
            auto done = result->ScanDone;
            Sort(done);
            return done;
        };

        UNIT_ASSERT_VALUES_EQUAL(round(), TVector<ui64>({1, 2}));
        UNIT_ASSERT_VALUES_EQUAL(cursor, 2);
        UNIT_ASSERT_VALUES_EQUAL(round(), TVector<ui64>({4}));
        UNIT_ASSERT_VALUES_EQUAL(cursor, 4);
        // t3 still scans: the round takes t5 and wraps to t3.
        UNIT_ASSERT_VALUES_EQUAL(round(), TVector<ui64>({5}));
        UNIT_ASSERT_VALUES_EQUAL(cursor, 3);
        UNIT_ASSERT_VALUES_EQUAL(f.Calls("table:/Root/app/t3"), 2);
        setScan(3, true);
        UNIT_ASSERT_VALUES_EQUAL(round(), TVector<ui64>({3}));
        UNIT_ASSERT(pending.empty());
        for (ui32 i : {1, 2, 4, 5}) {
            UNIT_ASSERT_VALUES_EQUAL(f.Calls(TStringBuilder() << "table:/Root/app/t" << i), 1);
        }
    }
}

}
