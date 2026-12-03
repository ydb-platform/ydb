#include "service_actor.h"
#include "nbs_dbg_like_load_registry.h"
#include <library/cpp/svnversion/svnversion.h>

#include "events.h"
#include "nbs_dbg_like_load.h"
#include "nbs_dbg_like_load_service.h"
#include "aggregated_result.h"
#include "archive.h"
#include "config_examples.h"
#include "yql_single_query.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/base/counters.h>
#include <ydb/core/base/domain.h>
#include <ydb/core/base/statestorage.h>
#include <ydb/core/blobstorage/base/blobstorage_events.h>
#include <ydb/core/load_test/ycsb/test_load_actor.h>

#include <ydb/public/lib/base/msgbus.h>

#include <ydb/library/actors/interconnect/interconnect.h>
#include <library/cpp/json/json_reader.h>
#include <library/cpp/json/json_writer.h>
#include <library/cpp/json/writer/json_value.h>
#include <library/cpp/monlib/service/pages/templates.h>
#include <library/cpp/time_provider/time_provider.h>

#include <google/protobuf/text_format.h>
#include <google/protobuf/util/json_util.h>

#include <util/generic/algorithm.h>
#include <util/generic/guid.h>
#include <util/string/strip.h>
#include <util/string/type.h>

namespace NKikimr {

namespace {

// Upper bound on the automation startup budget. It bounds how long a run can
// hold its target tablets before it either starts generating load or fails.
constexpr ui32 kMaxNbsDbgLikeStartupTimeoutSeconds = 3600;

bool IsJsonContentType(const TString& acceptFormat) {
    return acceptFormat == "application/json";
}

ui32 GetCgiParamNumber(const TCgiParameters& params, const TStringBuf name, ui32 minValue, ui32 maxValue, ui32 defaultValue) {
    if (params.Has(name)) {
        auto param = params.Get(name);
        if (IsNumber(param)) {
            i64 value = FromString(param);
            if (minValue <= value && value <= maxValue) {
                return static_cast<ui32>(value);
            }
        }
    }
    return defaultValue;
}

TString EscapeHtmlAttr(TStringBuf in) {
    TString out;
    out.reserve(in.size() + 8);
    for (char c : in) {
        switch (c) {
            case '&':  out += "&amp;"; break;
            case '<':  out += "&lt;"; break;
            case '>':  out += "&gt;"; break;
            case '"':  out += "&quot;"; break;
            case '\'': out += "&#39;"; break;
            default:   out += c;
        }
    }
    return out;
}

bool IsLegacyRequest(const TEvLoadTestRequest& request) {
    return !request.HasTag() || !request.HasUuid() || !request.HasTimestamp();
}

const google::protobuf::Message* GetCommandFromRequest(const TEvLoadTestRequest& request) {
    switch (request.Command_case()) {
    case TEvLoadTestRequest::CommandCase::kStorageLoad:
        return &request.GetStorageLoad();
    case TEvLoadTestRequest::CommandCase::kPDiskWriteLoad:
        return &request.GetPDiskWriteLoad();
    case TEvLoadTestRequest::CommandCase::kDDiskLoad:
        return &request.GetDDiskLoad();
    case TEvLoadTestRequest::CommandCase::kPersistentBufferWriteLoad:
        return &request.GetPersistentBufferWriteLoad();
    case TEvLoadTestRequest::CommandCase::kVDiskLoad:
        return &request.GetVDiskLoad();
    case TEvLoadTestRequest::CommandCase::kPDiskReadLoad:
        return &request.GetPDiskReadLoad();
    case TEvLoadTestRequest::CommandCase::kPDiskLogLoad:
        return &request.GetPDiskLogLoad();
    case TEvLoadTestRequest::CommandCase::kKeyValueLoad:
        return &request.GetKeyValueLoad();
    case TEvLoadTestRequest::CommandCase::kKqpLoad:
        return &request.GetKqpLoad();
    case TEvLoadTestRequest::CommandCase::kMemoryLoad:
        return &request.GetMemoryLoad();
    case TEvLoadTestRequest::CommandCase::kStop:
        return &request.GetStop();
    case TEvLoadTestRequest::CommandCase::kYCSBLoad:
        return &request.GetYCSBLoad();
    case TEvLoadTestRequest::CommandCase::kInterconnectLoad:
        return &request.GetInterconnectLoad();
    case TEvLoadTestRequest::CommandCase::kNbsDbgLikeLoad:
        return &request.GetNbsDbgLikeLoad();
#ifdef __linux__
    case TEvLoadTestRequest::CommandCase::kNBS2Load:
        return &request.GetNBS2Load();
#endif
    default:
        return nullptr;
    }
}

ui64 ExtractTagFromCommand(const TEvLoadTestRequest& request) {
    switch (request.Command_case()) {
    case TEvLoadTestRequest::CommandCase::kStorageLoad:
        return request.GetStorageLoad().GetTag();
    case TEvLoadTestRequest::CommandCase::kPDiskWriteLoad:
        return request.GetPDiskWriteLoad().GetTag();
    case TEvLoadTestRequest::CommandCase::kDDiskLoad:
        return request.GetDDiskLoad().GetTag();
    case TEvLoadTestRequest::CommandCase::kPersistentBufferWriteLoad:
        return request.GetPersistentBufferWriteLoad().GetTag();
    case TEvLoadTestRequest::CommandCase::kVDiskLoad:
        return request.GetVDiskLoad().GetTag();
    case TEvLoadTestRequest::CommandCase::kPDiskReadLoad:
        return request.GetPDiskReadLoad().GetTag();
    case TEvLoadTestRequest::CommandCase::kPDiskLogLoad:
        return request.GetPDiskLogLoad().GetTag();
    case TEvLoadTestRequest::CommandCase::kKeyValueLoad:
        return request.GetKeyValueLoad().GetTag();
    case TEvLoadTestRequest::CommandCase::kKqpLoad:
        return request.GetKqpLoad().GetTag();
    case TEvLoadTestRequest::CommandCase::kMemoryLoad:
        return request.GetMemoryLoad().GetTag();
    case TEvLoadTestRequest::CommandCase::kStop:
        return request.GetStop().GetTag();
    case TEvLoadTestRequest::CommandCase::kYCSBLoad:
        return request.GetYCSBLoad().GetTag();
    case TEvLoadTestRequest::CommandCase::kInterconnectLoad:
        return request.GetInterconnectLoad().GetTag();
    case TEvLoadTestRequest::CommandCase::kNbsDbgLikeLoad:
        return request.GetNbsDbgLikeLoad().GetTag();
#ifdef __linux__
    case TEvLoadTestRequest::CommandCase::kNBS2Load:
        return request.GetNBS2Load().GetTag();
#endif
    default:
        return Max<ui64>();
    }
}

template<typename T>
NJson::TJsonValue AggregatedFieldToJson(const TAggregatedField<T>& field) {
    NJson::TJsonValue value;
    value["min"] = field.MinValue;
    value["max"] = field.MaxValue;
    value["avg"] = field.AvgValue;
    return value;
}

NJson::TJsonValue AggregatedResultToJson(const TAggregatedResult& result) {
    NJson::TJsonValue value;

    value["uuid"] = result.Uuid;
    value["start"] = result.Start.ToStringUpToSeconds();
    value["finish"] = result.Finish.ToStringUpToSeconds();
    value["total_nodes"] = result.Stats.TotalNodes;
    value["success_nodes"] = result.Stats.SuccessNodes;
    value["transactions"] = AggregatedFieldToJson(result.Stats.Transactions);
    value["transactions_per_second"] = AggregatedFieldToJson(result.Stats.TransactionsPerSecond);
    value["errors_per_second"] = AggregatedFieldToJson(result.Stats.ErrorsPerSecond);
    for (ui32 level : xrange(EPL_COUNT_NUM)) {
        value["percentile_" + ToString(static_cast<EPercentileLevel>(level))] = AggregatedFieldToJson(result.Stats.Percentiles[level]);
    }
    value["config"] = result.Config;

    return value;
}

}  // anonymous namespace

using namespace NActors;

class TLoadActor : public TActorBootstrapped<TLoadActor> {
    // per-actor HTTP info
    struct TActorInfo {
        ui64 Tag; // load tag
        TString Uuid;
        ui64 Timestamp;
        TString Data; // HTML response
    };

    // per-request info
    struct THttpInfoRequest {
        TActorId Origin; // who asked for status
        int SubRequestId; // origin subrequest id
        TMap<TActorId, TActorInfo> ActorMap; // per-actor status
        ui32 HttpInfoResPending; // number of requests pending
        TString NbsTabletListHtml; // async Hive-backed tablet list fragment (?mode=tablet)
        TString Mode; // mode of page content
        TString AcceptFormat;
        ui32 Offset = 0;
        ui32 Limit = 0;
        bool IsTabletListFragment = false; // true for mode=tablet_list (returns fragment only)
        TString ResultsUuid; // optional mode=results filter
    };

    struct TNodeFinishedTestInfo {
        ui32 NodeId;
        TString ErrorReason;
        TInstant Finish;
        TString LastHtmlPage;
        NJson::TJsonValue JsonResult;
    };

    struct TFinishedTestInfo {
        TString Uuid;
        ui64 Tag;
        TVector<TNodeFinishedTestInfo> Nodes;
    };

    struct TRequestedTestInfo {
        ui64 Tag;
        TString Uuid;
        ui64 Timestamp;
        NKikimr::TEvLoadTestRequest LoadTestRequest;
    };

    struct TRequestStatus {
        ui32 StartedCount;
        ui32 FinishedCount;
        ui32 FailedCount;
        THashMap<ui32, TEvNodeFinishResponse> NodeResponses;  // key is node id
    };

    TVector<TConfigExample> ConfigExamples;

    // info about finished actors
    TVector<TFinishedTestInfo> FinishedTests;

    TActorId TableCreationActor;
    TActorId RecordInsertionActor;

    // key is a tag, value is an actor that sent the request to this node
    THashMap<ui64, TActorId> RequestSender;

    // currently running load actors
    TMap<ui64, TActorId> LoadActors;

    // next HTTP request identifier
    ui32 NextRequestId;

    // HTTP info requests being currently executed
    THashMap<ui32, THttpInfoRequest> InfoRequests;

    // issure tags in ascending order
    ui64 NextTag = 1;
    // might be taken by legacy requests
    THashSet<ui64> TakenTags;

    // Requests in processing
    THashMap<TString, TEvLoadTestRequest> RequestsInProcessing;
    THashMap<ui64, TString> UuidByTag;
    // queue for all-nodes load
    TVector<TEvLoadTestRequest> AllNodesLoadConfigs;

    THashMap<TString, TRequestStatus> RequestStatus;

    TIntrusivePtr<::NMonitoring::TDynamicCounters> Counters;

    TVector<TAggregatedResult> TestResultsToStore;
    TVector<TAggregatedResult> ArchivedResults;

private:
    TConstArrayRef<TConfigExample> GetConfigExamples() {
        if (ConfigExamples.empty()) {
            const TString tenantName = AppData()->TenantName;
            for (const auto& templ : GetConfigTemplates()) {
                ConfigExamples.push_back(ApplyTemplateParams(templ, tenantName));
            }
        }
        return ConfigExamples;
    }

    ui64 GetTag(const TEvLoadTestRequest& origRequest, bool legacyRequest) {
        if (legacyRequest) {
            ui64 tag = ExtractTagFromCommand(origRequest);
            if (tag) {
                YDB_LOG_NOTICE_COMP(NKikimrServices::BS_LOAD_TEST, "Received legacy request with",
                    {"tag", tag});
                Y_ENSURE(tag >= NextTag, "External tag# " << tag << " should not be less than NextTag = " << NextTag);
                Y_ENSURE(TakenTags.count(tag) == 0, "External tag# " << tag << " should not be taken");
                TakenTags.insert(tag);
                return tag;
            } else {
                YDB_LOG_NOTICE_COMP(NKikimrServices::BS_LOAD_TEST, "Received legacy request with assigning it a proper tag in a regular way",
                    {"tag", "0,"});
            }
        }
        while (TakenTags.contains(NextTag)) {
            ++NextTag;
        }
        return NextTag++;
    }

    const TEvLoadTestRequest& AddRequestInProcessing(const TEvLoadTestRequest& origRequest, bool legacyRequest) {
        ui64 tag = GetTag(origRequest, legacyRequest);
        TEvLoadTestRequest request = origRequest;
        request.SetTag(tag);
        request.SetUuid(CreateGuidAsString());
        request.SetTimestamp(TInstant::Now().Seconds());
        UuidByTag[tag] = request.GetUuid();
        auto ret = RequestsInProcessing.emplace(request.GetUuid(), std::move(request));
        Y_ENSURE(ret.second);
        YDB_LOG_NOTICE_COMP(NKikimrServices::BS_LOAD_TEST, "Added request info",
            {"tag", tag},
            {"uuid", UuidByTag[tag]});
        return ret.first->second;
    }

    const TEvLoadTestRequest& GetFixedRequest(TEvLoad::TEvLoadTestRequest::TPtr& ev) {
        const auto& origRequest = ev->Get()->Record;
        if (IsLegacyRequest(origRequest)) {
            YDB_LOG_NOTICE_COMP(NKikimrServices::BS_LOAD_TEST, "Modifying legacy request to satisfy general expectations");
            const auto& modifiedRequest = AddRequestInProcessing(origRequest, /* legacyRequest */ true);
            return modifiedRequest;
        } else {
            return origRequest;
        }
    }

    void StoreResults() {
        if (TestResultsToStore.empty()) {
            return;
        }
        const TString query = MakeRecordInsertionYql(TestResultsToStore);
        YDB_LOG_DEBUG_COMP(NKikimrServices::BS_LOAD_TEST, "YQL query to insert",
            {"records", query});
        RecordInsertionActor = TlsActivationContext->Register(
            CreateYqlSingleQueryActor(
                SelfId(),
                AppData()->TenantName,
                query,
                NKikimrKqp::EQueryType::QUERY_TYPE_SQL_DML,
                /* readOnly */ false,
                TString(kRecordsInsertedResult)
            )
        );
        TestResultsToStore.clear();
        YDB_LOG_NOTICE_COMP(NKikimrServices::BS_LOAD_TEST, "Created actor for record insertion",
            {"recordInsertionActor", RecordInsertionActor});
    }

    void AggregateNodeResponses(const TString& uuid) {
        TRequestStatus& status = RequestStatus[uuid];
        TStatsAggregator aggregator(status.StartedCount);
        ui64 latestFinish = 0;
        TVector<TNodeFinishedTestInfo> nodes;
        for (const auto& [_, result] : status.NodeResponses) {
            if (result.GetSuccess() && result.HasStats()) {
                aggregator.Add(result.GetStats());
            }
            latestFinish = Max(latestFinish, result.GetFinishTimestamp());
            TInstant finishTime = TInstant::Seconds(result.GetFinishTimestamp());

            NJson::TJsonValue jsonResult;
            NJson::ReadJsonTree(result.GetJsonResult(), &jsonResult, true);
            jsonResult["node_id"] = result.GetNodeId();
            jsonResult["finish"] = finishTime.ToStringLocalUpToSeconds();
            nodes.emplace_back(TNodeFinishedTestInfo{
                .NodeId = result.GetNodeId(),
                .ErrorReason = result.GetErrorReason(),
                .Finish = finishTime,
                .LastHtmlPage = result.GetLastHtmlPage(),
                .JsonResult = jsonResult
            });
        }
        const TEvLoadTestRequest& request = RequestsInProcessing[uuid];
        FinishedTests.emplace_back(TFinishedTestInfo{
            .Uuid = uuid,
            .Tag = request.GetTag(),
            .Nodes = std::move(nodes)
        });

        TString configString;
        auto messagePtr = GetCommandFromRequest(request);
        if (messagePtr) {
            google::protobuf::TextFormat::PrintToString(*messagePtr, &configString);
        }

        TestResultsToStore.emplace_back(TAggregatedResult{
            .Uuid = uuid,
            .Start = TInstant::Seconds(request.GetTimestamp()),
            .Finish = TInstant::Seconds(latestFinish),
            .Stats = aggregator.Get(),
            .Config = configString,
        });

        TableCreationActor = TlsActivationContext->Register(
            CreateYqlSingleQueryActor(
                SelfId(),
                AppData()->TenantName,
                MakeTableCreationYql(),
                NKikimrKqp::EQueryType::QUERY_TYPE_SQL_DDL,
                /* readOnly */ false,
                TString(kTableCreatedResult)
            )
        );
        YDB_LOG_NOTICE_COMP(NKikimrServices::BS_LOAD_TEST, "Created actor for table creation",
            {"tableCreationActor", TableCreationActor});
    }

    void StartReadingResultsFromTable(ui32 offset, ui32 limit) {
        const TString query = MakeRecordSelectionYql(offset, limit);
        YDB_LOG_DEBUG_COMP(NKikimrServices::BS_LOAD_TEST, "YQL query to select",
            {"records", query});
        auto recordSelectionActor = TlsActivationContext->Register(
            CreateYqlSingleQueryActor(
                SelfId(),
                AppData()->TenantName,
                query,
                NKikimrKqp::EQueryType::QUERY_TYPE_SQL_DML,
                /* readOnly */ true,
                TString(kRecordsSelectedResult)
            )
        );
        YDB_LOG_NOTICE_COMP(NKikimrServices::BS_LOAD_TEST, "Created actor for record selection",
            {"recordSelectionActor", recordSelectionActor});
    }

    void GenerateArchiveJsonResponse(ui32 requestId) {
        auto it = InfoRequests.find(requestId);
        Y_ABORT_UNLESS(it != InfoRequests.end(), "failed to find request id %" PRIu32, requestId);
        THttpInfoRequest& info = it->second;

        NJson::TJsonArray array;

        for (const TAggregatedResult& result : ArchivedResults) {
            array.AppendValue(AggregatedResultToJson(result));
        }

        TStringStream str;
        str << NMonitoring::HTTPOKJSON;
        NJson::WriteJson(&str, &array);

        auto result = std::make_unique<NMon::TEvHttpInfoRes>(str.Str(), info.SubRequestId,
                NMon::IEvHttpInfoRes::EContentType::Custom);
        Send(info.Origin, result.release());

        InfoRequests.erase(it);
    }

    void RespondToArchiveRequests() {
        TVector<ui32> archiveRequestIds;
        for (const auto& [id, req] : InfoRequests) {
            if (req.Mode == "archive") {
                archiveRequestIds.push_back(id);
            }
        }
        for (ui32 id : archiveRequestIds) {
            if (IsJsonContentType(InfoRequests[id].AcceptFormat)) {
                GenerateArchiveJsonResponse(id);
            } else {
                GenerateHttpInfoRes("archive", id);
            }
        }
    }

public:
    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::BS_LOAD_ACTOR;
    }

    TLoadActor(const TIntrusivePtr<::NMonitoring::TDynamicCounters>& counters)
        : NextRequestId(1)
        , Counters(counters)
    {}

    void Bootstrap(const TActorContext&) {
        Become(&TLoadActor::StateFunc);
    }

    using TNbsDbgLikeLoadControl = NKikimrClient::TNbsDbgLikeLoadControl;
    using TNbsDbgLikeLoadResult = NKikimrClient::TNbsDbgLikeLoadResult;
    NNbsDbgLike::TRunRegistry NbsDbgLikeLoadRuns;
    THashMap<ui64, TString> NbsDbgLikeLoadRunByTag;
    struct TNbsDbgLikeLoadPending {
        TNbsDbgLikeLoadControl Request;
        TActorId Origin;
        ui64 Cookie = 0;
        bool Executing = false;
    };
    THashMap<ui64, TNbsDbgLikeLoadPending> NbsDbgLikeLoadPending;
    ui64 NextNbsDbgLikeLoadCookie = 1;

    TString NbsDbgLikeLoadDatabase() const {
        if (AppData()->TenantName) {
            return AppData()->TenantName;
        }
        if (const auto* info = AppData()->DomainsInfo.Get(); info && info->Domain) {
            return "/" + info->Domain->Name;
        }
        return {};
    }

    void NbsDbgLikeLoadReply(const TActorId& origin, ui64 cookie, const TNbsDbgLikeLoadControl& request,
        NKikimrClient::TNbsDbgLikeLoadControlResponse response = {})
    {
        if (!response.HasStatus()) {
            response.SetStatus(NMsgBusProxy::MSTATUS_OK);
        }
        response.SetProtocolVersion(1);
        response.SetCoordinatorNodeId(SelfId().NodeId());
        response.SetIncarnation(NbsDbgLikeLoadRuns.Incarnation);
        response.SetDatabase(NbsDbgLikeLoadDatabase());
        response.SetRequestId(request.GetRequestId());
        if (response.HasRun()) {
            if (auto it = NbsDbgLikeLoadRuns.Runs.find(request.GetRequestId()); it != NbsDbgLikeLoadRuns.Runs.end()) {
                for (const auto& tablet : it->second.Placements) { *response.AddTablets() = tablet; }
            }
        }
        auto event = std::make_unique<TEvLoad::TEvNbsDbgLikeLoadControlResponse>();
        event->Record = std::move(response);
        Send(origin, event.release(), 0, cookie);
    }

    void NbsDbgLikeLoadError(const TActorId& origin, ui64 cookie, const TNbsDbgLikeLoadControl& request, const TString& error) {
        NKikimrClient::TNbsDbgLikeLoadControlResponse response;
        response.SetStatus(NMsgBusProxy::MSTATUS_ERROR);
        response.SetError(error);
        NbsDbgLikeLoadReply(origin, cookie, request, std::move(response));
    }

    bool NbsDbgLikeLoadTabletBusy(ui64 tabletId) const {
        for (const auto& [cookie, pending] : NbsDbgLikeLoadPending) {
            if (pending.Request.GetOperation() == NKikimrClient::TNbsDbgLikeLoadControl_EOperation_DELETE
                && pending.Request.GetTabletId() == tabletId) {
                return true;
            }
        }
        for (const auto& [id, run] : NbsDbgLikeLoadRuns.Runs) {
            if (!NNbsDbgLike::TRunRegistry::Active(run) && run.Result.GetTerminationConfirmed()) {
                continue;
            }
            const auto& load = run.Input.GetLoad().GetNbsDbgLikeLoad();
            if (load.GetNbsDbgLikeTabletId() == tabletId) {
                return true;
            }
            for (const auto& target : load.GetTargets()) {
                if (target.GetTabletId() == tabletId) {
                    return true;
                }
            }
        }
        return false;
    }

    // Every startup stage shares the run's single deadline, so the sum of the
    // stages cannot exceed the budget the client is waiting on.
    static TDuration NbsDbgLikeLoadRemaining(const NNbsDbgLike::TRunRegistry::TRun& run) {
        const TInstant now = TAppData::TimeProvider->Now();
        return run.StartupDeadline > now ? run.StartupDeadline - now : TDuration::Zero();
    }

    void NbsDbgLikeLoadFailRun(NNbsDbgLike::TRunRegistry::TRun& run, const TString& error) {
        run.Result.SetState(TNbsDbgLikeLoadResult::FAILED);
        run.Result.SetTerminationConfirmed(true);
        run.Result.SetExecutionError(error);
        run.Result.SetFinishedAtMs(TAppData::TimeProvider->Now().MilliSeconds());
    }

    void Handle(TEvLoad::TEvNbsDbgLikeLoadControl::TPtr& ev) {
        const auto& request = ev->Get()->Record;
        const auto op = request.GetOperation();
        auto fail = [&](const TString& error) { NbsDbgLikeLoadError(ev->Sender, ev->Cookie, request, error); };
        NbsDbgLikeLoadRuns.Prune(TAppData::TimeProvider->Now());
        if (!request.HasOperation()) { return fail("explicit operation is required"); }
        if (request.GetDatabase().empty() || request.GetDatabase() != NbsDbgLikeLoadDatabase()) {
            return fail("explicit database does not match coordinator database context");
        }
        if (op == TNbsDbgLikeLoadControl::CAPABILITIES) {
            NKikimrClient::TNbsDbgLikeLoadControlResponse response;
            for (auto operation : {TNbsDbgLikeLoadControl::CAPABILITIES, TNbsDbgLikeLoadControl::CREATE, TNbsDbgLikeLoadControl::LIST,
                TNbsDbgLikeLoadControl::DESCRIBE, NKikimrClient::TNbsDbgLikeLoadControl_EOperation_DELETE, TNbsDbgLikeLoadControl::START, TNbsDbgLikeLoadControl::GET, TNbsDbgLikeLoadControl::STOP}) {
                response.AddOperations(operation);
            }
            return NbsDbgLikeLoadReply(ev->Sender, ev->Cookie, request, std::move(response));
        }
        if (request.GetIncarnation() != NbsDbgLikeLoadRuns.Incarnation) {
            return fail("coordinator incarnation lost; remote workers may still be running");
        }
        if (op == TNbsDbgLikeLoadControl::GET || op == TNbsDbgLikeLoadControl::STOP) {
            auto it = NbsDbgLikeLoadRuns.Runs.find(request.GetRequestId());
            if (it == NbsDbgLikeLoadRuns.Runs.end()) {
                return fail("unknown or expired run; never automatically submit replacement work");
            }
            auto& run = it->second;
            if (op == TNbsDbgLikeLoadControl::STOP && NNbsDbgLike::TRunRegistry::Active(run)) {
                run.Result.SetState(TNbsDbgLikeLoadResult::STOPPING);
                if (auto actor = LoadActors.find(run.Tag); run.Tag && actor != LoadActors.end()) {
                    Send(actor->second, new TEvents::TEvPoisonPill);
                }
            }
            NKikimrClient::TNbsDbgLikeLoadControlResponse response;
            *response.MutableRun() = run.Result;
            return NbsDbgLikeLoadReply(ev->Sender, ev->Cookie, request, std::move(response));
        }
        TDuration listTimeout = NNbsDbgLike::NbsDbgLikeListControlTimeout;
        if (op == TNbsDbgLikeLoadControl::START) {
            const auto& load = request.GetLoad();
            const auto& cmd = load.GetNbsDbgLikeLoad();
            const auto& wc = cmd.GetWorkloadConfig();
            if (request.GetRequestId().empty() || request.GetRequestId().size() > 128
                || !load.HasNbsDbgLikeLoad() || load.HasTag() || load.HasUuid() || load.HasCookie() || load.HasTimestamp()
                || cmd.HasTag() || wc.HasTag() || cmd.HasRequireReady() || cmd.HasStartupTimeoutSeconds()
                || wc.GetTabletConfig().HasConfigurationId()
                || !wc.GetDurationSeconds() || !wc.GetMaxInFlight() || !request.GetStartupTimeoutSeconds()
                || request.GetStartupTimeoutSeconds() > kMaxNbsDbgLikeStartupTimeoutSeconds) {
                return fail(TStringBuilder()
                    << "invalid automation request: positive duration, inflight limit, request ID and startup budget"
                       " of at most " << kMaxNbsDbgLikeStartupTimeoutSeconds
                    << " seconds required; service bookkeeping forbidden");
            }
            if (auto it = NbsDbgLikeLoadRuns.Runs.find(request.GetRequestId()); it != NbsDbgLikeLoadRuns.Runs.end()) {
                if (!NNbsDbgLike::TRunRegistry::SameInput(it->second.Input, request)) {
                    return fail("request ID conflicts with original logical inputs");
                }
                NKikimrClient::TNbsDbgLikeLoadControlResponse response;
                *response.MutableRun() = it->second.Result;
                return NbsDbgLikeLoadReply(ev->Sender, ev->Cookie, request, std::move(response));
            }
            THashSet<ui64> targets;
            if (cmd.GetNbsDbgLikeTabletId()) {
                targets.insert(cmd.GetNbsDbgLikeTabletId());
            }
            if (cmd.TargetsSize() && !targets.empty()) {
                return fail("specify either single tablet ID or Targets");
            }
            for (const auto& target : cmd.GetTargets()) {
                if (!target.GetTabletId() || !targets.insert(target.GetTabletId()).second) {
                    return fail("target IDs must be nonzero and unique");
                }
            }
            if (targets.empty()) {
                return fail("no target tablets");
            }
            for (ui64 id : targets) {
                if (NbsDbgLikeLoadTabletBusy(id)) { return fail("target tablet has an active run on this coordinator"); }
            }
            TString error;
            auto* run = NbsDbgLikeLoadRuns.Admit(request, TAppData::TimeProvider->Now(), error);
            if (!run) { return fail(error); }
            run->Result.SetBuild(GetProgramSvnVersion());
            listTimeout = Min(listTimeout, NbsDbgLikeLoadRemaining(*run));
            NKikimrClient::TNbsDbgLikeLoadControlResponse response;
            *response.MutableRun() = run->Result;
            NbsDbgLikeLoadReply(ev->Sender, ev->Cookie, request, std::move(response));
        } else if (op != TNbsDbgLikeLoadControl::CREATE && op != TNbsDbgLikeLoadControl::LIST
            && op != TNbsDbgLikeLoadControl::DESCRIBE && op != NKikimrClient::TNbsDbgLikeLoadControl_EOperation_DELETE) {
            return fail("unsupported control operation");
        }
        const ui64 cookie = NextNbsDbgLikeLoadCookie++;
        NbsDbgLikeLoadPending.emplace(cookie, TNbsDbgLikeLoadPending{request, ev->Sender, ev->Cookie});
        if (op == TNbsDbgLikeLoadControl::CREATE) {
            if (!request.HasOwnerIndex()) {
                NbsDbgLikeLoadPending.erase(cookie);
                return fail("explicit owner index required for lifecycle operations");
            }
            NbsDbgLikeLoadPending[cookie].Executing = true;
            Register(NNbsDbgLike::CreateNbsDbgLikeLoadTabletControl(request, SelfId(), cookie));
        } else {
            Register(NNbsDbgLike::CreateNbsDbgLikeLoadTabletListControl(request, SelfId(), cookie, listTimeout));
        }
    }

    void StartNbsDbgLikeLoadRun(NNbsDbgLike::TRunRegistry::TRun& run) {
        const auto& request = run.Input;
        const TDuration remaining = NbsDbgLikeLoadRemaining(run);
        if (!remaining) {
            return NbsDbgLikeLoadFailRun(run, "startup budget exhausted before the workload could start");
        }
        auto load = run.Result.GetEffectiveConfig();
        // The load actor gets what is left of the budget, while EffectiveConfig
        // keeps the requested value for reporting.
        load.MutableNbsDbgLikeLoad()->SetStartupTimeoutSeconds(
            static_cast<ui32>((remaining.MicroSeconds() + 999999) / 1000000));
        while (TakenTags.contains(NextTag) || LoadActors.contains(NextTag)) { ++NextTag; }
        run.Tag = NextTag++;
        load.SetTag(run.Tag);
        load.SetUuid(request.GetRequestId());
        NbsDbgLikeLoadRunByTag.emplace(run.Tag, request.GetRequestId());
        try {
            ProcessCmd(load);
        } catch (const std::exception& error) {
            NbsDbgLikeLoadRunByTag.erase(run.Tag);
            NbsDbgLikeLoadFailRun(run, error.what());
        }
    }

    void Handle(TEvLoad::TEvNbsDbgLikeLoadControlResponse::TPtr& ev) {
        auto it = NbsDbgLikeLoadPending.find(ev->Cookie);
        if (it == NbsDbgLikeLoadPending.end()) { return; }
        auto pending = it->second;
        NbsDbgLikeLoadPending.erase(it);
        auto response = ev->Get()->Record;
        const auto& request = pending.Request;
        if (request.GetOperation() == TNbsDbgLikeLoadControl::START) {
            auto runIt = NbsDbgLikeLoadRuns.Runs.find(request.GetRequestId());
            if (runIt == NbsDbgLikeLoadRuns.Runs.end()) {
                YDB_LOG_NOTICE_COMP(NKikimrServices::BS_LOAD_TEST, "NbsDbgLike startup reply for expired run",
                    {"uuid", request.GetRequestId()});
                return;
            }
            auto& run = runIt->second;
            if (run.Result.HasFinishedAtMs()) { return; }
            if (run.Result.GetState() == TNbsDbgLikeLoadResult::STOPPING) {
                run.Result.SetState(TNbsDbgLikeLoadResult::CANCELLED);
                run.Result.SetTerminationConfirmed(true);
                run.Result.SetFinishedAtMs(TAppData::TimeProvider->Now().MilliSeconds());
                return;
            }
            if (response.GetStatus() != NMsgBusProxy::MSTATUS_OK) {
                return NbsDbgLikeLoadFailRun(run, response.GetError());
            }
            if (pending.Executing) {
                if (response.GetProtocolVersion() != 1 || response.GetDatabase() != request.GetDatabase()) {
                    return NbsDbgLikeLoadFailRun(run, "remote service protocol or database mismatch");
                }
                if (--run.PendingCapabilities == 0) { StartNbsDbgLikeLoadRun(run); }
                return;
            }
            auto* cmd = run.Result.MutableEffectiveConfig()->MutableNbsDbgLikeLoad();
            if (cmd->GetNbsDbgLikeTabletId()) {
                cmd->AddTargets()->SetTabletId(cmd->GetNbsDbgLikeTabletId());
                cmd->ClearNbsDbgLikeTabletId();
            }
            for (auto& target : *cmd->MutableTargets()) {
                bool found = false;
                for (const auto& tablet : response.GetTablets()) {
                    if (target.GetTabletId() != tablet.GetTabletId()) { continue; }
                    found = true;
                    run.Placements.push_back(tablet);
                    if (tablet.GetSummary().GetAutomationProtocolVersion() < 1) {
                        return NbsDbgLikeLoadFailRun(run, "tablet unavailable or required protocol unsupported");
                    }
                    if (!target.HasNodeId()) {
                        if (!tablet.GetNodeId()) { return NbsDbgLikeLoadFailRun(run, "tablet placement unavailable"); }
                        target.SetNodeId(tablet.GetNodeId());
                    } else if (!target.GetNodeId()) {
                        target.SetNodeId(SelfId().NodeId());
                    }
                    break;
                }
                if (!found) { return NbsDbgLikeLoadFailRun(run, "target is not a dedicated load tablet in this database"); }
            }
            cmd->SetRequireReady(true);
            cmd->SetStartupTimeoutSeconds(request.GetStartupTimeoutSeconds());
            const TDuration remaining = NbsDbgLikeLoadRemaining(run);
            if (!remaining) {
                return NbsDbgLikeLoadFailRun(run, "startup budget exhausted before capability checks");
            }
            THashSet<ui32> nodes;
            for (const auto& target : cmd->GetTargets()) { nodes.insert(target.GetNodeId()); }
            run.PendingCapabilities = nodes.size();
            for (ui32 node : nodes) {
                TNbsDbgLikeLoadControl probe;
                probe.SetOperation(TNbsDbgLikeLoadControl::CAPABILITIES);
                probe.SetDatabase(request.GetDatabase());
                probe.SetCoordinatorNodeId(node);
                const ui64 cookie = NextNbsDbgLikeLoadCookie++;
                auto check = pending;
                check.Executing = true;
                NbsDbgLikeLoadPending.emplace(cookie, std::move(check));
                Register(NNbsDbgLike::CreateNbsDbgLikeLoadServiceProbe(probe, SelfId(), cookie, remaining));
            }
            return;
        }
        if (pending.Executing || response.GetStatus() != NMsgBusProxy::MSTATUS_OK
            || request.GetOperation() == TNbsDbgLikeLoadControl::LIST) {
            return NbsDbgLikeLoadReply(pending.Origin, pending.Cookie, request, std::move(response));
        }
        const NKikimrClient::TNbsDbgLikeLoadTablet* found = nullptr;
        for (const auto& tablet : response.GetTablets()) {
            if ((request.HasTabletId() && tablet.GetTabletId() == request.GetTabletId())
                || (request.HasOwnerIndex() && tablet.GetOwnerIndex() == request.GetOwnerIndex())) {
                found = &tablet;
                break;
            }
        }
        if (request.GetOperation() == TNbsDbgLikeLoadControl::DESCRIBE) {
            if (!found) { return NbsDbgLikeLoadError(pending.Origin, pending.Cookie, request, "tablet not found in database"); }
            auto tablet = *found;
            response.ClearTablets();
            *response.AddTablets() = std::move(tablet);
            return NbsDbgLikeLoadReply(pending.Origin, pending.Cookie, request, std::move(response));
        }
        if (request.GetOperation() == NKikimrClient::TNbsDbgLikeLoadControl_EOperation_DELETE && found && NbsDbgLikeLoadTabletBusy(found->GetTabletId())) {
            return NbsDbgLikeLoadError(pending.Origin, pending.Cookie, request, "tablet has an active run on this coordinator");
        }
        if (!request.HasOwnerIndex()) {
            return NbsDbgLikeLoadError(pending.Origin, pending.Cookie, request, "explicit owner index required for lifecycle operations");
        }
        if (found) { pending.Request.SetTabletId(found->GetTabletId()); }
        pending.Executing = true;
        NbsDbgLikeLoadPending.emplace(ev->Cookie, pending);
        Register(NNbsDbgLike::CreateNbsDbgLikeLoadTabletControl(request, SelfId(), ev->Cookie));
    }

    void Handle(TEvLoad::TEvLoadTestRequest::TPtr& ev) {
        const auto& record = GetFixedRequest(ev);
        YDB_LOG_NOTICE_COMP(NKikimrServices::BS_LOAD_TEST, "Load test request arrived",
            {"sender", ev->Sender},
            {"tag", record.GetTag()},
            {"uuid", record.GetUuid()});
        ui32 status = NMsgBusProxy::MSTATUS_OK;
        TString error;
        bool registered = false;
        try {
            if (!record.HasStop()) {
                if (RequestSender.contains(record.GetTag())) {
                    ythrow TLoadActorException() << "node is currently handling another request with tag# " << record.GetTag();
                }
                registered = true;
                RequestSender[record.GetTag()] = ev->Sender;
                UuidByTag[record.GetTag()] = record.GetUuid();
            }
            ProcessCmd(record);
        } catch (const TLoadActorException& ex) {
            YDB_LOG_ERROR_COMP(NKikimrServices::BS_LOAD_TEST, "Exception while creating load actor",
                {"what", ex.what()});
            status = NMsgBusProxy::MSTATUS_ERROR;
            error = ex.what();
        }
        if (registered && status != NMsgBusProxy::MSTATUS_OK) {
            RequestSender.erase(record.GetTag());
            UuidByTag.erase(record.GetTag());
            TakenTags.erase(record.GetTag());
        }
        auto response = std::make_unique<TEvLoad::TEvLoadTestResponse>();
        response->Record.SetStatus(status);
        if (error) {
            response->Record.SetErrorReason(error);
        }
        if (record.HasCookie()) {
            response->Record.SetCookie(record.GetCookie());
        }
        response->Record.SetTag(record.HasTag() ? record.GetTag() : 0);
        Send(ev->Sender, response.release());
    }

    void Handle(TEvLoad::TEvLoadTestResponse::TPtr& ev) {
        if (ev->Get()->Record.GetStatus() != NMsgBusProxy::MSTATUS_OK) {
            YDB_LOG_ERROR_COMP(NKikimrServices::BS_LOAD_TEST, "Receieved non-OK LoadTestResponse from another node",
                {"record", ev->ToString()});
        } else {
            YDB_LOG_NOTICE_COMP(NKikimrServices::BS_LOAD_TEST, "Receieved OK LoadTestResponse from another",
                {"node", ev->ToString()});
        }
    }

    ui64 ProcessCmd(const NKikimr::TEvLoadTestRequest& record) {
        ui64 tag = 0;
        if (record.Command_case() != TEvLoadTestRequest::CommandCase::kStop) {
            Y_ENSURE(record.HasTag());
            tag = record.GetTag();
        }
        switch (record.Command_case()) {
            case NKikimr::TEvLoadTestRequest::CommandCase::kStorageLoad: {
                const auto& cmd = record.GetStorageLoad();
                if (LoadActors.count(tag) != 0) {
                    ythrow TLoadActorException() << Sprintf("duplicate load actor with Tag# %" PRIu64, tag);
                }
                YDB_LOG_DEBUG_COMP(NKikimrServices::BS_LOAD_TEST, "Create new load actor with",
                    {"tag", tag});
                LoadActors.emplace(tag, TlsActivationContext->Register(CreateWriterLoadTest(cmd, SelfId(),
                                GetServiceCounters(Counters, "load_actor"), tag)));
                break;
            }

            case NKikimr::TEvLoadTestRequest::CommandCase::kStop: {
                const auto& cmd = record.GetStop();
                if (cmd.HasRemoveAllTags() && cmd.GetRemoveAllTags()) {
                    YDB_LOG_DEBUG_COMP(NKikimrServices::BS_LOAD_TEST, "Delete all running load actors");
                    for (auto& actorPair : LoadActors) {
                        Send(actorPair.second, new TEvents::TEvPoisonPill);
                    }
                } else {
                    VERIFY_PARAM(Tag);
                    tag = cmd.GetTag();
                    auto iter = LoadActors.find(tag);
                    if (iter == LoadActors.end()) {
                        ythrow TLoadActorException()
                            << Sprintf("load actor with Tag# %" PRIu64 " not found", tag);
                    }
                    YDB_LOG_DEBUG_COMP(NKikimrServices::BS_LOAD_TEST, "Delete running load actor with",
                        {"tag", tag});
                    Send(iter->second, new TEvents::TEvPoisonPill);
                }
                break;
            }

            case NKikimr::TEvLoadTestRequest::CommandCase::kPDiskWriteLoad: {
                const auto& cmd = record.GetPDiskWriteLoad();
                if (LoadActors.count(tag) != 0) {
                    ythrow TLoadActorException() << Sprintf("duplicate load actor with Tag# %" PRIu64, tag);
                }
                YDB_LOG_DEBUG_COMP(NKikimrServices::BS_LOAD_TEST, "Create new load actor with",
                    {"tag", tag});
                LoadActors.emplace(tag, TlsActivationContext->Register(CreatePDiskWriterLoadTest(
                                cmd, SelfId(), GetServiceCounters(Counters, "load_actor"), 0, tag)));
                break;
            }

            case NKikimr::TEvLoadTestRequest::CommandCase::kDDiskLoad: {
                const auto& cmd = record.GetDDiskLoad();
                if (LoadActors.count(tag) != 0) {
                    ythrow TLoadActorException() << Sprintf("duplicate load actor with Tag# %" PRIu64, tag);
                }
                YDB_LOG_DEBUG_COMP(NKikimrServices::BS_LOAD_TEST, "Create new load actor with",
                    {"tag", tag});
                LoadActors.emplace(tag, TlsActivationContext->Register(CreateDDiskLoadTest(
                                cmd, SelfId(), GetServiceCounters(Counters, "load_actor"), 0, tag, true)));
                break;
            }

            case NKikimr::TEvLoadTestRequest::CommandCase::kPersistentBufferWriteLoad: {
                const auto& cmd = record.GetPersistentBufferWriteLoad();
                if (LoadActors.count(tag) != 0) {
                    ythrow TLoadActorException() << Sprintf("duplicate load actor with Tag# %" PRIu64, tag);
                }
                YDB_LOG_DEBUG_COMP(NKikimrServices::BS_LOAD_TEST, "Create new load actor with",
                    {"tag", tag});
                LoadActors.emplace(tag, TlsActivationContext->Register(CreatePersistentBufferWriterLoadTest(
                                cmd, SelfId(), GetServiceCounters(Counters, "load_actor"), 0, tag, true)));
                break;
            }

            case NKikimr::TEvLoadTestRequest::CommandCase::kPDiskReadLoad: {
                const auto& cmd = record.GetPDiskReadLoad();
                if (LoadActors.count(tag) != 0) {
                    ythrow TLoadActorException() << Sprintf("duplicate load actor with Tag# %" PRIu64, tag);
                }
                YDB_LOG_DEBUG_COMP(NKikimrServices::BS_LOAD_TEST, "Create new load actor with",
                    {"tag", tag});
                LoadActors.emplace(tag, TlsActivationContext->Register(CreatePDiskReaderLoadTest(
                                cmd, SelfId(), GetServiceCounters(Counters, "load_actor"), 0, tag)));
                break;
            }

            case NKikimr::TEvLoadTestRequest::CommandCase::kPDiskLogLoad: {
                const auto& cmd = record.GetPDiskLogLoad();
                if (LoadActors.count(tag) != 0) {
                    ythrow TLoadActorException() << Sprintf("duplicate load actor with Tag# %" PRIu64, tag);
                }
                YDB_LOG_DEBUG_COMP(NKikimrServices::BS_LOAD_TEST, "Create new load actor with",
                    {"tag", tag});
                LoadActors.emplace(tag, TlsActivationContext->Register(CreatePDiskLogWriterLoadTest(
                                cmd, SelfId(), GetServiceCounters(Counters, "load_actor"), 0, tag)));
                break;
            }

            case NKikimr::TEvLoadTestRequest::CommandCase::kVDiskLoad: {
                const auto& cmd = record.GetVDiskLoad();
                if (LoadActors.count(tag) != 0) {
                    ythrow TLoadActorException() << Sprintf("duplicate load actor with Tag# %" PRIu64, tag);
                }
                YDB_LOG_DEBUG_COMP(NKikimrServices::BS_LOAD_TEST, "Create new load actor with",
                    {"tag", tag});
                LoadActors.emplace(tag, TlsActivationContext->Register(CreateVDiskWriterLoadTest(cmd, SelfId(), tag)));
                break;
            }

            case NKikimr::TEvLoadTestRequest::CommandCase::kKeyValueLoad: {
                const auto& cmd = record.GetKeyValueLoad();
                if (LoadActors.count(tag) != 0) {
                    ythrow TLoadActorException() << Sprintf("duplicate load actor with Tag# %" PRIu64, tag);
                }

                YDB_LOG_DEBUG_COMP(NKikimrServices::BS_LOAD_TEST, "Create new load actor with",
                    {"tag", tag});
                LoadActors.emplace(tag, TlsActivationContext->Register(CreateKeyValueWriterLoadTest(
                                cmd, SelfId(), GetServiceCounters(Counters, "load_actor"), 0, tag)));
                break;
            }

            case NKikimr::TEvLoadTestRequest::CommandCase::kKqpLoad: {
                const auto& cmd = record.GetKqpLoad();
                if (LoadActors.count(tag) != 0) {
                    ythrow TLoadActorException() << Sprintf("duplicate load actor with Tag# %" PRIu64, tag);
                }

                YDB_LOG_DEBUG_COMP(NKikimrServices::BS_LOAD_TEST, "Create new Kqp load actor with",
                    {"tag", tag});
                LoadActors.emplace(tag, TlsActivationContext->Register(CreateKqpLoadActor(
                            cmd, SelfId(), GetServiceCounters(Counters, "load_actor"), 0, tag)));
                break;
            }

            case NKikimr::TEvLoadTestRequest::CommandCase::kMemoryLoad: {
                const auto& cmd = record.GetMemoryLoad();
                if (LoadActors.count(tag) != 0) {
                    ythrow TLoadActorException() << Sprintf("duplicate load actor with Tag# %" PRIu64, tag);
                }

                YDB_LOG_DEBUG_COMP(NKikimrServices::BS_LOAD_TEST, "Create new memory load actor with",
                    {"tag", tag});
                LoadActors.emplace(tag, TlsActivationContext->Register(CreateMemoryLoadTest(
                            cmd, SelfId(), GetServiceCounters(Counters, "load_actor"), 0, tag)));
                break;
            }

            case NKikimr::TEvLoadTestRequest::CommandCase::kYCSBLoad: {
                const auto& cmd = record.GetYCSBLoad();
                if (LoadActors.count(tag) != 0) {
                    ythrow TLoadActorException() << Sprintf("duplicate load actor with Tag# %" PRIu64, tag);
                }

                YDB_LOG_DEBUG_COMP(NKikimrServices::BS_LOAD_TEST, "Create new YCSB load actor with",
                    {"tag", tag});
                LoadActors.emplace(tag, TlsActivationContext->Register(NDataShardLoad::CreateTestLoadActor(
                            cmd, SelfId(), GetServiceCounters(Counters, "load_actor"), tag)));
                break;
            }

            case NKikimr::TEvLoadTestRequest::CommandCase::kInterconnectLoad: {
                const auto& cmd = record.GetInterconnectLoad();
                if (LoadActors.count(tag) != 0) {
                    ythrow TLoadActorException() << Sprintf("duplicate load actor with Tag# %" PRIu64, tag);
                }
                YDB_LOG_DEBUG_COMP(NKikimrServices::BS_LOAD_TEST, "Create new interconnect load actor with",
                    {"tag", tag});
                LoadActors.emplace(tag, TlsActivationContext->Register(CreateInterconnectLoadTest(cmd, SelfId(),
                                GetServiceCounters(Counters, "load_actor"), tag)));
                break;
            }

            case NKikimr::TEvLoadTestRequest::CommandCase::kNbsDbgLikeLoad: {
                const auto& cmd = record.GetNbsDbgLikeLoad();
                if (LoadActors.count(tag) != 0) {
                    ythrow TLoadActorException() << Sprintf("duplicate load actor with Tag# %" PRIu64, tag);
                }
                YDB_LOG_DEBUG_COMP(NKikimrServices::BS_LOAD_TEST, "Create new NBS-DBG-Like load actor with",
                    {"tag", tag});
                LoadActors.emplace(tag, TlsActivationContext->Register(
                    NNbsDbgLike::CreateNbsDbgLikeLoadActor(
                        cmd, SelfId(), GetServiceCounters(Counters, "load_actor"), tag)));
                break;
            }

#ifdef __linux__
            case NKikimr::TEvLoadTestRequest::CommandCase::kNBS2Load: {
                const auto& cmd = record.GetNBS2Load();
                if (LoadActors.count(tag) != 0) {
                    ythrow TLoadActorException() << Sprintf("duplicate load actor with Tag# %" PRIu64, tag);
                }

                YDB_LOG_DEBUG_COMP(NKikimrServices::BS_LOAD_TEST, "Create new NBS2 load actor with",
                    {"tag", tag});
                LoadActors.emplace(tag, TlsActivationContext->Register(CreateNBS2LoadActor(
                            cmd, SelfId(), GetServiceCounters(Counters, "load_actor"), 0, tag)));
                break;
            }
#endif

            default: {
                TString protoTxt;
                google::protobuf::TextFormat::PrintToString(record, &protoTxt);
                ythrow TLoadActorException() << (TStringBuilder()
                        << "TLoadActor::Handle(TEvLoad::TEvLoadTestRequest): unexpected command case: "
                        << ui32(record.Command_case())
                        << " protoTxt# " << protoTxt.Quote());
            }
        }
        return tag;
    }

    void Handle(TEvLoad::TEvNbsTabletListPageReady::TPtr& ev) {
        const ui32 id = ev->Get()->HttpRequestId;
        auto it = InfoRequests.find(id);
        if (it == InfoRequests.end()) {
            YDB_LOG_ERROR_COMP(NKikimrServices::BS_LOAD_TEST, "NbsTabletListPageReady for unknown",
                {"httpRequestId", id});
            return;
        }
        THttpInfoRequest& info = it->second;
        if (info.IsTabletListFragment) {
            TStringStream s;
            s << NMonitoring::HTTPOKHTML << ev->Get()->HtmlFragment;
            Send(info.Origin, new NMon::TEvHttpInfoRes(
                s.Str(), info.SubRequestId, NMon::IEvHttpInfoRes::EContentType::Custom));
            InfoRequests.erase(it);
            return;
        }
        info.NbsTabletListHtml = std::move(ev->Get()->HtmlFragment);
        info.HttpInfoResPending = 0;
        GenerateHttpInfoRes("tablet", id);
    }

    void Handle(TEvLoad::TEvLoadTestFinished::TPtr& ev) {
        const auto& msg = ev->Get();
        auto iter = LoadActors.find(msg->Tag);
        Y_ABORT_UNLESS(iter != LoadActors.end());
        YDB_LOG_DEBUG_COMP(NKikimrServices::BS_LOAD_TEST, "Load actor with finished",
            {"tag", msg->Tag});
        LoadActors.erase(iter);
        const TInstant finishTime = TAppData::TimeProvider->Now();

        if (auto it = NbsDbgLikeLoadRunByTag.find(msg->Tag); it != NbsDbgLikeLoadRunByTag.end()) {
            auto runIt = NbsDbgLikeLoadRuns.Runs.find(it->second);
            if (runIt == NbsDbgLikeLoadRuns.Runs.end()) {
                YDB_LOG_NOTICE_COMP(NKikimrServices::BS_LOAD_TEST, "NbsDbgLike run finished for expired",
                    {"uuid", it->second},
                    {"tag", msg->Tag});
                NbsDbgLikeLoadRunByTag.erase(it);
                return;
            }
            auto& run = runIt->second;
            const bool stopping = run.Result.GetState() == TNbsDbgLikeLoadResult::STOPPING;
            run.Result.SetState(stopping && msg->TerminationConfirmed ? TNbsDbgLikeLoadResult::CANCELLED
                : (msg->ErrorReason.empty() ? TNbsDbgLikeLoadResult::SUCCEEDED : TNbsDbgLikeLoadResult::FAILED));
            run.Result.SetTerminationConfirmed(msg->TerminationConfirmed);
            run.Result.SetExecutionError(msg->ErrorReason);
            run.Result.SetFinishedAtMs(finishTime.MilliSeconds());
            if (const auto* stats = GetNbsDbgLikeFinishStats(*msg)) {
                FillNbsDbgLikeLoadStats(*stats, *run.Result.MutableStats());
                const double seconds = stats->MeasuredMs / 1000.0;
                if (seconds > 0) {
                    run.Result.SetWriteIOPS(stats->WritesOk / seconds);
                    run.Result.SetReadIOPS((stats->ReadsPbOk + stats->ReadsDDiskOk) / seconds);
                    run.Result.SetWriteBytesPerSecond(stats->WriteBytes / seconds);
                    run.Result.SetReadBytesPerSecond((stats->ReadsPbBytes + stats->ReadsDDiskBytes) / seconds);
                }
            } else {
                run.Result.SetState(TNbsDbgLikeLoadResult::FAILED);
                run.Result.SetExecutionError("worker returned no typed execution statistics");
            }
            for (const auto& tablet : msg->NbsDbgLikeLoadTablets) {
                *run.Result.AddTablets() = tablet;
            }
            if (!msg->TerminationConfirmed) {
                // A watchdog or lost pipe cannot prove that remote requests drained.
                run.Result.SetState(TNbsDbgLikeLoadResult::STOPPING);
                run.Result.ClearFinishedAtMs();
                if (run.Result.GetExecutionError().empty()) {
                    run.Result.SetExecutionError("termination is unconfirmed; workers or requests may still be active");
                }
            }
            NbsDbgLikeLoadRunByTag.erase(it);
            return;
        }

        Y_ENSURE(UuidByTag.contains(msg->Tag), "Not found uuid corresponding for tag# " << msg->Tag);
        {
            auto nodeFinishResponse = MakeHolder<TEvLoad::TEvNodeFinishResponse>();
            TEvNodeFinishResponse& record = nodeFinishResponse->Record;
            const TString& uuid = UuidByTag.at(msg->Tag);
            record.SetUuid(uuid);
            record.SetNodeId(SelfId().NodeId());
            record.SetSuccess(msg->Report != nullptr);
            record.SetNbsTerminationConfirmed(msg->TerminationConfirmed);
            record.SetFinishTimestamp(finishTime.Seconds());
            record.SetErrorReason(msg->ErrorReason);

            auto* stats = record.MutableStats();

            // Enrich JsonResult with typed WorkerStats before serializing to wire.
            if (const auto* s = GetNbsDbgLikeFinishStats(*msg)) {
                const double sec = s->MeasuredMs > 0 ? s->MeasuredMs / 1000.0 : 1.0;
                auto& jr = msg->JsonResult;
                jr["write_rps"]     = s->WritesOk / sec;
                jr["write_p50"]     = static_cast<double>(s->WriteE2eUs.GetValueAtPercentile(50.0));
                jr["write_p95"]     = static_cast<double>(s->WriteE2eUs.GetValueAtPercentile(95.0));
                jr["write_p99"]     = static_cast<double>(s->WriteE2eUs.GetValueAtPercentile(99.0));
                jr["read_rps"]      = (s->ReadsPbOk + s->ReadsDDiskOk) / sec;
                jr["read_p50"]      = static_cast<double>(s->ReadPbUs.GetValueAtPercentile(50.0));
                jr["read_p95"]      = static_cast<double>(s->ReadPbUs.GetValueAtPercentile(95.0));
                jr["read_p99"]      = static_cast<double>(s->ReadPbUs.GetValueAtPercentile(99.0));
                jr["max_in_flight"] = static_cast<ui64>(s->MaxInFlight);

                // Attach typed stats (counters + serialized latency histograms)
                // so a multi-tablet coordinator on another node can merge them
                // into an exact combined result.
                auto* ns = record.MutableNbsDbgLikeStats();
                ns->SetNodeId(SelfId().NodeId());
                ns->SetWritesOk(s->WritesOk);
                ns->SetWriteBytes(s->WriteBytes);
                ns->SetWritesErr(s->WritesErr);
                ns->SetReadsOk(s->ReadsPbOk + s->ReadsDDiskOk);
                ns->SetReadBytes(s->ReadsPbBytes + s->ReadsDDiskBytes);
                ns->SetReadsErr(s->ReadsErr);
                ns->SetMeasuredMs(s->MeasuredMs);
                ns->SetMaxInFlight(s->MaxInFlight);
                SerializeNbsDbgLikeHistogram(s->WriteE2eUs, *ns->MutableWriteLatencyUs());
                SerializeNbsDbgLikeHistogram(s->ReadPbUs, *ns->MutableReadLatencyUs());
            }

            const NJson::TJsonValue& jsonResult = msg->JsonResult;

            stats->SetTransactions(jsonResult["txs"].GetUInteger());
            stats->SetTransactionsPerSecond(jsonResult["rps"].GetDouble());
            stats->SetErrorsPerSecond(jsonResult["errors"].GetDouble());
            for (ui32 level : xrange(EPL_COUNT_NUM)) {
                stats->AddPercentiles(jsonResult["percentile"][ToString((EPercentileLevel) level)].GetDouble());
            }
            record.SetLastHtmlPage(msg->LastHtmlPage);
            {
                TStringStream str;
                NJson::WriteJson(&str, &jsonResult);
                record.SetJsonResult(str.Str());
            }
            auto requestSender = RequestSender[msg->Tag];
            YDB_LOG_NOTICE_COMP(NKikimrServices::BS_LOAD_TEST, "Sending TEvNodeFinishResponse back",
                {"sender", requestSender});
            Send(requestSender, nodeFinishResponse.Release());
            RequestSender.erase(msg->Tag);
            if (!RequestsInProcessing.contains(uuid)) {
                UuidByTag.erase(msg->Tag);
                TakenTags.erase(msg->Tag);
            }
        }

        auto it = InfoRequests.begin();
        while (it != InfoRequests.end()) {
            auto next = std::next(it);

            THttpInfoRequest& info = it->second;
            auto actorIt = info.ActorMap.find(ev->Sender);
            if (actorIt != info.ActorMap.end()) {
                const bool empty = !actorIt->second.Data;
                info.ActorMap.erase(actorIt);
                if (empty && !--info.HttpInfoResPending) {
                    GenerateHttpInfoRes("results", it->first);
                }
            }

            it = next;
        }
    }

    void Handle(TEvLoad::TEvNodeFinishResponse::TPtr& ev) {
        const auto& msg = ev->Get();
        TEvNodeFinishResponse& record = msg->Record;
        const TString& uuid = record.GetUuid();
        const ui32 nodeId = record.GetNodeId();

        auto requestIt = RequestStatus.find(uuid);
        if (requestIt == RequestStatus.end()) {
            YDB_LOG_ERROR_COMP(NKikimrServices::BS_LOAD_TEST, "Node finish response has arrived for unknown request",
                {"uuid", uuid});
            return;
        }

        TRequestStatus& status = requestIt->second;
        auto nodeIt = status.NodeResponses.find(nodeId);
        if (nodeIt != status.NodeResponses.end()) {
            YDB_LOG_ERROR_COMP(NKikimrServices::BS_LOAD_TEST, "Node finish response has arrived for already finished",
                {"node", nodeId},
                {"uuid", uuid});
            return;
        }
        status.NodeResponses.emplace(nodeId, record);
        if (record.GetSuccess()) {
            ++status.FinishedCount;
        } else {
            ++status.FailedCount;
        }
        YDB_LOG_NOTICE_COMP(NKikimrServices::BS_LOAD_TEST, "Received responses from finished and failed nodes out of",
            {"finishedCount", status.FinishedCount},
            {"failedCount", status.FailedCount},
            {"startedCount", status.StartedCount});
        if (status.FinishedCount + status.FailedCount >= status.StartedCount) {
            AggregateNodeResponses(uuid);
        }
    }

    void RunRecordOnAllNodes(const TEvLoadTestRequest& record, ui64& tag, TString& uuid, TString& /*msg*/) {
        const auto& modifiedRequest = AddRequestInProcessing(record, /* legacyRequest */ false);
        AllNodesLoadConfigs.push_back(modifiedRequest);
        auto name = AppData()->TenantName;
        RegisterWithSameMailbox(CreateBoardLookupActor(MakeEndpointsBoardPath(name),
                                                        SelfId(),
                                                        EBoardLookupMode::Second));
        tag = modifiedRequest.GetTag();
        uuid = modifiedRequest.GetUuid();
    }

    void Handle(TEvStateStorage::TEvBoardInfo::TPtr& ev) {
        if (ev->Get()->Status != TEvStateStorage::TEvBoardInfo::EStatus::Ok) {
            YDB_LOG_ERROR_COMP(NKikimrServices::BS_LOAD_TEST, "Error status for TEvStateStorage::TEvBoardInfo");
            // TODO Reply error to user
            return;
        }
        TVector<ui32> dynNodesIds;
        for (const auto& [actorId, _] : ev->Get()->InfoEntries) {
            dynNodesIds.push_back(actorId.NodeId());
        }
        SortUnique(dynNodesIds);

        for (const auto& cmd : AllNodesLoadConfigs) {
            SendLoadTestRequestToNodes(cmd, dynNodesIds);
        }

        AllNodesLoadConfigs.clear();
    }

    void SendLoadTestRequestToNodes(const NKikimr::TEvLoadTestRequest& request, const TConstArrayRef<ui32>& dynNodesIds) {
        const TString& uuid = request.GetUuid();
        Y_ENSURE(!uuid.empty());
        RequestStatus.emplace(uuid, TRequestStatus{
            .StartedCount = static_cast<ui32>(dynNodesIds.size()),
            .FinishedCount = 0,
            .FailedCount = 0,
        });
        for (const auto& id : dynNodesIds) {
            YDB_LOG_DEBUG_COMP(NKikimrServices::BS_LOAD_TEST, "Sending load request",
                {"to", id});
            auto msg = MakeHolder<TEvLoad::TEvLoadTestRequest>();
            msg->Record = request;
            msg->Record.SetCookie(id);
            Send(MakeLoadServiceID(id), msg.Release());
        }
    }

    static TString GetAccept(const NMonitoring::IMonHttpRequest& request) {
        const auto& headers = request.GetHeaders();
        if (const THttpInputHeader* header = headers.FindHeader("Accept")) {
            return header->Value();
        } else {
            return "application/html";
        }
    }

    static TString GetContentType(const NMonitoring::IMonHttpRequest& request) {
        const auto& headers = request.GetHeaders();
        if (const THttpInputHeader* header = headers.FindHeader("Content-Type")) {
            return header->Value();
        } else {
            return "application/x-protobuf-text";
        }
    }

    void HandleGet(const NMonitoring::IMonHttpRequest& request, THttpInfoRequest& info, ui32 id) {
        const auto& params = request.GetParams();
        TString mode = params.Has("mode") ? params.Get("mode") : "start";
        info.Mode = mode;
        YDB_LOG_NOTICE_COMP(NKikimrServices::BS_LOAD_TEST, "Handle http GET request",
            {"mode", mode},
            {"loadActorsSize", LoadActors.size()});

        if (mode == "results") {
            info.ResultsUuid = params.Has("uuid") ? params.Get("uuid") : "";

            if (IsJsonContentType(info.AcceptFormat)) {
                GenerateJsonInfoRes(id);
                return;
            }

            // send messages to subactors
            info.HttpInfoResPending = 0;
            for (const auto& [tag, actorId] : LoadActors) {
                if (NbsDbgLikeLoadRunByTag.contains(tag)) {
                    continue;
                }
                auto uuidIt = UuidByTag.find(tag);
                auto reqIt = uuidIt == UuidByTag.end() ? RequestsInProcessing.end()
                    : RequestsInProcessing.find(uuidIt->second);
                if (info.ResultsUuid) {
                    if (reqIt == RequestsInProcessing.end() || reqIt->second.GetUuid() != info.ResultsUuid) {
                        continue;
                    }
                }

                Send(actorId, new NMon::TEvHttpInfo(request, id));
                ++info.HttpInfoResPending;
                info.ActorMap[actorId].Tag = tag;
                if (reqIt != RequestsInProcessing.end()) {
                    const TEvLoadTestRequest& req = reqIt->second;
                    info.ActorMap[actorId].Uuid = req.GetUuid();
                    info.ActorMap[actorId].Timestamp = req.GetTimestamp();
                }
            }

            // record number of responses pending
            if (!info.HttpInfoResPending) {
                GenerateHttpInfoRes(mode, id);
            }
        } else if (mode == "archive") {
            ui32 offset = GetCgiParamNumber(params, "offset", 0, Max<ui32>(), 0);
            ui32 limit = GetCgiParamNumber(params, "limit", 1, 100, 10);
            info.Offset = offset;
            info.Limit = limit;
            if (AppData()->TenantName.empty()) {
                RespondToArchiveRequests();
            } else {
                StartReadingResultsFromTable(offset, limit);
            }
        } else if (mode == "tablet") {
            info.HttpInfoResPending = 1;
            Register(NNbsDbgLike::CreateNbsLoadTabletListPageActor(SelfId(), id, info.SubRequestId));
        } else if (mode == "tablet_list") {
            info.HttpInfoResPending = 1;
            info.IsTabletListFragment = true;
            Register(NNbsDbgLike::CreateNbsLoadTabletListPageActor(SelfId(), id, info.SubRequestId));
        } else {
            GenerateHttpInfoRes(mode, id);
        }
    }

    template<class TRecord>
    std::optional<TRecord> ParseMessage(const NMonitoring::IMonHttpRequest& request, const TString& content) {
        std::optional<TRecord> record = TRecord{};

        bool success = false;
        auto contentType = GetContentType(request);
        if (contentType == "application/x-protobuf-text") {
            success = google::protobuf::TextFormat::ParseFromString(content, &*record);
        } else if (IsJsonContentType(contentType)) {
            auto status = google::protobuf::util::JsonStringToMessage(content, &*record);
            success = status.ok();
        } else {
            YDB_LOG_DEBUG_COMP(NKikimrServices::BS_LOAD_TEST, "Unable to parse request",
                {"content", content});
        }
        if (!success) {
            record.reset();
        }
        return record;
    }

    void HandlePost(const NMonitoring::IMonHttpRequest& request, const THttpInfoRequest& , ui32 id) {
        const auto& params = request.GetPostParams();
        TString content(request.GetPostContent());

        TString mode = params.Has("mode") ? params.Get("mode") : "start";

        YDB_LOG_NOTICE_COMP(NKikimrServices::BS_LOAD_TEST, "Handle http POST request",
            {"mode", mode});
        if (mode == "start") {
            TString errorMsg = "ok";
            auto record = ParseMessage<NKikimr::TEvLoadTestRequest>(request, params.Get("config"));
            YDB_LOG_INFO_COMP(NKikimrServices::BS_LOAD_TEST, "Received proto parse",
                {"config", params.Get("config")},
                {"success", std::to_string(bool{record})});

            ui64 tag = 0;
            TString uuid;
            if (record) {
                if (params.Has("all_nodes") && params.Get("all_nodes") == "true") {
                    YDB_LOG_NOTICE_COMP(NKikimrServices::BS_LOAD_TEST, "Running on all nodes");
                    RunRecordOnAllNodes(*record, tag, uuid, errorMsg);
                } else {
                    try {
                        YDB_LOG_NOTICE_COMP(NKikimrServices::BS_LOAD_TEST, "Running on single node");
                        const auto& modifiedRequest = AddRequestInProcessing(record.value(), /* legacyRequest */ false);
                        tag = modifiedRequest.GetTag();
                        uuid = modifiedRequest.GetUuid();
                        const TVector<ui32> dynNodesIds = {SelfId().NodeId()};
                        SendLoadTestRequestToNodes(modifiedRequest, dynNodesIds);
                    } catch (const TLoadActorException& ex) {
                        errorMsg = ex.what();
                    }
                }
            } else {
                errorMsg = "bad protobuf";
                YDB_LOG_ERROR_COMP(NKikimrServices::BS_LOAD_TEST, "",
                    {"errorMsg", errorMsg});
            }

            GenerateJsonTagInfoRes(id, tag, uuid, errorMsg);
        } else if (mode == "stop") {
            auto record = ParseMessage<NKikimr::TEvLoadTestRequest::TStop>(request, content);
            if (!record) {
                record = NKikimr::TEvLoadTestRequest::TStop{};
                record->SetRemoveAllTags(true);
            }
            NKikimr::TEvLoadTestRequest loadReq;
            *loadReq.MutableStop() = *record;

            if (params.Has("all_nodes") && params.Get("all_nodes") == "true") {
                YDB_LOG_DEBUG_COMP(NKikimrServices::BS_LOAD_TEST, "Stop load on all nodes");
                ui64 dummyTag;
                TString dummyUuid;
                TString dummyMsg;
                RunRecordOnAllNodes(loadReq, dummyTag, dummyUuid, dummyMsg);
            } else {
                YDB_LOG_DEBUG_COMP(NKikimrServices::BS_LOAD_TEST, "Stop load",
                    {"node", SelfId().NodeId()});
                ProcessCmd(loadReq);
            }
            GenerateJsonTagInfoRes(id, 0, "", "OK");
        } else if (mode == "tablet_create" || mode == "tablet_delete") {
            const auto it = InfoRequests.find(id);
            if (it == InfoRequests.end()) {
                YDB_LOG_ERROR_COMP(NKikimrServices::BS_LOAD_TEST, "Tablet_* mode has no InfoRequests entry",
                    {"mode", mode},
                    {"id", id});
                return;
            }
            const TActorId origin = it->second.Origin;
            const ui32 subRequestId = it->second.SubRequestId;
            InfoRequests.erase(it);  // helper actor will reply directly

            const ui64 ownerIdx = params.Has("owner_idx")
                ? FromStringWithDefault<ui64>(params.Get("owner_idx"), 1) : 1;
            const TString cfg = params.Has("config") ? params.Get("config") : TString();
            const TString pools = params.Has("storage_pools")
                ? params.Get("storage_pools") : TString();

            NNbsDbgLike::ENbsLoadTabletOp op = NNbsDbgLike::ENbsLoadTabletOp::Create;
            if (mode == "tablet_delete") {
                op = NNbsDbgLike::ENbsLoadTabletOp::Delete;
            }

            const TActorId helperId = Register(NNbsDbgLike::CreateNbsDbgLikeLoadTabletHttpRequest(
                op, ownerIdx, cfg, origin, subRequestId, pools));
            YDB_LOG_INFO_COMP(NKikimrServices::BS_LOAD_TEST, "Dispatch tablet helper",
                {"mode", mode},
                {"ownerIdx", ownerIdx},
                {"helper", helperId},
                {"origin", origin});
        } else if (mode == "tablet_run") {
            const ui64 tabletId    = FromStringWithDefault<ui64>(params.Get("tablet_id"), 0);
            // Multi-tablet: CSV of "tabletId:nodeId" pairs. When present the run
            // is dispatched to a coordinator that fans out one child run per
            // tablet, placed on that tablet's node.
            const TString targetsStr = params.Has("targets") ? params.Get("targets") : TString();
            const ui64 tag         = FromStringWithDefault<ui64>(params.Get("tag"), 0);
            const ui32 duration    = FromStringWithDefault<ui32>(params.Get("duration_seconds"), 0);
            const ui32 delayBefore = FromStringWithDefault<ui32>(params.Get("delay_before_seconds"), 15);
            const ui32 maxInFlight = FromStringWithDefault<ui32>(params.Get("max_in_flight"), 2048);
            const ui32 readRatio          = FromStringWithDefault<ui32>(params.Get("read_ratio_pct"), 0);
            const ui32 sizeKib            = FromStringWithDefault<ui32>(params.Get("read_write_size_kib"), 4);
            const bool sequential         = params.Get("sequential") == "1";
            const ui32 numDbg             = FromStringWithDefault<ui32>(params.Get("num_dbg_to_use"), 0);
            const ui32 maxInflightLsns    = FromStringWithDefault<ui32>(params.Get("max_inflight_lsns"), 65536);
            const bool disableReplication = params.Get("disable_replication") == "1";
            const bool enableChecksums = !params.Has("enable_checksums")
                || params.Get("enable_checksums") == "1";

            std::vector<std::pair<ui64, ui32>> targets;
            for (TStringBuf rest(targetsStr); rest;) {
                TStringBuf token = rest.NextTok(',');
                token = StripString(token);
                if (!token) {
                    continue;
                }
                TStringBuf tidBuf, nidBuf;
                token.Split(':', tidBuf, nidBuf);
                const ui64 tid = FromStringWithDefault<ui64>(StripString(tidBuf), 0);
                const ui32 nid = FromStringWithDefault<ui32>(StripString(nidBuf), 0);
                if (tid) {
                    targets.emplace_back(tid, nid);
                }
            }

            if (targets.empty() && !tabletId) {
                GenerateJsonTagInfoRes(id, 0, "", "tablet_id or targets is required");
                return;
            }
            if (disableReplication && readRatio > 0) {
                GenerateJsonTagInfoRes(id, 0, "", "DisableReplication requires ReadRatioPct=0");
                return;
            }

            NKikimr::TEvLoadTestRequest loadReq;
            auto* cmd = loadReq.MutableNbsDbgLikeLoad();
            if (targets.empty()) {
                cmd->SetNbsDbgLikeTabletId(tabletId);
            } else {
                for (const auto& [tid, nid] : targets) {
                    auto* t = cmd->AddTargets();
                    t->SetTabletId(tid);
                    t->SetNodeId(nid);
                }
            }
            if (tag) {
                cmd->SetTag(tag);
            }
            auto* wc = cmd->MutableWorkloadConfig();
            if (duration) {
                wc->SetDurationSeconds(duration);
            }
            wc->SetDelayBeforeMeasurementsSeconds(delayBefore);
            wc->SetMaxInFlight(maxInFlight);
            wc->SetReadRatio(readRatio);
            wc->SetReadWriteSizeKiB(sizeKib);
            wc->SetSequential(sequential);
            if (numDbg) {
                wc->SetNumDirectBlockGroupsToUse(numDbg);
            }
            wc->MutableTabletConfig()->SetMaxInflightLsns(maxInflightLsns);
            wc->MutableTabletConfig()->SetEnableChecksums(enableChecksums);
            if (disableReplication) {
                wc->MutableTabletConfig()->SetDisableReplication(true);
            }

            TString errorMsg = "ok";
            ui64 outTag = 0;
            TString uuid;
            try {
                const auto& req = AddRequestInProcessing(loadReq, tag != 0);
                outTag = req.GetTag();
                uuid   = req.GetUuid();
                SendLoadTestRequestToNodes(req, {SelfId().NodeId()});
            } catch (const TLoadActorException& ex) {
                errorMsg = ex.what();
            }
            YDB_LOG_INFO_COMP(NKikimrServices::BS_LOAD_TEST, "Tablet_run",
                {"tabletId", tabletId},
                {"maxInFlight", maxInFlight},
                {"outTag", outTag},
                {"status", errorMsg});
            GenerateJsonTagInfoRes(id, outTag, uuid, errorMsg);
        } else {
            // Unknown POST mode: reply so the HTTP client does not hang.
            const auto it = InfoRequests.find(id);
            if (it == InfoRequests.end()) {
                YDB_LOG_ERROR_COMP(NKikimrServices::BS_LOAD_TEST, "POST mode has no InfoRequests entry",
                    {"mode", mode},
                    {"id", id});
                return;
            }
            const TActorId origin = it->second.Origin;
            const ui32 subRequestId = it->second.SubRequestId;
            InfoRequests.erase(it);
            TStringStream s;
            s << "HTTP/1.1 400 Bad Request\r\n"
              << "Content-Type: text/html; charset=utf-8\r\n"
              << "Connection: Close\r\n\r\n"
              << "<div class='alert alert-danger'><strong>Unknown POST mode</strong> "
              << EscapeHtmlAttr(mode) << "</div>";
            Send(origin, new NMon::TEvHttpInfoRes(
                s.Str(), subRequestId, NMon::IEvHttpInfoRes::EContentType::Custom));
        }
    }

    void Handle(NMon::TEvHttpInfo::TPtr& ev) {
        // calculate ID of this request
        ui32 id = NextRequestId++;

        // get reference to request information
        THttpInfoRequest& info = InfoRequests[id];

        // fill in sender parameters
        info.Origin = ev->Sender;
        info.SubRequestId = ev->Get()->SubRequestId;

        auto& request = ev->Get()->Request;
        info.AcceptFormat = GetAccept(request);

        switch (request.GetMethod()) {
             case HTTP_METHOD_GET:
                HandleGet(request, info, id);
                break;
             case HTTP_METHOD_POST:
                HandlePost(request, info, id);
                break;
            default:
                Y_ABORT();
        }
    }

    void Handle(const TEvLoad::TEvYqlSingleQueryResponse::TPtr& ev) {
        const auto* response = ev->Get();
        if (response->Result == kTableCreatedResult) {
            if (response->ErrorMessage.Defined()) {
                YDB_LOG_ERROR_COMP(NKikimrServices::BS_LOAD_TEST, "Failed to create test results",
                    {"table", response->ErrorMessage.GetRef()});
            } else {
                YDB_LOG_NOTICE_COMP(NKikimrServices::BS_LOAD_TEST, "Created test results table");
                StoreResults();
            }
        } else if (response->Result == kRecordsInsertedResult) {
            if (response->ErrorMessage.Defined()) {
                YDB_LOG_ERROR_COMP(NKikimrServices::BS_LOAD_TEST, "Failed to save test results into",
                    {"table", response->ErrorMessage.GetRef()});
            } else {
                YDB_LOG_NOTICE_COMP(NKikimrServices::BS_LOAD_TEST, "Inserted records with test results");
            }
        } else if (response->Result == kRecordsSelectedResult) {
            if (response->ErrorMessage.Defined()) {
                YDB_LOG_ERROR_COMP(NKikimrServices::BS_LOAD_TEST, "Failed to select test results",
                    {"table", response->ErrorMessage.GetRef()});
            } else {
                YDB_LOG_NOTICE_COMP(NKikimrServices::BS_LOAD_TEST, "Selected records from table");
                Y_ENSURE(response->Response.Defined());
                if (!LoadResultFromResponseProto(response->Response.GetRef(), ArchivedResults)) {
                    YDB_LOG_ERROR_COMP(NKikimrServices::BS_LOAD_TEST, "Failed to parse results from table");
                    ArchivedResults.clear();
                } else {
                    YDB_LOG_NOTICE_COMP(NKikimrServices::BS_LOAD_TEST, "Got results",
                        {"table", ArchivedResults.size()});
                }
            }
            RespondToArchiveRequests();
        } else {
            YDB_LOG_ERROR_COMP(NKikimrServices::BS_LOAD_TEST, "Unsupported result from YQL",
                {"query", response->Result});
        }
    }

    void Handle(NMon::TEvHttpInfoRes::TPtr& ev) {
        const auto& msg = ev->Get();
        ui32 id = static_cast<NMon::TEvHttpInfoRes *>(msg)->SubRequestId;

        auto it = InfoRequests.find(id);
        Y_ABORT_UNLESS(it != InfoRequests.end());
        THttpInfoRequest& info = it->second;
        YDB_LOG_INFO_COMP(NKikimrServices::BS_LOAD_TEST, "Handle TEvHttpInfoRes",
            {"pending", info.HttpInfoResPending});

        auto actorIt = info.ActorMap.find(ev->Sender);
        Y_ABORT_UNLESS(actorIt != info.ActorMap.end());
        TActorInfo& perActorInfo = actorIt->second;

        TStringStream stream;
        msg->Output(stream);
        Y_ABORT_UNLESS(!perActorInfo.Data);
        perActorInfo.Data = stream.Str();

        if (!--info.HttpInfoResPending) {
            GenerateHttpInfoRes(info.Mode, id);
        }
    }

    void GenerateJsonTagInfoRes(ui32 id, ui64 tag, TString uuid, TString errorMsg) {
        auto it = InfoRequests.find(id);
        Y_ABORT_UNLESS(it != InfoRequests.end());
        THttpInfoRequest& info = it->second;

        TStringStream str;
        str << NMonitoring::HTTPOKJSON;
        NJson::TJsonValue value;
        if (tag) {
            value["tag"] = tag;
        }
        value["uuid"] = std::move(uuid);
        value["status"] = std::move(errorMsg);
        NJson::WriteJson(&str, &value);

        auto result = std::make_unique<NMon::TEvHttpInfoRes>(str.Str(), info.SubRequestId,
                NMon::IEvHttpInfoRes::EContentType::Custom);
        Send(info.Origin, result.release());

        InfoRequests.erase(it);
    }

    void GenerateJsonInfoRes(ui32 id) {
        auto it = InfoRequests.find(id);
        Y_ABORT_UNLESS(it != InfoRequests.end());
        THttpInfoRequest& info = it->second;

        NJson::TJsonArray array;
        for (auto it = FinishedTests.rbegin(); it != FinishedTests.rend(); ++it) {
            NJson::TJsonValue value;
            const TFinishedTestInfo& testInfo = *it;
            if (info.ResultsUuid && testInfo.Uuid != info.ResultsUuid) {
                continue;
            }
            value["uuid"] = testInfo.Uuid;
            value["tag"] = testInfo.Tag;

            auto& build = value["build"];
            build["date"] = GetProgramBuildDate();
            build["timestamp"] = GetProgramBuildTimestamp();
            build["branch"] = GetBranch();
            build["last_author"] = GetArcadiaLastAuthor();
            build["build_user"] = GetProgramBuildUser();
            build["change_num"] = GetArcadiaLastChangeNum();

            NJson::TJsonArray nodeArray;
            for (const TNodeFinishedTestInfo& nodeInfo : testInfo.Nodes) {
                nodeArray.AppendValue(nodeInfo.JsonResult);
            }
            value["nodes"] = nodeArray;

            array.AppendValue(value);
        }

        TStringStream str;
        str << NMonitoring::HTTPOKJSON;
        NJson::WriteJson(&str, &array);

        auto result = std::make_unique<NMon::TEvHttpInfoRes>(str.Str(), info.SubRequestId,
                NMon::IEvHttpInfoRes::EContentType::Custom);
        Send(info.Origin, result.release());

        InfoRequests.erase(it);
    }

    void RenderStartForm(IOutputStream& str) {
        str << R"___(
            <script>
                function updateStatus(new_class, new_text) {
                    let line = $("#start-status-line");
                    line.removeClass();
                    if (new_class) {
                        line.addClass(new_class);
                    }
                    line.text(new_text);
                }
                function sendStartRequest(button, run_all) {
                    updateStatus("", "Starting..");
                    $.ajax({
                        url: "",
                        data: {
                            mode: "start",
                            all_nodes: run_all,
                            config: $("#config").val()
                        },
                        method: "POST",
                        contentType: "application/x-protobuf-text",
                        success: function(result) {
                            if (result.status == "ok") {
                                updateStatus(
                                    "text-success",
                                    "Starting: UUID# " + result.uuid + ", node tag# " + result.tag + ", status# " + result.status
                                );
                            } else {
                                updateStatus(
                                    "text-danger",
                                    "Status# " + result.status
                                );
                            }
                        }
                    });
                })___";

            str << "let kPresetConfigs=[";
            bool first = true;
            for (const auto& example : GetConfigExamples()) {
                if (first) {
                    first = false;
                } else {
                    str << ", ";
                }
                str << '"' << example.Escaped << '"';
            }
            str << "];";
            str << R"___(
                function loadConfigExample() {
                    let selectValue = $("#example-select").get(0).value;
                    let pos = Number(selectValue);
                    $("#config").val(kPresetConfigs[pos]);
                }
            </script>
        )___";

        HTML(str) {
            FORM() {
                DIV_CLASS("form-group") {
                    LABEL_CLASS_FOR("", "example-select") {
                        str << "Load example:";
                    }
                    str << "<select name='examples' id='example-select' onChange='loadConfigExample()'>\n";
                    ui32 pos = 0;
                    for (const auto& example : GetConfigExamples()) {
                        str << "<option value='" << ToString(pos) << "'>" << example.LoadName << "</option>\n";
                        ++pos;
                    }
                    str << "</select>\n";
                }
                DIV_CLASS("form-group") {
                    str << "<textarea id='config' name='config' rows='20' cols='50'>";
                    str << GetConfigExamples()[0].Text;
                    str << "</textarea>\n";
                }
                DIV_CLASS("form-group") {
                    str << "<button type='button' onClick='sendStartRequest(this, false)' name='startNewLoadOneNode' class='btn btn-default'>\n";
                    str << "Start new load on current node\n";
                    str << "</button>\n";
                }
                DIV_CLASS("form-group") {
                    str << "<button type='button' onClick='sendStartRequest(this, true)' name='startNewLoadAllNodes' class='btn btn-default'>\n";
                    str << "Start new load on all tenant nodes\n";
                    str << "</button>\n";
                }
                DIV_CLASS("form-group") {
                    str << "<p id='start-status-line'></p>";
                }
            }
        }
    }

    void GenerateHttpInfoRes(const TString& mode, ui32 id) {
        auto it = InfoRequests.find(id);
        Y_ABORT_UNLESS(it != InfoRequests.end());
        THttpInfoRequest& info = it->second;

        TStringStream str;
        HTML(str) {
            auto printTabs = [&](TString link, TString name) {
                TString type = link == mode ? "btn-info" : "btn-default";
                str << "<a href='?mode=" << link << "' class='btn " << type << "'>" << name << "</a>\n";
            };

            printTabs("start", "Start load");
            printTabs("stop", "Stop load");
            printTabs("results", "Results");
            printTabs("archive", "Archive");
            printTabs("tablet", "NBS-DBG-Like Tablet");
            str << "<br>";

            str << "<div>";
            if (mode == "start") {
                RenderStartForm(str);
            } else if (mode == "tablet") {
                NNbsDbgLike::RenderTabletForm(str, info.NbsTabletListHtml);
            } else if (mode == "stop") {
                str << R"___(
                    <script>
                        function sendStopRequest(button, stop_all) {
                            $.ajax({
                                url: "",
                                data: {
                                    mode: "stop",
                                    all_nodes: stop_all
                                },
                                method: "POST",
                                contentType: "application/json",
                                success: function(result) {
                                    $(button).prop('disabled', true);
                                    $(button).text("stopped");
                                }
                            });
                        }
                    </script>
                )___";
                str << R"_(
                    <br><br>
                    <button onClick='sendStopRequest(this, false)' name='stopNewLoadOneNode' class='btn btn-default'>Stop load on current node</button>
                    <br>
                    <button onClick='sendStopRequest(this, true)' name='stopNewLoadAllNodes' class='btn btn-default'>Stop load on all tenant nodes</button>
                )_";
            } else if (mode == "results") {
                auto printUuidTag = [&str](const TString& uuid, ui64 tag) {
                    str << "UUID# " << uuid << " (node tag# " << tag << ")";
                };

                bool printed = false;
                for (auto it = info.ActorMap.rbegin(); it != info.ActorMap.rend(); ++it) {
                    const TActorInfo& perActorInfo = it->second;
                    auto uuidIter = UuidByTag.find(perActorInfo.Tag);
                    const TString uuid = uuidIter != UuidByTag.end() ? uuidIter->second : "";
                    if (info.ResultsUuid && uuid != info.ResultsUuid) {
                        continue;
                    }
                    printed = true;
                    DIV_CLASS("panel panel-info") {
                        DIV_CLASS("panel-heading") {
                            printUuidTag(uuid, perActorInfo.Tag);
                        }
                        DIV_CLASS("panel-body") {
                            str << perActorInfo.Data;
                        }
                    }
                }

                for (auto it = FinishedTests.rbegin(); it != FinishedTests.rend(); ++it) {
                    const TFinishedTestInfo& testInfo = *it;
                    if (info.ResultsUuid && testInfo.Uuid != info.ResultsUuid) {
                        continue;
                    }
                    printed = true;
                    DIV_CLASS("panel panel-info") {
                        DIV_CLASS("panel-heading") {
                            printUuidTag(testInfo.Uuid, testInfo.Tag);
                        }
                        for (const TNodeFinishedTestInfo& nodeInfo : testInfo.Nodes) {
                            DIV_CLASS("panel-body") {
                                str << "Node# " << nodeInfo.NodeId << ". ";
                                str << "Finish reason# " << nodeInfo.ErrorReason << "<br/>";
                                str << "Finish time# " << nodeInfo.Finish.ToStringUpToSeconds() << "<br/>";
                                str << nodeInfo.LastHtmlPage;
                            }
                        }
                    }
                }
                if (info.ResultsUuid && !printed) {
                    DIV_CLASS("panel panel-info") {
                        DIV_CLASS("panel-body") {
                            str << "No load actor result found for requested UUID";
                        }
                    }
                }
            } else if (mode == "archive") {
                DIV_CLASS("panel panel-info") {
                    DIV_CLASS("panel-heading") {
                        str << "Archived load test results";
                    }
                    if (AppData()->TenantName.empty()) {
                        DIV_CLASS("panel-body text-warning") {
                            str << "Table is not available because TenantName is not set";
                        }
                    }
                    TABLE_CLASS("table-bordered table-condensed") {
                        TABLEHEAD() {
                            TABLER() {
                                TABLEH() { str << "UUID"; }
                                TABLEH() { str << "Time"; }
                                TABLEH() {
                                    str << "<span title=\"Success nodes / total nodes\">Ok / nodes</span>";
                                }
                                TABLEH() { str << "Txs"; }
                                TABLEH() { str << "Txs/Sec"; }
                                TABLEH() { str << "Errors/Sec"; }
                                for (ui32 level : xrange(EPL_COUNT_NUM)) {
                                    TABLEH() {
                                        str << "p";
                                        if (level == EPL_100) {
                                            str << "Max";
                                        } else {
                                            str << ToString(static_cast<EPercentileLevel>(level));
                                        }
                                        str << "(ms)";
                                    }
                                }
                                TABLEH() { str << "Config"; }
                            }
                        }
                        TABLEBODY() {
                            ui32 rowNumber = 0;
                            for (const TAggregatedResult& result : ArchivedResults) {
                                TABLER() {
                                    TABLED() {
                                        PrintUuidToHtml(result.Uuid, str);
                                    }
                                    TABLED() {
                                        PrintStartFinishToHtml(result.Start, result.Finish, str);
                                    }
                                    const TAggregatedStats& stats = result.Stats;
                                    TABLED() {
                                        str << stats.SuccessNodes << " / " << stats.TotalNodes;
                                    }
                                    TABLED() {
                                        PrintFieldToHtml(stats.Transactions, str);
                                    }
                                    TABLED() {
                                        PrintFieldToHtml(stats.TransactionsPerSecond, str);
                                    }
                                    TABLED() {
                                        PrintFieldToHtml(stats.ErrorsPerSecond, str);
                                    }
                                    for (ui32 level : xrange(EPL_COUNT_NUM)) {
                                        TABLED() {
                                            PrintFieldToHtml(stats.Percentiles[level], str);
                                        }
                                    }
                                    TABLED() {
                                        COLLAPSED_BUTTON_CONTENT(TString("configProtobuf") + ToString(rowNumber), "Config") {
                                            str << "<pre>" << result.Config << "</pre>";
                                        }
                                    }
                                }
                                ++rowNumber;
                            }
                        }
                    }
                    str << "<div>\n";
                    {
                        str << "<span>";
                        if (info.Offset) {
                            ui32 prevOffset = info.Offset - Min(info.Limit, info.Offset);
                            str << "<a href='?mode=archive&offset=" << prevOffset << "&limit=" << info.Limit << "' ";

                        } else {
                            str << "<a href='#' disabled ";
                        }
                        str << "class='btn btn-default'>&lt; prev</a></span>\n";
                    }
                    {
                        str << "<span>";
                        if (ArchivedResults.size() >= info.Limit) {
                            ui32 nextOffset = info.Offset + info.Limit;
                            str << "<a href='?mode=archive&offset=" << nextOffset << "&limit=" << info.Limit << "' ";
                        } else {
                            str << "<a href='#' disabled ";
                        }
                        str << "class='btn btn-default'>next &gt;</a></span>\n";
                    }
                    str << "</div>\n";
                }
            }
            str << "</div>";
        }

        Send(info.Origin, new NMon::TEvHttpInfoRes(str.Str(), info.SubRequestId));
        // Send(info.Origin, new NMon::TEvHttpInfoRes(str.Str(), info.SubRequestId, NMon::IEvHttpInfoRes::EContentType::Custom));

        InfoRequests.erase(it);
    }

    STRICT_STFUNC(StateFunc,
        hFunc(TEvLoad::TEvLoadTestRequest, Handle)
        hFunc(TEvLoad::TEvLoadTestResponse, Handle)
        hFunc(TEvLoad::TEvLoadTestFinished, Handle)
        hFunc(TEvLoad::TEvNbsDbgLikeLoadControl, Handle)
        hFunc(TEvLoad::TEvNbsDbgLikeLoadControlResponse, Handle)
        hFunc(TEvLoad::TEvNodeFinishResponse, Handle)
        hFunc(TEvLoad::TEvNbsTabletListPageReady, Handle)
        hFunc(NMon::TEvHttpInfo, Handle)
        hFunc(NMon::TEvHttpInfoRes, Handle)
        hFunc(TEvStateStorage::TEvBoardInfo, Handle)
        hFunc(TEvLoad::TEvYqlSingleQueryResponse, Handle)
    )
};

IActor *CreateLoadTestActor(const TIntrusivePtr<::NMonitoring::TDynamicCounters>& counters) {
    return new TLoadActor(counters);
}

} // NKikimr
