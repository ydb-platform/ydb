#include "hive_impl.h"
#include "hive_log.h"
#include "hive_schema.h"
#include "monitoring.h"
#include "monitoring_tablets_count.h"
#include "tx__reassign_tablets.h"
#include "tx__set_down.h"

#include <ydb/core/base/mon_auth.h>
#include <ydb/core/protos/counters_keyvalue.pb.h>
#include <ydb/core/tablet_flat/flat_executor_counters.h>

#include <library/cpp/digest/md5/md5.h>
#include <library/cpp/html/pcdata/pcdata.h>
#include <library/cpp/json/json_writer.h>
#include <library/cpp/monlib/service/pages/templates.h>
#include <library/cpp/protobuf/json/proto2json.h>

#include <util/string/vector.h>

#include <algorithm>
#include <cmath>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::HIVE

namespace NKikimr {
namespace NHive {

TString GetMonUser(const NMon::TEvRemoteHttpInfo* ev) {
    const auto& query = ev->ExtendedQuery;
    if (!query) {
        return {};
    }
    NACLib::TUserToken token(query->GetUserToken());
    return token.GetUserSID();
}

TString GetMonUserForLog(const NMon::TEvRemoteHttpInfo* ev) {
    TString user = GetMonUser(ev);
    return user.empty() ? TString("anonymous") : user;
}

TLoggedMonTransaction::TLoggedMonTransaction(const NMon::TEvRemoteHttpInfo::TPtr& ev, THive* self)
    : TLoggedTransaction(GetMonUser(ev->Get()), self)
{}

TCgiParameters GetParams(const NMon::TEvRemoteHttpInfo* ev) {
    auto cgi = ev->Cgi();
    if (ev->ExtendedQuery) {
        for (const auto& kv : ev->ExtendedQuery->GetPostParams()) {
            cgi.emplace(kv.GetKey(), kv.GetValue());
        }
    }
    return cgi;
}

template <typename T>
static bool ParseMonUnsigned(const TCgiParameters& params, const TString& name, T& value) {
    if (!params.contains(name)) {
        return true;
    }
    const auto& text = params.Get(name);
    return !text.empty() && AllOf(text, [](char c) { return c >= '0' && c <= '9'; })
        && TryFromString(text, value);
}

// Absence keeps the caller's default; a supplied flag must have an explicit meaning.
static bool ParseMonBool(const TCgiParameters& params, const TString& name, bool& value, bool required = false) {
    if (!params.contains(name)) {
        return !required;
    }
    const auto& text = params.Get(name);
    if (text == "1" || text == "true") {
        value = true;
        return true;
    }
    if (text == "0" || text == "false") {
        value = false;
        return true;
    }
    return false;
}

static bool ParseMonWait(const TCgiParameters& params, bool& wait) {
    return !params.Has("wait") || TryFromString(params.Get("wait"), wait);
}

// These handlers answer through NMon::TEvRemoteJsonInfoRes instead of this helper:
//   * TTxMonEvent_ResetTablet
//   * TTxMonEvent_SetDomain
//   * TTxMonEvent_ManualOps, on parameter validation
//   * TDeleteTabletActor, on timeout
//
// They answer with an unconditional 200, which is wrong: the payload may carry an error.
//
// TODO: migrate all handlers to this helper to make sure the status is always properly reported.
NMon::TEvRemoteBinaryInfoRes* MakeRawHttpEvent(const TString& status, const TString& content, TStringBuf contentType) {
    return new NMon::TEvRemoteBinaryInfoRes(
        TStringBuilder() << "HTTP/1.1 " << status << "\r\n"
        << "Content-Type: " << contentType << "\r\n\r\n"
        << content
    );
}

// link to the NodeInfo page (node details and event history) shown instead of a bare node id
static TString GetNodeInfoLink(ui64 hiveId, TNodeId nodeId) {
    return TStringBuilder() << "<a href='?TabletID=" << hiveId << "&page=NodeInfo&node=" << nodeId << "'>" << nodeId << "</a>";
}

static void RenderEventCells(IOutputStream& out, const THiveEvent& event) {
    out << "<td>" << event.GetTimestamp().ToString() << "</td>"
        << "<td>" << EHiveEventTypeName(event.Type) << "</td>"
        << "<td>" << EncodeHtmlPcdata(EHiveEventReasonName(event.Reason)) << "</td>"
        << "<td>" << EncodeHtmlPcdata(event.Details) << "</td>";
}

static NJson::TJsonValue EventToJson(const THiveEvent& event) {
    NJson::TJsonValue json;
    json["Timestamp"] = event.TimestampMs;
    json["Event"] = TString(EHiveEventTypeName(event.Type));
    json["Reason"] = TString(EHiveEventReasonName(event.Reason));
    json["Details"] = event.Details;
    return json;
}

// the TabletInfo page in HTML form (tablet details and event history)
static TString GetTabletInfoUrl(ui64 hiveId, TTabletId tabletId) {
    return TStringBuilder() << "?TabletID=" << hiveId << "&page=TabletInfo&tablet=" << tabletId << "&format=html";
}

static TString GetFollowerSectionId(TFollowerId followerId) {
    return TStringBuilder() << "follower-" << followerId;
}

static TString GetTabletInfoUrl(ui64 hiveId, TFullTabletId tabletId) {
    TStringBuilder url;
    url << GetTabletInfoUrl(hiveId, tabletId.first);
    if (tabletId.second != 0) {
        url << '#' << GetFollowerSectionId(tabletId.second);
    }
    return url;
}

static TString GetTabletInfoLink(ui64 hiveId, TFullTabletId tabletId) {
    TStringBuilder str;
    str << "<a href='" << GetTabletInfoUrl(hiveId, tabletId) << "'>" << tabletId.first;
    if (tabletId.second != 0) {
        str << "." << tabletId.second;
    }
    str << "</a>";
    return str;
}

// Preserve the external proxy prefix when switching to another node's monitoring pages.
static TString GetNodeMonitoringScript() {
    return R"___(<script>
function nodeMonitoringUrl(path) {
    return window.location.pathname.replace(/\/(?:node\/\d+\/)?tablets\/app(?:\/secure)?\/?$/, path);
}
</script>)___";
}

// Keep Hive configuration separate from the shared monlib table initializers.
static TString GetHiveTableScript() {
    return R"___(<script>
$(function() {
    $.tablesorter.addParser({
        id: 'hive-tablet-id',
        is: function() { return false; },
        format: function(value) {
            var parts = value.trim().split('.');
            // Fixed width decimal strings preserve uint64 IDs and numeric follower order.
            return parts[0].padStart(20, '0') + '.' + (parts[1] || '0').padStart(10, '0');
        },
        type: 'text'
    });
    var params = new URLSearchParams(location.search);
    $('.hive-table-sortable').each(function(index) {
        // Server-selected modes need separate sort histories, independent of query spelling.
        var sortMode = $(this).attr('data-sort-mode');
        var tableId = 'hive-' + params.get('TabletID') + '-' + (params.get('page') || 'Landing') + '-' + index;
        if (sortMode) {
            tableId += '-' + sortMode;
        }
        var textSorters = {};
        $(this).find('thead tr:first-child th').each(function(column) {
            if ($(this).hasClass('sorter-hive-tablet-id')) {
                textSorters[column] = function(a, b) { return a < b ? -1 : a > b ? 1 : 0; };
            }
        });
        $(this).tablesorter({
            theme: 'bootstrap',
            widgets: ['uitheme', 'zebra', 'filter', 'stickyHeaders', 'saveSort'],
            headerTemplate: '{content} {icon}',
            widthFixed: true,
            textSorter: textSorters,
            widgetOptions: {
                filter_columnFilters: true,
                filter_useParsedData: false,
                zebra: ['even', 'odd'],
                // Hive routes share a pathname; filters and top-N must not change the key.
                storage_tableId: tableId
            }
        });
    });
});
</script>)___";
}

// Keep links relative to the monitoring node, including a /node/<id> proxy prefix.
// PathInfo is the tablet suffix (/app or /app/secure), not the full request URL.
static TString GetTabletMonRoot(const NMon::TEvRemoteHttpInfo* event) {
    TString root;
    for (char ch : event->PathInfo()) {
        if (ch == '/') {
            root += "../";
        }
    }
    return root;
}

static TString GetHivePagesLine(ui64 hiveId, const NMon::TEvRemoteHttpInfo* event, const TString& extraLinks = {}) {
    const TString root = GetTabletMonRoot(event);
    TStringBuilder str;
    str << "<p>Hive pages: <a href='?TabletID=" << hiveId << "'>App</a>"
        << " | <a href='" << root << "tablets/counters?TabletID=" << hiveId << "'>Counters</a>"
        << " | <a href='" << root << "tablets/executorInternals?TabletID=" << hiveId << "'>Executor DB internals</a>"
        << " | <a href='" << root << "tablets?SsId=" << hiveId << "'>State Storage</a>";
    if (extraLinks) {
        str << " | " << extraLinks;
    }
    str << "</p>" << GetHiveTableScript();
    return str;
}

// small icon next to a tablet id that is already linked elsewhere (e.g. to the viewer)
static TString GetTabletInfoIcon(ui64 hiveId, TTabletId tabletId) {
    return TStringBuilder() << " <a href='" << GetTabletInfoUrl(hiveId, tabletId) << "' title='Tablet info and event history in Hive'>&#9432;</a>";
}

static void RenderEventsTable(IOutputStream& out, const NJson::TJsonValue& events) {
    out << "<table class='table simple-table2'>";
    out << "<thead><tr><th>Timestamp</th><th>Event</th><th>Reason</th><th>Details</th></tr></thead>";
    out << "<tbody>";
    for (const NJson::TJsonValue& event : events.GetArray()) {
        out << "<tr><td>" << TInstant::MilliSeconds(event["Timestamp"].GetUInteger()).ToString() << "</td>"
            << "<td>" << EncodeHtmlPcdata(event["Event"].GetString()) << "</td>"
            << "<td>" << EncodeHtmlPcdata(event["Reason"].GetString()) << "</td>"
            << "<td>" << EncodeHtmlPcdata(event["Details"].GetString()) << "</td></tr>";
    }
    out << "</tbody></table>";
}

class TTxMonEvent_DbState : public TTransactionBase<THive> {
public:
    struct TTabletInfo {
        ui32 KnownGeneration;
        ui32 TabletType;
        ui32 LeaderNode;
        ETabletState TabletState;
    };

    struct TNodeInfo {
        TActorId Local;
        ui64 TabletsOn;

        TNodeInfo()
            : TabletsOn(0)
        {}
    };

    const TActorId Source;
    THolder<NMon::TEvRemoteHttpInfo> Event;

    TMap<ui64, TTabletInfo> TabletInfo;
    TMap<ui32, TNodeInfo> NodeInfo;

    TTxMonEvent_DbState(const TActorId &source, NMon::TEvRemoteHttpInfo::TPtr& ev, TSelf *hive)
        : TBase(hive)
        , Source(source)
        , Event(ev->Release())
    {}

    TTxType GetTxType() const override { return NHive::TXTYPE_MON_DB_STATE; }

    bool Execute(TTransactionContext &txc, const TActorContext& ctx) override {
        TabletInfo.clear();
        NodeInfo.clear();
        NIceDb::TNiceDb db(txc.DB);

        { // read tablets from DB
            auto rowset = db.Table<Schema::Tablet>().Range().Select();
            if (!rowset.IsReady())
                return false;
            while (rowset.IsValid()) {
                const ui64 tabletId = rowset.GetValue<Schema::Tablet::ID>();
                const ui32 knownGen = rowset.GetValue<Schema::Tablet::KnownGeneration>();
                const ui32 type = rowset.GetValue<Schema::Tablet::TabletType>();
                const ui32 leaderNode = rowset.GetValue<Schema::Tablet::LeaderNode>();
                const ETabletState tabletState = rowset.GetValue<Schema::Tablet::State>();

                TabletInfo[tabletId] = {knownGen, type, leaderNode, tabletState};
                ++NodeInfo[leaderNode].TabletsOn; // leaderNode could be zero, then - counter of tablets w/o leader node
                if (!rowset.Next())
                    return false;
            }
        }

        // read nodes
        {
            auto rowset = db.Table<Schema::Node>().Range().Select();
            if (!rowset.IsReady())
                return false;
            while (rowset.IsValid()) {
                const ui32 nodeId = rowset.GetValue<Schema::Node::ID>();
                const TActorId local = rowset.GetValue<Schema::Node::Local>();

                NodeInfo[nodeId].Local = local;
                if (!rowset.Next())
                    return false;
            }
        }

        // todo: send result back
        TStringStream str;
        RenderHTMLPage(str);
        ctx.Send(Source, new NMon::TEvRemoteHttpInfoRes(str.Str()));
        return true;
    }

    void Complete(const TActorContext& ctx) override {
        Y_UNUSED(ctx);
    }

    void RenderHTMLPage(IOutputStream &out) {
        out << GetHivePagesLine(Self->TabletID(), Event.Get());
        HTML(out) {
             UL_CLASS("nav nav-tabs") {
                 LI_CLASS("active") {
                     out << "<a href=\"#known-tablets\" data-toggle=\"tab\">Tablets</a>";
                 }
                 LI() {
                     out << "<a href=\"#per-node-stats\" data-toggle=\"tab\">Nodes</a>";
                 }
             }
             DIV_CLASS("tab-content") {
                 DIV_CLASS_ID("tab-pane fade in active", "known-tablets") {
                     TABLE_CLASS("table hive-table-sortable") {
                         TABLEHEAD() {
                              TABLER() {
                                  TABLEH() {out << "Tablet";}
                                  TABLEH_CLASS("sorter-hive-tablet-id") {out << "ID";}
                                  TABLEH() {out << "KnownGeneration";}
                                  TABLEH() {out << "LeaderNode";}
                                  TABLEH() {out << "State";}
                                  TABLEH_CLASS("sorter-false") {}
                              }
                          }
                          TABLEBODY() {
                             for (const auto &tabletPair : TabletInfo) {
                                 const ui64 tabletId = tabletPair.first;
                                 const auto &x = tabletPair.second;
                                 TABLER() {
                                      out << "<td><a href=\"" << GetTabletMonRoot(Event.Get()) << "tablets?TabletID="
                                                  << tabletId << "\">"
                                                  << TTabletTypes::TypeToStr((TTabletTypes::EType)x.TabletType)
                                                  << "</a></td>";
                                      TABLED() {out << GetTabletInfoLink(Self->TabletID(), {tabletId, 0});}
                                      TABLED() {out << x.KnownGeneration;}
                                      TABLED_CLASS(x.LeaderNode ? "" : "warning")
                                             {out << x.LeaderNode;}
                                      TABLED() {out << ETabletStateName(x.TabletState);}
                                      TABLED() {out << " <a href=\"" << GetTabletMonRoot(Event.Get()) << "tablets?SsId="
                                                  << tabletId << "\">"
                                                  << "<span class=\"glyphicon glyphicon-tasks\""
                                                  << " title=\"State Storage\"/>"
                                                  << "</a>";}
                                 }
                             }
                         }
                     }
                 }
                 DIV_CLASS_ID("tab-pane fade", "per-node-stats") {
                     TABLE_CLASS("table hive-table-sortable") {
                          TABLEHEAD() {
                              TABLER() {
                                  TABLEH() {out << "NodeId";}
                                  TABLEH() {out << "Count";}
                              }
                          }
                          TABLEBODY() {
                              for (const auto &nodePair : NodeInfo) {
                                  const ui32 nodeId = nodePair.first;
                                  const auto &x = nodePair.second;
                                  TABLER() {
                                      if (nodeId == 0) {
                                         TABLED_CLASS("danger") {out << "w/o leader node"; }
                                      } else {
                                         TABLED() {out << nodeId; }
                                      }
                                      if (nodeId == 0 || x.Local) {
                                         TABLED() {out << x.TabletsOn;}
                                      } else {
                                         TABLED_CLASS("danger") {out << "down";}
                                      }
                                  }
                              }
                         }
                     }
                 }
             }
        }
    }
};

class TTxMonEvent_MemStateTablets : public TTransactionBase<THive> {
public:
    const TActorId Source;
    THolder<NMon::TEvRemoteHttpInfo> Event;
    bool BadOnly = false;
    bool WaitingOnly = false;
    ui64 MaxCount = 0;
    TString Sort;

    TTxMonEvent_MemStateTablets(const TActorId &source, NMon::TEvRemoteHttpInfo::TPtr& ev, TSelf *hive)
        : TBase(hive)
        , Source(source)
        , Event(ev->Release())
    {}

    TTxType GetTxType() const override { return NHive::TXTYPE_MON_MEM_STATE; }

    bool Execute(TTransactionContext &txc, const TActorContext& ctx) override {
        const auto params(GetParams(Event.Get()));
        if (params.contains("bad")) {
            BadOnly = FromStringWithDefault(params.Get("bad"), BadOnly);
        }
        if (params.contains("wait")) {
            WaitingOnly = FromStringWithDefault(params.Get("wait"), WaitingOnly);
        }
        if (params.contains("max")) {
            MaxCount = FromStringWithDefault(params.Get("max"), MaxCount);
        }
        if (params.contains("sort")) {
            Sort = params.Get("sort");
        }
        Y_UNUSED(txc);
        TStringStream str;
        RenderHTMLPage(str);
        ctx.Send(Source, new NMon::TEvRemoteHttpInfoRes(str.Str()));
        return true;
    }

    void Complete(const TActorContext& ctx) override {
        Y_UNUSED(ctx);
    }

    void RenderHTMLPage(IOutputStream &out) {
        const bool sortByWeight = Sort == "weight";
        TVector<TTabletInfo*> tablets;
        auto addTablet = [&](TTabletInfo& tablet) {
            if (BadOnly) {
                if (tablet.IsAlive() && !tablet.RestartsOften()) {
                    return;
                }
                if (tablet.IsLeader() && (tablet.AsLeader().IsLockedToActor() || tablet.AsLeader().IsExternalBoot())) {
                    return;
                }
            }
            if (sortByWeight) {
                tablet.UpdateWeight();
            }
            tablets.push_back(&tablet);
        };
        if (WaitingOnly) {
            tablets.reserve(Self->BootQueue.WaitQueue.size());
            for (const TBootQueue::TBootQueueRecord& rec : Self->BootQueue.WaitQueue.Container()) {
                if (TTabletInfo* tablet = Self->FindTablet(rec.TabletId, rec.FollowerId)) {
                    addTablet(*tablet);
                }
            }
        } else {
            tablets.reserve(Self->Tablets.size());
            for (auto& [tabletId, tablet] : Self->Tablets) {
                addTablet(tablet);
                for (auto& follower : tablet.Followers) {
                    addTablet(follower);
                }
            }
        }
        const auto compare = [&](const TTabletInfo* a, const TTabletInfo* b) {
            if (sortByWeight && a->Weight != b->Weight) {
                return a->Weight > b->Weight;
            }
            return a->GetFullTabletId() < b->GetFullTabletId();
        };
        if (MaxCount != 0 && MaxCount < tablets.size()) {
            std::partial_sort(tablets.begin(), tablets.begin() + MaxCount, tablets.end(), compare);
            tablets.resize(MaxCount);
        } else {
            std::sort(tablets.begin(), tablets.end(), compare);
        }

        out << "<script>$('.container').css('width', 'auto');</script>";
        out << GetHivePagesLine(Self->TabletID(), Event.Get());
        out << "<table class='table hive-table-sortable'" << (Sort == "weight" ? " data-sort-mode='weight'" : "") << ">";
        out << "<thead>";
        out << "<tr><th>Tablet</th><th class='sorter-hive-tablet-id'>ID</th><th>Generation</th><th>Node</th><th>State</th><th>VolatileState</th><th>LastAlive</th><th>Restarts</th><th>BootState</th><th>Weight</th><th>Resources</th>"
            << "<th>AllowedMetrics</th><th class='sorter-false'></th></tr>";
        out << "</thead>";
        out << "<tbody>";
        for (TTabletInfo* tablet : tablets) {
            TTabletInfo& x = *tablet;
            if (!sortByWeight) {
                x.UpdateWeight();
            }
            TFullTabletId tabletId = x.GetFullTabletId();
            out << "<tr>";
            out << "<td data-text='" << TTabletTypes::TypeToStr(x.GetLeader().Type) << "'><a href=\"" << GetTabletMonRoot(Event.Get()) << "tablets?TabletID="
                << tabletId.first << "\">"
                << TTabletTypes::TypeToStr(x.GetLeader().Type)
                << "</a></td>";
            out << "<td><a href='" << GetTabletInfoUrl(Self->TabletID(), tabletId) << "'>" << tabletId.first << '.' << tabletId.second << "</a></td>";
            out << "<td style='text-align:right'>" << x.GetLeader().KnownGeneration << "</td>";
            out << "<td";
            if (x.NodeId == 0) {
                out << " class='warning'";
            }
            out << " style='text-align:right'>" << x.NodeId << "</td>";
            out << "<td>" << ETabletStateName(x.GetLeader().State) << "</td>";
            out << "<td>" << TTabletInfo::EVolatileStateName(x.GetVolatileState()) << "</td>";
            if (x.IsLeader()) {
                TLeaderTabletInfo& m(x.GetLeader());
                out << "<td>" << TInstant::MilliSeconds(m.Statistics.GetLastAliveTimestamp()).ToStringUpToSeconds() << "</td>";
                out << "<td style='text-align:right'>" << m.Statistics.RestartTimestampSize() << "</td>";
            } else {
                out << "<td>-</td>";
                out << "<td>-</td>";
            }
            out << "<td>" << x.BootState << "</td>";
            out << "<td>" << Sprintf("%.9f", x.Weight) << "</td>";
            out << "<td>" << GetResourceValuesText(x) << "</td>";
            out << "<td>" << x.GetTabletAllowedMetricIds() << "</td>";
            out << "<td><a href='" << GetTabletMonRoot(Event.Get()) << "tablets?SsId=" << tabletId.first << "'><span class='glyphicon glyphicon-tasks' title='State Storage'/></a></td>";
            out << "</tr>";
        }
        out << "</tbody></table>";
    }
};

class TTxMonEvent_MemStateNodes : public TTransactionBase<THive> {
public:
    const TActorId Source;
    THolder<NMon::TEvRemoteHttpInfo> Event;
    bool BadOnly = false;
    ui64 MaxCount = 0;

    TTxMonEvent_MemStateNodes(const TActorId &source, NMon::TEvRemoteHttpInfo::TPtr& ev, TSelf *hive)
        : TBase(hive)
        , Source(source)
        , Event(ev->Release())
    {}

    TTxType GetTxType() const override { return NHive::TXTYPE_MON_MEM_STATE; }

    bool Execute(TTransactionContext &txc, const TActorContext& ctx) override {
        Y_UNUSED(txc);
        TStringStream str;
        if (GetParams(Event.Get()).Get("format") == "json") {
            RenderJsonPageWithExtraData(str);
            ctx.Send(Source, new NMon::TEvRemoteJsonInfoRes(str.Str()));
        } else {
            RenderHTMLPage(str);
            ctx.Send(Source, new NMon::TEvRemoteHttpInfoRes(str.Str()));
        }
        return true;
    }

    void Complete(const TActorContext& ctx) override {
        Y_UNUSED(ctx);
    }

    void RenderHTMLPage(IOutputStream &out) {
        out << "<script>$('.container').css('width', 'auto');</script>";
        out << GetHivePagesLine(Self->TabletID(), Event.Get());
        out << "<table class='table hive-table-sortable'>";
        out << "<thead>";
        out << "<tr><th>NodeId</th><th>Local</th><th>Domains</th><th>TabletsScheduled</th><th>TabletsRunning</th>"
               "<th>Values</th><th>Total resources</th><th>Total usage</th><th>Maximum</th><th>VolatileState</th><th>Location</th><th>LastAlive</th><th>Restarts</th>"
            << "</tr>";
        out << "</thead>";
        out << "<tbody>";
        TVector<std::pair<TNodeId, const TNodeInfo*>> nodeIdIndex;
        for (auto& nodePair : Self->Nodes) {
            nodeIdIndex.emplace_back(nodePair.first, &nodePair.second);
        }
        Sort(nodeIdIndex);
        for (const auto& [nodeId, nodeInfoPtr] : nodeIdIndex) {
            const TNodeInfo& x = *nodeInfoPtr;
            out << "<tr>";
            out << "<td>" << GetNodeInfoLink(Self->TabletID(), nodeId) << "</td>";
            out << "<td>" << x.Local << "</td>";
            out << "<td>" << x.ServicedDomains << "</td>";
            out << "<td>" << x.GetTabletsScheduled() << "</td>";
            out << "<td>" << x.GetTabletsRunning() << "</td>";
            out << "<td>" << GetResourceValuesText(x.ResourceValues) << "</td>";
            out << "<td>" << GetResourceValuesText(x.ResourceTotalValues) << "</td>";
            out << "<td>" << x.NodeTotalUsage << "</td>";
            out << "<td>" << GetResourceValuesText(x.ResourceMaximumValues) << "</td>";
            out << "<td>" << TNodeInfo::EVolatileStateName(x.GetVolatileState()) << "</td>";
            out << "<td>" << GetLocationString(x.Location) << "</td>";
            out << "<td>" << TInstant::MilliSeconds(x.Statistics.GetLastAliveTimestamp()).ToStringUpToSeconds() << "</td>";
            out << "<td>" << x.Statistics.RestartTimestampSize() << "</td>";
            out << "</tr>";
        }
        out << "</tbody>";
        out << "</table>";
    }

    void RenderJsonPageWithExtraData(IOutputStream &out) {
        ui64 nodes = 0;
        ui64 aliveNodes = 0;

        for (const auto& pr : Self->Nodes) {
            if (pr.second.IsAlive()) {
                ++aliveNodes;
            }
            if (!pr.second.IsUnknown()) {
                ++nodes;
            }
        }

        NJson::TJsonValue jsonData;

        jsonData["TotalNodes"] = nodes;
        jsonData["AliveNodes"] = aliveNodes;

        TVector<TNodeInfo*> nodeInfos;
        nodeInfos.reserve(Self->Nodes.size());
        for (auto& pr : Self->Nodes) {
            if (!pr.second.IsUnknown()) {
                nodeInfos.push_back(&pr.second);
            }
        }
        TInstant aliveLine = TInstant::Now() - TDuration::Minutes(10);

        NJson::TJsonValue& jsonNodes = jsonData["Nodes"];
        jsonNodes.SetType(NJson::JSON_ARRAY);
        for (TNodeInfo* nodeInfo : nodeInfos) {
            TNodeInfo& node = *nodeInfo;
            TNodeId id = node.Id;

            if (!node.IsAlive() && TInstant::MilliSeconds(node.Statistics.GetLastAliveTimestamp()) < aliveLine) {
                continue;
            }

            NJson::TJsonValue& jsonNode = jsonNodes.AppendValue(NJson::TJsonValue());
            TString host;
            auto it = Self->NodesInfo.find(node.Id);
            if (it != Self->NodesInfo.end()) {
                auto &ni = it->second;
                if (ni.Host.empty()) {
                    host = ni.Address;
                } else {
                    host = ni.Host;
                }
            }

            jsonNode["Id"] = id;
            jsonNode["Host"] = host;

            jsonNode["Domain"] = node.ServicedDomains.empty() ? "" : Self->GetDomainName(node.GetServicedDomain());
            jsonNode["Alive"] = node.IsAlive();
            jsonNode["Down"] = node.Down;
        }
        NJson::WriteJson(&out, &jsonData);
    }
};

class TTxMonEvent_MemStateDomains : public TTransactionBase<THive> {
public:
    const TActorId Source;
    THolder<NMon::TEvRemoteHttpInfo> Event;
    bool BadOnly = false;
    ui64 MaxCount = 0;

    TTxMonEvent_MemStateDomains(const TActorId &source, NMon::TEvRemoteHttpInfo::TPtr& ev, TSelf *hive)
        : TBase(hive)
        , Source(source)
        , Event(ev->Release())
    {}

    TTxType GetTxType() const override { return NHive::TXTYPE_MON_MEM_STATE; }

    bool Execute(TTransactionContext &txc, const TActorContext& ctx) override {
        Y_UNUSED(txc);
        TStringStream str;
        RenderHTMLPage(str);
        ctx.Send(Source, new NMon::TEvRemoteHttpInfoRes(str.Str()));
        return true;
    }

    void Complete(const TActorContext& ctx) override {
        Y_UNUSED(ctx);
    }

    void RenderHTMLPage(IOutputStream &out) {
        out << "<script>$('.container').css('width', 'auto');</script>";
        out << GetHivePagesLine(Self->TabletID(), Event.Get());
        out << "<table class='table hive-table-sortable'>";
        out << "<thead>";
        out << "<tr>";
        out << "<th>TenantId</th>";
        out << "<th>Name</th>";
        out << "<th class='sorter-hive-tablet-id'>Hive</th>";
        out << "<th>Status</th>";
        out << "<th>TabletsAliveInTenantDomain</th>";
        out << "<th>TabletsAliveInOtherDomains</th>";
        out << "<th>TabletsTotal</th>";
        out << "<th></th>";
        out << "</tr>";
        out << "</thead>";
        out << "<tbody>";
        for (const auto& [domainKey, domainInfo] : Self->Domains) {
            out << "<tr>";
            out << "<td>" << domainKey << "</td>";
            out << "<td>" << EncodeHtmlPcdata(domainInfo.Path) << "</td>";
            if (domainInfo.HiveId) {
                out << "<td><a href='?TabletID=" << domainInfo.HiveId << "'>" << domainInfo.HiveId << "</a></td>";
                if (domainInfo.HiveId == Self->TabletID()) {
                    out << "<td>itself</td>";
                } else {
                    TLeaderTabletInfo* tablet = Self->FindTablet(domainInfo.HiveId);
                    if (tablet) {
                        out << "<td>" << tablet->StateString() << "</td>";
                    } else {
                        out << "<td>-</td>";
                    }
                }
            } else {
                out << "<td>-</td>";
                out << "<td>-</td>";
            }
            if (domainInfo.TabletsTotal > 0) {
                out << "<td>" << std::round(domainInfo.TabletsAliveInObjectDomain * 100.0 / domainInfo.TabletsTotal) << "%"
                    << " (" << domainInfo.TabletsAliveInObjectDomain << " of " << domainInfo.TabletsTotal << ")" << "</td>";

                const ui64 tabletsAliveInOtherDomains = domainInfo.TabletsAlive - domainInfo.TabletsAliveInObjectDomain;
                out << "<td>" << std::round(tabletsAliveInOtherDomains * 100.0 / domainInfo.TabletsTotal) << "%"
                    << " (" << tabletsAliveInOtherDomains << " of " << domainInfo.TabletsTotal << ")" << "</td>";
            } else {
                out << "<td>-</td>";
                out << "<td>-</td>";
            }
            out << "<td>" << domainInfo.TabletsTotal << "</td>";
            out << "<td><form class='hive-domain-action' method='POST' action='?TabletID=" << Self->HiveId << "&page=StopDomain'>";
            out << "<input type='hidden' name='TabletID' value='" << Self->HiveId << "'/>";
            out << "<input type='hidden' name='ss' value='" << domainKey.first << "'/>";
            out << "<input type='hidden' name='path' value='" << domainKey.second << "'/>";
            out << "<input type='hidden' name='stop' value='" << (domainInfo.Stopped ? "0" : "1") << "'/>";
            out << "<button type='submit'>" << (domainInfo.Stopped ? "Resume" : "Stop") << "</button>";
            out << "<span class='hive-domain-result' role='status' aria-live='polite'></span>";
            out << "</form></td>";
            out << "</tr>";
        }
        out << "</tbody>";
        out << "</table>";
        out << R"___(<script>
$(function() {
    $('.hive-domain-action').on('submit', function(event) {
        event.preventDefault();
        var form = $(this);
        if (form.data('blocked')) {
            return;
        }
        form.data('blocked', true);
        var button = form.find('button');
        var stop = form.find('input[name=stop]');
        var stopping = stop.val() === '1';
        var action = stopping ? 'Stop' : 'Resume';
        var result = form.find('.hive-domain-result');
        button.prop('disabled', true);
        result.text(action + ' requested; waiting for confirmation...');

        function unknown() {
            result.text(action + ' outcome unknown. Refresh the tenants view to check the state before retrying.');
        }
        $.ajax({
            url: form.attr('action'),
            method: 'POST',
            data: form.serialize(),
            dataType: 'json',
            timeout: 60000
        }).done(function(data) {
            if (!data || data.status !== 'OK') {
                unknown();
                return;
            }
            // OK confirms the domain flag, while tablet stop/resume work is queued.
            stop.val(stopping ? '0' : '1');
            button.text(stopping ? 'Resume' : 'Stop').prop('disabled', false);
            form.data('blocked', false);
            result.text(action + ' confirmed for the tenant. Tablet changes may still be in progress.');
        }).fail(function(xhr) {
            if (xhr.responseJSON && typeof xhr.responseJSON.error === 'string') {
                result.text(action + ' failed: ' + xhr.responseJSON.error);
                button.prop('disabled', false);
                form.data('blocked', false);
            } else {
                unknown();
            }
        });
    });
});
</script>)___";
    }
};


TString GetDurationString(TDuration duration) {
    int seconds = duration.Seconds();
    if (seconds < 60)
        return Sprintf("%ds", seconds);
    if (seconds < 3600)
        return Sprintf("%d:%02d", seconds / 60, seconds % 60);
    if (seconds < 86400)
        return Sprintf("%d:%02d:%02d", seconds / 3600, (seconds % 3600) / 60, seconds % 60);
    return Sprintf("%dd %02d:%02d:%02d", seconds / 86400, (seconds % 86400) / 3600, (seconds % 3600) / 60, seconds % 60);
}

class TTxMonEvent_Resources : public TTransactionBase<THive> {
public:
    const TActorId Source;
    TAutoPtr<NMon::TEvRemoteHttpInfo> Event;

    TTxMonEvent_Resources(const TActorId &source, NMon::TEvRemoteHttpInfo::TPtr& ev, TSelf *hive)
        : TBase(hive)
        , Source(source)
        , Event(ev->Release())
    {}

    TTxType GetTxType() const override { return NHive::TXTYPE_MON_RESOURCES; }

    bool Execute(TTransactionContext&, const TActorContext& ctx) override {
        TStringStream str;
        RenderHTMLPage(str, ctx);
        ctx.Send(Source, new NMon::TEvRemoteHttpInfoRes(str.Str()));
        return true;
    }

    void Complete(const TActorContext&) override {
    }

    void RenderHTMLPage(IOutputStream& out, const TActorContext&) {
        out << "<head></head><body>";
        out << GetHivePagesLine(Self->TabletID(), Event.Get());

        out << "<table class='table hive-table-sortable'>";
        out << "<thead>";
        out << "<tr>";
        out << "<th class='sorter-hive-tablet-id'>TabletID</th>";
        out << "<th>Counter</th>";
        out << "<th>CPU</th>";
        out << "<th>Memory</th>";
        out << "<th>Network</th>";
        out << "<th>Storage</th>";
        out << "<th>Read</th>";
        out << "<th>Write</th>";
        out << "<th>Usage impact</th>";
        out << "<th>Isolation</th>";
        out << "<th>Named</th>";
        out << "</tr>";
        out << "</thead>";

        out << "<tbody>";
        const auto renderTablet = [&](const TTabletInfo& tablet) {
            const auto [tabletId, followerId] = tablet.GetFullTabletId();
            TStringBuilder id;
            id << tabletId;
            if (followerId != 0) {
                id << "." << followerId;
            }

            out << "<tr>";
            out << "<td data-text='" << id << "'>";
            if (followerId == 0) {
                out << "<a href='" << GetTabletMonRoot(Event.Get()) << "tablets?TabletID=" << tabletId << "'>" << id << "</a>"
                    << GetTabletInfoIcon(Self->TabletID(), tabletId);
            } else {
                out << GetTabletInfoLink(Self->TabletID(), tablet.GetFullTabletId());
            }
            out << "</td>";
            out << GetResourceValuesHtml(tablet.GetResourceValues());
            out << "<td>" << tablet.GetUsageImpact() << "</td>";
            out << "<td>" << (tablet.IsPinnedToNode() ? "pinned" : (tablet.IsHighImpact() ? "high-impact" : "")) << "</td>";
            out << "<td>" << EncodeHtmlPcdata(tablet.GetResourceValues().NamedResources.ToString()) << "</td>";
            out << "</tr>";
        };
        for (const auto& [id, leader] : Self->Tablets) {
            renderTablet(leader);
            for (const auto& follower : leader.Followers) {
                renderTablet(follower);
            }
        }
        out <<"</tbody>";
        out << "</table>";

        out << "<script>";

        out << R"(
               var suffixes = ['K', 'M', 'G', 'T', 'P'];

               function condenseValue(value) {
                 var val = value;
                 var suffix = '';
                 var n = 0;
                 while (n < suffixes.length && Math.abs(val) > 1000) {
                   val = val / 1000;
                   suffix = suffixes[n];
                   n++;
                 }
                 return val.toPrecision(4) + suffix;
               }

               function renderGraph(canvas) {
                 var content = canvas.textContent;
                 var values = content.split(',').map(function(item) { return parseInt(item, 10); });
                 var max = Math.max.apply(Math, values);
                 var min = Math.min.apply(Math, values);
                 var valueHeight = max - min + 1;

                 var ctx = canvas.getContext('2d');
                 var graphHeight = canvas.height;
                 var graphWidth = canvas.width;
                 var marginX = 5;
                 var marginY = 12;

                 graphWidth = graphWidth - marginX * 2;
                 graphHeight = graphHeight - marginY * 2;
                 var x = marginX;
                 var y = canvas.height - marginY - (values[0] - min) * graphHeight / valueHeight;

                 ctx.beginPath();
                 ctx.lineWidth = '2';
                 ctx.strokeStyle = 'red';
                 ctx.lineCap = 'round';
                 ctx.lineJoin = 'round';

                 ctx.moveTo(x, y);
                 var len = values.length;
                 for (var i = 1; i < len; i++) {
                   x = marginX + i * graphWidth / (len - 1);
                   y = canvas.height - marginY - (values[i] - min) * graphHeight / valueHeight;
                   ctx.lineTo(x, y);
                 }
                 ctx.stroke();
                 //ctx.beginPath();
                 ctx.lineWidth = '1';
                 ctx.strokeStyle = 'red';
                 ctx.fillStyle = '#FFCCCC';
                 //ctx.moveTo(x, y);
                 ctx.lineTo(marginX + graphWidth, canvas.height - marginY);
                 ctx.lineTo(marginX, canvas.height - marginY);
                 ctx.lineTo(marginX, canvas.height - marginY - (values[0] - min) * graphHeight / valueHeight);
                 ctx.stroke();
                 ctx.fill();
                 ctx.fillStyle = 'black';
                 ctx.font = '10px Arial';
                 var txt;
                 txt = 'min ' + condenseValue(min);
                 /*ctx.shadowOffsetX = 2;
                                ctx.shadowOffsetY = 2;
                                ctx.shadowColor = 'white';*/
                 ctx.textBaseline = 'bottom';
                 ctx.fillText(txt, 0, canvas.height);
                 ctx.textBaseline = 'top';
                 txt = 'max ' + condenseValue(max);
                 ctx.fillText(txt, canvas.width - ctx.measureText(txt).width, 0);
                 /*ctx.beginPath();
                                ctx.strokeStyle = 'black';
                                               ctx.lineWidth = '1';
                                               ctx.strokeRect(0, 0, canvas.width, canvas.height);
                                               ctx.stroke();*/
               }

               $('.resource-graph').each(function() { renderGraph(this); });

               )";

        out << "</script>";

        out << "</body>";
    }
};

class TTxMonEvent_Settings : public TTransactionBase<THive>, public TLoggedMonTransaction {
public:
    const TActorId Source;
    TAutoPtr<NMon::TEvRemoteHttpInfo> Event;
    bool ChangeRequest = false;
    std::optional<TString> Status;
    TString ValidationError;
    TStringBuilder Changes; // applied changes in "Name: from -> to" form, for the operations log
    std::optional<NKikimrConfig::THiveConfig::EBridgeTabletPlacement> PreviousBridgeTabletPlacement;

    TTxMonEvent_Settings(const TActorId &source, NMon::TEvRemoteHttpInfo::TPtr& ev, TSelf *hive)
        : TBase(hive)
        , TLoggedMonTransaction(ev, hive)
        , Source(source)
        , Event(ev->Release())
    {}

    TTxType GetTxType() const override { return NHive::TXTYPE_MON_SETTINGS; }

    static TTabletTypes::EType ParseTabletType(const TString& value) {
        auto type = GetTabletTypeByShortName(value);
        if (type == TTabletTypes::TypeInvalid) {
            type = TTabletTypes::StrToType(value);
        }
        ui32 number;
        if (type == TTabletTypes::TypeInvalid && TryFromString(value, number) &&
            TTabletTypes::EType_IsValid(number)) {
            type = static_cast<TTabletTypes::EType>(number);
        }
        return IsValidTabletType(type) ? type : TTabletTypes::TypeInvalid;
    }

    bool InvalidConfig(const TString& param, const TString& message) {
        ChangeRequest = true;
        ValidationError = TStringBuilder() << param << ": " << message;
        return false;
    }

    struct TConfigSetting {
        TString Name;
        TSchemeIds::State CompatibilityParam = TSchemeIds::State::DefaultState;
    };

    static const TVector<TConfigSetting>& ConfigSettings() {
        // Keep validation and application tied to the same supported settings.
        static const TVector<TConfigSetting> settings = {
            {"MaxTabletsScheduled", TSchemeIds::State::MaxTabletsScheduled},
            {"MaxBootBatchSize", TSchemeIds::State::MaxBootBatchSize},
            {"DrainInflight", TSchemeIds::State::DrainInflight},
            {"MaxResourceCPU", TSchemeIds::State::MaxResourceCPU},
            {"MaxResourceMemory", TSchemeIds::State::MaxResourceMemory},
            {"MaxResourceNetwork", TSchemeIds::State::MaxResourceNetwork},
            {"MaxResourceCounter", TSchemeIds::State::MaxResourceCounter},
            {"MinScatterToBalance", TSchemeIds::State::MinScatterToBalance},
            {"MinCPUScatterToBalance"},
            {"MinMemoryScatterToBalance"},
            {"MinNetworkScatterToBalance"},
            {"MinCounterScatterToBalance"},
            {"MaxNodeUsageToKick", TSchemeIds::State::MaxNodeUsageToKick},
            {"NodeUsageRangeToKick"},
            {"ResourceChangeReactionPeriod", TSchemeIds::State::ResourceChangeReactionPeriod},
            {"TabletKickCooldownPeriod", TSchemeIds::State::TabletKickCooldownPeriod},
            {"SpreadNeighbours", TSchemeIds::State::SpreadNeighbours},
            {"DefaultUnitIOPS", TSchemeIds::State::DefaultUnitIOPS},
            {"DefaultUnitThroughput", TSchemeIds::State::DefaultUnitThroughput},
            {"DefaultUnitSize", TSchemeIds::State::DefaultUnitSize},
            {"StorageOvercommit", TSchemeIds::State::StorageOvercommit},
            {"StorageBalanceStrategy", TSchemeIds::State::StorageBalanceStrategy},
            {"StorageSelectStrategy", TSchemeIds::State::StorageSelectStrategy},
            {"StorageSafeMode", TSchemeIds::State::StorageSafeMode},
            {"RequestSequenceSize", TSchemeIds::State::RequestSequenceSize},
            {"MinRequestSequenceSize", TSchemeIds::State::MinRequestSequenceSize},
            {"MaxRequestSequenceSize", TSchemeIds::State::MaxRequestSequenceSize},
            {"MetricsWindowSize", TSchemeIds::State::MetricsWindowSize},
            {"ResourceOvercommitment", TSchemeIds::State::ResourceOvercommitment},
            {"NodeBalanceStrategy"},
            {"TabletBalanceStrategy"},
            {"MinPeriodBetweenBalance"},
            {"BalancerInflight"},
            {"MaxMovementsOnAutoBalancer"},
            {"ContinueAutoBalancer"},
            {"MinPeriodBetweenEmergencyBalance"},
            {"EmergencyBalancerInflight"},
            {"MaxMovementsOnEmergencyBalancer"},
            {"ContinueEmergencyBalancer"},
            {"MinNodeUsageToBalance"},
            {"MinPeriodBetweenReassign"},
            {"NodeSelectStrategy"},
            {"CheckMoveExpediency"},
            {"SpaceUsagePenaltyThreshold"},
            {"SpaceUsagePenalty"},
            {"WarmUpBootWaitingPeriod"},
            {"MaxWarmUpPeriod"},
            {"WarmUpEnabled"},
            {"ObjectImbalanceToBalance"},
            {"DataCenterImbalanceToBalance"},
            {"MaxMovementsOnDataCenterBalancer"},
            {"ChannelBalanceStrategy"},
            {"MaxChannelHistorySize"},
            {"StorageInfoRefreshFrequency"},
            {"MinStorageScatterToBalance"},
            {"MinGroupUsageToBalance"},
            {"StorageBalancerInflight"},
            {"LessSystemTabletsMoves"},
            {"ScaleRecommendationRefreshFrequency"},
            {"ScaleOutWindowSize"},
            {"ScaleInWindowSize"},
            {"TargetTrackingCPUMargin"},
            {"DryRunTargetTrackingCPU"},
            {"NodeRestartsForPenalty"},
            {"NodeRestartPenaltyCooldownSeconds"},
            {"BalanceCountersRefreshFrequency"},
            {"DataCenterChangeReactionPeriod"},
            {"TabletEventHistorySize"},
            {"NodeEventHistorySize"},
            {"CountersExportMode"},
            {"BridgeTabletPlacement"},
            {"ExcludeSharedCacheFromNodeMemoryUsage"},
        };
        return settings;
    }

    bool ValidateConfig(const TCgiParameters& params) {
        const auto* descriptor = Self->DatabaseConfig.GetDescriptor();
        for (const auto& [param, value] : params) {
            const auto* field = descriptor->FindFieldByName(param);
            if (!field) {
                continue;
            }
            const bool supported = AnyOf(ConfigSettings(), [&](const auto& setting) { return setting.Name == param; })
                || param == "BalancerIgnoreTabletTypes" || param == "DefaultTabletLimit";
            if (!supported) {
                return InvalidConfig(param, "setting is not supported by this endpoint");
            }
            if (field->is_repeated() || value.empty()) {
                continue;
            }
            switch (field->cpp_type()) {
            case google::protobuf::FieldDescriptor::CPPTYPE_UINT64: {
                ui64 parsed;
                const bool decimal = AllOf(value, [](char c) { return c >= '0' && c <= '9'; });
                if (!decimal || !TryFromString(value, parsed)) {
                    return InvalidConfig(param, "expected an unsigned 64-bit decimal integer");
                }
                if ((param == "TabletEventHistorySize" || param == "NodeEventHistorySize")
                    && parsed > THive::MAX_EVENT_HISTORY_SIZE)
                {
                    return InvalidConfig(param, TStringBuilder() << "maximum is " << THive::MAX_EVENT_HISTORY_SIZE);
                }
                break;
            }
            case google::protobuf::FieldDescriptor::CPPTYPE_DOUBLE: {
                double parsed;
                if (!TryFromString(value, parsed) || !std::isfinite(parsed)) {
                    return InvalidConfig(param, "expected a finite number");
                }
                break;
            }
            case google::protobuf::FieldDescriptor::CPPTYPE_BOOL: {
                bool parsed;
                if (!TryFromString(value, parsed)) {
                    return InvalidConfig(param, "expected a boolean");
                }
                break;
            }
            case google::protobuf::FieldDescriptor::CPPTYPE_ENUM: {
                int parsed;
                if (!TryFromString(value, parsed) || !field->enum_type()->FindValueByNumber(parsed)) {
                    return InvalidConfig(param, "unknown enum value");
                }
                break;
            }
            default:
                break;
            }
        }
        if (params.contains("BalancerIgnoreTabletTypes") && !params.Get("BalancerIgnoreTabletTypes").empty()) {
            for (const auto& name : SplitString(params.Get("BalancerIgnoreTabletTypes"), ";", 0, KEEP_EMPTY_TOKENS)) {
                if (ParseTabletType(Strip(name)) == TTabletTypes::TypeInvalid) {
                    return InvalidConfig("BalancerIgnoreTabletTypes", TStringBuilder() << "unknown tablet type " << name);
                }
            }
        }
        for (const TString& param : {TString("DefaultTabletLimit"), TString("allowedMetrics")}) {
            if (!params.contains(param)) {
                continue;
            }
            for (TStringBuf item : SplitString(params.Get(param), ";", 0, KEEP_EMPTY_TOKENS)) {
                const auto type = ParseTabletType(TString(item.NextTok(':')));
                ui64 count;
                const bool validValue = param == "allowedMetrics"
                    ? item.size() == 3 && AllOf(item, [](char c) { return c == '0' || c == '1' || c == '-'; })
                    : !item.empty() && AllOf(item, [](char c) { return c >= '0' && c <= '9'; }) && TryFromString(item, count);
                if (type == TTabletTypes::TypeInvalid || !validValue) {
                    return InvalidConfig(param, "invalid tablet type or value");
                }
            }
        }
        return true;
    }

    void UpdateConfig(NIceDb::TNiceDb& db, const TString& param, NJson::TJsonValue& jsonLog, TSchemeIds::State compatibilityParam = TSchemeIds::State::DefaultState) {
        const auto params(GetParams(Event.Get()));
        if (params.contains(param)) {
            ChangeRequest = true;
            if (Event->GetMethod() != HTTP_METHOD_POST) {
                Status = "error";
                return;
            }
            const TString& value = params.Get(param);
            const google::protobuf::Reflection* reflection = Self->DatabaseConfig.GetReflection();
            const google::protobuf::FieldDescriptor* field = Self->DatabaseConfig.GetDescriptor()->FindFieldByName(param);
            if (reflection != nullptr && field != nullptr) {
                jsonLog[param] = value;
                if (value.empty()) {
                    reflection->ClearField(&Self->DatabaseConfig, field);
                    // compatibility
                    if (compatibilityParam != TSchemeIds::State::DefaultState) {
                        db.Table<Schema::State>().Key(compatibilityParam).Delete();
                    }
                    // compatibility
                } else {
                    switch (field->cpp_type()) {
                    case google::protobuf::FieldDescriptor::CPPTYPE_UINT64:
                        {
                            ui64 val = FromString<ui64>(value);
                            reflection->SetUInt64(&Self->DatabaseConfig, field, val);
                            // compatibility
                            if (compatibilityParam != TSchemeIds::State::DefaultState) {
                                db.Table<Schema::State>().Key(compatibilityParam).Update<Schema::State::Value>(val);
                            }
                            // compatibility
                        }
                        break;
                    case google::protobuf::FieldDescriptor::CPPTYPE_ENUM:
                        {
                            ui64 val = FromStringWithDefault<ui64>(value);
                            reflection->SetEnumValue(&Self->DatabaseConfig, field, val);
                            // compatibility
                            if (compatibilityParam != TSchemeIds::State::DefaultState) {
                                db.Table<Schema::State>().Key(compatibilityParam).Update<Schema::State::Value>(val);
                            }
                            // compatibility
                        }
                        break;
                    case google::protobuf::FieldDescriptor::CPPTYPE_BOOL:
                        {
                            bool val = FromStringWithDefault<bool>(value);
                            reflection->SetBool(&Self->DatabaseConfig, field, val);
                            // compatibility
                            if (compatibilityParam != TSchemeIds::State::DefaultState) {
                                db.Table<Schema::State>().Key(compatibilityParam).Update<Schema::State::Value>(val ? 1 : 0);
                            }
                            // compatibility
                        }
                        break;
                    case google::protobuf::FieldDescriptor::CPPTYPE_DOUBLE:
                        {
                            double val = FromStringWithDefault<double>(value);
                            reflection->SetDouble(&Self->DatabaseConfig, field, val);
                            // compatibility
                            if (compatibilityParam != TSchemeIds::State::DefaultState) {
                                db.Table<Schema::State>().Key(compatibilityParam).Update<Schema::State::Value>(val * 100);
                            }
                            // compatibility
                        }
                        break;
                    default:
                        break;
                    }
                }
            }
        }
    }

    void AddChange(const TString& change) {
        Changes << (Changes.empty() ? "" : "; ") << change;
    }

    static TString GetAllowedMetricsText(const TVector<i64>& metrics) {
        const auto* descriptor = NKikimrTabletBase::TMetrics::descriptor();
        TStringBuilder result;
        for (auto metricNum : metrics) {
            const auto* field = descriptor->FindFieldByNumber(metricNum);
            result << (result.empty() ? "" : ",");
            if (field) {
                result << field->name();
            } else {
                result << metricNum;
            }
        }
        return result.empty() ? TString("none") : TString(result);
    }

    bool Execute(TTransactionContext& txc, const TActorContext&) override {
        const auto params(GetParams(Event.Get()));
        // Validate the entire request before changing either in-memory or persisted settings.
        if (!ValidateConfig(params)) {
            return true;
        }
        bool resetAllowedMetrics = params.contains("resetAllowedMetrics");
        if (!params.Get("resetAllowedMetrics").empty() && !ParseMonBool(params, "resetAllowedMetrics", resetAllowedMetrics)) {
            InvalidConfig("resetAllowedMetrics", "expected an empty flag, 0, 1, false or true");
            return true;
        }
        for (const auto& [param, value] : params) {
            if (Self->DatabaseConfig.GetDescriptor()->FindFieldByName(param)
                || param == "allowedMetrics" || param == "resetAllowedMetrics")
            {
                ChangeRequest = true;
            }
        }
        if (ChangeRequest && Event->GetMethod() != HTTP_METHOD_POST) {
            Status = "error";
            return true;
        }
        NIceDb::TNiceDb db(txc.DB);

        NJson::TJsonValue jsonOperation;
        auto& configUpdates = jsonOperation["ConfigUpdates"];
        const NKikimrConfig::THiveConfig previousConfig = Self->CurrentConfig;
        const NKikimrConfig::THiveConfig previousDatabaseConfig = Self->DatabaseConfig;

        for (const auto& setting : ConfigSettings()) {
            UpdateConfig(db, setting.Name, configUpdates, setting.CompatibilityParam);
        }

        if (params.contains("BalancerIgnoreTabletTypes")) {
            auto value = params.Get("BalancerIgnoreTabletTypes");
            TVector<TString> tabletTypeNames = SplitString(value, ";");
            std::vector<TTabletTypes::EType> newTypeList;
            for (const auto& name : tabletTypeNames) {
                TTabletTypes::EType type = ParseTabletType(Strip(name));
                if (IsValidTabletType(type)) {
                    newTypeList.emplace_back(type);
                }
            }
            MakeTabletTypeSet(newTypeList);
            ChangeRequest = true;
            if (Event->GetMethod() != HTTP_METHOD_POST) {
                Status = "error";
                return true;
            }
            // replace DatabaseConfig.BalancerIgnoreTabletTypes inplace
            auto* field = Self->DatabaseConfig.MutableBalancerIgnoreTabletTypes();
            field->Reserve(newTypeList.size());
            field->Clear();
            for (auto i : newTypeList) {
                field->Add(i);
            }
            configUpdates["BalancerIgnoreTabletTypes"] = value;
            // Self->BalancerIgnoreTabletTypes will be replaced by Self->BuildCurrentConfig()
        }

        if (params.contains("DefaultTabletLimit")) {
            ChangeRequest = true;
            if (Event->GetMethod() != HTTP_METHOD_POST) {
                Status = "error";
                return true;
            }
            auto value = params.Get("DefaultTabletLimit");
            auto tabletLimits = SplitString(params.Get("DefaultTabletLimit"), ";");
            for (TStringBuf limit : tabletLimits) {
                TStringBuf tabletType = limit.NextTok(':');
                TTabletTypes::EType type = ParseTabletType(TString(tabletType));
                auto maxCount = TryFromString<ui64>(limit);
                if (type == TTabletTypes::TypeInvalid || !maxCount) {
                    continue;
                }
                auto* protoLimit = Self->DatabaseConfig.AddDefaultTabletLimit();
                protoLimit->SetType(type);
                protoLimit->SetMaxCount(*maxCount);
            }

            configUpdates["DefaultTabletLimit"] = value;

            // Get rid of duplicates & default values
            google::protobuf::RepeatedPtrField<NKikimrConfig::THiveTabletLimit> cleanTabletLimits;
            auto* dirtyTabletLimits = Self->DatabaseConfig.MutableDefaultTabletLimit();
            std::unordered_set<TTabletTypes::EType> tabletTypes;
            for (auto it = dirtyTabletLimits->rbegin(); it != dirtyTabletLimits->rend(); ++it) {
                auto tabletType = it->GetType();
                if (tabletTypes.contains(tabletType)) {
                    continue;
                }
                tabletTypes.insert(tabletType);
                if (it->GetMaxCount() != TNodeInfo::MAX_TABLET_COUNT_DEFAULT_VALUE) {
                    cleanTabletLimits.Add(std::move(*it));
                }
            }
            cleanTabletLimits.Swap(dirtyTabletLimits);
        }

        if (ChangeRequest && !Status) {
            Self->BuildCurrentConfig();
            PreviousBridgeTabletPlacement = previousConfig.GetBridgeTabletPlacement();
            db.Table<Schema::State>().Key(TSchemeIds::State::DefaultState).Update<Schema::State::Config>(Self->DatabaseConfig);
            Self->ProcessWaitQueue();
            const google::protobuf::Descriptor* descriptor = NKikimrConfig::THiveConfig::GetDescriptor();
            const google::protobuf::Reflection* reflection = NKikimrConfig::THiveConfig::GetReflection();
            for (int i = 0; i < descriptor->field_count(); ++i) {
                const google::protobuf::FieldDescriptor* field = descriptor->field(i);
                // a database override that appeared or disappeared is logged even when the effective value is the same:
                // an added override pins the value against later CMS changes, a reset one lets them through again
                const bool hadOverride = !field->is_repeated() && reflection->HasField(previousDatabaseConfig, field);
                const bool hasOverride = !field->is_repeated() && reflection->HasField(Self->DatabaseConfig, field);
                const bool added = !hadOverride && hasOverride;
                const bool reset = hadOverride && !hasOverride;
                TString from = GetHiveConfigFieldText(previousConfig, field);
                TString to = GetHiveConfigFieldText(Self->CurrentConfig, field);
                if (from != to || added || reset) {
                    AddChange(TStringBuilder() << field->name() << ": " << from << " -> " << to
                        << (added ? " (override added)" : "")
                        << (reset ? " (reset to default)" : ""));
                }
            }
        }
        if (resetAllowedMetrics) {
            ChangeRequest = true;
            if (Event->GetMethod() != HTTP_METHOD_POST) {
                Status = "error";
                return true;
            }
            auto& jsonReset = jsonOperation["AllowedMetricsReset"];
            for (const auto& [type, metrics] : Self->TabletTypeAllowedMetrics) {
                jsonReset.AppendValue(GetTabletTypeShortName(type));
                db.Table<Schema::TabletTypeMetrics>().Key(type).Delete();
                AddChange(TStringBuilder() << "AllowedMetrics[" << GetTabletTypeShortName(type) << "]: " << GetAllowedMetricsText(metrics) << " -> default");
            }
            Self->TabletTypeAllowedMetrics.clear();
        }
        if (params.contains("allowedMetrics")) {
            auto& jsonAllowedMetrics = jsonOperation["AllowedMetricsUpdate"];
            TVector<TString> allowedMetrics = SplitString(params.Get("allowedMetrics"), ";");
            for (TStringBuf tabletAllowedMetrics : allowedMetrics) {
                TStringBuf tabletType = tabletAllowedMetrics.NextTok(':');
                TTabletTypes::EType type = ParseTabletType(TString(tabletType));
                if (type != TTabletTypes::TypeInvalid) {
                    static const TVector<i64> metricsPos = {
                        NKikimrTabletBase::TMetrics::kCPUFieldNumber,
                        NKikimrTabletBase::TMetrics::kMemoryFieldNumber,
                        NKikimrTabletBase::TMetrics::kNetworkFieldNumber
                    };
                    if (tabletAllowedMetrics.size() == metricsPos.size()) {
                        TVector<i64> metrics = Self->GetTabletTypeAllowedMetricIds(type);
                        const TString previousMetrics = GetAllowedMetricsText(metrics);
                        bool changed = false;
                        for (ui32 pos = 0; pos < metricsPos.size(); ++pos) {
                            auto id = metricsPos[pos];
                            auto it = std::find(metrics.begin(), metrics.end(), id);
                            if (tabletAllowedMetrics[pos] == '1' && it == metrics.end()) {
                                metrics.emplace_back(id);
                                changed = true;
                            }
                            if (tabletAllowedMetrics[pos] == '0' && it != metrics.end()) {
                                metrics.erase(it);
                                changed = true;
                            }
                        }
                        if (changed) {
                            ChangeRequest = true;
                            if (Event->GetMethod() != HTTP_METHOD_POST) {
                                Status = "error";
                                return true;
                            }
                            NJson::TJsonValue jsonUpdate;
                            jsonUpdate["Type"] = tabletType;
                            const auto* descriptor = NKikimrTabletBase::TMetrics::descriptor();
                            auto& jsonMetrics = jsonUpdate["AllowedMetrics"];
                            for (auto metricNum : metrics) {
                                const auto* field = descriptor->FindFieldByNumber(metricNum);
                                if (field) {
                                    jsonMetrics.AppendValue(field->name());
                                } else {
                                    jsonMetrics.AppendValue(metricNum);
                                }
                            }
                            jsonAllowedMetrics.AppendValue(std::move(jsonUpdate));
                            db.Table<Schema::TabletTypeMetrics>().Key(type).Update<Schema::TabletTypeMetrics::AllowedMetricIDs>(metrics);
                            Self->TabletTypeAllowedMetrics[type] = metrics;
                            AddChange(TStringBuilder() << "AllowedMetrics[" << tabletType << "]: " << previousMetrics << " -> " << GetAllowedMetricsText(metrics));
                        }
                    }
                }
            }
        }

        if (ChangeRequest) {
            if (!Changes.empty()) {
                jsonOperation["Changes"] = TString(Changes);
            }
            WriteOperation(db, jsonOperation, "Hive UI: settings changed");
        }
        return true;
    }

    static TString TypeListText(const NKikimrConfig::THiveConfig& config) {
        std::vector<TTabletTypes::EType> types;
        for (auto type : config.GetBalancerIgnoreTabletTypes()) {
            if (IsValidTabletType(static_cast<TTabletTypes::EType>(type))) {
                types.push_back(static_cast<TTabletTypes::EType>(type));
            }
        }
        MakeTabletTypeSet(types);
        TVector<TString> names;
        for (auto type : types) {
            names.push_back(TTabletTypes::TypeToStr(type));
        }
        return JoinStrings(names, ";");
    }

    NJson::TJsonValue SettingsJson() const {
        NJson::TJsonValue result;
        result["status"] = Status.value_or("ok");
        const auto* descriptor = Self->CurrentConfig.GetDescriptor();
        const auto* reflection = Self->CurrentConfig.GetReflection();
        auto& settings = result["settings"];
        for (int i = 0; i < descriptor->field_count(); ++i) {
            const auto* field = descriptor->field(i);
            if (field->is_repeated()) {
                continue;
            }
            TString value;
            switch (field->cpp_type()) {
            case google::protobuf::FieldDescriptor::CPPTYPE_UINT64:
                value = ToString(reflection->GetUInt64(Self->CurrentConfig, field));
                break;
            case google::protobuf::FieldDescriptor::CPPTYPE_DOUBLE:
                value = ToString(reflection->GetDouble(Self->CurrentConfig, field));
                break;
            case google::protobuf::FieldDescriptor::CPPTYPE_BOOL:
                value = reflection->GetBool(Self->CurrentConfig, field) ? "1" : "0";
                break;
            case google::protobuf::FieldDescriptor::CPPTYPE_ENUM:
                value = ToString(reflection->GetEnumValue(Self->CurrentConfig, field));
                break;
            default:
                continue;
            }
            auto& setting = settings[field->name()];
            setting["value"] = value;
            setting["overridden"] = reflection->HasField(Self->DatabaseConfig, field);
        }
        auto& types = settings["BalancerIgnoreTabletTypes"];
        types["value"] = TypeListText(Self->DatabaseConfig);
        types["effective"] = TypeListText(Self->CurrentConfig);
        types["overridden"] = Self->DatabaseConfig.BalancerIgnoreTabletTypesSize() != 0;
        auto& metrics = result["allowedMetrics"];
        const auto* typeDescriptor = TTabletTypes::EType_descriptor();
        for (int i = 0; i < typeDescriptor->value_count(); ++i) {
            auto type = static_cast<TTabletTypes::EType>(typeDescriptor->value(i)->number());
            if (!IsValidTabletType(type)) {
                continue;
            }
            const auto& ids = Self->GetTabletTypeAllowedMetricIds(type);
            TString bits;
            for (int id : {
                    NKikimrTabletBase::TMetrics::kCPUFieldNumber,
                    NKikimrTabletBase::TMetrics::kMemoryFieldNumber,
                    NKikimrTabletBase::TMetrics::kNetworkFieldNumber,
            }) {
                bits += Find(ids, id) != ids.end() ? '1' : '0';
            }
            metrics[GetTabletTypeShortName(type)] = bits;
        }
        result["allowedMetricsOverridden"] = !Self->TabletTypeAllowedMetrics.empty();
        auto& limits = result["tabletLimits"];
        limits.SetType(NJson::JSON_MAP);
        for (const auto& [type, limit] : Self->TabletLimit) {
            limits[ToString(static_cast<ui32>(type))] = ToString(limit.GetMaxCount());
        }
        return result;
    }

    void Complete(const TActorContext& ctx) override {
        if (PreviousBridgeTabletPlacement) {
            Self->OnBridgeTabletPlacementChanged(*PreviousBridgeTabletPlacement);
        }
        if (ChangeRequest) {
            if (!ValidationError.empty()) {
                NJson::TJsonValue result;
                result["status"] = "error";
                result["error"] = ValidationError;
                ctx.Send(Source, MakeRawHttpEvent(THttpStatus::BAD_REQUEST, NJson::WriteJson(result, false)));
            } else {
                ctx.Send(Source, new NMon::TEvRemoteJsonInfoRes(NJson::WriteJson(SettingsJson(), false)));
            }
        } else if (GetParams(Event.Get()).Get("format") == "json") {
            ctx.Send(Source, new NMon::TEvRemoteJsonInfoRes(NJson::WriteJson(SettingsJson(), false)));
        } else {
            TStringStream str;
            RenderHTMLPage(str, ctx);
            ctx.Send(Source, new NMon::TEvRemoteHttpInfoRes(str.Str()));
        }
    }

    static TString GetEnumValueCommonPrefix(const google::protobuf::EnumDescriptor* enumField) {
        TString base = enumField->value(0)->name();
        for (int n = 1; n < enumField->value_count(); ++n) {
            TString name = enumField->value(n)->name();
            if (base.size() > name.size()) {
                base.resize(name.size());
            }
            while (base.size() > 0 && base.back() != name[base.size() - 1]) {
                base.resize(base.size() - 1);
            }
        }
        return base;
    }

    static TString BuildParamTooltip(const google::protobuf::FieldDescriptor* field) {
        TStringBuilder tooltip;
        const TString& description = field->options().GetExtension(NKikimrConfig::THiveConfig::ParamDescription);
        if (!description.empty()) {
            tooltip << EncodeHtmlPcdata(description);
        }
        if (field->cpp_type() == google::protobuf::FieldDescriptor::CPPTYPE_ENUM) {
            const google::protobuf::EnumDescriptor* enumField = field->enum_type();
            if (int valuesCount = enumField->value_count()) {
                TString base = GetEnumValueCommonPrefix(enumField);
                for (int n = 0; n < valuesCount; ++n) {
                    const google::protobuf::EnumValueDescriptor* enumDescr = enumField->value(n);
                    const TString& valueDescription = enumDescr->options().GetExtension(NKikimrConfig::THiveConfig::EnumDescription);
                    if (!valueDescription.empty()) {
                        if (!tooltip.empty()) {
                            tooltip << "<br>";
                        }
                        tooltip << "<b>" << enumDescr->name().substr(base.size()) << "</b> - " << EncodeHtmlPcdata(valueDescription);
                    }
                }
            }
        }
        return tooltip;
    }

    static TString BuildDescriptionIcon(const google::protobuf::FieldDescriptor* field) {
        TString descriptionIcon;
        if (TString tooltip = BuildParamTooltip(field)) {
            // the tooltip is HTML, so it is escaped twice: entities decoded on attribute parsing
            // are rendered as HTML by the bootstrap tooltip (data-html)
            descriptionIcon = TStringBuilder() << " <button type='button' aria-label='Help for " << EncodeHtmlPcdata(field->name())
                << "' style='cursor:help;border:0;background:transparent;padding:0;font:inherit' data-toggle='tooltip' data-html='true' title='"
                << EncodeHtmlPcdata(tooltip) << "'>&#9432;</button>";
        }
        return descriptionIcon;
    }

    void ShowConfig(IOutputStream& out, const TString& param) {
        const google::protobuf::Reflection* reflection = Self->DatabaseConfig.GetReflection();
        const google::protobuf::FieldDescriptor* field = Self->DatabaseConfig.GetDescriptor()->FindFieldByName(param);
        if (reflection != nullptr && field != nullptr) {
            NKikimrConfig::THiveConfig defaultConfig;
            bool localOverrided = reflection->HasField(Self->DatabaseConfig, field);

            const TString descriptionIcon = BuildDescriptionIcon(field);
            out << "<div class='row'>";
            if (localOverrided) {
                out << "<div class='col-sm-3' style='padding-top:12px;text-align:right'><label for='" << param << "'>" << param << "</label>" << descriptionIcon << ":</div>";
            } else {
                out << "<div class='col-sm-3' style='padding-top:12px;text-align:right'><label for='" << param << "' style='font-weight:normal'>" << param << "</label>" << descriptionIcon << ":</div>";
            }

            switch (field->cpp_type()) {
            case google::protobuf::FieldDescriptor::CPPTYPE_DOUBLE:
                {
                    out << "<div class='col-sm-2' style='padding-top:5px'><input id='" << param << "' class='form-control' type='number' step='any' style='max-width:170px' value='"
                        << reflection->GetDouble(Self->CurrentConfig, field) << "' oninput='edit(this);' onchange='edit(this);'></div>";
                    out << "<div class='col-sm-1'><button type='button' class='btn' style='margin-top:5px' onclick='applyVal(this, \"" << param << "\");' disabled='true'>Apply</button></div>";
                    out << "<div class='col-sm-1'><button type='button' class='btn' style='margin-top:5px' onclick='resetVal(this, \"" << param << "\");' " << (localOverrided ? "" : "disabled='true'") << ">Reset</button></div>";
                    if (reflection->HasField(Self->ClusterConfig, field)) {
                        out << "<div id='CMS" << param << "' class='col-sm-2' style='padding-top:12px'>" << reflection->GetDouble(Self->ClusterConfig, field) << "</div>";
                    } else {
                        out << "<div id='CMS" << param << "' class='col-sm-2' style='padding-top:12px'>-</div>";
                    }
                    out << "<div id='Default" << param << "' class='col-sm-2' style='padding-top:12px'>" << reflection->GetDouble(defaultConfig, field) << "</div>";
                }
                break;
            case google::protobuf::FieldDescriptor::CPPTYPE_UINT64:
                {
                    out << "<div class='col-sm-2' style='padding-top:5px'><input id='" << param << "' class='form-control' type='text' inputmode='numeric' style='max-width:170px' value='"
                        << reflection->GetUInt64(Self->CurrentConfig, field) << "' oninput='edit(this);' onchange='edit(this);'></div>";
                    out << "<div class='col-sm-1'><button type='button' class='btn' style='margin-top:5px' onclick='applyUint64Val(this, \"" << param << "\");' disabled='true'>Apply</button></div>";
                    out << "<div class='col-sm-1'><button type='button' class='btn' style='margin-top:5px' onclick='resetVal(this, \"" << param << "\");' " << (localOverrided ? "" : "disabled='true'") << ">Reset</button></div>";
                    if (reflection->HasField(Self->ClusterConfig, field)) {
                        out << "<div id='CMS" << param << "' class='col-sm-2' style='padding-top:12px'>" << reflection->GetUInt64(Self->ClusterConfig, field) << "</div>";
                    } else {
                        out << "<div id='CMS" << param << "' class='col-sm-2' style='padding-top:12px'>-</div>";
                    }
                    out << "<div id='Default" << param << "' class='col-sm-2' style='padding-top:12px'>" << reflection->GetUInt64(defaultConfig, field) << "</div>";
                }
                break;
            case google::protobuf::FieldDescriptor::CPPTYPE_BOOL:
                {
                    out << "<div class='col-sm-2' style='padding-top:5px'><input id='" << param << "' class='form-control' type='checkbox' style='width:20px;height:20px'"
                        << (reflection->GetBool(Self->CurrentConfig, field) ? " checked" : "") << " oninput='edit(this);' onchange='edit(this);'></div>";
                    out << "<div class='col-sm-1'><button type='button' class='btn' style='margin-top:5px' onclick=\"applyVal(this, '" << param << "', $('#" << param << "').is(':checked') ? 1 : 0);\" disabled='true'>Apply</button></div>";
                    out << "<div class='col-sm-1'><button type='button' class='btn' style='margin-top:5px' onclick=\"resetVal(this, '" << param << "'," << (reflection->GetBool(Self->ClusterConfig, field) ? "true" : "false") << ");\" " << (localOverrided ? "" : "disabled='true'") << ">Reset</button></div>";
                    if (reflection->HasField(Self->ClusterConfig, field)) {
                        out << "<div id='CMS" << param << "' class='col-sm-2' style='padding-top:12px'>" << (reflection->GetBool(Self->ClusterConfig, field) ? "true" : "false") << "</div>";
                    } else {
                        out << "<div id='CMS" << param << "' class='col-sm-2' style='padding-top:12px'>-</div>";
                    }
                    out << "<div id='Default" << param << "' class='col-sm-2' style='padding-top:12px'>" << (reflection->GetBool(defaultConfig, field) ? "true" : "false") << "</div>";
                }
                break;
            case google::protobuf::FieldDescriptor::CPPTYPE_ENUM:
                {
                    int enumvalue = reflection->GetEnumValue(Self->CurrentConfig, field);
                    const google::protobuf::EnumDescriptor* enumfield = field->enum_type();
                    out << "<div class='col-sm-2' style='padding-top:5px'><select id='" << param << "' style='max-width:170px;margin-top:7px' onchange='edit(this);'>";
                    TString base = GetEnumValueCommonPrefix(enumfield);
                    for (int n = 0; n < enumfield->value_count(); ++n) {
                        const google::protobuf::EnumValueDescriptor* enumdescr = enumfield->value(n);
                        out << "<option value=" << enumdescr->number() << (enumvalue == enumdescr->number() ? " selected" : "") << ">"
                            << enumdescr->name().substr(base.size())
                            << "</option>";
                    }
                    out << "</select></div>";
                    int defaultenumvalue = reflection->GetEnumValue(Self->ClusterConfig, field);
                    out << "<div class='col-sm-1'><button type='button' class='btn' style='margin-top:5px' onclick='applyVal(this, \"" << param << "\");' disabled='true'>Apply</button></div>";
                    out << "<div class='col-sm-1'><button type='button' class='btn' style='margin-top:5px' onclick='resetVal(this, \"" << param << "\"," << enumfield->FindValueByNumber(defaultenumvalue)->number() << ");' " << (localOverrided ? "" : "disabled='true'") << ">Reset</button></div>";
                    if (reflection->HasField(Self->ClusterConfig, field)) {
                        out << "<div id='CMS" << param << "' class='col-sm-2' style='padding-top:12px'>" << enumfield->FindValueByNumber(defaultenumvalue)->name().substr(base.size()) << "</div>";
                    } else {
                        out << "<div id='CMS" << param << "' class='col-sm-2' style='padding-top:12px'>-</div>";
                    }
                    out << "<div id='Default" << param << "' class='col-sm-2' style='padding-top:12px'>" << enumfield->FindValueByNumber(reflection->GetEnumValue(defaultConfig, field))->name().substr(base.size()) << "</div>";
                }
                break;
            default:
                break;
            }

            out << "</div>";
        }
    }

    void ShowConfigForBalancerIgnoreTabletTypes(IOutputStream& out) {
        // value of protobuf type "repeated field of ETabletTypes::EType"
        // is represented as a single string build from list delimited type names

        const TString param("BalancerIgnoreTabletTypes");

        NKikimrConfig::THiveConfig builtinConfig;
        auto builtinDefault = TypeListText(builtinConfig);
        auto clusterDefault = TypeListText(Self->ClusterConfig);
        auto currentValue = TypeListText(Self->DatabaseConfig);

        bool localOverridden = !currentValue.empty();
        const auto* field = Self->DatabaseConfig.GetDescriptor()->FindFieldByName(param);
        const TString descriptionIcon = field ? BuildDescriptionIcon(field) : TString();

        out << "<div class='row'>";
        {
            // mark if value is changed locally
            out << "<div class='col-sm-3' style='padding-top:12px;text-align:right'>"
                << "<label for='" << param << "'"
                << (localOverridden ? "" : " style='font-weight:normal'")
                << ">" << param << ":</label>"
                 << descriptionIcon << ":</div>";
            // editable current value
            out << "<div class='col-sm-2' style='padding-top:5px'>"
                << "<input id='" << param << "' style='max-width:170px;margin-top:7px' oninput='edit(this);' onchange='edit(this);'"
                << " value='" << currentValue << "' aria-describedby='effectiveBalancerIgnoreTabletTypes'>"
                << "<small>Local additions; CMS types remain included.</small>"
                << "<div id='effectiveBalancerIgnoreTabletTypes'>Effective: " << TypeListText(Self->CurrentConfig) << "</div></div>";
            // apply button
            out << "<div class='col-sm-1'><button type='button' class='btn' style='margin-top:5px' onclick='applyVal(this, \"" << param << "\");' disabled='true'>Apply</button></div>";
            // reset button
            out << "<div class='col-sm-1'><button type='button' class='btn' style='margin-top:5px' onclick='resetVal(this, \"" << param << "\");' " << (localOverridden ? "" : "disabled='true'") << ">Reset</button></div>";
            // show cluster default
            out << "<div id='CMS" << param << "' class='col-sm-2' style='padding-top:12px'>"
                << clusterDefault
                << "</div>";
            // show builtin default
            out << "<div id='Default" << param << "' class='col-sm-2' style='padding-top:12px'>"
                << builtinDefault
                << "</div>";
        }
        out << "</div>";
    }


    void RenderHTMLPage(IOutputStream& out, const TActorContext&/* ctx*/) {
        out << "<head></head><body>";
        out << GetHivePagesLine(Self->TabletID(), Event.Get());
        out << "<style>.tooltip-inner { max-width: 60vw; text-align: left; }</style>";
        out << "<script>$('.container > h2').html('Settings');</script>";
        out << "<div class='form-group'>";
        out << "<div class='row' style='margin-bottom:10px;font-weight:bold'><div class='col-sm-3'></div><div class='col-sm-2'>Current</div><div class='col-sm-2'></div><div class='col-sm-2'>CMS</div><div class='col-sm-2'>Default</div></div>";

        ShowConfig(out, "MaxTabletsScheduled");
        ShowConfig(out, "MaxBootBatchSize");
        ShowConfig(out, "DrainInflight");
        ShowConfig(out, "MinScatterToBalance");
        ShowConfig(out, "MinCPUScatterToBalance");
        ShowConfig(out, "MinMemoryScatterToBalance");
        ShowConfig(out, "MinNetworkScatterToBalance");
        ShowConfig(out, "MinCounterScatterToBalance");
        ShowConfig(out, "MinNodeUsageToBalance");
        ShowConfig(out, "MaxNodeUsageToKick");
        ShowConfig(out, "NodeUsageRangeToKick");
        ShowConfig(out, "ResourceChangeReactionPeriod");
        ShowConfig(out, "TabletKickCooldownPeriod");
        ShowConfig(out, "NodeSelectStrategy");
        ShowConfig(out, "SpreadNeighbours");
        ShowConfig(out, "MaxResourceCPU");
        ShowConfig(out, "MaxResourceMemory");
        ShowConfig(out, "MaxResourceNetwork");
        ShowConfig(out, "MaxResourceCounter");
        ShowConfig(out, "DefaultUnitIOPS");
        ShowConfig(out, "DefaultUnitThroughput");
        ShowConfig(out, "DefaultUnitSize");
        ShowConfig(out, "StorageBalanceStrategy");
        ShowConfig(out, "StorageSafeMode");
        ShowConfig(out, "StorageSelectStrategy");
        ShowConfig(out, "MinPeriodBetweenReassign");
        ShowConfig(out, "MetricsWindowSize");
        ShowConfig(out, "ResourceOvercommitment");
        ShowConfig(out, "NodeBalanceStrategy");
        ShowConfig(out, "TabletBalanceStrategy");
        ShowConfig(out, "MinPeriodBetweenBalance");
        ShowConfig(out, "BalancerInflight");
        ShowConfig(out, "MaxMovementsOnAutoBalancer");
        ShowConfig(out, "ContinueAutoBalancer");
        ShowConfig(out, "MinPeriodBetweenEmergencyBalance");
        ShowConfig(out, "EmergencyBalancerInflight");
        ShowConfig(out, "MaxMovementsOnEmergencyBalancer");
        ShowConfig(out, "ContinueEmergencyBalancer");
        ShowConfig(out, "CheckMoveExpediency");
        ShowConfig(out, "SpaceUsagePenaltyThreshold");
        ShowConfig(out, "SpaceUsagePenalty");
        ShowConfig(out, "WarmUpBootWaitingPeriod");
        ShowConfig(out, "MaxWarmUpPeriod");
        ShowConfig(out, "WarmUpEnabled");
        ShowConfig(out, "ObjectImbalanceToBalance");
        ShowConfig(out, "DataCenterImbalanceToBalance");
        ShowConfig(out, "MaxMovementsOnDataCenterBalancer");
        ShowConfig(out, "ChannelBalanceStrategy");
        ShowConfig(out, "MaxChannelHistorySize");
        ShowConfig(out, "StorageInfoRefreshFrequency");
        ShowConfig(out, "MinStorageScatterToBalance");
        ShowConfig(out, "MinGroupUsageToBalance");
        ShowConfig(out, "StorageBalancerInflight");
        ShowConfig(out, "LessSystemTabletsMoves");
        ShowConfigForBalancerIgnoreTabletTypes(out);
        ShowConfig(out, "ScaleRecommendationRefreshFrequency");
        ShowConfig(out, "ScaleOutWindowSize");
        ShowConfig(out, "ScaleInWindowSize");
        ShowConfig(out, "TargetTrackingCPUMargin");
        ShowConfig(out, "DryRunTargetTrackingCPU");
        ShowConfig(out, "NodeRestartsForPenalty");
        ShowConfig(out, "NodeRestartPenaltyCooldownSeconds");
        ShowConfig(out, "BalanceCountersRefreshFrequency");
        ShowConfig(out, "DataCenterChangeReactionPeriod");
        ShowConfig(out, "TabletEventHistorySize");
        ShowConfig(out, "NodeEventHistorySize");
        ShowConfig(out, "CountersExportMode");
        ShowConfig(out, "BridgeTabletPlacement");
        ShowConfig(out, "ExcludeSharedCacheFromNodeMemoryUsage");

        out << "<div class='row' id='allowedMetrics' style='margin-top:40px'>";
        bool allowedMetricsLocalOverridden = !Self->TabletTypeAllowedMetrics.empty();
        out << "<div class='col-sm-2' style='padding-top:30px;text-align:right'><label for='allowedMetrics'";
        if (!allowedMetricsLocalOverridden) {
            out << " style='font-weight:normal'";
        }
        out << ">AllowedMetrics:</label></div>";
        out << "<div class='col-sm-3' style='padding-top:5px'><table>";
        out << "<tr><th style='padding:2px 10px'>Tablet</th><th style='padding:2px 10px'>Cnt</th><th style='padding:2px 10px'>CPU</th><th style='padding:2px 10px'>Mem</th><th style='padding:2px 10px'>Net</th></tr>";
        for (TTabletTypes::EType tabletType : {
             TTabletTypes::DataShard,
             TTabletTypes::Coordinator,
             TTabletTypes::Mediator,
             TTabletTypes::SchemeShard,
             TTabletTypes::Hive,
             TTabletTypes::Kesus,
             TTabletTypes::KeyValue,
             TTabletTypes::PersQueue,
             TTabletTypes::PersQueueReadBalancer,
             TTabletTypes::NodeBroker,
             TTabletTypes::TestShard,
             TTabletTypes::BlobDepot,
             TTabletTypes::ColumnShard,
             TTabletTypes::FileStore,
             TTabletTypes::BlockStoreVolume,
        }) {
            const TVector<i64>& allowedMetrics = Self->GetTabletTypeAllowedMetricIds(tabletType);
            out << "<tr>"
                   "<td title='" << TTabletTypes::EType_Name(tabletType) << "'>" << GetTabletTypeShortName(tabletType) << "</td>";
            const TString typeName = TTabletTypes::TypeToStr(tabletType);
            out << "<td><input class='form-control' type='checkbox' checked disabled aria-label='"
                << typeName << " Counter' style='width:20px;height:20px;margin:2px auto'></td>";
            for (const auto& [name, id] : std::initializer_list<std::pair<TStringBuf, int>>{
                {"CPU", NKikimrTabletBase::TMetrics::kCPUFieldNumber},
                {"Memory", NKikimrTabletBase::TMetrics::kMemoryFieldNumber},
                {"Network", NKikimrTabletBase::TMetrics::kNetworkFieldNumber},
            }) {
                out << "<td><input class='form-control' type='checkbox' aria-label='" << typeName << " " << name << "'";
                if (Find(allowedMetrics, id) != allowedMetrics.end()) {
                    out << " checked";
                }
                out << " style='width:20px;height:20px;margin:2px auto' onchange='edit(this);'></td>";
            }
            out << "</tr>";
        }
        out << "</table></div>";
        out << "<div class='col-sm-1' style='padding-top:22px'><button type='button' class='btn' style='margin-top:5px' onclick='applyTab(this);' disabled='true'>Apply</button></div>";
        out << "<div class='col-sm-1' style='padding-top:22px'><button type='button' class='btn' style='margin-top:5px' onclick='resetTab(this);' " << (allowedMetricsLocalOverridden ? "" : "disabled='true'") << ">Reset all types</button></div>";
        out << "</div>";

        out << "</div>";

        out << "<script>var initialSettings = " << NJson::WriteJson(SettingsJson(), false) << ";</script>";
        out << R"___(
               <script>
               function configValue(input) {
                   return input.is(':checkbox') ? (input.prop('checked') ? '1' : '0') : input.val();
               }

               function setConfigValue(input, value) {
                   if (input.is(':checkbox')) {
                       input.prop('checked', value === '1');
                   } else {
                       input.val(value);
                   }
               }

               function configButtons(row) {
                   return row.children('div').children('button');
               }

               function configStatus(row, message, error) {
                   var status = row.children('.settings-status');
                   if (!status.length) {
                       status = $('<div class="settings-status col-sm-12" role="status" aria-live="polite"></div>').appendTo(row);
                   }
                   status.toggleClass('text-danger', !!error).text(message);
               }

               function configDirty(row) {
                   return row.find('input:not(:disabled), select').toArray().some(function(element) {
                       return configValue($(element)) !== $(element).data('savedValue');
                   });
               }

               function refreshConfigButtons(row) {
                   var buttons = configButtons(row);
                   buttons.first().prop('disabled', !!row.data('configRequest') || !configDirty(row));
                   buttons.eq(1).prop('disabled', !!row.data('configRequest') || !row.data('overridden'));
               }

               function edit(element) {
                   var row = $(element).closest('.row');
                   row.data('editRevision', {});
                   refreshConfigButtons(row);
               }

               function readSetting(row, name, result, preserve) {
                   var setting = result.settings[name];
                   var input = $('#' + name);
                   input.data('savedValue', setting.value);
                   if (!preserve) {
                       setConfigValue(input, setting.value);
                   }
                   row.data('overridden', setting.overridden);
                   row.find('label').css('font-weight', setting.overridden ? '' : 'normal');
                   if (setting.effective !== undefined) {
                       $('#effective' + name).text('Effective: ' + (setting.effective || '(none)'));
                   }
               }

               function metricInputs(row) {
                   return $(row).find('td input:not(:disabled)');
               }

               function readMetrics(row, result, preserve) {
                   row.find('table tr').slice(1).each(function() {
                       var type = this.cells[0].textContent;
                       metricInputs(this).each(function(index) {
                           var input = $(this);
                           var value = result.allowedMetrics[type][index];
                           if (!preserve || !preserve(this)) {
                               setConfigValue(input, value);
                           }
                           input.data('savedValue', value);
                       });
                   });
                   row.data('overridden', result.allowedMetricsOverridden);
                   row.find('label').css('font-weight', result.allowedMetricsOverridden ? '' : 'normal');
               }

               $(function() {
                   $("[data-toggle='tooltip']").tooltip({container: 'body'}).on('click', function() {
                       $(this).tooltip('show');
                   }).on('keydown', function(event) {
                       if (event.key === 'Escape') {
                           $(this).tooltip('hide');
                       }
                   });
                   $.each(initialSettings.settings, function(name) {
                       var input = $('#' + name);
                       if (input.length) {
                           readSetting(input.closest('.row'), name, initialSettings, false);
                       }
                   });
                   readMetrics($('#allowedMetrics'), initialSettings);
               });

               function settingsRequestUrl(data) {
                   var url = new URL(document.URL);
                   url.hash = '';
                   $.each(data, function(name, value) {
                       url.searchParams.set(name, value);
                   });
                   return url.href;
               }

               function updateConfig(button, data, name, resetMetrics) {
                   var row = $(button).closest('.row');
                   if (row.data('configRequest')) {
                       return;
                   }
                   var revision = row.data('editRevision');
                   var submitted = new Map();
                   metricInputs(row).each(function() {
                       submitted.set(this, {value: configValue($(this)), dirty: configValue($(this)) !== $(this).data('savedValue')});
                   });
                   row.data('configRequest', true);
                   refreshConfigButtons(row);
                   configStatus(row, 'Saving...');
                   $.ajax({
                       type: 'POST',
                       url: settingsRequestUrl(data),
                       dataType: 'json',
                       success: function(result) {
                           var valid = result && result.status === 'ok' && (name
                               ? result.settings && result.settings[name] && typeof result.settings[name].value === 'string'
                                   && typeof result.settings[name].overridden === 'boolean'
                               : result.allowedMetrics && typeof result.allowedMetricsOverridden === 'boolean'
                                   && row.find('table tr').slice(1).toArray().every(function(tr) {
                                       var bits = result.allowedMetrics[tr.cells[0].textContent];
                                       return typeof bits === 'string' && /^[01]{3}$/.test(bits);
                                   }));
                           if (!valid) {
                               configStatus(row, result && result.error || 'Unexpected Settings response. Saved state was not confirmed.', true);
                               return;
                           }
                           if (name) {
                               readSetting(row, name, result, row.data('editRevision') !== revision);
                           } else {
                               readMetrics(row, result, function(element) {
                                   var sent = submitted.get(element);
                                   return configValue($(element)) !== sent.value || (resetMetrics && sent.dirty);
                               });
                           }
                           configStatus(row, configDirty(row) ? 'Saved. New edits are pending.' : 'Saved.');
                       },
                       error: function(xhr) {
                           configStatus(row, xhr.responseJSON && xhr.responseJSON.error || 'Request failed. Saved state was not confirmed.', true);
                       },
                       complete: function() {
                           row.removeData('configRequest');
                           refreshConfigButtons(row);
                       }
                   });
               }

               function applyUint64Val(button, name) {
                   var value = $('#' + name).val();
                   var digits = value.replace(/^0+/, '') || '0';
                   var max = /^(Tablet|Node)EventHistorySize$/.test(name) ? '5000' : '18446744073709551615';
                   var valid = value === '' || (/^[0-9]+$/.test(value) &&
                       (digits.length < max.length || (digits.length === max.length && digits <= max)));
                   if (!valid) {
                       configStatus($(button).closest('.row'), 'Enter an unsigned decimal integer up to ' + max + '.', true);
                       return;
                   }
                   applyVal(button, name);
               }

               function applyVal(button, name, val) {
                   var input = $('#' + name);
                   if (input[0].validity && !input[0].validity.valid) {
                       input[0].reportValidity();
                       configStatus(input.closest('.row'), 'Enter a complete, valid value.', true);
                       return;
                   }
                   var data = {};
                   data[name] = val === undefined ? input.val() : val;
                   updateConfig(button, data, name);
               }

               function resetVal(button, name) {
                   var data = {};
                   data[name] = '';
                   updateConfig(button, data, name);
               }

               function applyTab(button) {
                   var values = [];
                   $(button).closest('.row').find('table tr').slice(1).each(function() {
                       var bits = '';
                       metricInputs(this).each(function() {
                           var input = $(this);
                           bits += configValue(input) === input.data('savedValue') ? '-' : configValue(input);
                       });
                       if (bits !== '---') {
                           values.push(this.cells[0].textContent + ':' + bits);
                       }
                   });
                   if (values.length) {
                       updateConfig(button, {allowedMetrics: values.join(';')});
                   }
               }

               function resetTab(button) {
                   updateConfig(button, {resetAllowedMetrics: '1'}, undefined, true);
               }

               </script>
               )___";

        out << "</body>";
    }
};

class TTxMonEvent_TabletAvailability : public TTransactionBase<THive>, public TLoggedMonTransaction {
public:
    const TActorId Source;
    TAutoPtr<NMon::TEvRemoteHttpInfo> Event;
    bool ChangeRequest = false;
    TNodeId NodeId = 0;
    TNodeInfo* Node = nullptr;
    TString Status = THttpStatus::BAD_REQUEST;
    TString Error;

    TTxMonEvent_TabletAvailability(const TActorId &source, NMon::TEvRemoteHttpInfo::TPtr& ev, TSelf *hive)
        : TBase(hive)
        , TLoggedMonTransaction(ev, hive)
        , Source(source)
        , Event(ev->Release())
    {
    }

    TTxType GetTxType() const override { return NHive::TXTYPE_MON_TABLET_AVAILABILITY; }

    static TTabletTypes::EType ParseTabletType(const TString& str) {
        int parsed;
        if (!TryFromString(str, parsed) || !TTabletTypes::EType_IsValid(parsed)) {
            return TTabletTypes::TypeInvalid;
        }
        const auto type = static_cast<TTabletTypes::EType>(parsed);
        return IsValidTabletType(type) ? type : TTabletTypes::TypeInvalid;
    }

    bool Execute(TTransactionContext &txc, const TActorContext&) override {
        if (Event->GetMethod() != HTTP_METHOD_POST) {
            Error = "Must use POST request";
            return true;
        }
        const auto cgi = GetParams(Event.Get());
        if (!cgi.Has("node") || !ParseMonUnsigned(cgi, "node", NodeId)) {
            Error = "node is required and must be an unsigned integer";
            return true;
        }
        NIceDb::TNiceDb db(txc.DB);
        Node = Self->FindNode(NodeId);
        if (Node == nullptr) {
            Status = THttpStatus::NOT_FOUND;
            Error = TStringBuilder() << "Node " << NodeId << " not found";
            return true;
        }

        NJson::TJsonValue jsonOperation;
        jsonOperation["NodeId"] = NodeId;

        auto changeType = ParseTabletType(cgi.Get("changetype"));
        auto maxCount = TryFromString<ui64>(cgi.Get("maxcount"));
        auto resetType = ParseTabletType(cgi.Get("resettype"));
        if ((cgi.Has("changetype") && (changeType == TTabletTypes::TypeInvalid || !maxCount))
            || (cgi.Has("maxcount") && (!maxCount || changeType == TTabletTypes::TypeInvalid))
            || (cgi.Has("resettype") && resetType == TTabletTypes::TypeInvalid))
        {
            Error = "Invalid tablet type or maxcount";
            return true;
        }

        auto logAvailability = [&](TTabletTypes::EType type, TStringBuf action) {
            NJson::TJsonValue jsonUpdate;
            jsonUpdate["Type"] = GetTabletTypeShortName(type);
            jsonUpdate["RequestedAction"] = action;
            const auto restriction = Node->TabletAvailabilityRestrictions.find(type);
            const bool inherited = restriction == Node->TabletAvailabilityRestrictions.end();
            if (inherited) {
                jsonUpdate["MaxCount"] = "[default]";
            } else {
                jsonUpdate["MaxCount"] = restriction->second;
            }
            jsonUpdate["Inherited"] = inherited;
            jsonUpdate["EffectiveMaxCount"] = Node->GetMaxCountForTabletType(type);
            jsonOperation["TabletAvailability"].AppendValue(std::move(jsonUpdate));
        };

        TStringBuilder eventDetails;
        if (changeType != TTabletTypes::TypeInvalid && maxCount) {
            ChangeRequest = true;
            eventDetails << "type=" << GetTabletTypeShortName(changeType) << " maxCount=" << *maxCount << " ";
            db.Table<Schema::TabletAvailabilityRestrictions>().Key(NodeId, changeType).Update<Schema::TabletAvailabilityRestrictions::MaxCount>(*maxCount);
            Node->SetTabletAvailabilityRestriction(changeType, *maxCount);
            logAvailability(changeType, "set");
        }
        // For types the node does not report, reset can only remove an existing restriction
        if (resetType != TTabletTypes::TypeInvalid
            && (Node->TabletAvailability.contains(resetType) || Node->TabletAvailabilityRestrictions.contains(resetType)))
        {
            ChangeRequest = true;
            eventDetails << "type=" << GetTabletTypeShortName(resetType) << " maxCount=default ";
            if (Node->ResetTabletAvailabilityRestriction(resetType)) {
                db.Table<Schema::TabletAvailabilityRestrictions>()
                  .Key(NodeId, resetType)
                  .Update<Schema::TabletAvailabilityRestrictions::MaxCount>(TNodeInfo::MAX_TABLET_COUNT_DEFAULT_VALUE);
            } else {
                db.Table<Schema::TabletAvailabilityRestrictions>()
                  .Key(NodeId, resetType)
                  .Delete();
            }
            logAvailability(resetType, "reset");
        }
        if (ChangeRequest) {
            Self->ObjectDistributions.RemoveNode(*Node);
            Self->ObjectDistributions.AddNode(*Node);
            Self->ProcessWaitQueue();
            WriteOperation(db, jsonOperation, "Hive UI: tablet availability restrictions changed");
            Self->RecordNodeEvent(*Node, EHiveEventType::AvailabilityChanged, EHiveEventReason::MonitoringRequest, eventDetails << "user=" << GetUserForLog());
        }
        return true;
    }

    void Complete(const TActorContext& ctx) override {
        if (ChangeRequest) {
            ctx.Send(Source, new NMon::TEvRemoteJsonInfoRes(R"({"status":"ok"})"));
        } else {
            NJson::TJsonValue result;
            result["status"] = "error";
            result["error"] = Error.empty() ? TString("No tablet availability restriction to change") : Error;
            ctx.Send(Source, MakeRawHttpEvent(Status, NJson::WriteJson(result, false)));
        }
    }

};



class TTxMonEvent_Landing : public TTransactionBase<THive> {
public:
    const TActorId Source;
    TAutoPtr<NMon::TEvRemoteHttpInfo> Event;
    TCgiParameters Cgi;

    TTxMonEvent_Landing(const TActorId &source, NMon::TEvRemoteHttpInfo::TPtr& ev, TSelf *hive)
        : TBase(hive)
        , Source(source)
        , Event(ev->Release())
        , Cgi(GetParams(Event.Get()))
    {}

    TTxType GetTxType() const override { return NHive::TXTYPE_MON_LANDING; }

    bool Execute(TTransactionContext &txc, const TActorContext& ctx) override {
        Y_UNUSED(txc);
        TStringStream str;
        RenderHTMLPage(str);
        ctx.Send(Source, new NMon::TEvRemoteHttpInfoRes(str.Str()));
        return true;
    }

    void Complete(const TActorContext& ctx) override {
        Y_UNUSED(ctx);
    }

    void RenderHTMLPage(IOutputStream &out) {
        ui64 runningTablets = 0;
        ui64 aliveNodes = 0;

        for (const auto& pr : Self->Tablets) {
            if (pr.second.IsRunning() || pr.second.IsLockedToActor()) {
                ++runningTablets;
            }
            for (const auto& sl : pr.second.Followers) {
                if (sl.IsRunning()){
                    ++runningTablets;
                }
            }

        }
        for (const auto& pr : Self->Nodes) {
            if (pr.second.IsAlive()) {
                ++aliveNodes;
            }
        }

        out << "<head>";
        out << "<style>";
        out << "table.simple-table1 th { text-align: center; }";
        out << "table.simple-table1 td { padding: 1px 3px; }";
        out << "table.simple-table1 td:nth-child(1) { text-align: right; }";
        out << "table.simple-table2 th { text-align: right; }";
        out << "table.simple-table2 tr:nth-child(1) > th:nth-child(2) { text-align: left; }";
        out << "table.simple-table2 tr:nth-child(1) > th:nth-child(3) { text-align: left; }";
        out << "table.simple-table2 tr:nth-child(1) > th:nth-child(4) { text-align: left; }";
        out << "table.simple-table2 td { text-align: right; }";
        out << "table.simple-table2 td:nth-child(2) { text-align: left; }";
        out << "table.simple-table2 td:nth-child(3) { text-align: left; }";
        out << "table.simple-table2 td:nth-child(4) { text-align: left; }";
        out << "table.simple-table3 td { padding: 1px 3px; text-align: right; }";
        out << "table.simple-table3 th { text-align: center; }";
        out << ".table-hover tbody tr:hover > td { background-color: #9dddf2; }";
        out << ".blinking { animation:blinkingText 0.8s infinite; }";
        out << "@keyframes blinkingText { 0% { color: #000; } 49% { color: #000; } 60% { color: transparent; } 99% { color:transparent; } 100% { color: #000; } }";
        out <<  ".box { border: 1px solid grey; border-radius: 5px; padding-left: 2px; padding-right: 2px; display: inline-block; font: 11px Arial; cursor: pointer }";
        out << ".box-disabled { text-decoration: line-through; }";
        out << ".hive-commands { display:flex; flex-wrap:wrap; gap:10px; }";
        out << ".hive-commands > div { flex:0 0 138px; }";
        out << "[role=button]:focus-visible { outline:2px solid #337ab7; outline-offset:2px; }";
        out << "</style>";
        out << "</head>";
        out << "<body>";
        out << "<div style='display:flex'><div style='min-width:220px'><table class='simple-table1'>";
        out << "<tr><th colspan='2'>Info</th></tr>";
        TSubDomainKey domainId = Self->GetMySubDomainKey();
        if (domainId) {
            out << "<tr><td><span id='alert-placeholder' class='glyphicon' style='height:14px'></span>" << "Tenant:" << "</td>";
            TDomainInfo* domainInfo = Self->FindDomain(domainId);
            out << "<td style='white-space:nowrap'><a id='tenant-path' style='font-family:monospace;vertical-align:middle' href='"
                << "?TabletID=" << domainId.GetSchemeShard()
                << "&amp;Page=PathInfo"
                << "&amp;OwnerPathId=" << domainId.GetSchemeShard()
                << "&amp;LocalPathId=" << domainId.GetPathId() << "'>";
            if (domainInfo && domainInfo->Path) {
                out << EncodeHtmlPcdata(domainInfo->Path);
            } else {
                out << domainId;
            }
            out << "</a>";
            if (domainInfo && domainInfo->Path.StartsWith('/')) {
                out << " <button type='button' class='btn btn-link btn-xs' title='Copy tenant path' aria-label='Copy tenant path' onclick='copyTenantPath()'>"
                       "<svg aria-hidden='true' style='display:block' width='14' height='14' viewBox='0 0 16 16' fill='none' stroke='currentColor' stroke-width='1.5'>"
                       "<path d='M4 10H2V2h8v2'/><rect x='5.5' y='5.5' width='8' height='9' rx='1'/></svg></button>";
            }
            out << "</td></tr>";
        }

        out << "<tr><td>" << "Nodes:" << "</td><td id='aliveNodes'>" << aliveNodes << "</td></tr>";
        out << "<tr><td>" << "Tablets:" << "</td><td id='runningTablets'>" << runningTablets << "</td></tr>";
        out << "<tr><td>" << "Boot Queue:" << "</td><td id='bootQueue'>" << Self->BootQueue.BootQueue.size() << "</td></tr>";
        out << "<tr><td>" << "Wait Queue:" << "</td><td id='waitQueue'>" << Self->BootQueue.WaitQueue.size() << "</td></tr>";
        out << "<tr><td>" << "Hive Uptime:" << "</td><td id='hiveUptime'>" << GetDurationString(TActivationContext::Now() - Self->StartTime()) << "</td></tr>";
        out << "</table></div>";
        out << "<div style='width:180px'><table class='simple-table1'>";
        out << "<tr><th colspan='2'>Totals</th></tr>";
        out << "<tr><td>Counter</td><td id='resourceTotalCounter'></td></tr>";
        out << "<tr><td>CPU</td><td id='resourceTotalCPU'></td></tr>";
        out << "<tr><td>Memory</td><td id='resourceTotalMemory'></td></tr>";
        out << "<tr><td>Network</td><td id='resourceTotalNetwork'></td></tr>";
        out << "</table></div>";
        out << "<div style='width:220px'><table class='simple-table1'>";
        out << "<tr><th colspan='2'>Variance</th></tr>";
        out << "<tr><td>Counter</td><td id='resourceStdDevCounter'></td></tr>";
        out << "<tr><td>CPU</td><td id='resourceStdDevCPU'></td></tr>";
        out << "<tr><td>Memory</td><td id='resourceStdDevMemory'></td></tr>";
        out << "<tr><td>Network</td><td id='resourceStdDevNetwork'></td></tr>";
        out << "</table></div>";
        out << "<div style='min-width:220px'><table class='simple-table1'>";
        out << "<tr><th colspan='2'>Triggers</th></tr>";
        out << "<tr><td>Counter</td><td id='resourceScatterCounter'></td></tr>";
        out << "<tr><td>CPU</td><td id='resourceScatterCPU'></td></tr>";
        out << "<tr><td>Memory</td><td id='resourceScatterMemory'></td></tr>";
        out << "<tr><td>Network</td><td id='resourceScatterNetwork'></td></tr>";
        out << "<tr><td>MaxUsage</td><td id='maxUsage'></td></tr>";
        out << "<tr><td>Imbalance</td><td id='objectImbalance'></td></tr>";
        out << "<tr><td>Storage</td><td id='storageScatter'></td></tr>";
        out << "</table></div>";
        out << "<div style='min-width:220px'><table class='simple-table3'>";
        out << "<tr><th>Balancer</th><th style='min-width:50px'>Runs</th><th style='min-width:50px'>Moves</th>";
        out << "<th style='min-width:80px'>Last run</th><th style='min-width:80px'>Last moves</th><th style='min-width:80px'>Progress</th></tr>";
        for (EBalancerType type : {
            EBalancerType::ScatterCounter,
            EBalancerType::ScatterCPU,
            EBalancerType::ScatterMemory,
            EBalancerType::ScatterNetwork,
            EBalancerType::Emergency,
            EBalancerType::SpreadNeighbours,
            EBalancerType::Scatter,
            EBalancerType::Manual,
            EBalancerType::Storage,
            EBalancerType::ScatterNamed,
            EBalancerType::ScatterDataCenter,
        }) {
            int balancer = static_cast<int>(type);
            out << "<tr id='balancer" << balancer << "'><td>" << EBalancerTypeName(type) << "</td><td></td><td></td><td></td><td></td><td></td></tr>";
        }
        out << "</table></div></div>";

        out << "<details id='named_resources' style='margin-bottom:10px'"
            << (Self->NamedResourceRegistry.GetKnownNames().empty() ? " hidden" : "") << ">"
            << "<summary style='display:list-item'>Named resources</summary><table class='simple-table1'>"
               "<thead><tr><th>Named resource</th><th>Balance mode</th><th>Total</th><th>Transferable</th>"
               "<th>Max node usage</th><th>Nodes over capacity</th><th>Nodes with spare capacity</th></tr></thead>"
               "<tbody id='named_resource_rows'></tbody></table></details>";

        out << "<div id='global-setting-status' role='status' aria-live='polite'></div>";
        out << "<table id='node_table' tabindex='-1' aria-label='Nodes' class='table simple-table2 table-hover table-condensed'>";
        out << "<thead><tr>"
               "<th rowspan='2' style='min-width:70px'>Node</th>"
               "<th rowspan='2' style='min-width:280px'>Name</th>"
               "<th rowspan='2' style='min-width:50px'>DC</th>"
               "<th rowspan='2' style='min-width:280px'>Domain</th>"
               "<th rowspan='2' style='min-width:100px'>Uptime</th>"
               "<th rowspan='2'><span class='glyphicon glyphicon-question-sign' title='Unknown state tablets' style='min-width:40px'></span></th>"
               "<th rowspan='2'><span class='glyphicon glyphicon-time' title='Starting tablets' style='min-width:40px'></span></th>"
               "<th rowspan='2'><span class='glyphicon glyphicon-flash' title='Running tablets' style='min-width:40px'></span></th>"
               "<th style='min-width:240px; text-align:center'>Types</th>"
               "<th rowspan='2'>Usage</th>"
               "<th colspan='4' style='text-align:center'>Resources</td>"
               "<th rowspan='2' style='text-align:center'>Active</th>"
               "<th rowspan='2' style='text-align:center'>Freeze</th>"
               "<th rowspan='2' style='text-align:center'>Kick</th>"
               "<th rowspan='2' style='text-align:center'>Drain</th>"
               "<tr>"
               "<th style='text-align:center' id='types'>" << GetTypesHtml(Self->SeenTabletTypes, Self->GetTabletLimit()) << "</th>"
               "<th style='min-width:70px'>cnt</th>"
               "<th style='min-width:100px'>cpu</th>"
               "<th style='min-width:100px'>mem</th>"
               "<th style='min-width:100px'>net</th></tr>"
               "</thead>";
        out << "<tbody>";
        out << "<tr><td colspan=18 style='text-align:center'><button type='button' class='btn btn-info' onclick='updateData();' style='margin-top:30px;margin-bottom:30px'>View Nodes</button></td></tr>";
        out << "</tbody>";
        out << "</table>";

        out << "<div class='hive-commands' style='margin-top:100px'>";
        out << "<div style='text-align:center'>";
        out << "<button type='button' class='btn btn-info' onclick='location.href=\"?TabletID=" << Self->HiveId << "&page=MemStateTablets&bad=1&max=1000\";' style='width:138px'>Bad Tablets</button>";
        out << "</div>";
        out << "<div style='text-align:center'>";
        out << "<button type='button' class='btn btn-info' onclick='location.href=\"?TabletID=" << Self->HiveId << "&page=MemStateTablets&sort=weight&max=1000\";' style='width:138px'>Heavy Tablets</button>";
        out << "</div>";
        out << "<div style='text-align:center'>";
        out << "<button type='button' class='btn btn-info' onclick='location.href=\"?TabletID=" << Self->HiveId << "&page=MemStateTablets&wait=1&max=1000\";' style='width:138px'>Waiting Tablets</button>";
        out << "</div>";
        out << "<div style='text-align:center'>";
        out << "<button type='button' class='btn btn-info' onclick='location.href=\"?TabletID=" << Self->HiveId << "&page=Resources\";' style='width:138px'>Resources</button>";
        out << "</div>";
        out << "<div style='text-align:center'>";
        out << "<button type='button' class='btn btn-info' onclick='location.href=\"?TabletID=" << Self->HiveId << "&page=MemStateDomains\";' style='width:138px'>Tenants</button>";
        out << "</div>";
        out << "<div style='text-align:center'>";
        out << "<button type='button' class='btn btn-info' data-toggle='modal' data-target='#rebalance' style='width:138px'>Balancer</button>";
        out << "</div>";
        out << "<div style='text-align:center'>";
        out << "<button type='button' class='btn btn-info' onclick='location.href=\"?TabletID=" << Self->HiveId << "&page=OperationsLog&max=100\";' style='width:138px'>Operations Log</button>";
        out << "</div>";
        out << "<div style='text-align:center'>";
        out << "<button type='button' class='btn btn-info' onclick='location.href=\"?TabletID=" << Self->HiveId << "&page=Events\";' style='width:138px'>Events</button>";
        out << "</div>";
        out << "</div>";

        out << "<div class='hive-commands' style='margin-top:10px'>";
        out << "<div style='text-align:center'>";
        out << "<button type='button' class='btn btn-info' onclick='location.href=\"?TabletID=" << Self->HiveId << "&page=MemStateNodes\";' style='width:138px'>Nodes</button>";
        out << "</div>";
        out << "<div style='text-align:center'>";
        out << "<button type='button' class='btn btn-info' onclick='location.href=\"?TabletID=" << Self->HiveId << "&page=Storage\";' style='width:138px'>Storage</button>";
        out << "</div>";
        out << "<div style='text-align:center'>";
        out << "<button type='button' class='btn btn-info' onclick='location.href=\"?TabletID=" << Self->HiveId << "&page=Groups\";' style='width:138px'>Groups</button>";
        out << "</div>";
        out << "<div style='text-align:center'>";
        out << "<button type='button' class='btn btn-info' onclick='location.href=\"?TabletID=" << Self->HiveId << "&page=Settings\";' style='width:138px'>Settings</button>";
        out << "</div>";
        out << "<div style='text-align:center'>";
        out << "<button type='button' class='btn btn-info' data-toggle='modal' data-target='#reassign-groups' style='width:138px'>Reassign Groups</button>";
        out << "</div>";
        out << "<div style='text-align:center'>";
        out << "<button type='button' class='btn btn-info' data-toggle='modal' data-target='#move-data' style='width:138px'>Move Data</button>";
        out << "</div>";
        out << "<div style='text-align:center'>";
        out << "<button type='button' class='btn btn-info' onclick='location.href=\"?TabletID=" << Self->HiveId << "&page=Subactors\";' style='width:138px'>SubActors</button>";
        out << "</div>";
        out << "<div style='text-align:center'>";
        out << "<button type='button' class='btn btn-info' onclick='location.href=\"?TabletID=" << Self->HiveId << "&page=ManualOperations\";' style='width:138px'>Manual Ops</button>";
        out << "</div>";
        out << "<div style='text-align:center'>";
        out << "<button type='button' class='btn btn-info' onclick='location.href=\"?TabletID=" << Self->HiveId << "&page=ShrinkPool\";' style='width:138px'>Shrink Pool</button>";
        out << "</div>";
        out << "</div>";

        out << "<div class='row' style='margin-top:50px'>";

        out << "<div class='form-group'><label for='tablets_group' style='padding-right:10px'>Groups of Tablet:</label>";
        out << "<input type='text' id='tablets_group'><input type='submit' value='open' onclick=\"window.open('?TabletID=" << Self->HiveId << "&page=Groups&tablet_id=' + encodeURIComponent(this.previousSibling.value));\">";
        out << "</div>";

        out << "<div class='form-group'><label for='groups_tablet' style='padding-right:10px'>Tablets of Group:</label>";
        out << "<input type='text' id='groups_tablet'><input type='submit' value='open' onclick=\"window.open('?TabletID=" << Self->HiveId << "&page=Groups&group_id=' + encodeURIComponent(this.previousSibling.value));\">";
        out << "</div>";

        out << "</div>";

        out << R"___(
               <div class='modal fade' id='reassign-groups' tabindex='-1' role='dialog' aria-labelledby='reassign-groups-title'>
                   <div class='modal-dialog' style='width:60%'>
                       <div class='modal-content'>
                           <div class='modal-header'>
                               <button type='button' class='close' data-dismiss='modal' aria-label='Close'>&times;</button>
                               <h4 id='reassign-groups-title' class='modal-title'>Reassign Tablets Groups</h4>
                           </div>
                           <div class='modal-body'>
                               <div class='row'>
                                   <div class='col-md-5'>
                                       <label for='tablet_storage_pool'>Storage pool</label>
                                       <div in='tablet_storage_pool_group' class='input-group' style='width:100%'>
                                           <input id='tablet_storage_pool' type='text' min='0' max='255' class='form-control'>
                                       </div>
                                       <label for='tablet_storage_group' style='margin-top:20px'>Storage group</label>
                                       <div in='tablet_storage_group_group' class='input-group'>
                                           <input id='tablet_storage_group' type='number' min='1' max='4294967295' step='1' class='form-control'>
                                           <span class='input-group-addon'>group id</span>
                                       </div>
                                   </div>
                                   <div class='col-md-4'>
                                       <label for='tablet_type'>Type</label>
                                       <select id='tablet_type' class='form-control'>
                                           <option selected value>Any</option>
                                       </select>
                                       <label for='tablet_from_channel' style='margin-top:20px'>Channels</label>
                                       <div in='tablet_from_channel_group' class='input-group'>
                                           <input id='tablet_from_channel' type='number' value='0' min='0' max='255' step='1' required class='form-control'>
                                           <span class='input-group-addon'>from</span>
                                           <input id='tablet_to_channel' aria-label='Last channel' type='number' value='255' min='0' max='255' step='1' required class='form-control'>
                                           <span class='input-group-addon'>to</span>
                                       </div>
                                   </div>
                                   <div class='col-md-3'>
                                       <label for='tablet_percent'>Percent</label>
                                       <div in='tablet_percent_group' class='input-group'>
                                           <input id='tablet_percent' type='number' required step='1' value='100' min='1' max='100' class='form-control'>
                                           <span class='input-group-addon'>%</span>
                                       </div>
                                       <label for='tablet_reassign_inflight' style='margin-top:20px'>Inflight</label>
                                       <div id='tablet_reassign_inflight_group' class='input-group'>
                                           <input id='tablet_reassign_inflight' type='number' value='1' min='1' max='10' required class='form-control'>
                                           <span class='input-group-addon'>1-10</span>
                                       </div>
                                   </div>
                               </div>
                               <div class='row' style='margin-top:20px'>
                                 <div class='col-md-9'>
                                   <input id='reassign_async' type='checkbox' name='Async'>
                                   <label for='reassign_async'>Async</label>
                                   <p>Async marks channels for reassignment on the tablet's next restart; it does not restart tablets.
                                      With Async disabled, tablet operations complete after reassignment and restart.
                                      In both Browser and Actor modes, progress includes skipped tablets.
                                      Async progress tracks marking requests, not completed reassignments.</p>
                                 </div>
                                 <div class='col-md-3'>
                                 <div id='store_state_group' class='input-group'>
                                    <span class='input-group-addon'>Store state in</span>
                                    <select id='store_state' aria-label='Store state in' class='form-control'>
                                        <option value='actor'>Actor</option>
                                        <option value='browser'>Browser</option>
                                    </select>
                                 </div>
                                 </div>
                               </div>
                               <div class='row'>
                                   <div class='col-md-12'>
                                       <hr>
                                   </div>
                               </div>
                               <div class='row'>
                                   <div class='col-md-2' style='visibility:hidden'>
                                       <label for='tablets_found_group'>Found</label>
                                       <div id='tablets_found_group'>
                                           <span id='tablets_found'>0</span>
                                       </div>
                                   </div>
                                   <div class='col-md-2' style='visibility:hidden'>
                                       <label for='tablets_processed_group'>Requests completed</label>
                                       <div id='tablets_processed_group'>
                                           <span id='tablets_processed'></span>
                                       </div>
                                   </div>
                                   <div class='col-md-2' style='visibility:hidden'>
                                       <label for='current_inflight_group'>Inflight</label>
                                       <div id='current_inflight_group'>
                                           <span id='current_inflight'></span>
                                       </div>
                                   </div>
                                   <div class='col-md-2' style='visibility:hidden'>
                                       <label for='time_left_group'>Time left</label>
                                       <div id='time_left_group'>
                                           <span id='time_left'></span>
                                       </div>
                                   </div>
                                   <div class='col-md-2'>
                                   </div>
                                   <div class='col-md-2'>

                                   </div>
                               </div>
                               <div class='row' style='margin-top:20px'>
                                   <div class='col-md-12' style='visibility:hidden'>
                                       <label for='progress_bar_group'>Progress</label>
                                       <div id='progress_bar_group' class='progress' style='height:30px'>
                                           <div id='progress_bar' class='progress-bar' role='progressbar' style='width:0%;font-size:20px;padding-top:5px' aria-valuenow='0' aria-valuemin='0' aria-valuemax='100'></div>
                                       </div>
                                   </div>
                               </div>
                           </div>
                           <div class='row'>
                                 <div class='col-md-3'>
                                     <div id='confirm_tablets_group' class='input-group' style='visibility:hidden'>
                                           <label for='confirm_tablets' style='margin-top:20px'>Confirm number of tablets</label>
                                           <input id='confirm_tablets' type='number' min='1' step='1' class='form-control'>
                                     </div>
                                 </div>
                           </div>
                           <div class='row'>
                               <h4 class='col-md-6' id='last_reassign'></h4>
                               <h4 class='col-md-6'>Reassigns currently running: <a id='current_reassigns' href='#'>0</a></h4>
                           </div>
                           <div class='modal-footer'>
                               <span id='status_text' role='status' style='float:left'></span>
                               <button id='button_query' type='submit' class='btn btn-default' onclick='queryTablets();'>Query</button>
                               <button id='button_reassign' type='submit' disabled class='btn btn-default disabled' onclick='reassignGroups();'>Reassign</button>
                               <button type='button' class='btn btn-default' data-dismiss='modal'>Cancel</button>
                           </div>
                       </div>
                   </div>
               </div>
               )___";

        out << R"___(
               <div class='modal fade' id='move-data' role='dialog' tabindex='-1' aria-labelledby='move_data_title'>
                   <div class='modal-dialog' style='width:60%'>
                       <div class='modal-content'>
                           <div class='modal-header'>
                               <button type='button' class='close' data-dismiss='modal' aria-label='Close'>&times;</button>
                               <h4 id='move_data_title' class='modal-title'>Move Tablets Data</h4>
                           </div>
                           <div class='modal-body'>
                               <div class='row'>
                                   <div class='col-md-12'>
                                       <p>Makes tablets that still reference the given groups in their channels history rewrite all their data into the current groups of their channels,
                                          then restarts them so the old history entries could be cut.
                                          Tablets whose current group is one of the given groups are not affected: reassign them first.</p>
                                   </div>
                               </div>
                               <div class='row'>
                                   <div class='col-md-5'>
                                       <label for='move_data_groups'>Storage groups</label>
                                       <div class='input-group' style='width:100%'>
                                           <input id='move_data_groups' type='text' class='form-control' placeholder='group id[,group id...]'>
                                       </div>
                                   </div>
                                   <div class='col-md-4'>
                                       <label for='move_data_storage_pool'>Storage pool (optional)</label>
                                       <div class='input-group' style='width:100%'>
                                           <input id='move_data_storage_pool' type='text' class='form-control'>
                                       </div>
                                   </div>
                                   <div class='col-md-3'>
                                       <label for='move_data_inflight'>Inflight</label>
                                       <div class='input-group'>
                                           <input id='move_data_inflight' type='number' value='1' min='1' max='10' step='1' required class='form-control'>
                                           <span class='input-group-addon'>1-10</span>
                                       </div>
                                   </div>
                               </div>
                               <div class='row' style='margin-top:20px'>
                                   <div class='col-md-3'>
                                       <label>Tablets found</label>
                                       <div><span id='move_data_tablets_found'>-</span></div>
                                   </div>
                                   <div class='col-md-3'>
                                       <div id='move_data_confirm_group' style='visibility:hidden'>
                                           <label for='move_data_confirm'>Confirm number of tablets</label>
                                           <input id='move_data_confirm' type='number' min='1' step='1' class='form-control'>
                                       </div>
                                   </div>
                                   <div class='col-md-6'>
                                       <h4>Running: <a id='move_data_subactors' href='#'>SubActors</a></h4>
                                   </div>
                               </div>
                           </div>
                           <div class='modal-footer'>
                               <span id='move_data_status' role='status' style='float:left'></span>
                               <button id='move_data_button_query' type='submit' class='btn btn-default' onclick='queryMoveData();'>Query</button>
                               <button id='move_data_button_start' type='button' disabled class='btn btn-default disabled' onclick='startMoveData();'>Move Data</button>
                               <button type='button' class='btn btn-default' data-dismiss='modal'>Cancel</button>
                           </div>
                       </div>
                   </div>
               </div>
               )___";

        out << R"___(
               <div class='modal fade' id='rebalance' role='dialog' tabindex='-1' aria-labelledby='balancer_title'>
                   <div class='modal-dialog' style='width:60%'>
                       <div class='modal-content'>
                           <div class='modal-header'>
                               <button type='button' class='close' data-dismiss='modal' aria-label='Close'>&times;</button>
                               <h4 id='balancer_title' class='modal-title'>Balancer</h4>
                           </div>
                           <div class='modal-body'>
                               <div class='row'>
                                   <div class='col-md-6'>
                                       <h2> Run Balancer</h2>
                                   </div>
                                   <div class='col-md-6'>
                                       <h2> Currently running</h2>
                                   </div>
                               </div>
                               <div class='row'>
                                   <div class='col-md-3'>
                                       <label for='balancer_max_movements'>Max movements</label>
                                       <div in='balancer_max_movements' class='input-group'>
                                           <input id='balancer_max_movements' type='number' value='1000' min='0' max='2147483647' step='1' required class='form-control'>
                                       </div>
                                       <br>
                                   </div>
                                   <div class='col-md-3'>
                                       <label for='balancer_in_flight'>In-flight</label>
                                       <div in='balancer_in_flight' class='input-group'>
                                           <input id='balancer_in_flight' type='number' value='1' min='1' max='18446744073709551615' step='1' required class='form-control'>
                                       </div>
                                       <br>
                                   </div>
                                   <div class='col-md-6'>
                                       <table id='current_balancers' class='table table-stripped'>
                                       <tbody>
                                       </tbody>
                                       </table>
                                   </div>
                               </div>
                               <div class='row'>
                                   <div class='col-md-2'>
                                       <button type='button' class='btn btn-primary' onclick='rebalanceTablets()' id='run-balancer'>Run</button>
                                       <div id='balancer_status' role='status'></div>
                                   </div>
                               </div>
                               <div class='row'>
                                   <div class='col-md-12'>
                                       <hr>
                                   </div>
                               </div>
                               <div class='row'>
                                   <div class='col-md-12'>
                                       <h2> Rebalance ALL tablets FROM SCRATCH</h2>
                                   </div>
                               </div>
                               <div class='row'>
                                   <div class='col-md-8'>
                                       <details>
                                       <summary style='display:list-item'> This will restart all tablets. You probably don't want do that on a running production database.</summary>
                                       <label for='tenant_name'> Please enter the tenant name to confirm you know what you are doing</label>
                                       <div in='tenant_name' class='input-group' style='width:100%'>
                                           <input id='tenant_name' type='text' class='form-control' required>
                                       </div>
                                       <br>
                                       <div id='rebalance_error' class='text-danger' role='alert'></div>
                                       <button id='button_rebalance' type='button' class='btn btn-danger' onclick='rebalanceTabletsFromScratch();'>Run</button>
                                       </details>
                                   </div>
                              </div>
                              <div class='row'>
                                   <div class='col-md-12'>
                                       <hr>
                                   </div>
                              </div>
                              <div class='row'>
                                   <div class='col-md-12'>
                                       <h2> Latest tablet moves</h2>
                                   </div>
                              </div>
                              <div class='row'>
                                   <div class='col-md-12'>
                                       <table id='move_history' class='table table-stripped'>
                                       <thead>
                                       <th>Timestamp</th>
                                       <th>Tablet</th>
                                       <th>Node</th>
                                       </thead>
                                       <tbody>
                                       </tbody>
                                       </table>
                                   </div>
                              </div>
                           </div>
                           <div class='modal-footer'>
                               <button type='button' class='btn btn-default' data-dismiss='modal'>Cancel</button>
                           </div>
                       </div>
                   </div>
               </div>
               )___";
        out << GetNodeMonitoringScript() << "<script>";
        out << "var hiveId = '" << Self->HiveId << "';";
        out << "var maxReassigns = " << MAX_REASSIGNS_WITHOUT_CONFIRMATION << ";";
        out << "var reassignConfirmationMargin = " << REASSIGN_CONFIRMATION_ERROR_MARGIN << ";";
        out << R"___(

$('.container')
    .toggleClass('container container-fluid')
    .css('padding-left', '1%')
    .css('padding-right', '1%');

async function copyTenantPath() {
    const link = document.getElementById('tenant-path');
    if (navigator.clipboard) {
        try {
            await navigator.clipboard.writeText(link.textContent);
            return;
        } catch {
            // Fall back to copying the selected text if the clipboard permission is denied.
        }
    }

    const range = document.createRange();
    range.selectNodeContents(link);
    const selection = window.getSelection();
    selection.removeAllRanges();
    selection.addRange(range);
    if (document.execCommand('copy')) {
        selection.removeAllRanges();
    }
}

function refreshReassignGroups(types, status) {
    if (types) {
        var select = $('#tablet_type');
        var selected = select.val();
        var values = types.map(function(type) { return String(type.type); });
        var current = Array.from(select[0].options).slice(1).map(function(option) { return option.value; });
        if (JSON.stringify(values) !== JSON.stringify(current)) {
            select.empty().append(new Option('Any', ''));
            types.forEach(function(type) { select.append(new Option(type.name, type.type)); });
            select.val(values.indexOf(selected) >= 0 ? selected : '');
            if (select.val() !== selected) {
                invalidateReassignQuery();
            }
        }
    }
    if (typeof status === 'string') {
        $('#last_reassign').text(status);
    }
}

document.getElementById('current_reassigns').href = '?TabletID=' + hiveId + '&page=Subactors';

var tablets_found = [];
var tablets_found_filters = null;
var reassign_query_id = 0;
var Nodes = {};
var nodeStateVersion = 0;
var lastTypesHtml;

function validateReassignChannels() {
    var from = document.getElementById('tablet_from_channel');
    var to = document.getElementById('tablet_to_channel');
    to.setCustomValidity(from.valueAsNumber > to.valueAsNumber ? 'Channel range must be ordered from lowest to highest.' : '');
    return from.reportValidity() && to.reportValidity()
        && document.getElementById('tablet_percent').reportValidity()
        && document.getElementById('tablet_storage_group').reportValidity();
}

function getReassignFilters() {
    return {
        storage_pool: $('#tablet_storage_pool').val(),
        storage_group: $('#tablet_storage_group').val() ? String(Number($('#tablet_storage_group').val())) : '',
        tablet_type: $('#tablet_type').val(),
        channel_from: $('#tablet_from_channel').val(),
        channel_to: $('#tablet_to_channel').val(),
        percent: String(Number($('#tablet_percent').val()))
    };
}

function reassignFiltersMatch(filters) {
    return filters !== null && JSON.stringify(filters) === JSON.stringify(getReassignFilters());
}

function isReassignPreview(result) {
    return Array.isArray(result) && result.every(function(tablet) {
        return tablet && typeof tablet.tabletId === 'string'
            && /^[1-9][0-9]{0,19}$/.test(tablet.tabletId)
            && (tablet.tabletId.length < 20 || tablet.tabletId <= '18446744073709551615')
            && Array.isArray(tablet.channels) && tablet.channels.length > 0
            && tablet.channels.every(function(channel) {
                return Number.isInteger(channel) && channel >= 0 && channel <= 255;
            });
    });
}

function invalidateReassignQuery() {
    ++reassign_query_id;
    tablets_found = [];
    tablets_found_filters = null;
    updateReassignControls();
    $('#tablets_found_group').parent().css({visibility: 'hidden'});
    $('#tablets_found').text('-');
    $('#confirm_tablets_group').css({visibility: 'hidden'});
    $('#confirm_tablets').val('');
    if (!reassign_operation) {
        $('#status_text').text('');
    }
}

$('#confirm_tablets').on('input', function() { this.setCustomValidity(''); });

$('#tablet_storage_pool, #tablet_storage_group, #tablet_type, #tablet_from_channel, #tablet_to_channel, #tablet_percent')
    .on('input change', invalidateReassignQuery);

function queryTablets() {
    if (reassign_operation) {
        return;
    }
    invalidateReassignQuery();
    if (!validateReassignChannels()) {
        return;
    }
    var query_id = reassign_query_id;
    var filters = getReassignFilters();
    var url = ('?TabletID=' + hiveId + '&page=FindTablet');
    if (filters.storage_pool) {
        url = url + '&storagePool=' + encodeURIComponent(filters.storage_pool);
    }
    if (filters.storage_group) {
        url = url + '&group=' + filters.storage_group;
    }
    if (filters.tablet_type) {
        url = url + '&type=' + filters.tablet_type;
    }
    url = url + '&channelFrom=' + Number(filters.channel_from) + '&channelTo=' + Number(filters.channel_to);
    if (filters.percent) {
        url = url + '&percent=' + filters.percent;
    }
    $.ajax({
        url: url,
        dataType: 'json',
        success: function(result) {
            if (reassign_operation || query_id !== reassign_query_id || !reassignFiltersMatch(filters)) {
                return;
            }
            if (!isReassignPreview(result)) {
                $('#status_text').text(getCommandError({responseJSON: result}, 'invalid preview response'));
                return;
            }
            tablets_found = result;
            tablets_found_filters = filters;
            var num_tablets_found = tablets_found.length;
            $('#tablets_found_group').parent().css({visibility: 'visible'});
            $('#tablets_found').text(num_tablets_found);
            updateReassignControls();
            if (num_tablets_found > maxReassigns) {
                $('#confirm_tablets_group').css({visibility: 'visible'});
            }
        },
        error: function(jqXHR, status) {
            if (reassign_operation || query_id !== reassign_query_id || !reassignFiltersMatch(filters)) {
                return;
            }
            $('#status_text').text(getCommandError(jqXHR, status));
        }
    });
}

var tablets_processed = 0;
var tablets_reassigned = 0;
var tablets_skipped = 0;
var current_inflight = 0;
var reassign_operation = null;

function updateReassignControls() {
    var active = reassign_operation !== null;
    var disabled = active || tablets_found.length === 0 || !reassignFiltersMatch(tablets_found_filters);
    $('#button_query').toggleClass('disabled', active).prop('disabled', active);
    $('#button_reassign').toggleClass('disabled', disabled).prop('disabled', disabled);
}

function updateReassignProgress() {
    var completed = tablets_processed - current_inflight - reassign_operation.unknown_tablets.length;
    var total = reassign_operation.tablets.length;
    var value = total ? Math.floor(completed * 100 / total) : 100;
    $('#tablets_processed').text(completed);
    $('#current_inflight').text(current_inflight);
    $('#progress_bar').css('width', value + '%').attr('aria-valuenow', value).text(value + '%');
}

function finishReassign(operation) {
    if (reassign_operation !== operation) {
        return;
    }
    invalidateReassignQuery();
    reassign_operation = null;
    updateReassignControls();
}

function reassignStatus(operation) {
    var unknown = operation.unknown_tablets.length;
    var status = unknown ? 'Stopped. ' : (operation.cancelled ? 'Cancelled. ' : 'Completed. ');
    status += (operation.async ? 'Marked for reassignment: ' : 'Reassigned: ')
        + tablets_reassigned + ', skipped: ' + tablets_skipped + '.';
    if (operation.async) {
        status += ' Marked tablets will be reassigned on their next restart.';
    }
    if (operation.cancelled && !unknown) {
        status += ' No more tablets will be started. Not started: '
            + (operation.tablets.length - tablets_processed) + '.';
    }
    if (unknown) {
        status += ' Unknown outcome for tablets: ' + operation.unknown_tablets.join(', ')
            + '. These operations may still be running. No more tablets will be started.'
            + ' Verify their state in Hive before retrying. Not started: '
            + (operation.tablets.length - tablets_processed) + '.';
    }
    return status;
}

function markReassignUnknown(operation, tablet) {
    operation.unknown_tablets.push(tablet.tabletId);
    $('#status_text').text(reassignStatus(operation));
}

function continueReassign() {
    var operation = reassign_operation;
    while (!operation.cancelled
        && operation.unknown_tablets.length === 0
        && tablets_processed < operation.tablets.length
        && current_inflight < operation.max_inflight)
    {
        let tablet = operation.tablets[tablets_processed];
        tablets_processed++;
        current_inflight++;
        $('#current_inflight').text(current_inflight);
        var url = ('?TabletID=' + hiveId
            + '&page=ReassignTablet&tablet=' + tablet.tabletId
            + '&channel=' + tablet.channels
            + '&wait=1'
            + '&async=' + (operation.async ? '1' : '0'));
        if (operation.filters.storage_pool) {
            url += '&storagePool=' + encodeURIComponent(operation.filters.storage_pool);
        }
        if (operation.filters.storage_group) {
            url += '&group=' + operation.filters.storage_group;
        }
        // The query already applied percent to the full selection.
        $.ajax({
            type: 'POST',
            url: url,
            success: function(result) {
                if (result && result.error === undefined && result.total === 1) {
                    tablets_reassigned++;
                } else if (result && result.error === undefined && result.total === 0) {
                    tablets_skipped++;
                } else {
                    markReassignUnknown(operation, tablet);
                }
            },
            error: function() {
                markReassignUnknown(operation, tablet);
            },
            complete: function() {
                current_inflight--;
                updateReassignProgress();
                if (operation.unknown_tablets.length) {
                    $('#status_text').text(reassignStatus(operation));
                }
                continueReassign();
            }
        });
    }
    if (current_inflight === 0
        && (operation.cancelled || operation.unknown_tablets.length || tablets_processed >= operation.tablets.length))
    {
        $('#status_text').text(reassignStatus(operation));
        finishReassign(operation);
    }
}

function cancel() {
    ++reassign_query_id;
    if (reassign_operation && reassign_operation.mode === 'browser') {
        reassign_operation.cancelled = true;
        continueReassign();
    }
    $('#tablets_processed_group').parent().css({visibility: 'hidden'});
    $('#current_inflight_group').parent().css({visibility: 'hidden'});
    $('#time_left_group').parent().css({visibility: 'hidden'});
    $('#progress_bar_group').parent().css({visibility: 'hidden'});
}

$('#reassign-groups').on('hide.bs.modal', cancel).on('shown.bs.modal', function() {
    $('#tablet_storage_pool').focus();
});

function reassignGroups() {
    if (reassign_operation) {
        return;
    }
    if (!reassignFiltersMatch(tablets_found_filters)) {
        invalidateReassignQuery();
        return;
    }
    var inflight = document.getElementById('tablet_reassign_inflight');
    if (!inflight.reportValidity()) {
        return;
    }
    var max_inflight = inflight.valueAsNumber;
    var filters = tablets_found_filters;

    if (!validateReassignChannels() || tablets_found.length === 0) {
        return;
    }
    if (tablets_found.some(function(tablet) { return !Array.isArray(tablet.channels) || tablet.channels.length === 0; })) {
        return;
    }
    if (tablets_found.length > maxReassigns) {
        var confirmation = document.getElementById('confirm_tablets');
        confirmation.setCustomValidity('');
        if (!confirmation.value || !confirmation.checkValidity()
            || Math.abs(confirmation.valueAsNumber - tablets_found.length) > reassignConfirmationMargin) {
            confirmation.setCustomValidity('Confirm the number of tablets found.');
            confirmation.reportValidity();
            return;
        }
    }
    if ($('#store_state').val() == 'browser') {
        reassign_operation = {
            mode: 'browser',
            unknown_tablets: [],
            tablets: tablets_found.slice(),
            filters: filters,
            max_inflight: max_inflight,
            async: $('#reassign_async')[0].checked,
            cancelled: false
        };
        $('#tablets_processed_group').parent().css({visibility: 'visible'});
        $('#current_inflight_group').parent().css({visibility: 'visible'});
        //$('#time_left_group').parent().css({visibility: 'visible'});
        $('#progress_bar_group').parent().css({visibility: 'visible'});
        updateReassignControls();
        $('#status_text').text(reassign_operation.async
            ? 'Marking tablets for reassignment on their next restart...'
            : 'Reassigning tablets and waiting for restart...');
        tablets_processed = 0;
        tablets_reassigned = 0;
        tablets_skipped = 0;
        current_inflight = 0;
        updateReassignProgress();
        continueReassign();
    } else {
        var storage_pool = filters.storage_pool;
        var storage_group = filters.storage_group;
        var tablet_type = filters.tablet_type;
        var channel_from = Number(filters.channel_from);
        var channel_to = Number(filters.channel_to);
        var percent = filters.percent;
        var async = $('#reassign_async')[0].checked;
        var num_tablets = $('#confirm_tablets').val() ? Number($('#confirm_tablets').val()) : '';
        var url = ('?TabletID=' + hiveId + '&page=ReassignTablet' + '&tablet=all' + '&wait=0');
        if (storage_pool) {
            url = url + '&storagePool=' + encodeURIComponent(storage_pool);
        }
        if (storage_group) {
            url = url + '&group=' + storage_group;
        }
        if (tablet_type) {
            url = url + '&type=' + tablet_type;
        }
        if (percent) {
            url = url + '&percent=' + percent;
        }
        if (channel_from != 0 || channel_to != 255) {
            var channels = [];
            for (let i = channel_from; i <= channel_to; i++) {
                channels.push(i);
            }
            url = url + '&channel=' + channels.join(',');
        }
        if (num_tablets) {
            url = url + '&numTablets=' + num_tablets;
        }
        url = url + '&inflight=' + max_inflight;
        url = url + '&async=' + (async ? '1' : '0');
        var operation = {mode: 'actor', async: async};
        reassign_operation = operation;
        updateReassignControls();
        $('#status_text').text('Starting reassign actor...');
        $.ajax({
            type: 'POST',
            url: url,
            dataType: 'json',
            success: function(result) {
                if (reassign_operation === operation) {
                    if (!result || result.error !== undefined || !Number.isSafeInteger(result.tablets) || result.tablets < 0) {
                        $('#status_text').text(getReassignLaunchError({responseJSON: result}));
                        return;
                    }
                    $('#status_text').text(result.tablets > 0
                        ? 'Started reassign actor for ' + result.tablets + ' tablets.'
                            + (operation.async ? ' Tablets will be marked for reassignment on their next restart.' : '')
                        : 'No tablets matched. Query again.');
                }
            },
            error: function(jqXHR, status) {
                if (reassign_operation === operation) {
                    $('#status_text').text(getReassignLaunchError(jqXHR));
                }
            },
            complete: function() {
                finishReassign(operation);
            }
        });
    }
}

function getReassignLaunchError(jqXHR) {
    if (jqXHR.status === 400 && jqXHR.responseJSON
        && typeof jqXHR.responseJSON.error === 'string' && jqXHR.responseJSON.error)
    {
        return jqXHR.responseJSON.error;
    }
    return 'Reassign actor launch outcome is unknown. Check Subactors before retrying.';
}

function getMoveDataUrl() {
    var url = ('?TabletID=' + hiveId + '&page=MoveData&group=' + encodeURIComponent($('#move_data_groups').val()));
    var storage_pool = $('#move_data_storage_pool').val();
    if (storage_pool) {
        url = url + '&storagePool=' + encodeURIComponent(storage_pool);
    }
    return url;
}

function getCommandError(jqXHR, status) {
    if (jqXHR.responseJSON && jqXHR.responseJSON.error) {
        return jqXHR.responseJSON.error;
    }
    return 'Request failed (' + status + '). Check the current state before retrying.';
}

var moveDataRequestId = 0;
var moveDataPreviewUrl = null;
var moveDataTabletsFound = 0;
var moveDataStarting = false;

function updateMoveDataControls() {
    if (moveDataStarting && $('#move_data_button_query, #move_data_button_start').is(':focus')) {
        $('#move-data').focus();
    }
    $('#move_data_button_query').prop('disabled', moveDataStarting);
    $('#move_data_button_start').prop('disabled', moveDataStarting || moveDataPreviewUrl === null)
        .toggleClass('disabled', moveDataStarting || moveDataPreviewUrl === null);
}

function resetMoveDataPreview() {
    ++moveDataRequestId;
    moveDataPreviewUrl = null;
    moveDataTabletsFound = 0;
    updateMoveDataControls();
    $('#move_data_tablets_found').text('-');
    $('#move_data_confirm_group').css({visibility: 'hidden'});
    $('#move_data_confirm').val('');
    document.getElementById('move_data_confirm').setCustomValidity('');
    if (!moveDataStarting) {
        $('#move_data_status').text('Query again.');
    }
}

function isCurrentMoveDataRequest(requestId, url) {
    return requestId === moveDataRequestId && url === getMoveDataUrl();
}

$('#move-data').on('shown.bs.modal', function() {
    $('#move_data_groups').focus();
});
$('#rebalance').on('shown.bs.modal', function() {
    $('#balancer_max_movements').focus();
    refreshMoveHistory();
});
$('#move_data_subactors').attr('href', '?TabletID=' + hiveId + '&page=Subactors');
$('#move_data_groups, #move_data_storage_pool').on('input', resetMoveDataPreview);

function queryMoveData() {
    if (moveDataStarting) {
        return;
    }
    resetMoveDataPreview();
    $('#move_data_status').text('Querying tablets...');
    var requestId = moveDataRequestId;
    var url = getMoveDataUrl();
    $.ajax({
        url: url + '&dryRun=1',
        dataType: 'json',
        success: function(result) {
            if (!isCurrentMoveDataRequest(requestId, url)) {
                return;
            }
            if (!result || result.status !== 'READY' || !Number.isSafeInteger(result.tablets) || result.tablets < 0) {
                $('#move_data_status').text('Unexpected Move Data preview response.');
                return;
            }
            moveDataTabletsFound = result.tablets;
            $('#move_data_tablets_found').text(result.tablets);
            if (result.tablets > 0) {
                moveDataPreviewUrl = url;
            }
            updateMoveDataControls();
            $('#move_data_status').text(result.tablets ? 'Ready to move data.' : 'No tablets to move.');
            $('#move_data_confirm_group').css({visibility: result.tablets > maxReassigns ? 'visible' : 'hidden'});
        },
        error: function(jqXHR, status) {
            if (isCurrentMoveDataRequest(requestId, url)) {
                $('#move_data_status').text(getCommandError(jqXHR, status));
            }
        }
    });
}

function startMoveData() {
    if (moveDataStarting || moveDataPreviewUrl === null) {
        return;
    }
    var previewUrl = moveDataPreviewUrl;
    if (previewUrl !== getMoveDataUrl()) {
        resetMoveDataPreview();
        return;
    }
    var inflight = document.getElementById('move_data_inflight');
    if (!inflight.reportValidity()) {
        return;
    }
    if (moveDataTabletsFound > maxReassigns) {
        var confirmation = document.getElementById('move_data_confirm');
        confirmation.setCustomValidity('');
        if (!confirmation.value || !confirmation.checkValidity()
            || Math.abs(confirmation.valueAsNumber - moveDataTabletsFound) > 10) {
            confirmation.setCustomValidity('Confirm the number of tablets found.');
            confirmation.reportValidity();
            return;
        }
    }
    var url = previewUrl + '&inflight=' + encodeURIComponent(inflight.valueAsNumber);
    var num_tablets = $('#move_data_confirm').val();
    if (num_tablets) {
        url = url + '&numTablets=' + encodeURIComponent(Number(num_tablets));
    }
    // Launch state must survive edits, closing the dialog, and delayed preview responses.
    moveDataStarting = true;
    resetMoveDataPreview();
    $('#move_data_status').text('Starting move data...');
    $.ajax({
        type: 'POST',
        url: url,
        dataType: 'json',
        success: function(result) {
            if (result && result.status === 'STARTED' && Number.isSafeInteger(result.tablets) && result.tablets > 0) {
                $('#move_data_status').text('Started move data for ' + result.tablets + ' tablets');
            } else if (result && result.status === 'NO_TABLETS' && result.tablets === 0) {
                $('#move_data_status').text('No tablets to move. No operation was started.');
            } else {
                $('#move_data_status').text('Unexpected Move Data response. Check the current state before retrying.');
            }
        },
        error: function(jqXHR, status) {
            $('#move_data_status').text(getCommandError(jqXHR, status));
        },
        complete: function() {
            moveDataStarting = false;
            updateMoveDataControls();
        }
    });
}

function changeNodeState(element, url, oldClass, newClass) {
    if (element.inProgress || !$(element).hasClass(oldClass)) {
        return;
    }
    var row = element.closest('tr');
    var params = new URLSearchParams(url.substring(1));
    var nodeId = Number(params.get('node'));
    var action = params.get('page');
    var title = element.title;
    var request = {};
    element.nodeRequest = request;
    element.inProgress = true;
    $(element).siblings('.node-request-error').remove();
    $(element).removeClass(oldClass).attr('aria-disabled', 'true');

    function isCurrent() {
        return element.nodeRequest === request && Nodes[nodeId] && Nodes[nodeId].NodeElement === row;
    }

    function finish(ok, message) {
        if (!isCurrent()) {
            return;
        }
        if (ok && (action === 'SetDown' || action === 'SetFreeze')) {
            // Polls already in flight cannot overwrite this confirmed control state.
            element.nodeStateVersion = ++nodeStateVersion;
            var field = action === 'SetDown' ? 'down' : 'freeze';
            $(element).attr('aria-pressed', params.get(field) === '1' ? 'true' : 'false');
        }
        $(element).addClass(ok ? newClass : oldClass);
        if (!ok) {
            $('<span class="node-request-error text-danger" role="alert"></span>')
                .text(' ' + title + ' failed: ' + (message || 'request failed') + '. Activate the control to retry.')
                .insertAfter(element);
        }
    }

    $.ajax({
        type: 'POST',
        url: url,
        dataType: 'json',
        success: function(result) {
            var ok = result && !result.error;
            if (action === 'KickNode') {
                ok = ok && Number.isSafeInteger(result.TabletsKicked) && result.TabletsKicked >= 0;
            } else {
                var field = action === 'SetDown' ? 'Down' : 'Freeze';
                ok = ok && result.NodeId === nodeId && result[field] === (params.get(field.toLowerCase()) === '1');
            }
            finish(ok, result && result.error || 'unexpected server response');
        },
        error: function(xhr, status) {
            finish(false, xhr.responseJSON && xhr.responseJSON.error || status);
        },
        complete: function() {
            if (isCurrent()) {
                element.inProgress = false;
                $(element).removeAttr('aria-disabled');
            }
        }
    });
}

function setDown(element, nodeId, down) {
    changeNodeState(element, '?TabletID=' + hiveId + '&node=' + nodeId + '&page=SetDown&down=' + (down ? 1 : 0),
        down ? 'glyphicon-ok' : 'glyphicon-remove', down ? 'glyphicon-remove' : 'glyphicon-ok');
}

function toggleDown(element, nodeId) {
    setDown(element, nodeId, $(element).hasClass('glyphicon-ok'));
}

function toggleFreeze(element, nodeId) {
    var freeze = $(element).hasClass('glyphicon-play');
    changeNodeState(element, '?TabletID=' + hiveId + '&node=' + nodeId + '&page=SetFreeze&freeze=' + (freeze ? 1 : 0),
        freeze ? 'glyphicon-play' : 'glyphicon-pause', freeze ? 'glyphicon-pause' : 'glyphicon-play');
}

function kickNode(element, nodeId) {
    changeNodeState(element, '?TabletID=' + hiveId + '&node=' + nodeId + '&page=KickNode',
        'glyphicon-transfer', 'glyphicon-transfer');
}

// node monitoring through the mon proxy, it needs neither the node's host nor its port
function nodeMonitoringLink(node) {
    const href = nodeMonitoringUrl('/node/' + node.Id + '/internal');
    return $('<a>', {href, text: node.Name})[0].outerHTML;
}

function updateDrainDescription(element) {
    var description = element.inProgress ? 'Drain request in progress' : element.drainError || 'Drain this node';
    if ($(element).hasClass('blinking')) {
        description += '; node is draining';
    }
    $(element).attr('title', description);
}

function drainNode(element, nodeId) {
    if (element.inProgress) {
        return;
    }
    element.inProgress = true;
    updateDrainDescription(element);
    $(element).attr('aria-disabled', 'true').css({cursor: 'progress', opacity: 0.5});
    $.ajax({
        type: 'POST',
        url: '?TabletID=' + hiveId + '&node=' + nodeId + '&page=DrainNode',
        dataType: 'json',
        success: function(result) {
            var status = result && result.status;
            if (status === 'OK' || status === 'SCHEDULED') {
                delete element.drainError;
            } else {
                element.drainError = 'Drain failed (' + (status || 'unknown status') + '); activate to retry';
            }
        },
        error: function() {
            element.drainError = 'Drain request failed; activate to retry';
        },
        complete: function() {
            element.inProgress = false;
            updateDrainDescription(element);
            $(element).removeAttr('aria-disabled').css({cursor: 'pointer', opacity: ''});
        }
    });
}

var balancerStarting = false;

$('#balancer_in_flight').on('input', function() { this.setCustomValidity(''); });

function validateBalancerInflight(input) {
    var digits = input.value.replace(/^0+/, '');
    var maximum = '18446744073709551615';
    var valid = /^[0-9]+$/.test(input.value) && digits.length > 0
        && (digits.length < maximum.length || (digits.length === maximum.length && digits <= maximum));
    input.setCustomValidity(valid ? '' : 'Enter a positive whole number using decimal digits.');
    return input.reportValidity();
}

function rebalanceTablets() {
    if (balancerStarting) {
        return;
    }
    var movements = document.getElementById('balancer_max_movements');
    var inflight = document.getElementById('balancer_in_flight');
    if (!movements.reportValidity() || !validateBalancerInflight(inflight)) {
        return;
    }
    balancerStarting = true;
    if ($('#run-balancer').is(':focus')) {
        $('#rebalance').focus();
    }
    $('#run-balancer').prop('disabled', true);
    $('#balancer_status').text('Starting balancer...');
    $.ajax({
        type: 'POST',
        url: '?TabletID=' + hiveId + '&page=Rebalance&movements=' + encodeURIComponent(movements.valueAsNumber)
            + '&inflight=' + encodeURIComponent(inflight.value),
        dataType: 'json',
        success: function(result) {
            $('#balancer_status').text(result && result.status === 'STARTED'
                ? 'Balancer started.' : 'Unexpected balancer response. Check current balancers before retrying.');
        },
        error: function(jqXHR, status) {
            $('#balancer_status').text(getCommandError(jqXHR, status));
        },
        complete: function() {
            balancerStarting = false;
            $('#run-balancer').prop('disabled', false);
        }
    });
}

var rebalanceDialogGeneration = 0;
var rebalanceDialogVisible = false;

$('#rebalance').on('show.bs.modal hide.bs.modal', function(event) {
    ++rebalanceDialogGeneration;
    rebalanceDialogVisible = event.type === 'show';
    $('#tenant_name').val('');
    $('#rebalance_error').text('');
});

function rebalanceTabletsFromScratch() {
    var button = $('#button_rebalance');
    if (button.prop('disabled')) {
        return;
    }
    var tenant = document.getElementById('tenant_name');
    if (!tenant.reportValidity()) {
        return;
    }
    var tenant_name = tenant.value;
    tenant.value = '';
    var generation = rebalanceDialogGeneration;
    button.prop('disabled', true);
    $('#rebalance_error').text('');
    $.ajax({
        type: 'POST',
        url: '?TabletID=' + hiveId + '&page=RebalanceFromScratch&tenantName=' + encodeURIComponent(tenant_name),
        dataType: 'json',
        success: function(result) {
            if (generation !== rebalanceDialogGeneration) {
                return;
            }
            if (result && result.status === 'ACCEPTED') {
                $('#rebalance').modal('hide');
            } else {
                $('#rebalance_error').text((result && result.error) || 'Rebalance request was not accepted. Please try again.');
            }
        },
        error: function(jqXHR) {
            if (generation !== rebalanceDialogGeneration) {
                return;
            }
            $('#rebalance_error').text((jqXHR.responseJSON && jqXHR.responseJSON.error) || 'Rebalance request failed. Please try again.');
        },
        complete: function() {
            button.prop('disabled', false);
        }
    });
}

function toggleAlert() {
    $('#alert-placeholder').addClass('glyphicon-refresh');
}

var updatingNodes = false;

function clearAlert() {
    if (!updatingNodes) {
        $('#alert-placeholder').removeClass('glyphicon-refresh');
    }
}


$('#types .box').attr({role: 'button', tabindex: '0'});

$(document).on('keydown', '[role="button"][tabindex="0"]', function(event) {
    if (event.key === 'Enter' || event.key === ' ') {
        event.preventDefault();
        if (!event.repeat && this.getAttribute('aria-disabled') !== 'true') {
            this.click();
        }
    }
});

$(document).on('show.bs.modal', '.modal', function() {
    this.modalTrigger = document.activeElement;
    $(this).attr('tabindex', '-1');
}).on('shown.bs.modal', '.modal', function() {
    if (!this.contains(document.activeElement)) {
        var target = $(this).find('input:enabled, select:enabled, button:enabled').first()[0] || this;
        target.focus();
    }
}).on('hidden.bs.modal', '.modal', function() {
    if (this.modalTrigger && this.modalTrigger.isConnected) {
        this.modalTrigger.focus({preventScroll: true});
    }
});

function showConfirmationModal(message, onConfirm, onDismiss) {
    var modal = $('<div class="modal fade" tabindex="-1" role="dialog" aria-label="Confirmation" data-backdrop="static">'
        + '<div class="modal-dialog" role="document">'
        + '<div class="modal-content">'
        + '<div class="modal-header">'
        + '<button type="button" class="close" data-dismiss="modal" aria-label="Close">&times;</button>'
        + '<h4 class="modal-title">Confirmation</h4>'
        + '</div>'
        + '<div class="modal-body">' + message + '</div>'
        + '<div class="modal-footer">'
        + '<button type="button" class="btn btn-default cancel-btn" data-dismiss="modal">Cancel</button>'
        + '<button type="button" class="btn btn-danger confirm-btn">OK</button>'
        + '</div>'
        + '</div>'
        + '</div>'
        + '</div>');

    $('body').append(modal);
    modal.modal('show');

    modal.find('.confirm-btn').click(function () {
        if (!onConfirm || onConfirm(modal) !== false) {
            modal.modal('hide');
        }
    });

    modal.on('hidden.bs.modal', function () {
        if (onDismiss) onDismiss();
        modal.remove();
    });
}


function refreshTypeRequests(row) {
    for (var type in row.typeRequests) {
        var request = row.typeRequests[type];
        var element = row.cells[8].querySelector('[data-tablet-type="' + type + '"]');
        if (!element || element.getAttribute('data-type-state') !== request.state) {
            delete row.typeRequests[type];
            continue;
        }
        if (element !== request.element) {
            request.element = element;
            request.color = element.style.color;
        }
        element.style.color = 'gray';
    }
}

function changeTypeAvailability(element, node, type, enable) {
    var row = element.closest('tr');
    if (!row.typeRequests) {
        row.typeRequests = {};
    }
    if (row.typeRequests[type]) {
        return;
    }
    if (element.typeRequestError) {
        element.typeRequestError.remove();
        delete element.typeRequestError;
    }
    var request = {
        element: element,
        color: element.style.color,
        state: element.getAttribute('data-type-state')
    };
    row.typeRequests[type] = request;
    element.style.color = 'gray';

    function finish(ok) {
        if (!Nodes[node] || Nodes[node].NodeElement !== row || row.typeRequests[type] !== request) {
            return;
        }
        request.element.style.color = request.color;
        delete row.typeRequests[type];
        if (!ok) {
            request.element.typeRequestError = $('<span class="type-request-error text-danger" role="alert"></span>')
                .text(' Failed to ' + (enable ? 'allow' : 'prohibit') + '. Click this tablet type to retry.')
                .insertAfter(request.element);
        }
    }

    $.ajax({
        type: 'POST',
        dataType: 'json',
        url: '?TabletID=' + hiveId + '&node=' + node + '&page=TabletAvailability&'
            + (enable ? 'resettype=' : 'maxcount=0&changetype=') + type,
        success: function(result) { finish(result && result.status === 'ok'); },
        error: function() { finish(false); }
    });
}

function enableType(element, node, type) {
    changeTypeAvailability(element, node, type, true);
}

function disableType(element, node, type) {
    changeTypeAvailability(element, node, type, false);
}

function changeDefaultTabletLimit(button, val, tabletTypeName) {
    let text = '';
    if (val.split(':')[1] == '0') {
        text = 'Prohibit starting tablets of type <b>' + tabletTypeName + '</b> by default. Per-node limits take precedence.';
    } else {
        text = 'Remove the Hive default override for <b>' + tabletTypeName + '</b>. The CMS default will apply. Per-node limits take precedence.';
    }
    applySetting(button, 'DefaultTabletLimit', val, text);
}

var pendingGlobalSettings = {};

function applySetting(button, name, val, text) {
    var type = val.split(':')[0];
    if (pendingGlobalSettings[type]) {
        return;
    }
    $(button).css('color', 'gray');
    showConfirmationModal(
        'Are you sure you want to proceed? ' + text,
        function (modal) {
            if (pendingGlobalSettings[type] || modal.data('completed')) {
                return false;
            }
            pendingGlobalSettings[type] = true;
            modal.find('.confirm-btn').prop('disabled', true);
            var status = modal.find('.setting-status');
            if (!status.length) {
                status = $('<p class="setting-status" role="status" aria-live="polite"></p>').appendTo(modal.find('.modal-body'));
            }
            function feedback(message, error) {
                status.toggleClass('text-danger', !!error).text(message);
                $('#global-setting-status').toggleClass('text-danger', !!error).text(message);
            }
            feedback('Saving...');
            var data = {page: 'Settings'};
            data[name] = val;
            $.ajax({
                type: 'POST',
                url: '?TabletID=' + hiveId + '&' + $.param(data),
                dataType: 'json',
                success: function(result) {
                    if (!result || result.status !== 'ok' || !result.tabletLimits) {
                        feedback(result && result.error || 'Unexpected Settings response. Saved state was not confirmed.', true);
                        return;
                    }
                    var forbidden = result.tabletLimits[type] === '0';
                    var removing = val.split(':')[1] !== '0';
                    feedback(removing && forbidden
                        ? 'Hive default override removed. The CMS default still prohibits this tablet type. Per-node limits take precedence.'
                        : forbidden
                            ? 'The default limit prohibits this tablet type. Per-node limits take precedence.'
                            : 'The default limit does not prohibit this tablet type. Per-node limits take precedence.');
                    modal.data('completed', true);
                    modal.find('.confirm-btn').hide();
                    modal.find('.cancel-btn').text('Close');
                },
                error: function(xhr) {
                    feedback(xhr.responseJSON && xhr.responseJSON.error || 'Request failed. Saved state was not confirmed.', true);
                },
                complete: function() {
                    delete pendingGlobalSettings[type];
                    modal.find('.confirm-btn').prop('disabled', false);
                    $(button).css('color', '');
                }
            });
            return false;
        },
        function () {
            $(button).css('color', '');
        }
    );
}

var Empty = true;

function getBalancerString(balancer) {
    return 'runs=' + balancer.TotalRuns + ' moves=' + balancer.TotalMovements;
}

function updateMoveHistory(result, generation) {
    if (!rebalanceDialogVisible || generation !== rebalanceDialogGeneration) {
        return;
    }
    if (result && typeof result === 'object' && 'Moves' in result) {
        $('#move_history > tbody').empty();
        (result.Moves || []).forEach(function(move) {
            $(move).appendTo('#move_history > tbody');
        });
    }
}

function refreshMoveHistory() {
    if (!rebalanceDialogVisible) {
        return;
    }
    var generation = rebalanceDialogGeneration;
    $.ajax({url: '?TabletID=' + hiveId + '&page=LandingData&moves=1&named_resources=0',
        success: function(result){ updateMoveHistory(result, generation); }
    });
}

// Capture immediately before a refresh, so a delayed response cannot reclaim focus.
function captureNodeTableFocus() {
    var table = document.getElementById('node_table');
    var element = document.activeElement;
    if (!table.contains(element)) {
        return null;
    }
    var cell = element.closest('td, th');
    var row = cell && cell.parentElement;
    var controls = cell ? Array.from(cell.querySelectorAll('a[href], button, [tabindex="0"]')) : [];
    return {
        element: element,
        rowId: row && row.id,
        rowIndex: row && row.sectionRowIndex,
        cellIndex: cell && cell.cellIndex,
        globalType: !!element.closest('#types'),
        type: element.getAttribute('data-tablet-type'),
        controlIndex: controls.indexOf(element)
    };
}

function restoreNodeTableFocus(focus) {
    if (!focus || document.activeElement === focus.element) {
        return;
    }
    // Leave focus alone if another control acquired it during the update.
    if (document.activeElement !== document.body) {
        return;
    }
    var table = document.getElementById('node_table');
    var row = focus.rowId && document.getElementById(focus.rowId);
    if (!row && !focus.globalType) {
        var rows = table.tBodies[0].rows;
        row = rows[Math.min(focus.rowIndex, rows.length - 1)];
    }
    var cell = focus.globalType ? document.getElementById('types') : row && row.cells[focus.cellIndex];
    var target = focus.element.isConnected ? focus.element : null;
    if (!target && cell) {
        var controls = Array.from(cell.querySelectorAll('a[href], button, [tabindex="0"]'));
        target = controls.find(function(control) {
            return focus.type !== null && control.getAttribute('data-tablet-type') === focus.type;
        }) || controls[Math.min(Math.max(focus.controlIndex, 0), controls.length - 1)];
    }
    target = target || (row && row.querySelector('a[href], button, [tabindex="0"]')) || table;
    target.focus({preventScroll: true});
}

function updateNamedResources(html) {
    var body = document.getElementById('named_resource_rows');
    var incoming = document.createElement('tbody');
    incoming.innerHTML = html || '';
    var rowsByName = new Map(Array.from(body.rows, function(row) {
        return [row.cells[0].textContent, row];
    }));
    var selection = window.getSelection();
    var savedSelection = selection && (body.contains(selection.anchorNode) || body.contains(selection.focusNode)) ? {
        anchorNode: selection.anchorNode,
        anchorOffset: selection.anchorOffset,
        focusNode: selection.focusNode,
        focusOffset: selection.focusOffset
    } : null;

    Array.from(incoming.rows).forEach(function(row, index) {
        var name = row.cells[0].textContent;
        var existing = rowsByName.get(name);
        if (existing) {
            // Keep unchanged cells, including their selected text nodes, attached.
            Array.from(row.cells).forEach(function(cell, cellIndex) {
                var existingCell = existing.cells[cellIndex];
                if (existingCell.innerHTML !== cell.innerHTML) {
                    existingCell.innerHTML = cell.innerHTML;
                }
            });
            row = existing;
            rowsByName.delete(name);
        }
        if (body.rows[index] !== row) {
            body.insertBefore(row, body.rows[index] || null);
        }
    });
    rowsByName.forEach(function(row) { row.remove(); });

    // Moving a retained row can reset the browser's selection even when its text survives.
    if (savedSelection && savedSelection.anchorNode.isConnected && savedSelection.focusNode.isConnected) {
        var anchorNode = savedSelection.anchorNode;
        var focusNode = savedSelection.focusNode;
        var anchorLength = anchorNode.nodeType === Node.TEXT_NODE ? anchorNode.length : anchorNode.childNodes.length;
        var focusLength = focusNode.nodeType === Node.TEXT_NODE ? focusNode.length : focusNode.childNodes.length;
        if (savedSelection.anchorOffset <= anchorLength && savedSelection.focusOffset <= focusLength
            && (selection.anchorNode !== anchorNode || selection.anchorOffset !== savedSelection.anchorOffset
                || selection.focusNode !== focusNode || selection.focusOffset !== savedSelection.focusOffset))
        {
            selection.setBaseAndExtent(anchorNode, savedSelection.anchorOffset, focusNode, savedSelection.focusOffset);
        }
    }
}

function fillDataShort(result, generation) {
    if (!result || typeof result !== 'object' || !("TotalTablets" in result)) {
        toggleAlert();
        return false;
    }
    try {
        updateMoveHistory(result, generation);
        if ("TotalTablets" in result) {
            var values = result.RunningTablets + ' of ' + result.TotalTablets;
            if (result.TotalTablets > 0) {
                var percent = Math.floor(result.RunningTablets * 100 / result.TotalTablets) + '%';
                values = percent + ' (' + values + ')';
            }
            var warmup = result.WarmUp ? "<span class='glyphicon glyphicon-fire' style='color:red; margin-right:4px'></span>" : "";
            $('#runningTablets').html(warmup + values);
            $('#aliveNodes').html(result.AliveNodes);
            $('#bootQueue').html(result.BootQueueSize);
            $('#waitQueue').html(result.WaitQueueSize);
            $('#hiveUptime').html(result.HiveUptime);
            $('#maxUsage').html(result.MaxUsage);
            $('#objectImbalance').html(result.ObjectImbalance);
            $('#storageScatter').html(result.StorageScatter);
            if (lastTypesHtml !== result.Types) {
                var typeFocus = captureNodeTableFocus();
                $('#types').html(result.Types);
                $('#types .box').attr({role: 'button', tabindex: '0'});
                restoreNodeTableFocus(typeFocus);
                lastTypesHtml = result.Types;
            }

            $('#resourceTotalCounter').html(result.ResourceTotal.Counter);
            $('#resourceTotalCPU').html(result.ResourceTotal.CPU);
            $('#resourceTotalMemory').html(result.ResourceTotal.Memory);
            $('#resourceTotalNetwork').html(result.ResourceTotal.Network);

            $('#resourceStdDevCounter').html(result.ResourceVariance.Counter);
            $('#resourceStdDevCPU').html(result.ResourceVariance.CPU);
            $('#resourceStdDevMemory').html(result.ResourceVariance.Memory);
            $('#resourceStdDevNetwork').html(result.ResourceVariance.Network);

            $('#resourceScatterCounter').html(result.ScatterHtml.Counter);
            $('#resourceScatterCPU').html(result.ScatterHtml.CPU);
            $('#resourceScatterMemory').html(result.ScatterHtml.Memory);
            $('#resourceScatterNetwork').html(result.ScatterHtml.Network);

            if ("HasNamedResources" in result) {
                $('#named_resources').prop('hidden', !result.HasNamedResources);
            }
            if ("NamedResourceRows" in result && document.getElementById('named_resources').open) {
                updateNamedResources(result.NamedResourceRows);
            }
            $('#types .box').attr({role: 'button', tabindex: '0'});

            $('#current_balancers > tbody > tr').remove();
            for (var b = 0; b < result.Balancers.length; b++) {
                var balancerObj = result.Balancers[b];
                var balancerHtml = $('#balancer' + b)[0];
                balancerHtml.cells[1].innerHTML = balancerObj.TotalRuns;
                balancerHtml.cells[2].innerHTML = balancerObj.TotalMovements;
                if (balancerObj.TotalRuns > 0) {
                    balancerHtml.cells[3].innerHTML = balancerObj.LastRunTimestamp;
                    balancerHtml.cells[4].innerHTML = balancerObj.LastRunMovements;
                } else {
                    balancerHtml.cells[3].innerHTML = '';
                    balancerHtml.cells[4].innerHTML = '';
                }
                if (balancerObj.IsRunningNow && balancerObj.CurrentMaxMovements > 0) {
                    var progress = Math.floor(balancerObj.CurrentMovements * 100 / balancerObj.CurrentMaxMovements) + '%';
                    balancerHtml.cells[5].innerHTML = progress;
                    $('#current_balancers > tbody').append("<tr><td>" + balancerHtml.cells[0].innerHTML + "</td><td>" + progress +"</td></tr>");
                } else {
                    balancerHtml.cells[5].innerHTML = '';
                }
            }
            $('#current_reassigns').text(result.ReassignsRunning);
        }
        refreshReassignGroups(result.ReassignTabletTypes, result.LastReassignStatus);
        clearAlert();
    }
    catch(err) {
        toggleAlert();
        return false;
    }
    return true;
}

function onFreshDataShort(result, generation) {
    fillDataShort(result, generation);
    setTimeout(function(){updateDataShort();}, 500);
}

function onFreshDataLong(result, pollStateVersion, generation) {
    var focus = captureNodeTableFocus();
    var i, nlen;
    try {
        updatingNodes = true;
        if (!fillDataShort(result, generation)) {
            throw new Error('Invalid LandingData response');
        }
        if ("Nodes" in result) {
            var old_nodes = {};
            if (Empty) {
                // initialization
                $('#node_table > tbody > tr').remove();
                Empty = false;
            } else {
                for (var id in Nodes) {
                    old_nodes[id] = true;
                }
            }
            var needs_sort = false;
            var nodes = Array.isArray(result.Nodes) ? result.Nodes : [];
            nlen = nodes.length;
            for (i = 0; i < nlen; i++) {
                var node = nodes[i];
                var old_node = Nodes[node.Id];
                var nodeElement = $('#node' + node.Id).get(0);
                var nodeElement;
                if (old_node) {
                    nodeElement = old_node.NodeElement;
                } else {
                    nodeElement = $('<tr id="node' + node.Id + '"><td><a href="?TabletID=' + hiveId + '&page=NodeInfo&node=' + node.Id + '" title="Node info">' + node.Id + '</a></td>'
                        + '<td></td>'
                        + '<td></td>'
                        + '<td></td>'
                        + '<td></td><td></td><td></td><td></td><td></td><td></td><td></td><td></td><td></td><td></td>'
                        + '<td style="text-align:center"><span role="button" tabindex="0" aria-label="Mark node ' + node.Id + ' down" aria-pressed="false" title="Toggle node availability" onclick="toggleDown(this,' + node.Id + ')" style="cursor:pointer" class="active-mark glyphicon glyphicon-ok"></span></td>'
                        + '<td style="text-align:center"><span role="button" tabindex="0" aria-label="Freeze node ' + node.Id + '" aria-pressed="false" title="Toggle node freeze" onclick="toggleFreeze(this,' + node.Id + ')" style="cursor:pointer" class="glyphicon glyphicon-play"></span></td>'
                        + '<td style="text-align:center"><span role="button" tabindex="0" aria-label="Kick tablets on node ' + node.Id + '" title="Kick tablets on this node" onclick="kickNode(this,' + node.Id + ')" style="cursor:pointer" class="glyphicon glyphicon-transfer"></span></td>'
                        + '<td style="text-align:center"><span role="button" tabindex="0" aria-label="Drain node ' + node.Id + '" title="Drain this node" onclick="drainNode(this,' + node.Id + ')" style="cursor:pointer" class="glyphicon glyphicon-log-out"></span></td>'
                        + '</tr>').appendTo('#node_table > tbody').get(0);
                    nodeElement.cells[1].innerHTML = nodeMonitoringLink(node);
                    nodeElement.cells[2].textContent = node.DataCenter || '';
                }
                delete old_nodes[node.Id];
                if (!old_node || old_node.Alive != node.Alive) {
                    if (node.Alive) {
                        nodeElement.style.color = 'initial';
                    } else {
                        nodeElement.style.color = '#E0E0E0';
                    }
                }
                var element = $(nodeElement.cells[14].children[0]);
                if (!element[0].inProgress && pollStateVersion >= (element[0].nodeStateVersion || 0)) {
                    element.toggleClass('glyphicon-ok', !node.Down);
                    element.toggleClass('glyphicon-remove', !!node.Down);
                    element.attr('aria-pressed', node.Down ? 'true' : 'false');
                }
                element = $(nodeElement.cells[15].children[0]);
                if (!element[0].inProgress && pollStateVersion >= (element[0].nodeStateVersion || 0)) {
                    element.toggleClass('glyphicon-play', !node.Freeze);
                    element.toggleClass('glyphicon-pause', !!node.Freeze);
                    element.attr('aria-pressed', node.Freeze ? 'true' : 'false');
                }
                element = $(nodeElement.cells[17].children[0]);
                element.toggleClass('blinking', !!node.Drain);
                updateDrainDescription(element[0]);
                if (!old_node || old_node.Name != node.Name) {
                    nodeElement.cells[1].innerHTML = nodeMonitoringLink(node);
                }
                if (!old_node || old_node.DataCenter != node.DataCenter) {
                    nodeElement.cells[2].textContent = node.DataCenter || '';
                }
                if (!old_node || old_node.Domain != node.Domain) {
                    nodeElement.cells[3].innerHTML = node.Domain;
                    needs_sort = true;
                }
                if (!old_node || old_node.Uptime != node.Uptime) {
                    nodeElement.cells[4].innerHTML = node.Uptime;
                }
                if (!old_node || old_node.Unknown != node.Unknown) {
                    nodeElement.cells[5].innerHTML = node.Unknown;
                }
                if (!old_node || old_node.Starting != node.Starting) {
                    nodeElement.cells[6].innerHTML = node.Starting;
                }
                if (!old_node || old_node.Running != node.Running) {
                    nodeElement.cells[7].innerHTML = node.Running;
                }
                if (!old_node || old_node.Types != node.Types) {
                    nodeElement.cells[8].innerHTML = node.Types;
                    refreshTypeRequests(nodeElement);
                }
                if (!old_node || old_node.Usage != node.Usage) {
                    nodeElement.cells[9].innerHTML = node.Usage;
                }
                if (!old_node || old_node.ResourceValues[0] != node.ResourceValues[0]) {
                    nodeElement.cells[10].innerHTML = node.ResourceValues[0];
                }
                if (!old_node || old_node.ResourceValues[1] != node.ResourceValues[1]) {
                    nodeElement.cells[11].innerHTML = node.ResourceValues[1];
                }
                if (!old_node || old_node.ResourceValues[2] != node.ResourceValues[2]) {
                    nodeElement.cells[12].innerHTML = node.ResourceValues[2];
                }
                if (!old_node || old_node.ResourceValues[3] != node.ResourceValues[3]) {
                    nodeElement.cells[13].innerHTML = node.ResourceValues[3];
                }
                node.NodeElement = nodeElement;
                Nodes[node.Id] = node;
            }
            for (var id in old_nodes) {
                $('#node' + id).remove();
                delete Nodes[id];
            }
            if (needs_sort) {
                $('#node_table > tbody > tr').sort(function(a,b) {
                    if (a.cells[3].innerHTML > b.cells[3].innerHTML)
                        return 1;
                    if (a.cells[3].innerHTML < b.cells[3].innerHTML)
                        return -1;
                    return parseInt(a.cells[0].textContent, 10) - parseInt(b.cells[0].textContent, 10);
                }).appendTo('#node_table > tbody');
            }
        }
        updatingNodes = false;
        clearAlert();
    }
    catch(err) {
        updatingNodes = false;
        toggleAlert();
    }
    restoreNodeTableFocus(focus);
    setTimeout(function(){updateDataLong();}, 500 + (nlen || 0) * 10);
}

var switchToLong = false;

function namedResourcesQuery() {
    return '&named_resources=' + (document.getElementById('named_resources').open ? '1' : '0');
}

document.getElementById('named_resources').addEventListener('toggle', function() {
    if (this.open) {
        $.ajax({url: '?TabletID=' + hiveId + '&page=LandingData&named_resources=1',
            success: function(result){ fillDataShort(result); },
            error: toggleAlert
        });
    }
});

function updateDataShort() {
    if (switchToLong) {
        updateDataLong();
        return;
    }
    var generation = rebalanceDialogGeneration;
    $.ajax({url: ('?TabletID=' + hiveId + '&page=LandingData' + namedResourcesQuery() + (rebalanceDialogVisible ? '&moves=1' : '')),
        success: function(result){ onFreshDataShort(result, generation); },
        error: function(){ toggleAlert(); setTimeout(updateDataShort, 1000); }
    });
}

function updateDataLong() {
    var pollStateVersion = nodeStateVersion;
    var generation = rebalanceDialogGeneration;
    $.ajax({url: ('?TabletID=' + hiveId + '&page=LandingData&nodes=1' + namedResourcesQuery() + (rebalanceDialogVisible ? '&moves=1' : '')),
        success: function(result){ onFreshDataLong(result, pollStateVersion, generation); },
        error: function(){ toggleAlert(); setTimeout(updateDataLong, 1000); }
    });
}

function updateData() {
    switchToLong = true;
}

updateDataShort();


            )___";
        out << "</script>";
        out << "</body>";
    }
};

class TTxMonEvent_LandingData : public TTransactionBase<THive> {
public:
    const TActorId Source;
    TAutoPtr<NMon::TEvRemoteHttpInfo> Event;
    TCgiParameters Cgi;

    TTxMonEvent_LandingData(const TActorId &source, NMon::TEvRemoteHttpInfo::TPtr& ev, TSelf *hive)
        : TBase(hive)
        , Source(source)
        , Event(ev->Release())
        , Cgi(GetParams(Event.Get()))
    {}

    TTxType GetTxType() const override { return NHive::TXTYPE_MON_LANDING_DATA; }

    bool Execute(TTransactionContext &txc, const TActorContext& ctx) override {
        Y_UNUSED(txc);
        TStringStream str;
        RenderJSONPage(str);
        ctx.Send(Source, new NMon::TEvRemoteJsonInfoRes(str.Str()));
        return true;
    }

    void Complete(const TActorContext& ctx) override {
        Y_UNUSED(ctx);
    }

    struct TTabletsRunningInfo {
        TNodeId NodeId;
        TTabletTypes::EType TabletType;
        ui64 LeaderCount = 0;
        ui64 FollowerCount = 0;
        ui64 MaxCount = 0;
        bool Explicit = false; // availability is set on the node, overriding DefaultTabletLimit

        TTabletsRunningInfo(TNodeId node, TTabletTypes::EType tabletType) : NodeId(node)
                                                                          , TabletType(tabletType)
        {
        }

        TString ToHTML() const {
            auto totalCount = LeaderCount + FollowerCount;
            TStringBuilder str;
            str << "<span role='button' tabindex='0' title='" << TTabletTypes::EType_Name(TabletType)
                << (Explicit ? " (set on node)" : " (default)") << "' ";
            if (MaxCount > 0) {
                str << " class='box' ";
            } else {
                str << " class='box box-disabled' ";
            }
            if (totalCount > MaxCount || Explicit) {
                str << " style='";
                if (totalCount > MaxCount) {
                    str << "color: red;";
                }
                if (Explicit) {
                    str << "font-weight: bold;";
                }
                str << "' ";
            }
            str << " data-tablet-type='" << (ui32)TabletType
                << "' data-type-state='" << MaxCount << ":" << Explicit << "'";
            str << " onclick='"  << (MaxCount == 0 ? "enableType" : "disableType")
                << "(this," << NodeId << "," << (ui32)TabletType << ")";
            str << "'>";
            str << GetTabletTypeShortName(TabletType);
            str << " ";
            str << LeaderCount;
            if (FollowerCount > 0) {
                str << " (" << FollowerCount << ")";
            }
            str << "</span>";
            return str;
        }
    };

    TString GetNamedResourceRowsHtml() const {
        TStringBuilder rows;
        for (const TString& name : Self->NamedResourceRegistry.GetKnownNames()) {
            const auto& settings = Self->GetNamedResourceSettings(name);
            ui64 total = 0;
            ui64 transferable = 0;
            double maxUsage = 0;
            ui64 overCapacity = 0;
            ui64 spareCapacity = 0;
            for (const auto& [nodeId, node] : Self->Nodes) {
                if (!node.IsAlive()) {
                    continue;
                }
                total += node.NamedResourceValues.GetValue(name);
                transferable += node.NamedResourceValues.GetTransferableValue(name);
                if (auto usage = node.GetNamedResourceUsage(name)) {
                    maxUsage = std::max(maxUsage, *usage);
                    overCapacity += *usage > 1;
                    spareCapacity += *usage < 1;
                }
            }
            rows << "<tr><td>" << EncodeHtmlPcdata(name) << "</td>"
                 << "<td>" << NKikimrConfig::THiveConfig::TNamedResourceSettings::EBalanceMode_Name(settings.BalanceMode) << "</td>"
                 << "<td>" << total << "</td>"
                 << "<td>" << transferable << "</td>"
                 << "<td>" << Sprintf("%.3f", maxUsage) << "</td>"
                 << "<td>" << overCapacity << "</td>"
                 << "<td>" << spareCapacity << "</td></tr>";
        }
        return rows;
    }

    void RenderJSONPage(IOutputStream &out) {
        ui64 nodes = 0;
        ui64 tablets = 0;
        ui64 runningTablets = 0;
        ui64 aliveNodes = 0;

        TSet<TTabletTypes::EType> reassignTabletTypes;

        for (const auto& pr : Self->Tablets) {
            reassignTabletTypes.insert(pr.second.Type);
            ++tablets;
            if (pr.second.IsRunning() || pr.second.IsLockedToActor()) {
                ++runningTablets;
            }
            for (const auto& follower : pr.second.Followers) {
                ++tablets;
                if (follower.IsRunning()) {
                    ++runningTablets;
                }
            }
        }

        for (const auto& pr : Self->Nodes) {
            if (pr.second.IsAlive()) {
                ++aliveNodes;
            }
            if (!pr.second.IsUnknown()) {
                ++nodes;
            }
        }

        NJson::TJsonValue jsonData;
        THive::THiveStats stats = Self->GetStats();

        jsonData["TotalTablets"] = tablets;
        jsonData["RunningTablets"] = runningTablets;
        jsonData["TotalNodes"] = nodes;
        jsonData["AliveNodes"] = aliveNodes;
        jsonData["ResourceTotal"] = GetResourceValuesJson(Self->TotalRawResourceValues);
        jsonData["ResourceVariance"] = GetResourceValuesJson(Self->GetStDevResourceValues());
        jsonData["HasNamedResources"] = !Self->NamedResourceRegistry.GetKnownNames().empty();
        // Missing parameter preserves the legacy LandingData response for existing clients.
        if (Cgi.Get("named_resources") != "0") {
            jsonData["NamedResourceRows"] = GetNamedResourceRowsHtml();
        }
        jsonData["BootQueueSize"] = Self->BootQueue.BootQueue.size();
        jsonData["WaitQueueSize"] = Self->BootQueue.WaitQueue.size();
        jsonData["HiveUptime"] = GetDurationString(TActivationContext::Now() - Self->StartTime());
        jsonData["Balancers"] = Self->GetBalancerProgressJson();
        jsonData["MaxUsage"] =  GetValueWithColoredGlyph(stats.MaxUsage, Self->GetMaxNodeUsageToKick()) ;
        auto scatterHtml = convert(stats.ScatterByResource, Self->GetMinScatterToBalance(), GetValueWithColoredGlyph);
        jsonData["ScatterHtml"]["Counter"] = std::get<NMetrics::EResource::Counter>(scatterHtml);
        jsonData["ScatterHtml"]["CPU"] = std::get<NMetrics::EResource::CPU>(scatterHtml);
        jsonData["ScatterHtml"]["Memory"] = std::get<NMetrics::EResource::Memory>(scatterHtml);
        jsonData["ScatterHtml"]["Network"] = std::get<NMetrics::EResource::Network>(scatterHtml);
        jsonData["ObjectImbalance"] = GetValueWithColoredGlyph(Self->ObjectDistributions.GetMaxImbalance(), Self->GetObjectImbalanceToBalance());
        jsonData["StorageScatter"] = GetValueWithColoredGlyph(Self->StorageScatter, Self->GetMinStorageScatterToBalance());
        jsonData["WarmUp"] = Self->WarmUp;
        jsonData["Types"] = GetTypesHtml(Self->SeenTabletTypes, Self->GetTabletLimit());
        jsonData["ReassignsRunning"] = Self->ReassignsRunning;
        jsonData["LastReassignStatus"] = Self->LastReassignStatus;
        auto& reassignTypes = jsonData["ReassignTabletTypes"];
        reassignTypes.SetType(NJson::EJsonValueType::JSON_ARRAY);
        for (auto type : reassignTabletTypes) {
            NJson::TJsonValue item;
            item["type"] = static_cast<ui32>(type);
            item["name"] = TTabletTypes::TypeToStr(type);
            reassignTypes.AppendValue(item);
        }

        if (Cgi.Get("nodes") == "1") {
            TVector<TNodeInfo*> nodeInfos;
            nodeInfos.reserve(Self->Nodes.size());
            for (auto& pr : Self->Nodes) {
                if (!pr.second.IsUnknown()) {
                    nodeInfos.push_back(&pr.second);
                }
            }
            std::sort(nodeInfos.begin(), nodeInfos.end(), [](TNodeInfo* a, TNodeInfo* b) -> bool {
                return std::make_tuple(a->ServicedDomains, a->Id) < std::make_tuple(b->ServicedDomains, b->Id);
            });

            TInstant aliveLine = TInstant::Now() - TDuration::Minutes(10);

            NJson::TJsonValue& jsonNodes = jsonData["Nodes"];
            jsonNodes.SetType(NJson::JSON_ARRAY);
            for (TNodeInfo* nodeInfo : nodeInfos) {
                TNodeInfo& node = *nodeInfo;
                TNodeId id = node.Id;

                if (!node.IsAlive()
                    && TInstant::MilliSeconds(node.Statistics.GetLastAliveTimestamp()) < aliveLine
                    && !node.Down
                    && !node.Freeze)
                {
                    continue;
                }

                NJson::TJsonValue& jsonNode = jsonNodes.AppendValue(NJson::TJsonValue());
                TString name = "";
                TString host;
                auto it = Self->NodesInfo.find(node.Id);
                if (it != Self->NodesInfo.end()) {
                    auto &ni = it->second;
                    if (ni.Host.empty()) {
                        name = ni.Address + ":" + ToString(ni.Port);
                        host = ni.Address;
                    } else {
                        name = ni.Host.substr(0, ni.Host.find('.')) + ":" + ToString(ni.Port);
                        host = ni.Host;
                    }
                }

                jsonNode["Id"] = id;
                jsonNode["Host"] = host;
                jsonNode["Name"] = name;
                if (node.LocationAcquired) {
                    jsonNode["DataCenter"] = node.Location.GetDataCenterId();
                }
                jsonNode["Domain"] = node.ServicedDomains.empty() ? "" : Self->GetDomainName(node.GetServicedDomain());
                jsonNode["Alive"] = node.IsAlive();
                jsonNode["Down"] = node.Down;
                jsonNode["Freeze"] = node.Freeze;
                jsonNode["Drain"] = node.IsAlive() ? node.Drain : false;
                jsonNode["Uptime"] = node.IsAlive() ? GetDurationString(node.GetUptime()) : "";
                jsonNode["Unknown"] = node.Tablets[TTabletInfo::EVolatileState::TABLET_VOLATILE_STATE_UNKNOWN].size();
                jsonNode["Starting"] = node.Tablets[TTabletInfo::EVolatileState::TABLET_VOLATILE_STATE_STARTING].size();
                jsonNode["Running"] = node.Tablets[TTabletInfo::EVolatileState::TABLET_VOLATILE_STATE_RUNNING].size();
                {
                    TString types;
                    for (auto tabletType : Self->SeenTabletTypes) {
                        TTabletsRunningInfo current(node.Id, tabletType);
                        current.MaxCount = node.GetMaxCountForTabletType(tabletType);
                        if (auto it = node.TabletAvailability.find(tabletType); it != node.TabletAvailability.end()) {
                            current.Explicit = it->second.IsSet;
                        }
                        if (auto it = node.TabletsRunningByType.find(tabletType); it != node.TabletsRunningByType.end()) {
                            for (const auto* tablet : it->second) {
                                if (tablet == nullptr) {
                                    continue;
                                }
                                if (tablet->IsLeader()) {
                                    ++current.LeaderCount;
                                } else {
                                    ++current.FollowerCount;
                                }
                            }
                        }

                        if (!types.empty()) {
                            types += ' ';
                        }
                        types += current.ToHTML();
                    }
                    jsonNode["Types"] = types;
                }
                double nodeUsage = node.GetNodeUsage();
                TStringBuilder usage;
                usage << GetConditionalRedString(Sprintf("%.3f", nodeUsage), nodeUsage >= 1);
                double maxTabletImpact = node.GetMaxTabletImpact();
                if (maxTabletImpact > 0) {
                    TStringBuilder title;
                    title << "Max tablet impact: " << Sprintf("%.3f", maxTabletImpact);
                    const TTabletInfo* pinned = node.GetPinnedTablet();
                    if (pinned != nullptr) {
                        title << ", " << pinned->ToString() << " is pinned here";
                    }
                    usage << " <span class='glyphicon glyphicon-pushpin' title='" << title << "'></span>";
                }
                jsonNode["Usage"] = usage;
                jsonNode["ResourceValues"] = GetResourceValuesJson(node.ResourceValues, node.ResourceMaximumValues);
                jsonNode["StDevResourceValues"] = GetResourceValuesText(node.GetStDevResourceValues());
            }
        }
        if (Cgi.Get("moves") == "1") {
            NJson::TJsonValue& moves = jsonData["Moves"];
            if (Self->TabletMoveHistory.TotalSize()) {
                for (int i = Self->TabletMoveHistory.TotalSize() - 1; i >= (int)Self->TabletMoveHistory.FirstIndex(); --i) {
                    moves.AppendValue(Self->TabletMoveHistory[i].ToHTML());
                }
            }
        }
        NJson::WriteJson(&out, &jsonData);
    }
};

class TTxMonEvent_SetDown : public TTxSetDown, public TLoggedMonTransaction {
public:
    TString Response;
    TString Status = THttpStatus::OK;
    THolder<NMon::TEvRemoteHttpInfo> Event;

    TTxMonEvent_SetDown(const TActorId& source, TNodeId nodeId, bool down, TSelf* hive, NMon::TEvRemoteHttpInfo::TPtr& ev)
        : TTxSetDown(nodeId, down, hive, source)
        , TLoggedMonTransaction(ev, hive)
        , Event(ev->Release())
    {
        Reason = EHiveEventReason::MonitoringRequest;
        ReasonDetails = TStringBuilder() << "user=" << GetUserForLog();
    }

    TTxType GetTxType() const override { return NHive::TXTYPE_MON_SET_DOWN; }

    bool Execute(TTransactionContext& txc, const TActorContext&) override {
        if (Event->GetMethod() != HTTP_METHOD_POST) {
            Response = R"({"error":"Must use POST request"})";
            Status = THttpStatus::BAD_REQUEST;
            return true;
        }
        NIceDb::TNiceDb db(txc.DB);
        if (SetDown(db)) {
            NJson::TJsonValue jsonOperation;
            jsonOperation["NodeId"] = NodeId;
            jsonOperation["Down"] = Down;
            WriteOperation(db, jsonOperation, "Hive UI: node down state changed");
            Response = "{\"NodeId\":" + ToString(NodeId) + ',' + "\"Down\":" + (Down ? "true" : "false") + "}";
        } else {
            Response = "{\"error\":\"Node " + ToString(NodeId) + " not found\"}";
            Status = THttpStatus::BAD_REQUEST;
        }
        return true;
    }

    void Complete(const TActorContext& ctx) override {
        if (Status != THttpStatus::OK) {
            YDB_LOG_DEBUG("THive::TTxMonEvent_SetDown::Complete",
                {"logPrefix", GetLogPrefix()},
                {"nodeId", NodeId},
                {"down", Down},
                {"response", Response});
        }
        ctx.Send(Source, MakeRawHttpEvent(Status, Response));
    }
};

class TTxMonEvent_SetFreeze : public TTransactionBase<THive>, public TLoggedMonTransaction {
public:
    const TActorId Source;
    const TNodeId NodeId;
    const bool Freeze;
    TString Response;
    TString Status = THttpStatus::OK;
    THolder<NMon::TEvRemoteHttpInfo> Event;

    TTxMonEvent_SetFreeze(const TActorId& source, TNodeId nodeId, bool freeze, TSelf* hive, NMon::TEvRemoteHttpInfo::TPtr& ev)
        : TBase(hive)
        , TLoggedMonTransaction(ev, hive)
        , Source(source)
        , NodeId(nodeId)
        , Freeze(freeze)
        , Event(ev->Release())
    {}

    TTxType GetTxType() const override { return NHive::TXTYPE_MON_SET_FREEZE; }

    bool Execute(TTransactionContext& txc, const TActorContext&) override {
        if (Event->GetMethod() != HTTP_METHOD_POST) {
            Response = R"({"error":"Must use POST request"})";
            Status = THttpStatus::BAD_REQUEST;
            return true;
        }
        NIceDb::TNiceDb db(txc.DB);
        TNodeInfo* node = Self->FindNode(NodeId);
        if (node != nullptr) {
            node->SetFreeze(Freeze, EHiveEventReason::MonitoringRequest, TStringBuilder() << "user=" << GetUserForLog());
            db.Table<Schema::Node>().Key(NodeId).Update(NIceDb::TUpdate<Schema::Node::Freeze>(Freeze));
            NJson::TJsonValue jsonOperation;
            jsonOperation["NodeId"] = NodeId;
            jsonOperation["Freeze"] = Freeze;
            WriteOperation(db, jsonOperation, "Hive UI: node freeze state changed");
            Response = "{\"NodeId\":" + ToString(NodeId) + ',' + "\"Freeze\":" + (Freeze ? "true" : "false") + "}";
        } else {
            Response = "{\"error\":\"Node " + ToString(NodeId) + " not found\"}";
            Status = THttpStatus::BAD_REQUEST;
        }
        return true;
    }

    void Complete(const TActorContext& ctx) override {
        if (Status != THttpStatus::OK) {
            YDB_LOG_DEBUG("THive::TTxMonEvent_SetFreeze::Complete",
                {"logPrefix", GetLogPrefix()},
                {"nodeId", NodeId},
                {"freeze", Freeze},
                {"response", Response});
        }
        ctx.Send(Source, MakeRawHttpEvent(Status, Response));
    }
};

class TTxMonEvent_KickNode
    : public TTransactionBase<THive>
    , public TLoggedMonTransaction
{
public:
    const TActorId Source;
    const TNodeId NodeId;
    ui64 Kicked = 0;
    TString Response;
    TString Status = THttpStatus::OK;
    THolder<NMon::TEvRemoteHttpInfo> Event;

    TTxMonEvent_KickNode(const TActorId& source, TNodeId nodeId, TSelf* hive, NMon::TEvRemoteHttpInfo::TPtr& ev)
        : TBase(hive)
        , TLoggedMonTransaction(ev, hive)
        , Source(source)
        , NodeId(nodeId)
        , Event(ev->Release())
    {}

    TTxType GetTxType() const override { return NHive::TXTYPE_MON_KICK_NODE; }

    bool Execute(TTransactionContext& txc, const TActorContext&) override {
        if (Event->GetMethod() != HTTP_METHOD_POST) {
            Response = R"({"error":"Must use POST request"})";
            Status = THttpStatus::BAD_REQUEST;
            return true;
        }
        TNodeInfo* node = Self->FindNode(NodeId);
        if (node != nullptr) {
            int kicked = 0;
            for (TTabletInfo* tablet : node->Tablets[TTabletInfo::EVolatileState::TABLET_VOLATILE_STATE_RUNNING]) {
                tablet->Kick();
                ++kicked;
            }
            NIceDb::TNiceDb db(txc.DB);
            NJson::TJsonValue operation;
            operation["Command"] = "KickNode";
            operation["Node"] = NodeId;
            operation["TabletsKicked"] = kicked;
            WriteOperation(db, operation, "Hive UI: node tablets kicked");
            Kicked = kicked;
            Response = "{\"TabletsKicked\":" + ToString(kicked) + "}";
        } else {
            Response = "{\"error\":\"Node " + ToString(NodeId) + " not found\"}";
            Status = THttpStatus::BAD_REQUEST;
        }
        return true;
    }

    void Complete(const TActorContext& ctx) override {
        if (Status == THttpStatus::OK) {
            YDB_LOG_INFO("Hive UI: node tablets kicked",
                {"logPrefix", GetLogPrefix()},
                {"user", GetMonUserForLog(Event.Get())},
                {"nodeId", NodeId},
                {"tabletsKicked", Kicked});
        } else {
            YDB_LOG_DEBUG("THive::TTxMonEvent_KickNode::Complete",
                {"logPrefix", GetLogPrefix()},
                {"nodeId", NodeId},
                {"response", Response});
        }
        ctx.Send(Source, MakeRawHttpEvent(Status, Response));
    }
};

// These actors only wait for a command result; stopping them does not cancel the command.
static NMon::TEvRemoteBinaryInfoRes* MakeInterruptedMonWaitResponse() {
    return MakeRawHttpEvent(THttpStatus::SERVICE_UNAVAILABLE,
        R"({"status":"ERROR","error":"Waiting for command result was interrupted. The command may still be running."})");
}

class TDrainNodeWaitActor : public TActor<TDrainNodeWaitActor>, public ISubActor {
public:
    TActorId Source;
    THive* Hive;

    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::HIVE_MON_REQUEST;
    }

    TDrainNodeWaitActor(const TActorId& source, THive* hive)
        : TActor(&TDrainNodeWaitActor::StateWork)
        , Source(source)
        , Hive(hive)
    {}

    void PassAway() override {
        Hive->RemoveSubActor(this);
        return IActor::PassAway();
    }

    void Cleanup() override {
        Send(Source, MakeInterruptedMonWaitResponse());
        PassAway();
    }

    TSubActorId GetId() const override {
        return SelfId().LocalId();
    }

    void Handle(TEvHive::TEvDrainNodeResult::TPtr& result) {
        Send(Source, new NMon::TEvRemoteJsonInfoRes(
            TStringBuilder() << "{\"status\":\"" << NKikimrProto::EReplyStatus_Name(result->Get()->Record.GetStatus()) << "\","
                             << "\"movements\":" << result->Get()->Record.GetMovements() << "}"));
        PassAway();
    }

    STATEFN(StateWork) {
        switch (ev->GetTypeRewrite()) {
            cFunc(TEvents::TSystem::PoisonPill, Cleanup);
            hFunc(TEvHive::TEvDrainNodeResult, Handle);
        }
    }
};

class TTxMonEvent_DrainNode
    : public TTransactionBase<THive>
    , public TLoggedMonTransaction
{
public:
    TAutoPtr<NMon::TEvRemoteHttpInfo> Event;
    TActorId Source;
    TNodeId NodeId = 0;
    bool Wait = true;
    bool ValidWait = false;
    TActorId WaitActorId;
    bool Ok = true;

    TTxMonEvent_DrainNode(const TActorId& source, NMon::TEvRemoteHttpInfo::TPtr& ev, TSelf* hive)
        : TBase(hive)
        , TLoggedMonTransaction(ev, hive)
        , Event(ev->Release())
        , Source(source)
    {
        auto cgi = GetParams(Event.Get());
        NodeId = FromStringWithDefault<TNodeId>(cgi.Get("node"), NodeId);
        ValidWait = ParseMonWait(cgi, Wait);
    }

    TTxType GetTxType() const override { return NHive::TXTYPE_MON_DRAIN_NODE; }

    bool Execute(TTransactionContext& txc, const TActorContext& ctx) override {
        if (Event->GetMethod() != HTTP_METHOD_POST || !ValidWait || !Self->FindNode(NodeId)) {
            Ok = false;
            return true;
        }
        if (Self->FindNode(NodeId)->Drain || !Self->BalancerNodes.contains(NodeId)) {
            NIceDb::TNiceDb db(txc.DB);
            NJson::TJsonValue operation;
            operation["Command"] = "DrainNode";
            operation["Phase"] = "Requested";
            operation["Node"] = NodeId;
            WriteOperation(db, operation, "Hive UI: node drain requested");
        }
        TActorId waitActorId;
        TDrainNodeWaitActor* waitActor = nullptr;
        if (Wait) {
            waitActor = new TDrainNodeWaitActor(Source, Self);
            WaitActorId = ctx.RegisterWithSameMailbox(waitActor);
            Self->SubActors.emplace_back(waitActor);
        }
        return true;
    }

    void Complete(const TActorContext& ctx) override {
        if (Ok) {
            YDB_LOG_INFO("Hive UI: node drain requested",
                {"logPrefix", GetLogPrefix()},
                {"user", GetMonUserForLog(Event.Get())},
                {"nodeId", NodeId},
                {"wait", Wait});
            if (Wait) {
                Self->Execute(Self->CreateSwitchDrainOn(NodeId, {}, WaitActorId));
            } else {
                Self->Execute(Self->CreateSwitchDrainOn(NodeId, {}, {}));
                ctx.Send(Source, MakeRawHttpEvent(THttpStatus::OK, R"({"status":"SCHEDULED"})"));
            }
        } else {
            ctx.Send(Source, MakeRawHttpEvent(THttpStatus::BAD_REQUEST, R"({"status":"ERROR"})"));
        }
    }
};

class TTxMonEvent_Rebalance
    : public TTransactionBase<THive>
    , public TLoggedMonTransaction
{
public:
    const TActorId Source;
    int MaxMovements = 1000;
    ui64 MaxInFlight = 1;
    TString Response;
    bool ValidParameters = true;
    TString Status = THttpStatus::OK;
    THolder<NMon::TEvRemoteHttpInfo> Event;

    TTxMonEvent_Rebalance(const TActorId& source, NMon::TEvRemoteHttpInfo::TPtr& ev, TSelf* hive)
        : TBase(hive)
        , TLoggedMonTransaction(ev, hive)
        , Source(source)
        , Event(ev->Release())
    {
        auto cgi = GetParams(Event.Get());
        ValidParameters = ParseMonUnsigned(cgi, "movements", MaxMovements)
            && ParseMonUnsigned(cgi, "inflight", MaxInFlight) && MaxInFlight > 0;
    }

    TTxType GetTxType() const override { return NHive::TXTYPE_MON_REBALANCE; }

    bool Execute(TTransactionContext& txc, const TActorContext&) override {
        if (Event->GetMethod() != HTTP_METHOD_POST) {
            Response = R"({"error":"Must use POST request"})";
            Status = THttpStatus::BAD_REQUEST;
            return true;
        }
        if (!ValidParameters) {
            Response = R"({"error":"movements must be a non-negative int32 and inflight a positive uint64"})";
            Status = THttpStatus::BAD_REQUEST;
            return true;
        }
        bool started = Self->StartHiveBalancer({
            .Type = EBalancerType::Manual,
            .MaxMovements = MaxMovements,
            .MaxInFlight = MaxInFlight,
        });
        if (started) {
            NIceDb::TNiceDb db(txc.DB);
            NJson::TJsonValue operation;
            operation["Command"] = "Rebalance";
            operation["Phase"] = "Requested";
            operation["MaxMovements"] = MaxMovements;
            operation["MaxInFlight"] = MaxInFlight;
            WriteOperation(db, operation, "Hive UI: manual rebalance requested");
        }
        Response = started ? R"({"status":"STARTED"})"
            : R"({"status":"NOT_STARTED","error":"Another balancer is already running"})";
        Status = started ? THttpStatus::OK : THttpStatus::CONFLICT;
        YDB_LOG_INFO("Hive UI: manual rebalance requested",
            {"logPrefix", GetLogPrefix()},
            {"user", GetMonUserForLog(Event.Get())},
            {"maxMovements", MaxMovements},
            {"maxInFlight", MaxInFlight},
            {"started", started});
        return true;
    }

    void Complete(const TActorContext& ctx) override {
        ctx.Send(Source, MakeRawHttpEvent(Status, Response));
    }
};

class TTxMonEvent_StorageRebalance
    : public TTransactionBase<THive>
    , public TLoggedMonTransaction
{
public:
    const TActorId Source;
    TStorageBalancerSettings Settings;
    TString Response;
    bool ValidParameters = true;
    TString Status = THttpStatus::OK;
    THolder<NMon::TEvRemoteHttpInfo> Event;

    TTxMonEvent_StorageRebalance(const TActorId& source, NMon::TEvRemoteHttpInfo::TPtr& ev, TSelf* hive)
        : TBase(hive)
        , TLoggedMonTransaction(ev, hive)
        , Source(source)
        , Event(ev->Release())
    {
        auto cgi = GetParams(Event.Get());
        Settings.NumReassigns = 1000;
        ValidParameters = ParseMonUnsigned(cgi, "reassigns", Settings.NumReassigns)
            && ParseMonUnsigned(cgi, "inflight", Settings.MaxInFlight) && Settings.MaxInFlight > 0;
        Settings.StoragePool = cgi.Get("pool");
    }

    TTxType GetTxType() const override { return NHive::TXTYPE_MON_REBALANCE; }

    bool Execute(TTransactionContext& txc, const TActorContext&) override {
        if (Event->GetMethod() != HTTP_METHOD_POST) {
            Response = R"({"error":"Must use POST request"})";
            Status = THttpStatus::BAD_REQUEST;
            return true;
        }
        if (!ValidParameters) {
            Response = R"({"error":"reassigns must be a non-negative uint64 and inflight a positive uint64"})";
            Status = THttpStatus::BAD_REQUEST;
            return true;
        }
        bool started = Self->StartHiveStorageBalancer(Settings);
        if (started) {
            NIceDb::TNiceDb db(txc.DB);
            NJson::TJsonValue operation;
            operation["Command"] = "StorageRebalance";
            operation["Phase"] = "Requested";
            operation["StoragePool"] = Settings.StoragePool;
            operation["NumReassigns"] = Settings.NumReassigns;
            operation["MaxInFlight"] = Settings.MaxInFlight;
            WriteOperation(db, operation, "Hive UI: storage rebalance requested");
        }
        Response = started ? R"({"status":"STARTED"})"
            : R"({"status":"NOT_STARTED","error":"Another balancer is already running"})";
        Status = started ? THttpStatus::OK : THttpStatus::CONFLICT;
        YDB_LOG_INFO("Hive UI: storage rebalance requested",
            {"logPrefix", GetLogPrefix()},
            {"user", GetMonUserForLog(Event.Get())},
            {"storagePool", Settings.StoragePool},
            {"numReassigns", Settings.NumReassigns},
            {"maxInFlight", Settings.MaxInFlight},
            {"started", started});
        return true;
    }

    void Complete(const TActorContext& ctx) override {
        ctx.Send(Source, MakeRawHttpEvent(Status, Response));
    }
};

class TTxMonEvent_RebalanceFromScratch
    : public TTransactionBase<THive>
    , public TLoggedMonTransaction
{
public:
    const TActorId Source;
    TString TenantName;
    TString Response = R"({"status":"ACCEPTED"})";
    TString Status = THttpStatus::OK;
    THolder<NMon::TEvRemoteHttpInfo> Event;

    TTxMonEvent_RebalanceFromScratch(const TActorId& source, NMon::TEvRemoteHttpInfo::TPtr& ev, TSelf* hive)
        : TBase(hive)
        , TLoggedMonTransaction(ev, hive)
        , Source(source)
        , Event(ev->Release())
    {
        TenantName = GetParams(Event.Get()).Get("tenantName");
    }

    TTxType GetTxType() const override { return NHive::TXTYPE_MON_REBALANCE_FROM_SCRATCH; }

    bool ValidateTenantName() {
        auto domainId = Self->GetMySubDomainKey();
        auto* domainInfo = Self->FindDomain(domainId);
        if (!domainInfo || !domainInfo->Path) {
            return false;
        }
        return TenantName == domainInfo->Path;
    }

    bool Execute(TTransactionContext& txc, const TActorContext&) override {
        if (Event->GetMethod() != HTTP_METHOD_POST) {
            Response = R"({"error":"Must use POST request"})";
            Status = THttpStatus::BAD_REQUEST;
            return true;
        }
        if (!ValidateTenantName()) {
            Response = R"({"error":"Tenant name does not match this Hive's domain"})";
            Status = THttpStatus::BAD_REQUEST;
            return true;
        }
        YDB_LOG_INFO("Hive UI: rebalance from scratch requested, restarting all tablets",
            {"logPrefix", GetLogPrefix()},
            {"user", GetMonUserForLog(Event.Get())},
            {"tenantName", TenantName},
            {"tabletsCount", Self->Tablets.size()});
        NIceDb::TNiceDb db(txc.DB);
        NJson::TJsonValue operation;
        operation["Command"] = "RebalanceFromScratch";
        operation["Phase"] = "Requested";
        operation["TenantName"] = TenantName;
        operation["TabletsCount"] = Self->Tablets.size();
        WriteOperation(db, operation, "Hive UI: rebalance from scratch requested");
        for (const auto& tablet : Self->Tablets) {
            Self->Execute(Self->CreateForceRestartTablet(tablet.second.GetFullTabletId()));
        }
        return true;
    }

    void Complete(const TActorContext& ctx) override {
        ctx.Send(Source, MakeRawHttpEvent(Status, Response));
    }
};

template <typename T>
bool ParseReassignNumber(const TCgiParameters& params, const TString& name, T& value) {
    return !params.Has(name) || TryFromString(params.Get(name), value);
}

class TTxMonReassignBase : public TTxReassignTablets {
protected:
    using TTxReassignTablets::TTxReassignTablets;

    void ParseFilters(const TCgiParameters& params) {
        if (params.Has("tablet") && params.Get("tablet") != "all") {
            TTabletId tablet = 0;
            if (!TryFromString(params.Get("tablet"), tablet) || tablet == 0) {
                Error = "invalid tablet";
                return;
            }
            TabletFilter.TabletId = tablet;
        }
        int type = TTabletTypes::TypeInvalid;
        if (!ParseReassignNumber(params, "type", type) || !TTabletTypes::EType_IsValid(type)
            || (params.Has("type") && type == TTabletTypes::TypeInvalid))
        {
            Error = "invalid tablet type";
            return;
        }
        TabletFilter.TabletType = static_cast<TTabletTypes::EType>(type);
        if (!ParseReassignNumber(params, "group", GroupId)
            || (params.Has("group") && GroupId == 0))
        {
            Error = "invalid storage group";
            return;
        }
        StoragePool = params.Get("storagePool");
        if (!ParseReassignNumber(params, "percent", TabletPercent) || TabletPercent == 0 || TabletPercent > 100) {
            Error = "invalid percent";
        }
    }
};

class TTxMonEvent_ReassignTablet : public TTxMonReassignBase {
    struct TMonitoringReassignCallback : IReassignCallback {
        IEventBase* MakeEvent(ui64 tabletsDone) override {
            NJson::TJsonValue response;
            response["total"] = tabletsDone;
            return new NMon::TEvRemoteJsonInfoRes(NJson::WriteJson(response, false));
        }

        IEventBase* MakeCancelledEvent(ui64 tabletsDone) override {
            NJson::TJsonValue response;
            response["success"] = false;
            response["cancelled"] = true;
            response["error"] = "Operation interrupted";
            response["total"] = tabletsDone;
            return new NMon::TEvRemoteJsonInfoRes(NJson::WriteJson(response, false));
        }
    };

    TAutoPtr<NMon::TEvRemoteHttpInfo> Event;
    bool Wait = true;
    i64 NumTablets = 0;

    bool CheckTabletsCount(ui64 count) override {
        if (!IsMonitoringTabletsCountConfirmed(count, NumTablets)) {
            Error = "must confirm number of tablets";
            return false;
        }
        return true;
    }

public:
    TTxMonEvent_ReassignTablet(const TActorId& source, NMon::TEvRemoteHttpInfo::TPtr& ev, TSelf* hive, const TCgiParameters& params)
        : TTxMonReassignBase(source, hive, GetMonUser(ev->Get()))
        , Event(ev->Release())
    {
        ParseFilters(params);
        if (!params.Has("tablet")) {
            Error = "must specify tablet";
        }
        auto parseChannels = [&](const TString& name, TVector<ui32>& channels) {
            if (!params.Has(name)) {
                return;
            }
            for (const auto& value : SplitString(params.Get(name), ",", 0, KEEP_EMPTY_TOKENS)) {
                ui32 channel = 0;
                if (!TryFromString(value, channel) || (name == "channel" && channel >= MAX_TABLET_CHANNELS)
                    || (name == "channel" && Find(channels, channel) != channels.end()))
                {
                    Error = TStringBuilder() << "invalid " << name;
                    return;
                }
                channels.push_back(channel);
            }
            if (channels.empty()) {
                Error = TStringBuilder() << "invalid " << name;
            }
        };
        parseChannels("channel", TabletChannels);
        parseChannels("forcedGroup", ForcedGroupIds);
        if (!ParseReassignNumber(params, "wait", Wait)
            || !ParseReassignNumber(params, "async", Async)
            || !ParseReassignNumber(params, "inflight", MaxInFlight) || MaxInFlight == 0 || MaxInFlight > 10
            || !ParseReassignNumber(params, "numTablets", NumTablets) || NumTablets < 0)
        {
            Error = "invalid reassign parameters";
        }
        LogDescription = "Hive UI: reassign requested";
        if (Wait) {
            Callback = std::make_unique<TMonitoringReassignCallback>();
        }
    }

    TTxType GetTxType() const override { return NHive::TXTYPE_MON_REASSIGN_TABLET; }

    bool Execute(TTransactionContext& txc, const TActorContext& ctx) override {
        if (Event->GetMethod() != HTTP_METHOD_POST) {
            Error = "Must use POST request";
            return true;
        }
        return TTxReassignTablets::Execute(txc, ctx);
    }

    void Complete(const TActorContext& ctx) override {
        if (Error) {
            NJson::TJsonValue response;
            response["error"] = Error;
            ctx.Send(Source, MakeRawHttpEvent(THttpStatus::BAD_REQUEST, NJson::WriteJson(response, false)));
        } else if (!Wait) {
            NJson::TJsonValue response;
            response["tablets"] = SelectedTablets;
            ctx.Send(Source, new NMon::TEvRemoteJsonInfoRes(NJson::WriteJson(response, false)));
        }
    }
};

class TTxMonEvent_MoveData : public TTransactionBase<THive>, public TLoggedMonTransaction {
public:
    struct TMonitoringMoveDataCallback : IMoveDataCallback {
        virtual IEventBase* MakeEvent(bool success, ui64 tabletsDone) override {
            NJson::TJsonValue response;
            response["success"] = success;
            response["total"] = tabletsDone;
            return new NMon::TEvRemoteJsonInfoRes(NJson::WriteJson(response, false));
        }

        IEventBase* MakeCancelledEvent(ui64 tabletsDone) override {
            NJson::TJsonValue response;
            response["success"] = false;
            response["cancelled"] = true;
            response["error"] = "Operation interrupted";
            response["total"] = tabletsDone;
            return new NMon::TEvRemoteJsonInfoRes(NJson::WriteJson(response, false));
        }
    };

    TAutoPtr<NMon::TEvRemoteHttpInfo> Event;
    const TActorId Source;
    std::vector<TStorageGroupId> GroupIds;
    TString StoragePool;
    TString Error;
    bool DryRun = false;
    bool Wait = false;
    ui32 MaxInFlight = 1;
    i64 NumTablets = 0;
    ui64 TabletsFound = 0;

    TTxMonEvent_MoveData(const TActorId& source, NMon::TEvRemoteHttpInfo::TPtr& ev, TSelf* hive)
        : TBase(hive)
        , TLoggedMonTransaction(ev, hive)
        , Event(ev->Release())
        , Source(source)
    {
        const auto params = GetParams(Event.Get());
        for (const auto& group : SplitString(params.Get("group"), ",")) {
            TStorageGroupId groupId;
            if (TryFromString(StripString(group), groupId) && groupId != 0) {
                GroupIds.push_back(groupId);
            } else {
                Error = TStringBuilder() << "invalid group id: " << group;
            }
        }
        StoragePool = params.Get("storagePool");
        if (!ParseMonBool(params, "dryRun", DryRun) || !ParseMonBool(params, "wait", Wait)) {
            Error = "dryRun and wait must be 0, 1, false or true when supplied";
        }
        if (!ParseMonUnsigned(params, "inflight", MaxInFlight) || MaxInFlight < 1 || MaxInFlight > 10) {
            Error = "inflight must be an integer between 1 and 10";
        }
        if (!ParseMonUnsigned(params, "numTablets", NumTablets)) {
            Error = "numTablets must be a non-negative int64";
        }
    }

    TTxType GetTxType() const override { return NHive::TXTYPE_MON_MOVE_DATA; }

    // MoveData rewrites all the tablet's data into the current groups of its channels,
    // so only tablets that still have the requested groups in their channels' past history are affected
    std::vector<TTabletId> FindTablets() const {
        std::unordered_set<TStorageGroupId> groups(GroupIds.begin(), GroupIds.end());
        std::vector<TTabletId> tablets;
        for (const auto& [tabletId, tablet] : Self->Tablets) {
            if (tablet.IsDeleting()) {
                continue;
            }
            bool ok = false;
            for (const auto& channel : tablet.TabletStorageInfo->Channels) {
                if (StoragePool && channel.StoragePool != StoragePool) {
                    continue;
                }
                const auto* latest = channel.LatestEntry();
                if (!latest || groups.contains(latest->GroupID)) {
                    ok = false;
                    break;
                }
                if (std::ranges::any_of(channel.History, [&](auto&& entry) { return groups.contains(entry.GroupID); })) {
                    ok = true;
                }
            }
            if (ok) {
                tablets.push_back(tabletId);
            }
        }
        return tablets;
    }

    bool Execute(TTransactionContext& txc, const TActorContext&) override {
        if (Error) {
            return true;
        }
        if (GroupIds.empty()) {
            Error = "must specify group";
            return true;
        }
        if (!DryRun && Event->GetMethod() != HTTP_METHOD_POST) {
            Error = "Must use POST request";
            return true;
        }
        auto tablets = FindTablets();
        TabletsFound = tablets.size();
        if (DryRun) {
            Wait = false;
            return true;
        }
        if (tablets.empty()) {
            Wait = false;
            return true;
        }
        if (!IsMonitoringTabletsCountConfirmed(TabletsFound, NumTablets)) {
            Error = "must confirm number of tablets";
            return true;
        }

        TStringBuilder description;
        if (StoragePool) {
            description << StoragePool << ", ";
        }
        description << "groups " << JoinSeq(",", GroupIds);

        NIceDb::TNiceDb db(txc.DB);
        NJson::TJsonValue jsonOperation;
        jsonOperation["MoveData"] = description;
        jsonOperation["TabletsCount"] = TabletsFound;
        jsonOperation["MaxInFlight"] = MaxInFlight;
        WriteOperation(db, jsonOperation, "Hive UI: move data requested");

        Self->StartMoveDataActor(std::move(tablets), GroupIds, Wait ? Source : TActorId(), MaxInFlight, description, std::make_unique<TMonitoringMoveDataCallback>(), false);
        return true;
    }

    void Complete(const TActorContext& ctx) override {
        if (Error) {
            NJson::TJsonValue response;
            response["error"] = Error;
            if (TabletsFound) {
                response["tablets"] = TabletsFound;
            }
            ctx.Send(Source, MakeRawHttpEvent(THttpStatus::BAD_REQUEST, NJson::WriteJson(response, false)));
        } else if (!Wait) {
            NJson::TJsonValue response;
            response["tablets"] = TabletsFound;
            response["status"] = DryRun ? "READY" : TabletsFound ? "STARTED" : "NO_TABLETS";
            ctx.Send(Source, MakeRawHttpEvent(THttpStatus::OK, NJson::WriteJson(response, false)));
        }
    }
};

class TInitMigrationWaitActor : public TActor<TInitMigrationWaitActor>, public ISubActor {
public:
    TActorId Source;
    THive* Hive;

    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::HIVE_MON_REQUEST;
    }

    TInitMigrationWaitActor(const TActorId& source, THive* hive)
        : TActor(&TInitMigrationWaitActor::StateWork)
        , Source(source)
        , Hive(hive)
    {}

    void PassAway() override {
        Hive->RemoveSubActor(this);
        return IActor::PassAway();
    }

    void Cleanup() override {
        Send(Source, MakeInterruptedMonWaitResponse());
        PassAway();
    }

    TSubActorId GetId() const override {
        return SelfId().LocalId();
    }

    void Handle(TEvHive::TEvInitMigrationReply::TPtr& reply) {
        TStringBuilder output;
        NProtobufJson::TProto2JsonConfig config;
        config.SetEnumMode(NProtobufJson::TProto2JsonConfig::EnumName);
        NProtobufJson::Proto2Json(reply->Get()->Record, output, config);
        Send(Source, new NMon::TEvRemoteJsonInfoRes(output));
        PassAway();
    }

    STATEFN(StateWork) {
        switch (ev->GetTypeRewrite()) {
            cFunc(TEvents::TSystem::PoisonPill, Cleanup);
            hFunc(TEvHive::TEvInitMigrationReply, Handle);
        }
    }
};

class TTxMonEvent_InitMigration
    : public TTransactionBase<THive>
    , public TLoggedMonTransaction
{
public:
    TAutoPtr<NMon::TEvRemoteHttpInfo> Event;
    const TActorId Source;
    bool Wait = true;
    TString Error;
    std::unique_ptr<TEvHive::TEvInitMigration> Request;
    TActorId WaitActorId;

    TTxMonEvent_InitMigration(const TActorId& source, NMon::TEvRemoteHttpInfo::TPtr& ev, TSelf* hive)
        : TBase(hive)
        , TLoggedMonTransaction(ev, hive)
        , Event(ev->Release())
        , Source(source)
    {
        if (!ParseMonWait(GetParams(Event.Get()), Wait)) {
            Error = "wait must be a boolean when supplied";
        }
    }

    TTxType GetTxType() const override { return NHive::TXTYPE_MON_INIT_MIGRATION; }

    bool Execute(TTransactionContext& txc, const TActorContext& ctx) override {
        if (Event->GetMethod() != HTTP_METHOD_POST) {
            Error = "Must use POST request";
            return true;
        }
        if (Error) {
            return true;
        }
        auto ev = std::make_unique<TEvHive::TEvInitMigration>();
        if (Event->ExtendedQuery && Event->ExtendedQuery->HasPostContent()) {
            NJson::TJsonValue params;
            if (!NJson::ReadJsonTree(Event->ExtendedQuery->GetPostContent(), &params) || !params.IsMap()) {
                Error = "Invalid json in body";
                return true;
            }
            try {
                // Null fields are ignored by Json2Proto and could remove the intended filter.
                const auto validateFields = [](const auto& self, const NJson::TJsonValue& value) -> void {
                    Y_ENSURE(!value.IsNull(), "InitMigration fields must not be null");
                    if (value.IsMap()) {
                        for (const auto& [key, field] : value.GetMap()) {
                            Y_UNUSED(key);
                            self(self, field);
                        }
                    }
                };
                validateFields(validateFields, params);
                const auto& maxTablets = params["MigrationFilter"]["MaxTabletsToSeize"];
                if (maxTablets.IsDefined()) {
                    Y_ENSURE(maxTablets.IsUInteger() && maxTablets.GetUInteger() <= Max<ui32>(),
                        "MaxTabletsToSeize must be a uint32");
                }
                NProtobufJson::TJson2ProtoConfig config;
                config.SetAllowUnknownFields(false).SetAllowDuplicateJsonKeys(false);
                NProtobufJson::Json2Proto(Event->ExtendedQuery->GetPostContent(), ev->Record, config);
            } catch (const yexception&) {
                Error = "Invalid InitMigration body: use MigrationFilter with supported, non-null fields";
                return true;
            }
        }
        if (Self->AreWeRootHive()) {
            Error = "Cannot migrate to root hive";
            return true;
        }
        const bool canStart = Self->MigrationState == NKikimrHive::MIGRATION_READY
            || Self->MigrationState == NKikimrHive::MIGRATION_COMPLETE;
        const bool hasDomain = ev->Record.GetMigrationFilter().GetFilterDomain().GetSchemeShard()
            || Self->GetMySubDomainKey().GetSchemeShard();
        if (canStart && hasDomain) {
            NIceDb::TNiceDb db(txc.DB);
            NJson::TJsonValue operation;
            operation["Command"] = "InitMigration";
            operation["Phase"] = "Requested";
            operation["Request"] = ev->Record.ShortDebugString();
            const auto domain = ev->Record.GetMigrationFilter().HasFilterDomain()
                ? TSubDomainKey(ev->Record.GetMigrationFilter().GetFilterDomain()) : Self->GetMySubDomainKey();
            operation["EffectiveDomain"]["SchemeShard"] = domain.GetSchemeShard();
            operation["EffectiveDomain"]["PathId"] = domain.GetPathId();
            WriteOperation(db, operation, "Hive UI: migration requested");
        }
        TInitMigrationWaitActor* waitActor = nullptr;
        if (Wait) {
            waitActor = new TInitMigrationWaitActor(Source, Self);
            WaitActorId = ctx.RegisterWithSameMailbox(waitActor);
            Self->SubActors.emplace_back(waitActor);
        }
        YDB_LOG_INFO("Hive UI: migration requested",
            {"logPrefix", GetLogPrefix()},
            {"user", GetMonUserForLog(Event.Get())},
            {"request", ev->Record.ShortDebugString()});
        Request = std::move(ev);
        return true;
    }

    void Complete(const TActorContext& ctx) override {
        if (Error) {
            ctx.Send(Source, MakeRawHttpEvent(THttpStatus::BAD_REQUEST, TStringBuilder() << "{\"error\":\"" << Error << "\"}"));
        } else {
            ctx.Send(new IEventHandle(Self->SelfId(), WaitActorId, Request.release()));
            if (!Wait) {
                ctx.Send(Source, new NMon::TEvRemoteJsonInfoRes("{}"));
            }
        }
    }
};

class TQueryMigrationWaitActor : public TActor<TQueryMigrationWaitActor>, public ISubActor {
public:
    TActorId Source;
    THive* Hive;

    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::HIVE_MON_REQUEST;
    }

    TQueryMigrationWaitActor(const TActorId& source, THive* hive)
        : TActor(&TQueryMigrationWaitActor::StateWork)
        , Source(source)
        , Hive(hive)
    {}

    void PassAway() override {
        Hive->RemoveSubActor(this);
        return IActor::PassAway();
    }

    void Cleanup() override {
        Send(Source, MakeInterruptedMonWaitResponse());
        PassAway();
    }

    TSubActorId GetId() const override {
        return SelfId().LocalId();
    }

    void Handle(TEvHive::TEvQueryMigrationReply::TPtr& reply) {
        TStringBuilder output;
        NProtobufJson::TProto2JsonConfig config;
        config.SetEnumMode(NProtobufJson::TProto2JsonConfig::EnumName);
        NProtobufJson::Proto2Json(reply->Get()->Record, output, config);
        Send(Source, new NMon::TEvRemoteJsonInfoRes(output));
        PassAway();
    }

    STATEFN(StateWork) {
        switch (ev->GetTypeRewrite()) {
            cFunc(TEvents::TSystem::PoisonPill, Cleanup);
            hFunc(TEvHive::TEvQueryMigrationReply, Handle);
        }
    }
};

class TTxMonEvent_QueryMigration : public TTransactionBase<THive> {
public:
    TAutoPtr<NMon::TEvRemoteHttpInfo> Event;
    const TActorId Source;

    TTxMonEvent_QueryMigration(const TActorId& source, NMon::TEvRemoteHttpInfo::TPtr& ev, TSelf* hive)
        : TBase(hive)
        , Event(ev->Release())
        , Source(source)
    {
    }

    TTxType GetTxType() const override { return NHive::TXTYPE_MON_QUERY_MIGRATION; }

    bool Execute(TTransactionContext&, const TActorContext& ctx) override {
        TActorId waitActorId;
        TQueryMigrationWaitActor* waitActor = nullptr;
        waitActor = new TQueryMigrationWaitActor(Source, Self);
        waitActorId = ctx.RegisterWithSameMailbox(waitActor);
        Self->SubActors.emplace_back(waitActor);
        ctx.Send(new IEventHandle(Self->SelfId(), waitActorId, new TEvHive::TEvQueryMigration()));
        return true;
    }

    void Complete(const TActorContext&) override {
    }
};

class TMoveTabletWaitActor : public TActor<TMoveTabletWaitActor>, public ISubActor {
public:
    TActorId Source;
    THive* Hive;
    TNodeId RequestedNodeId;

    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::HIVE_MON_REQUEST;
    }

    TMoveTabletWaitActor(const TActorId& source, THive* hive, TNodeId requestedNodeId)
        : TActor(&TMoveTabletWaitActor::StateWork)
        , Source(source)
        , Hive(hive)
        , RequestedNodeId(requestedNodeId)
    {}

    void PassAway() override {
        Hive->RemoveSubActor(this);
        return IActor::PassAway();
    }

    void Cleanup() override {
        Send(Source, MakeInterruptedMonWaitResponse());
        PassAway();
    }

    TSubActorId GetId() const override {
        return SelfId().LocalId();
    }

    void Handle(TEvPrivate::TEvRestartComplete::TPtr& result) {
        NJson::TJsonValue response;
        response["status"] = result->Get()->Status;
        response["requestedNodeId"] = RequestedNodeId;
        response["completed"] = result->Get()->ConfirmedNodeId != 0;
        response["actualNodeId"] = NJson::TJsonValue();
        if (result->Get()->ConfirmedNodeId) {
            response["actualNodeId"] = result->Get()->ConfirmedNodeId;
        }
        Send(Source, new NMon::TEvRemoteJsonInfoRes(NJson::WriteJson(response, false)));
        PassAway();
    }

    STATEFN(StateWork) {
        switch (ev->GetTypeRewrite()) {
            cFunc(TEvents::TSystem::PoisonPill, Cleanup);
            hFunc(TEvPrivate::TEvRestartComplete, Handle);
        }
    }
};

class TTxMonEvent_MoveTablet
    : public TTransactionBase<THive>
    , public TLoggedMonTransaction
{
public:
    TAutoPtr<NMon::TEvRemoteHttpInfo> Event;
    const TActorId Source;
    TTabletId TabletId = 0;
    TNodeId NodeId = 0;
    bool Wait = true;
    bool ValidWait = false;
    bool Accepted = false;

    TTxMonEvent_MoveTablet(const TActorId& source, NMon::TEvRemoteHttpInfo::TPtr& ev, TSelf* hive)
        : TBase(hive)
        , TLoggedMonTransaction(ev, hive)
        , Event(ev->Release())
        , Source(source)
    {
        auto cgi = GetParams(Event.Get());
        TabletId = FromStringWithDefault<TTabletId>(cgi.Get("tablet"), TabletId);
        NodeId = FromStringWithDefault<TNodeId>(cgi.Get("node"), NodeId);
        ValidWait = ParseMonWait(cgi, Wait);
    }

    TTxType GetTxType() const override { return NHive::TXTYPE_MON_MOVE_TABLET; }

    bool Execute(TTransactionContext& txc, const TActorContext& ctx) override {
        if (Event->GetMethod() != HTTP_METHOD_POST) {
            ctx.Send(Source, MakeRawHttpEvent(THttpStatus::BAD_REQUEST, R"({"error":"Must use POST request"})"));
            return true;
        }
        if (!ValidWait) {
            ctx.Send(Source, MakeRawHttpEvent(THttpStatus::BAD_REQUEST, R"({"error":"wait must be a boolean when supplied"})"));
            return true;
        }
        TLeaderTabletInfo* tablet = Self->FindTablet(TabletId);
        if (tablet == nullptr) {
            ctx.Send(Source, MakeRawHttpEvent(THttpStatus::BAD_REQUEST, R"({"error":"Tablet not found"})"));
            return true;
        }
        TNodeInfo* node = Self->FindNode(NodeId);
        if (node == nullptr) {
            ctx.Send(Source, MakeRawHttpEvent(THttpStatus::BAD_REQUEST, R"({"error":"Node not found"})"));
            return true;
        }
        NIceDb::TNiceDb db(txc.DB);
        NJson::TJsonValue operation;
        operation["Command"] = "MoveTablet";
        operation["Phase"] = "Requested";
        operation["Tablet"] = TabletId;
        operation["FromNode"] = tablet->NodeId;
        operation["RequestedNode"] = NodeId;
        WriteOperation(db, operation, "Hive UI: tablet move requested");
        Accepted = true;
        return true;
    }

    void Complete(const TActorContext& ctx) override {
        if (!Accepted) {
            return;
        }
        auto* tablet = Self->FindTablet(TabletId);
        if (!tablet) {
            ctx.Send(Source, MakeRawHttpEvent(THttpStatus::BAD_REQUEST, R"({"error":"Tablet not found"})"));
            return;
        }
        if (Wait) {
            TMoveTabletWaitActor* waitActor = new TMoveTabletWaitActor(Source, Self, NodeId);
            TActorId waitActorId = ctx.RegisterWithSameMailbox(waitActor);
            tablet->ActorsToNotifyOnRestart.emplace_back(waitActorId);
            Self->SubActors.emplace_back(waitActor);
        }
        TInstant now = TActivationContext::Now();
        tablet->MakeBalancerDecision(now);
        YDB_LOG_INFO("Hive UI: tablet move requested",
            {"logPrefix", GetLogPrefix()},
            {"user", GetMonUserForLog(Event.Get())},
            {"tabletId", TabletId},
            {"fromNodeId", tablet->NodeId},
            {"toNodeId", NodeId});
        Self->RecordTabletEvent(*tablet, EHiveEventType::MoveRequested, EHiveEventReason::ManualMove,
            TStringBuilder() << "from=" << tablet->NodeId << " requestedNode=" << NodeId);
        Self->Execute(Self->CreateRestartTablet(tablet->GetFullTabletId(), NodeId));
        if (!Wait) {
            NJson::TJsonValue response;
            response["accepted"] = true;
            response["requestedNodeId"] = NodeId;
            response["completed"] = false;
            response["actualNodeId"] = NJson::TJsonValue();
            ctx.Send(Source, new NMon::TEvRemoteJsonInfoRes(NJson::WriteJson(response, false)));
        }
    }
};

template <class TRecord>
static NMon::TEvRemoteJsonInfoRes* MakeTabletCommandResult(const TRecord& record) {
    NJson::TJsonValue response;
    NJson::ReadJsonTree(TStringBuilder() << record.AsJSON(), &response, true);
    response["TabletIdString"] = ToString(record.GetTabletID());
    return new NMon::TEvRemoteJsonInfoRes(NJson::WriteJson(response, false));
}

class TStopTabletWaitActor : public TActor<TStopTabletWaitActor>, public ISubActor {
public:
    TActorId Source;
    THive* Hive;

    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::HIVE_MON_REQUEST;
    }

    TStopTabletWaitActor(const TActorId& source, THive* hive)
        : TActor(&TStopTabletWaitActor::StateWork)
        , Source(source)
        , Hive(hive)
    {}

    void PassAway() override {
        Hive->RemoveSubActor(this);
        return IActor::PassAway();
    }

    void Cleanup() override {
        Send(Source, MakeInterruptedMonWaitResponse());
        PassAway();
    }

    TSubActorId GetId() const override {
        return SelfId().LocalId();
    }

    void Handle(TEvHive::TEvStopTabletResult::TPtr& result) {
        Send(Source, MakeTabletCommandResult(result->Get()->Record));
        PassAway();
    }

    STATEFN(StateWork) {
        switch (ev->GetTypeRewrite()) {
            cFunc(TEvents::TSystem::PoisonPill, Cleanup);
            hFunc(TEvHive::TEvStopTabletResult, Handle);
        }
    }
};

class TTxMonEvent_StopTablet : public TTransactionBase<THive>, TLoggedMonTransaction {
public:
    TAutoPtr<NMon::TEvRemoteHttpInfo> Event;
    const TActorId Source;
    TTabletId TabletId = 0;
    bool Wait = true;
    bool ValidWait = false;

    TTxMonEvent_StopTablet(const TActorId& source, NMon::TEvRemoteHttpInfo::TPtr& ev, TSelf* hive)
        : TBase(hive)
        , TLoggedMonTransaction(ev, hive)
        , Event(ev->Release())
        , Source(source)
    {
        auto cgi = GetParams(Event.Get());
        TabletId = FromStringWithDefault<TTabletId>(cgi.Get("tablet"), TabletId);
        ValidWait = ParseMonWait(cgi, Wait);
    }

    TTxType GetTxType() const override { return NHive::TXTYPE_MON_STOP_TABLET; }

    bool Execute(TTransactionContext& txc, const TActorContext& ctx) override {
        if (Event->GetMethod() != HTTP_METHOD_POST) {
            ctx.Send(Source, MakeRawHttpEvent(THttpStatus::BAD_REQUEST, R"({"error":"Must use POST request"})"));
            return true;
        }
        if (!ValidWait) {
            ctx.Send(Source, MakeRawHttpEvent(THttpStatus::BAD_REQUEST, R"({"error":"wait must be a boolean when supplied"})"));
            return true;
        }
        TLeaderTabletInfo* tablet = Self->FindTablet(TabletId);
        if (tablet != nullptr) {
            TActorId waitActorId;
            TStopTabletWaitActor* waitActor = nullptr;
            if (Wait) {
                waitActor = new TStopTabletWaitActor(Source, Self);
                waitActorId = ctx.RegisterWithSameMailbox(waitActor);
                Self->SubActors.emplace_back(waitActor);
            }
            Self->Execute(Self->CreateStopTablet(TabletId, waitActorId));
            NIceDb::TNiceDb db(txc.DB);
            NJson::TJsonValue jsonOperation;
            jsonOperation["Tablet"] = TabletId;
            jsonOperation["Stop"] = true;
            WriteOperation(db, jsonOperation, "Hive UI: tablet stop requested");
            if (!Wait) {
                ctx.Send(Source, new NMon::TEvRemoteJsonInfoRes("{}"));
            }
        } else {
            ctx.Send(Source, MakeRawHttpEvent(THttpStatus::BAD_REQUEST, R"({"error":"Tablet not found"})"));
        }
        return true;
    }

    void Complete(const TActorContext&) override {}
};

class TTxMonEvent_StopDomain : public TTransactionBase<THive>, TLoggedMonTransaction {
public:
    THolder<NMon::TEvRemoteHttpInfo> Event;
    const TActorId Source;
    TSubDomainKey DomainId;
    bool Stop = true;
    bool ValidStop = false;
    bool Applied = false;

    TTxMonEvent_StopDomain(const TActorId& source, NMon::TEvRemoteHttpInfo::TPtr& ev, TSelf* hive)
        : TBase(hive)
        , TLoggedMonTransaction(ev, hive)
        , Event(ev->Release())
        , Source(source)
    {
        auto cgi = GetParams(Event.Get());
        ui64 ssId = FromStringWithDefault<ui64>(cgi.Get("ss"), 0);
        ui64 pathId = FromStringWithDefault<ui64>(cgi.Get("path"), 0);
        DomainId = {ssId, pathId};
        ValidStop = ParseMonBool(cgi, "stop", Stop);
    }

    TTxType GetTxType() const override { return NHive::TXTYPE_MON_STOP_TABLET; }

    bool Execute(TTransactionContext& txc, const TActorContext& ctx) override {
        if (Event->GetMethod() != HTTP_METHOD_POST) {
            ctx.Send(Source, MakeRawHttpEvent(THttpStatus::BAD_REQUEST, R"({"error":"Must use POST request"})"));
            return true;
        }
        if (!ValidStop) {
            ctx.Send(Source, MakeRawHttpEvent(THttpStatus::BAD_REQUEST, R"({"error":"stop must be 0, 1, false or true when supplied"})"));
            return true;
        }
        TDomainInfo* domain = Self->FindDomain(DomainId);
        if (domain != nullptr) {
            NIceDb::TNiceDb db(txc.DB);
            db.Table<Schema::SubDomain>().Key(DomainId).Update<Schema::SubDomain::Stopped>(Stop);
            domain->Stopped = Stop;
            Applied = true;
            for (const auto& [tabletId, tablet] : Self->Tablets) {
                if (tablet.NodeFilter.ObjectDomain == DomainId) {
                    if (Stop) {
                        Self->StopTenantTabletsQueue.push(tabletId);
                    } else {
                        Self->ResumeTenantTabletsQueue.push(tabletId);
                    }
                }
            }
            NJson::TJsonValue jsonOperation;
            jsonOperation["SubDomain"] = TStringBuilder() << DomainId;
            jsonOperation["Stop"] = Stop;
            WriteOperation(db, jsonOperation, "Hive UI: domain stop state changed");
            ctx.Send(Source, new NMon::TEvRemoteJsonInfoRes("{\"status\":\"OK\"}"));
        } else {
            ctx.Send(Source, MakeRawHttpEvent(THttpStatus::BAD_REQUEST, R"({"error":"Domain not found"})"));
        }
        return true;
    }

    void Complete(const TActorContext&) override {
        if (!Applied) {
            return;
        }
        if (Stop) {
            Self->ProcessPendingStopTablet();
        } else {
            Self->ProcessPendingResumeTablet();
        }
    }
};

class TResumeTabletWaitActor : public TActor<TResumeTabletWaitActor>, public ISubActor {
public:
    TActorId Source;
    THive* Hive;

    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::HIVE_MON_REQUEST;
    }

    TResumeTabletWaitActor(const TActorId& source, THive* hive)
        : TActor(&TResumeTabletWaitActor::StateWork)
        , Source(source)
        , Hive(hive)
    {}

    void PassAway() override {
        Hive->RemoveSubActor(this);
        return IActor::PassAway();
    }

    void Cleanup() override {
        Send(Source, MakeInterruptedMonWaitResponse());
        PassAway();
    }

    TSubActorId GetId() const override {
        return SelfId().LocalId();
    }

    void Handle(TEvHive::TEvResumeTabletResult::TPtr& result) {
        Send(Source, MakeTabletCommandResult(result->Get()->Record));
        PassAway();
    }

    STATEFN(StateWork) {
        switch (ev->GetTypeRewrite()) {
            cFunc(TEvents::TSystem::PoisonPill, Cleanup);
            hFunc(TEvHive::TEvResumeTabletResult, Handle);
        }
    }
};


class TTxMonEvent_ResumeTablet : public TTransactionBase<THive>, TLoggedMonTransaction {
public:
    TAutoPtr<NMon::TEvRemoteHttpInfo> Event;
    const TActorId Source;
    TTabletId TabletId = 0;
    bool Wait = true;
    bool ValidWait = false;

    TTxMonEvent_ResumeTablet(const TActorId& source, NMon::TEvRemoteHttpInfo::TPtr& ev, TSelf* hive)
        : TBase(hive)
        , TLoggedMonTransaction(ev, hive)
        , Event(ev->Release())
        , Source(source)
    {
        auto cgi = GetParams(Event.Get());
        TabletId = FromStringWithDefault<TTabletId>(cgi.Get("tablet"), TabletId);
        ValidWait = ParseMonWait(cgi, Wait);
    }

    TTxType GetTxType() const override { return NHive::TXTYPE_MON_RESUME_TABLET; }

    bool Execute(TTransactionContext& txc, const TActorContext& ctx) override {
        if (Event->GetMethod() != HTTP_METHOD_POST) {
            ctx.Send(Source, MakeRawHttpEvent(THttpStatus::BAD_REQUEST, R"({"error":"Must use POST request"})"));
            return true;
        }
        if (!ValidWait) {
            ctx.Send(Source, MakeRawHttpEvent(THttpStatus::BAD_REQUEST, R"({"error":"wait must be a boolean when supplied"})"));
            return true;
        }
        TLeaderTabletInfo* tablet = Self->FindTablet(TabletId);
        if (tablet != nullptr) {
            TActorId waitActorId;
            TResumeTabletWaitActor* waitActor = nullptr;
            if (Wait) {
                waitActor = new TResumeTabletWaitActor(Source, Self);
                waitActorId = ctx.RegisterWithSameMailbox(waitActor);
                Self->SubActors.emplace_back(waitActor);
            }
            Self->Execute(Self->CreateResumeTablet(TabletId, waitActorId));
            NIceDb::TNiceDb db(txc.DB);
            NJson::TJsonValue jsonOperation;
            jsonOperation["Tablet"] = TabletId;
            jsonOperation["Stop"] = false;
            WriteOperation(db, jsonOperation, "Hive UI: tablet resume requested");
            if (!Wait) {
                ctx.Send(Source, new NMon::TEvRemoteJsonInfoRes("{}"));
            }
        } else {
            ctx.Send(Source, MakeRawHttpEvent(THttpStatus::BAD_REQUEST, R"({"error":"Tablet not found"})"));
        }
        return true;
    }

    void Complete(const TActorContext&) override {}
};

class TTxMonEvent_FindTablet : public TTxMonReassignBase {
public:
    THolder<NMon::TEvRemoteHttpInfo> Event;
    NJson::TJsonValue Result;

    TTxMonEvent_FindTablet(const TActorId& source, NMon::TEvRemoteHttpInfo::TPtr& ev, TSelf* hive)
        : TTxMonReassignBase(source, hive, GetMonUser(ev->Get()))
        , Event(ev->Release())
    {
        const auto cgi = GetParams(Event.Get());
        ParseFilters(cgi);
        ui32 channelFrom = 0;
        ui32 channelTo = MAX_TABLET_CHANNELS - 1;
        if (!ParseReassignNumber(cgi, "channelFrom", channelFrom)
            || !ParseReassignNumber(cgi, "channelTo", channelTo)
            || channelFrom > channelTo || channelTo >= MAX_TABLET_CHANNELS)
        {
            Error = "invalid channel range";
        } else {
            for (ui32 channel = channelFrom; channel <= channelTo; ++channel) {
                TabletChannels.push_back(channel);
            }
        }
    }

    TTxType GetTxType() const override { return NHive::TXTYPE_MON_FIND_TABLET; }

    bool Execute(TTransactionContext&, const TActorContext&) override {
        if (Error) {
            return true;
        }
        Result.SetType(NJson::EJsonValueType::JSON_ARRAY);
        for (const auto& operation : SelectOperations()) {
            NJson::TJsonValue jsonTablet(NJson::EJsonValueType::JSON_MAP);
            jsonTablet["tabletId"] = ToString(operation.TabletId);
            for (ui32 channel : operation.TabletChannels) {
                jsonTablet["channels"].AppendValue(channel);
            }
            Result.AppendValue(jsonTablet);
        }
        return true;
    }

    void Complete(const TActorContext& ctx) override {
        if (Error) {
            NJson::TJsonValue response;
            response["error"] = Error;
            ctx.Send(Source, MakeRawHttpEvent(THttpStatus::BAD_REQUEST, NJson::WriteJson(response, false)));
        } else {
            ctx.Send(Source, new NMon::TEvRemoteJsonInfoRes(NJson::WriteJson(Result, false)));
        }
    }
};

class TTxMonEvent_TabletInfo : public TTransactionBase<THive> {
public:
    THolder<NMon::TEvRemoteHttpInfo> Event;
    const TActorId Source;
    TTabletId TabletId = 0;
    NJson::TJsonValue Result;

    bool Html = false;
    bool SecureTabletApp = false;

    TTxMonEvent_TabletInfo(const TActorId& source, NMon::TEvRemoteHttpInfo::TPtr& ev, TSelf* hive)
        : TBase(hive)
        , Event(ev->Release())
        , Source(source)
    {
        auto params = GetParams(Event.Get());
        TabletId = FromStringWithDefault<TTabletId>(params.Get("tablet"), TabletId);
        Html = params.Get("format") == "html";
    }

    TTxType GetTxType() const override { return NHive::TXTYPE_MON_TABLET_INFO; }

    static NJson::TJsonValue MakeFrom(const TActorId& actorId) {
        return actorId.ToString();
    }

    static NJson::TJsonValue MakeFrom(const TSubDomainKey& subDomainKey) {
        return TStringBuilder() << subDomainKey;
    }

    static NJson::TJsonValue MakeFrom(const NProtoBuf::Message& proto) {
        NJson::TJsonValue result;
        NProtobufJson::TProto2JsonConfig config;
        config.SetEnumMode(NProtobufJson::TProto2JsonConfig::EnumName);
        try {
            NProtobufJson::Proto2Json(proto, result, config);
        }
        catch (const std::exception& e) {
            result["error"] = e.what();
        }
        return result;
    }

    static NJson::TJsonValue MakeFrom(ui64 item) {
        return item;
    }

    static NJson::TJsonValue MakeFrom(TString item) {
        return item;
    }

    template<typename Type>
    static NJson::TJsonValue MakeFrom(const TVector<Type>& array) {
        NJson::TJsonValue result;
        result.SetType(NJson::JSON_ARRAY);
        for (const auto& item : array) {
            result.AppendValue(MakeFrom(item));
        }
        return result;
    }

    template<typename Type>
    static NJson::TJsonValue MakeFrom(const TList<Type>& list) {
        NJson::TJsonValue result;
        result.SetType(NJson::JSON_ARRAY);
        for (const auto& item : list) {
            result.AppendValue(MakeFrom(item));
        }
        return result;
    }

    template<typename Type>
    static NJson::TJsonValue MakeFrom(const TArrayRef<Type>& arrayRef) {
        NJson::TJsonValue result;
        result.SetType(NJson::JSON_ARRAY);
        for (const auto& item : arrayRef) {
            result.AppendValue(MakeFrom(item));
        }
        return result;
    }

    static NJson::TJsonValue MakeFrom(const TIntrusivePtr<TTabletStorageInfo>& info) {
        NJson::TJsonValue result;
        if (info == nullptr) {
            result.SetType(NJson::JSON_NULL);
            return result;
        }
        result["Version"] = info->Version;
        NJson::TJsonValue& channels = result["Channels"];
        channels.SetType(NJson::JSON_ARRAY);
        for (const TTabletChannelInfo& ch : info->Channels) {
            NJson::TJsonValue& channel = channels.AppendValue({});
            channel["Channel"] = ch.Channel;
            NJson::TJsonValue& history = channel["History"];
            history.SetType(NJson::JSON_ARRAY);
            for (const TTabletChannelInfo::THistoryEntry& hs : ch.History) {
                NJson::TJsonValue& item = history.AppendValue({});
                item["FromGeneration"] = hs.FromGeneration;
                item["GroupID"] = hs.GroupID;
                item["Timestamp"] = hs.Timestamp.ToString();
            }
        }
        return result;
    }

    static NJson::TJsonValue MakeFrom(const NMetrics::TMaximumValueVariableWindowUI64& maximum) {
        NJson::TJsonValue result;
        result["MaximumValue"] = maximum.GetValue();
        result["Data"] = MakeFrom((const NProtoBuf::Message&)maximum);
        return result;
    }

    static NJson::TJsonValue MakeFrom(const NKikimrTabletBase::TThroughputRecord& record) {
        return MakeFrom((const NProtoBuf::Message&)record);
    }

    static NJson::TJsonValue MakeFrom(const NKikimrTabletBase::TIopsRecord& record) {
        return MakeFrom((const NProtoBuf::Message&)record);
    }

    static NJson::TJsonValue MakeFrom(const TMetrics& metrics) {
        NJson::TJsonValue result;
        result["CPU"] = metrics.CPU;
        result["Memory"] = metrics.Memory;
        result["Network"] = metrics.Network;
        result["Counter"] = metrics.Counter;
        result["Storage"] = metrics.Storage;
        result["ReadThroughput"] = metrics.ReadThroughput;
        result["WriteThroughput"] = metrics.WriteThroughput;
        result["ReadIops"] = metrics.ReadIops;
        result["WriteIops"] = metrics.WriteIops;
        result["GroupReadThroughput"] = MakeFrom(metrics.GroupReadThroughput);
        result["GroupWriteThroughput"] = MakeFrom(metrics.GroupWriteThroughput);
        result["GroupReadIops"] = MakeFrom(metrics.GroupReadIops);
        result["GroupWriteIops"] = MakeFrom(metrics.GroupWriteIops);
        return result;
    }

    static NJson::TJsonValue MakeFrom(const TTabletMetricsAggregates& aggregates) {
        NJson::TJsonValue result;
        result["MaximumCPU"] = MakeFrom(aggregates.MaximumCPU);
        result["MaximumMemory"] = MakeFrom(aggregates.MaximumMemory);
        result["MaximumNetwork"] = MakeFrom(aggregates.MaximumNetwork);
        return result;
    }

    static NJson::TJsonValue MakeFrom(const TTabletCategoryInfo& category) {
        NJson::TJsonValue result;
        result["Id"] = category.Id;
        result["MaxDisconnectTimeout"] = category.MaxDisconnectTimeout;
        result["StickTogetherInDC"] = category.StickTogetherInDC;
        return result;
    }

    static NJson::TJsonValue MakeFrom(const TTabletInfo& tablet) {
        NJson::TJsonValue result;
        result["VolatileState"] = TTabletInfo::EVolatileStateName(tablet.VolatileState);
        result["VolatileStateChangeTime"] = tablet.VolatileStateChangeTime.ToString();
        result["TabletRole"] = TTabletInfo::ETabletRoleName(tablet.TabletRole);
        result["LastBalancerDecisionTime"] = tablet.LastBalancerDecisionTime.ToString();
        result["BalancerPolicy"] = NKikimrHive::EBalancerPolicy_Name(tablet.BalancerPolicy);
        result["IsBackup"] = tablet.IsBackup;
        result["NodeId"] = tablet.NodeId;
        result["LastNodeId"] = tablet.LastNodeId;
        result["PreferredNodeId"] = tablet.PreferredNodeId;
        if (tablet.Node != nullptr) {
            result["Node"] = tablet.Node->Id;
        } else {
            result["Node"] = nullptr                                                                                                                                        ;
        }
        result["PostponedStart"] = tablet.PostponedStart.ToString();
        result["Weight"] = tablet.Weight;
        result["BootState"] = tablet.BootState;
        result["ResourceValues"] = MakeFrom(tablet.ResourceValues);
        result["ResourceMetricsAggregates"] = MakeFrom(tablet.ResourceMetricsAggregates);
        result["ActorsToNotify"] = MakeFrom(tablet.ActorsToNotify);
        result["ActorsToNotifyOnRestart"] = MakeFrom(tablet.ActorsToNotifyOnRestart);
        result["UsageImpact"] = tablet.GetUsageImpact();
        result["HighImpact"] = tablet.IsHighImpact();
        result["PinnedToNode"] = tablet.IsPinnedToNode();
        NJson::TJsonValue& events = result["Events"];
        events.SetType(NJson::JSON_ARRAY);
        tablet.EventHistory.ForEachNewestFirst([&events](const THiveEvent& event) {
            events.AppendValue(EventToJson(event));
        });
        return result;
    }

    static NJson::TJsonValue MakeFrom(const TFollowerGroup& group) {
        NJson::TJsonValue result;
        result["Id"] = TStringBuilder() << group.Id;
        result["AllowLeaderPromotion"] = group.AllowLeaderPromotion;
        result["AllowClientRead"] = group.AllowClientRead;
        result["RequireAllDataCenters"] = group.RequireAllDataCenters;
        result["AllowedNodes"] = MakeFrom(group.NodeFilter.AllowedNodes);
        result["AllowedDataCenters"] = MakeFrom(group.NodeFilter.AllowedDataCenters);
        result["LocalNodeOnly"] = group.LocalNodeOnly;
        result["RequireDifferentNodes"] = group.RequireDifferentNodes;
        result["FollowerCountPerDataCenter"] = group.FollowerCountPerDataCenter;
        return result;
    }

    static NJson::TJsonValue MakeFrom(const TLeaderTabletInfo& tablet) {
        NJson::TJsonValue result;
        result = MakeFrom(static_cast<const TTabletInfo&>(tablet)); // base properties
        result["Id"] = TStringBuilder() << tablet.Id;
        result["State"] = ETabletStateName(tablet.State);
        result["Type"] = TTabletTypes::EType_Name(tablet.Type);
        result["ObjectId"] = TStringBuilder() << tablet.ObjectId;
        result["ObjectDomain"] = TStringBuilder() << tablet.ObjectDomain;
        result["AllowedNodes"] = MakeFrom(tablet.NodeFilter.AllowedNodes);
        result["AllowedDataCenters"] = MakeFrom(tablet.NodeFilter.AllowedDataCenters);
        result["DataCenterPreference"] = MakeFrom(tablet.DataCentersPreference);
        result["TabletStorageInfo"] = MakeFrom(tablet.TabletStorageInfo);
        result["BoundChannels"] = MakeFrom(tablet.BoundChannels);
        result["ChannelProfileNewGroup"] = TString(tablet.ChannelProfileNewGroup.to_string());
        result["ChannelProfileReassignReason"] = NKikimrHive::TEvReassignTablet::EHiveReassignReason_Name(tablet.ChannelProfileReassignReason);
        result["KnownGeneration"] = tablet.KnownGeneration;
        result["BootMode"] = NKikimrHive::ETabletBootMode_Name(tablet.BootMode);
        result["Owner"] = TStringBuilder() << tablet.Owner;
        result["AllowedDomains"] = MakeFrom(tablet.NodeFilter.AllowedDomains);
        result["EffectiveAllowedDomains"] = MakeFrom(tablet.NodeFilter.GetEffectiveAllowedDomains());
        result["StorageInfoSubscribers"] = MakeFrom(tablet.StorageInfoSubscribers);
        result["LockedToActor"] = MakeFrom(tablet.LockedToActor);
        result["LockedReconnectTimeout"] = tablet.LockedReconnectTimeout.ToString();
        result["PendingUnlockSeqNo"] = tablet.PendingUnlockSeqNo;
        result["FollowerGroups"] = MakeFrom(tablet.FollowerGroups);
        result["Followers"] = MakeFrom(tablet.Followers);
        result["Statistics"] = MakeFrom(tablet.Statistics);
        if (tablet.Category) {
            result["Category"] = MakeFrom(*tablet.Category);
        } else {
            result["Category"] = nullptr;
        }
        return result;
    }

    static NJson::TJsonValue MakeFrom(const TFollowerTabletInfo& tablet) {
        NJson::TJsonValue result;
        result = MakeFrom(static_cast<const TTabletInfo&>(tablet)); // base properties
        result["Id"] = TStringBuilder() << tablet.GetFullTabletId();
        result["FollowerId"] = tablet.Id;
        result["FollowerGroupId"] = tablet.FollowerGroup.Id;
        return result;
    }

    bool Execute(TTransactionContext&, const TActorContext&) override {
        TLeaderTabletInfo* tablet = Self->FindTablet(TabletId);
        if (tablet != nullptr) {
            Result = MakeFrom(*tablet);
            SecureTabletApp = HasTabletDevUiSecureSubtree(AppData(), tablet->Type);
        } else {
            Result["error"] = "Not found";
        }
        return true;
    }

    // keys of MakeFrom(TTabletInfo) that hold a node id and get a link to the NodeInfo page
    static bool IsNodeIdKey(const TString& key) {
        return key == "NodeId" || key == "LastNodeId" || key == "PreferredNodeId" || key == "Node";
    }

    void RenderValue(IOutputStream& out, const TString& key, const NJson::TJsonValue& value) const {
        if (IsNodeIdKey(key) && value.IsUInteger() && value.GetUInteger() != 0) {
            out << GetNodeInfoLink(Self->TabletID(), value.GetUInteger());
        } else if (value.IsMap() || value.IsArray()) {
            out << "<pre style='margin:0'>" << EncodeHtmlPcdata(NJson::WriteJson(value, true, true)) << "</pre>";
        } else if (value.IsNull()) {
            out << "<i>null</i>";
        } else {
            out << EncodeHtmlPcdata(value.GetStringRobust());
        }
    }

    // HTML order of the fields of MakeFrom(TLeaderTabletInfo), most important first; fields not listed here
    // follow in alphabetical order, fields listed in HIDDEN_FIELDS are shown elsewhere or duplicate another field
    static constexpr TStringBuf FIELD_ORDER[] = {
        // common info
        "TabletRole", "FollowerGroupId", "KnownGeneration", "ObjectId", "ObjectDomain", "Owner", "Category", "BootMode",
        // state
        "State", "BootState", "VolatileState", "VolatileStateChangeTime", "NodeId", "LastNodeId", "PreferredNodeId",
        "PostponedStart", "LockedToActor", "LockedReconnectTimeout", "PendingUnlockSeqNo",
        // placement conditions
        "AllowedDomains", "AllowedDataCenters", "EffectiveAllowedDomains", "AllowedNodes", "DataCenterPreference",
        "PinnedToNode", "IsBackup", "BalancerPolicy",
        // what the balancer uses
        "UsageImpact", "HighImpact", "Weight", "LastBalancerDecisionTime", "ResourceValues", "ResourceMetricsAggregates",
        // storage
        "TabletStorageInfo", "BoundChannels", "ChannelProfileNewGroup", "ChannelProfileReassignReason", "StorageInfoSubscribers",
        "Statistics", "FollowerGroups", "ActorsToNotify", "ActorsToNotifyOnRestart",
    };
    // Id and Type are in the header, Node duplicates NodeId for a running tablet, Events and Followers are rendered as sections
    static constexpr TStringBuf HIDDEN_FIELDS[] = {"Id", "FollowerId", "Type", "Node", "Events", "Followers"};

    // scalar fields as a two-column table, Events as an event table, Followers as nested sections
    void RenderFields(IOutputStream& out, const NJson::TJsonValue& fields, const TString& title) const {
        out << "<h4";
        if (fields.Has("FollowerId")) {
            out << " id='" << GetFollowerSectionId(fields["FollowerId"].GetUInteger()) << "'";
        }
        out << ">" << EncodeHtmlPcdata(title) << "</h4>";
        out << "<table class='table simple-table2'><tbody>";
        auto renderField = [&](TStringBuf key) {
            out << "<tr><th>" << EncodeHtmlPcdata(TString(key)) << "</th><td>";
            RenderValue(out, TString(key), fields[key]);
            out << "</td></tr>";
        };
        THashSet<TStringBuf> rendered(std::begin(HIDDEN_FIELDS), std::end(HIDDEN_FIELDS));
        for (TStringBuf key : FIELD_ORDER) {
            if (fields.Has(key) && rendered.insert(key).second) {
                renderField(key);
            }
        }
        for (const auto& [key, value] : fields.GetMap()) {
            if (rendered.insert(key).second) {
                renderField(key);
            }
        }
        out << "</tbody></table>";
        if (fields.Has("Events")) {
            out << "<h4>" << EncodeHtmlPcdata(title) << " events</h4>";
            out << "<p>Last " << Self->GetTabletEventHistorySize() << " events, newest first, kept in memory since Hive start.</p>";
            RenderEventsTable(out, fields["Events"]);
        }
        if (fields.Has("Followers")) {
            for (const NJson::TJsonValue& follower : fields["Followers"].GetArray()) {
                RenderFields(out, follower, TStringBuilder() << "Follower " << follower["Id"].GetStringRobust());
            }
        }
    }

    void RenderHtml(IOutputStream& out) const {
        out << "<head><style>";
        out << "table.simple-table2 th { text-align: left; white-space: nowrap; width: 1%; }";
        out << "table.simple-table2 td { text-align: left; }";
        out << "</style></head>";
        out << "<body>";
        if (Result.Has("error")) {
            out << "<p>Tablet " << TabletId << ": " << EncodeHtmlPcdata(Result["error"].GetStringRobust()) << "</p>";
            out << GetHivePagesLine(Self->TabletID(), Event.Get());
        } else {
            out << "<h3>Tablet " << TabletId << " " << EncodeHtmlPcdata(Result["Type"].GetStringRobust()) << "</h3>";
            // The same pages the standard tablet page (tablet_flat_executed.cpp) links to.
            out << "<p>Tablet pages: <a href='" << GetTabletMonRoot(Event.Get()) << "tablets?TabletID=" << TabletId << "'>Tablet</a>"
                << " | <a href='" << GetTabletMonRoot(Event.Get()) << "tablets/app" << (SecureTabletApp ? "/secure" : "") << "?TabletID=" << TabletId << "'>App</a>"
                << " | <a href='" << GetTabletMonRoot(Event.Get()) << "tablets/counters?TabletID=" << TabletId << "'>Counters</a>"
                << " | <a href='" << GetTabletMonRoot(Event.Get()) << "tablets/executorInternals?TabletID=" << TabletId << "'>Executor DB internals</a>"
                << " | <a href='" << GetTabletMonRoot(Event.Get()) << "tablets?SsId=" << TabletId << "'>State Storage</a></p>";
            out << GetHivePagesLine(Self->TabletID(), Event.Get(), TStringBuilder()
                << "<a href='?TabletID=" << Self->TabletID() << "&page=Events&kind=tablet'>All recent tablet events</a>"
                << " | <a href='?TabletID=" << Self->TabletID() << "&page=TabletInfo&tablet=" << TabletId << "'>JSON</a>");
            RenderFields(out, Result, "Leader");
        }
        out << "</body>";
    }

    void Complete(const TActorContext& ctx) override {
        if (Html) {
            TStringStream out;
            RenderHtml(out);
            if (Result.Has("error")) {
                ctx.Send(Source, MakeRawHttpEvent(THttpStatus::NOT_FOUND, out.Str(), "text/html"));
            } else {
                ctx.Send(Source, new NMon::TEvRemoteHttpInfoRes(out.Str()));
            }
        } else if (Result.Has("error")) {
            ctx.Send(Source, MakeRawHttpEvent(THttpStatus::NOT_FOUND, NJson::WriteJson(Result, false)));
        } else {
            ctx.Send(Source, new NMon::TEvRemoteJsonInfoRes(NJson::WriteJson(Result, false)));
        }
    }
};

class TTxMonEvent_ObjectStats : public TTransactionBase<THive> {
public:
    NJson::TJsonValue Result;
    const TActorId Source;

    TTxMonEvent_ObjectStats(const TActorId& source, TSelf* hive)
        : TBase(hive)
        , Source(source)
    {
    }

    TTxType GetTxType() const override { return NHive::TXTYPE_MON_OBJECT_STATS; }

    bool Execute(TTransactionContext&, const TActorContext&) override {
        std::map<TFullObjectId, std::vector<std::pair<ui64, ui64>>> distributionOfObjects;
        for (const auto& node : Self->Nodes) {
            for (const auto& obj : node.second.TabletsOfObject) {
                distributionOfObjects[obj.first].emplace_back(node.first, obj.second.size());
            }
        }

        Result.SetType(NJson::JSON_ARRAY);
        for (const auto& [key, val] : distributionOfObjects) {
            NJson::TJsonValue listItem;
            listItem["objectId"] = TStringBuilder() << key;
            NJson::TJsonValue& distribution = listItem["distribution"];
            for (const auto& [node, cnt] : val) {
                distribution[TStringBuilder() << node] = cnt;
            }
            Result.AppendValue(listItem);
        }
        return true;
    }

    void Complete(const TActorContext& ctx) override {
        ctx.Send(Source, new NMon::TEvRemoteJsonInfoRes(NJson::WriteJson(Result, false)));
    }

};

class TTxMonEvent_ResetTablet
    : public TTransactionBase<THive>
    , public TLoggedTransaction
{
    class TResetter : public TActorBootstrapped<TResetter> {
        TIntrusivePtr<TTabletStorageInfo> Info;
        const TActorId Source;
        const ui32 KnownGeneration;

    public:
        static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
            return NKikimrServices::TActivity::HIVE_MON_REQUEST;
        }

        TResetter(TIntrusivePtr<TTabletStorageInfo> info, TActorId source, ui32 knownGeneration)
            : Info(std::move(info))
            , Source(source)
            , KnownGeneration(knownGeneration)
        {}

        void Bootstrap(const TActorContext& ctx) {
            Become(&TThis::StateFunc);
            ctx.Register(CreateTabletReqReset(SelfId(), std::move(Info), KnownGeneration));
        }

        STRICT_STFUNC(StateFunc,
            HFunc(TEvTablet::TEvResetTabletResult, Handle)
        )

        void Handle(TEvTablet::TEvResetTabletResult::TPtr& ev, const TActorContext& ctx) {
            ctx.Send(Source, new NMon::TEvRemoteJsonInfoRes(Sprintf("{\"status\": \"%s\"}",
                NKikimrProto::EReplyStatus_Name(ev->Get()->Status).data())));
            Die(ctx);
        }
    };

public:
    const TActorId Source;
    TTabletId TabletId = 0;
    TString Error;
    TIntrusivePtr<TTabletStorageInfo> Info;
    ui32 KnownGeneration = 0;

    TTxMonEvent_ResetTablet(const TActorId& source, TTabletId tabletId, TString user, TSelf* hive)
        : TBase(hive)
        , TLoggedTransaction(user, hive)
        , Source(source)
        , TabletId(tabletId)
    {
    }

    TTxType GetTxType() const override { return NHive::TXTYPE_MON_RESET_TABLET; }

    bool Execute(TTransactionContext& txc, const TActorContext& /*ctx*/) override {
        if (TabletId) {
            if (TLeaderTabletInfo* tablet = Self->FindTablet(TabletId)) {
                Info = tablet->TabletStorageInfo;
                KnownGeneration = tablet->KnownGeneration;
                NIceDb::TNiceDb db(txc.DB);
                NJson::TJsonValue operation;
                operation["Command"] = "ResetTablet";
                operation["Phase"] = "Requested";
                operation["Tablet"] = TabletId;
                operation["KnownGeneration"] = KnownGeneration;
                WriteOperation(db, operation, "Hive UI: tablet reset requested");
            } else {
                Error = "tablet not found";
            }
        } else {
            Error = "tablet parameter not set";
        }
        return true;
    }

    void Complete(const TActorContext& ctx) override {
        if (Info) {
            YDB_LOG_INFO("Hive UI: tablet reset requested",
                {"logPrefix", GetLogPrefix()},
                {"user", GetUserForLog()},
                {"tabletId", TabletId},
                {"knownGeneration", KnownGeneration});
            ctx.Register(new TResetter(std::move(Info), Source, KnownGeneration));
        } else if (Error) {
            ctx.Send(Source, MakeRawHttpEvent(THttpStatus::BAD_REQUEST, TStringBuilder() << "{\"error\":\"" << Error << "\"}"));
        } else {
            Y_ABORT("unexpected state");
        }
    }
};


class TTxMonEvent_SetDomain : public TTransactionBase<THive>, TLoggedMonTransaction {
public:
    TAutoPtr<NMon::TEvRemoteHttpInfo> Event;
    const TActorId Source;
    TTabletId TabletId = 0;
    TTabletId SchemeShard = 0;
    TObjectId PathId = 0;
    TTabletId OldSchemeShard = 0;
    TObjectId OldPathId = 0;
    bool Success = false;
    bool ValidParams = false;

    TTxMonEvent_SetDomain(const TActorId& source, NMon::TEvRemoteHttpInfo::TPtr& ev, TSelf* hive)
        : TBase(hive)
        , TLoggedMonTransaction(ev, hive)
        , Event(ev->Release())
        , Source(source)
    {
        auto cgi = GetParams(Event.Get());
        auto parse = [&](const TString& name, auto& value, bool required = false) {
            const auto count = cgi.count(name);
            return count == 0 ? !required : count == 1 && ParseMonUnsigned(cgi, name, value);
        };
        ValidParams = parse("tablet", TabletId, true) && TabletId != 0
            && parse("schemeshard", SchemeShard, true) && parse("pathid", PathId, true)
            && parse("oldSchemeshard", OldSchemeShard) && parse("oldPathid", OldPathId)
            && ((SchemeShard == 0) == (PathId == 0));
    }

    TTxType GetTxType() const override { return NHive::TXTYPE_MON_SET_DOMAIN; }

    bool Execute(TTransactionContext& txc, const TActorContext& ctx) override {
        if (Event->GetMethod() != HTTP_METHOD_POST) {
            ctx.Send(Source, MakeRawHttpEvent(THttpStatus::BAD_REQUEST, R"({"error":"Must use POST request"})"));
            return true;
        }
        if (!ValidParams) {
            ctx.Send(Source, MakeRawHttpEvent(THttpStatus::BAD_REQUEST,
                R"json({"status":"ERROR","error":"Invalid tablet or domain parameters; specify both schemeshard and pathid (both zero to reset)"})json"));
            return true;
        }
        TLeaderTabletInfo* tablet = Self->FindTablet(TabletId);
        TSubDomainKey newDomain(SchemeShard, PathId);
        TSubDomainKey clientOldDomain(OldSchemeShard, OldPathId);
        if (tablet != nullptr) {
            NIceDb::TNiceDb db(txc.DB);
            auto rowset = db.Table<Schema::Tablet>().Key(TabletId).Select<Schema::Tablet::ObjectDomain>();
            if (!rowset.IsReady()) {
                return false;
            }
            TSubDomainKey oldDomain(rowset.GetValueOrDefault<Schema::Tablet::ObjectDomain>());
            if (clientOldDomain && oldDomain != clientOldDomain) {
                ctx.Send(Source, MakeRawHttpEvent(THttpStatus::BAD_REQUEST, TStringBuilder() << "{\"status\": \"ERROR\", \"error\":\"Old domain does not match, have " << oldDomain <<  ", provided " << clientOldDomain << "\"}"));
                return true;
            }
            if (rowset.HaveValue<Schema::Tablet::ObjectDomain>() && (bool)oldDomain) {
                if (oldDomain == newDomain) {
                    ctx.Send(Source, new NMon::TEvRemoteJsonInfoRes(TStringBuilder() << "{\"status\":\"ALREADY\"}"));
                    return true;
                } else if (!clientOldDomain) {
                    ctx.Send(Source, MakeRawHttpEvent(THttpStatus::BAD_REQUEST, TStringBuilder() << "{\"status\": \"ERROR\", \"error\":\"Domain already set to " << oldDomain << "\"}"));
                    return true;
                }
            }
            tablet->AssignDomains(newDomain, tablet->NodeFilter.AllowedDomains);
            tablet->TabletStorageInfo->TenantPathId = tablet->GetTenant();
            db.Table<Schema::Tablet>().Key(TabletId).Update<Schema::Tablet::ObjectDomain>(tablet->ObjectDomain);
            NJson::TJsonValue jsonOperation;
            jsonOperation["Tablet"] = TabletId;
            jsonOperation["OldObjectDomain"] = TStringBuilder() << oldDomain;
            jsonOperation["ObjectDomain"] = TStringBuilder() << newDomain;
            WriteOperation(db, jsonOperation, "Hive UI: tablet object domain changed");
            Success = true;
        } else {
            ctx.Send(Source, MakeRawHttpEvent(THttpStatus::BAD_REQUEST, TStringBuilder() << "{\"status\": \"ERROR\", \"error\":\"Tablet not found\"}"));
        }
        return true;
    }

    void Complete(const TActorContext& ctx) override {
        if (Success) {
            ctx.Send(Source, new NMon::TEvRemoteJsonInfoRes(TStringBuilder() << "{\"status\":\"OK\"}"));
        }
    }
};

class TTxMonEvent_UpdateResources
    : public TTransactionBase<THive>
    , public TLoggedMonTransaction
{
    const TActorId Source;
    const NKikimrHive::TTabletMetrics Metrics;
    TString Error;
    TString Status = THttpStatus::BAD_REQUEST;

public:
    TTxMonEvent_UpdateResources(NMon::TEvRemoteHttpInfo::TPtr& ev, THive* hive,
            const NKikimrHive::TTabletMetrics& metrics)
        : TBase(hive)
        , TLoggedMonTransaction(ev, hive)
        , Source(ev->Sender)
        , Metrics(metrics)
    {}

    bool Execute(TTransactionContext& txc, const TActorContext&) override {
        auto* tablet = Self->FindTablet(Metrics.GetTabletID());
        if (!tablet) {
            Status = THttpStatus::NOT_FOUND;
            Error = "Tablet not found";
            return true;
        }
        const auto& usage = Metrics.GetResourceUsage();
        if (!usage.HasCPU() && !usage.HasMemory() && !usage.HasNetwork()) {
            Error = "Supply at least one of cpu, kv, memory or network";
            return true;
        }
        const auto maximum = tablet->GetResourceMaximumValues();
        auto validate = [&](bool supplied, ui64 value, EResourceToBalance resource, ui64 limit, TStringBuf name) {
            if (!supplied) {
                return true;
            }
            if (!tablet->HasAllowedMetric(resource)) {
                Error = TStringBuilder() << name << " metric is disabled for this tablet type";
                return false;
            }
            if (value > limit) {
                Error = TStringBuilder() << name << " metric exceeds maximum " << limit;
                return false;
            }
            return true;
        };
        if (!validate(usage.HasCPU(), usage.GetCPU(), EResourceToBalance::CPU,
                std::get<NMetrics::EResource::CPU>(maximum), "cpu")
            || !validate(usage.HasMemory(), usage.GetMemory(), EResourceToBalance::Memory,
                std::get<NMetrics::EResource::Memory>(maximum), "memory")
            || !validate(usage.HasNetwork(), usage.GetNetwork(), EResourceToBalance::Network,
                std::get<NMetrics::EResource::Network>(maximum), "network"))
        {
            return true;
        }

        // Manual updates use the tablet's node limits without impersonating a Local report.
        tablet->UpdateResourceUsage(usage);
        Self->EnqueueUpdateMetrics(tablet);

        NIceDb::TNiceDb db(txc.DB);
        NJson::TJsonValue operation;
        operation["Command"] = "UpdateResources";
        operation["Phase"] = "Completed";
        operation["Tablet"] = Metrics.GetTabletID();
        operation["Metrics"] = Metrics.ShortDebugString();
        WriteOperation(db, operation, "Hive UI: tablet resource usage updated");
        return true;
    }

    void Complete(const TActorContext& ctx) override {
        if (Error) {
            NJson::TJsonValue response;
            response["error"] = Error;
            ctx.Send(Source, MakeRawHttpEvent(Status, NJson::WriteJson(response, false)));
        } else {
            ctx.Send(Source, new NMon::TEvRemoteJsonInfoRes("{}"));
        }
    }
};


class TDeleteTabletActor : public TActorBootstrapped<TDeleteTabletActor> {
private:
    ui64 FAKE_TXID = -1;

public:
    TActorId Source;
    TAutoPtr<TEvHive::TEvDeleteTablet> Event;
    THive* Hive;

    TDeleteTabletActor(const TActorId& source, ui64 owner, ui64 ownerIdx, THive* hive)
        : Source(source)
        , Event(new TEvHive::TEvDeleteTablet())
        , Hive(hive)
    {
        Event->Record.SetShardOwnerId(owner);
        Event->Record.AddShardLocalIdx(ownerIdx);
        Event->Record.SetTxId_Deprecated(FAKE_TXID);
    }

    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::HIVE_MON_REQUEST;
    }

    TDeleteTabletActor(const TActorId& source, ui64 tabletId, THive* hive)
        : Source(source)
        , Event(new TEvHive::TEvDeleteTablet())
        , Hive(hive)
    {
        ui64 owner = 0;
        ui64 ownerIdx = -1;
        for (auto it = hive->OwnerToTablet.begin(); it != hive->OwnerToTablet.end(); ++it) {
            if (it->second == tabletId) {
                owner = it->first.first;
                ownerIdx = it->first.second;
                break;
            }
        }

        Event->Record.SetShardOwnerId(owner);
        Event->Record.AddShardLocalIdx(ownerIdx);
        Event->Record.SetTxId_Deprecated(FAKE_TXID);
    }

private:
    void HandleTimeout(const TActorContext& ctx) {
        ctx.Send(Source, new NMon::TEvRemoteJsonInfoRes(R"({"error":"Timeout"})"));
        Die(ctx);
    }

    void Handle(TEvHive::TEvDeleteTabletReply::TPtr& ptr, const TActorContext& ctx) {
        TStringStream stream;
        stream << ptr->Get()->Record.AsJSON();
        ctx.Send(Source, new NMon::TEvRemoteJsonInfoRes(stream.Str()));
        Die(ctx);
    }

    STFUNC(StateWork) {
        switch (ev->GetTypeRewrite()) {
            HFunc(TEvHive::TEvDeleteTabletReply, Handle);
            CFunc(TEvents::TSystem::Wakeup, HandleTimeout);
        }
    }

public:
    void Bootstrap(const TActorContext& ctx) {
        ctx.Send(Hive->SelfId(), Event.Release());
        Become(&TThis::StateWork, ctx, TDuration::Seconds(30), NActors::NewEvent<TEvents::TEvWakeup>());
    }
};

// These commands used to launch their actors directly from the monitoring dispatcher.
// Commit their accepted request before handing it to the asynchronous actor.
class TTxMonEvent_ActorRequest
    : public TTransactionBase<THive>
    , public TLoggedMonTransaction
{
    THolder<IActor> Actor;
    NJson::TJsonValue Operation;

public:
    TTxMonEvent_ActorRequest(NMon::TEvRemoteHttpInfo::TPtr& ev, THive* hive,
            IActor* actor, NJson::TJsonValue operation)
        : TBase(hive)
        , TLoggedMonTransaction(ev, hive)
        , Actor(actor)
        , Operation(std::move(operation))
    {}

    bool Execute(TTransactionContext& txc, const TActorContext&) override {
        NIceDb::TNiceDb db(txc.DB);
        WriteOperation(db, Operation, "Hive UI: manual actor command requested");
        return true;
    }

    void Complete(const TActorContext& ctx) override {
        ctx.RegisterWithSameMailbox(Actor.Release());
    }
};

class TTxMonEvent_Groups : public TTransactionBase<THive> {
public:
    const TActorId Source;
    TAutoPtr<NMon::TEvRemoteHttpInfo> Event;

    TTxMonEvent_Groups(const TActorId &source, NMon::TEvRemoteHttpInfo::TPtr& ev, TSelf *hive)
        : TBase(hive)
        , Source(source)
        , Event(ev->Release())
    {}

    TTxType GetTxType() const override { return NHive::TXTYPE_MON_GROUPS; }

    bool Execute(TTransactionContext& txc, const TActorContext& ctx) override {
        TStringStream out;
        const auto params(GetParams(Event.Get()));
        TTabletId filterTabletId = 0;
        ui32 filterGroupId = 0;
        auto parseFilter = [&](const TString& name, auto& value) {
            if (!params.contains(name)) {
                return true;
            }
            const TString& text = params.Get(name);
            return !text.empty() && AllOf(text, [](char c) { return c >= '0' && c <= '9'; })
                && TryFromString(text, value);
        };
        if (!parseFilter("tablet_id", filterTabletId) || !parseFilter("group_id", filterGroupId)) {
            ctx.Send(Source, MakeRawHttpEvent("400 Bad Request", R"({"error":"Invalid tablet_id or group_id: expected an unsigned integer"})"));
            return true;
        }

        out << "<head>";
        out << "<script>$('.container').toggleClass('container container-fluid').css('padding-left', '5%') .css('padding-right', '5%');</script>";
        out << "</head><body>";
        out << GetHivePagesLine(Self->TabletID(), Event.Get());

        out << "<table class='table'>";
        out << "<thead>";
        out << "<tr><th>TabletID</th><th>Channel</th><th>GroupID</th><th>Generation</th><th>Version</th><th>Timestamp</th><th>Current AU</th></tr>";
        out << "</thead>";

        out << "<tbody>";

        NIceDb::TNiceDb db(txc.DB);
        const bool hasTabletFilter = params.contains("tablet_id");
        const TTabletId firstTabletId = hasTabletFilter ? filterTabletId : 0;
        const TTabletId lastTabletId = hasTabletFilter ? filterTabletId : Max<TTabletId>();
        // Equal inclusive Tablet prefixes include every channel and generation of that tablet.
        auto tabletChannelGenRowset = db.Table<Schema::TabletChannelGen>()
            .GreaterOrEqual(firstTabletId).LessOrEqual(lastTabletId).Select();
        if (!tabletChannelGenRowset.IsReady())
            return false;
        while (!tabletChannelGenRowset.EndOfSet()) {
            TTabletId id = tabletChannelGenRowset.GetValue<Schema::TabletChannelGen::Tablet>();
            auto group = tabletChannelGenRowset.GetValue<Schema::TabletChannelGen::Group>();
            bool filterOk = (!params.contains("tablet_id") || filterTabletId == id)
                && (!params.contains("group_id") || filterGroupId == group);
            if (filterOk) {
                TLeaderTabletInfo* tablet = Self->FindTablet(id);
                ui32 channel = tabletChannelGenRowset.GetValue<Schema::TabletChannelGen::Channel>();
                const auto* channelInfo = tablet && tablet->TabletStorageInfo
                    ? tablet->TabletStorageInfo->ChannelInfo(channel) : nullptr;
                bool isLatest = channelInfo && !channelInfo->History.empty()
                    && channelInfo->History.back().FromGeneration == tabletChannelGenRowset.GetValue<Schema::TabletChannelGen::Generation>();
                if (isLatest) {
                    out << "<tr style='font-weight:bold'>";
                } else {
                    out << "<tr>";
                }
                out << "<td><a href='" << GetTabletMonRoot(Event.Get()) << "tablets?TabletID=" << id << "'>" << id << "</a></td>";
                out << "<td>" << channel << "</td>";
                out << "<td>" << group << "</td>";
                out << "<td>" << tabletChannelGenRowset.GetValue<Schema::TabletChannelGen::Generation>() << "</td>";
                if (tabletChannelGenRowset.HaveValue<Schema::TabletChannelGen::Version>()) {
                    out << "<td>" << tabletChannelGenRowset.GetValue<Schema::TabletChannelGen::Version>() << "</td>";
                } else {
                    out << "<td></td>";
                }
                if (tabletChannelGenRowset.HaveValue<Schema::TabletChannelGen::Timestamp>()) {
                    out << "<td>" << TInstant::MilliSeconds(tabletChannelGenRowset.GetValue<Schema::TabletChannelGen::Timestamp>()).ToString() << "</td>";
                } else {
                    out << "<td></td>";
                }
                TString unitSize;
                if (tablet) {
                    TLeaderTabletInfo& leader = tablet->GetLeader();
                    if (channel < leader.GetChannelCount()) {
                        unitSize = leader.BoundChannels[channel].ShortDebugString();
                    }
                }
                out << "<td>" << unitSize << "</td>";

                out << "</tr>";
            }

            if (!tabletChannelGenRowset.Next())
                return false;
        }
        out <<"</tbody>";
        out << "</table>";

        out << "</body>";
        ctx.Send(Source, new NMon::TEvRemoteHttpInfoRes(out.Str()));
        return true;
    }

    void Complete(const TActorContext&) override {}
};

class TTxMonEvent_NotReady : public TTransactionBase<THive> {
public:
    const TActorId Source;

    TTxMonEvent_NotReady(const TActorId& source, TSelf* hive)
        : TBase(hive)
        , Source(source)
    {}

    TTxType GetTxType() const override { return NHive::TXTYPE_MON_NOT_READY; }

    bool Execute(TTransactionContext&, const TActorContext& ctx) override {
        ctx.Send(Source, new NMon::TEvRemoteHttpInfoRes("<head></head><body><h1>Hive is not ready yet</h1></body>"));
        return true;
    }

    void Complete(const TActorContext&) override {}
};

class TTxMonEvent_Storage : public TTransactionBase<THive> {
public:
    const TActorId Source;
    THolder<NMon::TEvRemoteHttpInfo> Event;
    bool Kinds = false;

    TTxMonEvent_Storage(const TActorId &source, NMon::TEvRemoteHttpInfo::TPtr& ev, TSelf *hive)
        : TBase(hive)
        , Source(source)
        , Event(ev->Release())
    {
        Kinds = FromStringWithDefault(GetParams(Event.Get()).Get("kinds"), Kinds);
    }

    TTxType GetTxType() const override { return NHive::TXTYPE_MON_STORAGE; }

    bool Execute(TTransactionContext &txc, const TActorContext& ctx) override {
        Y_UNUSED(txc);
        TStringStream str;
        RenderHTMLPage(str);
        ctx.Send(Source, new NMon::TEvRemoteHttpInfoRes(str.Str()));
        return true;
    }

    void Complete(const TActorContext& ctx) override {
        Y_UNUSED(ctx);
    }

    struct TUnitKind {
        double IOPS;
        ui64 Throughput;
        ui64 Size;

        bool operator ==(const TUnitKind& o) const {
            return IOPS == o.IOPS && Throughput == o.Throughput && Size == o.Size;
        }

        TString ToString() const {
            return TStringBuilder() << "{IOPS:" << Sprintf("%.2f",IOPS) << ",Throughput:" << GetBytesPerSecond(Throughput) << ",Size:" << GetBytes(Size) << "}";
        }
    };

    struct TUnitKindHash {
        size_t operator ()(const TUnitKind& a) const {
            return hash_combiner::hash_val(a.IOPS, a.Throughput, a.Size);
        }
    };

    using TKindMap = THashMap<TUnitKind, ui32, TUnitKindHash>;

    void GetUnitKinds(const TStorageGroupInfo& group, TKindMap& kinds) {
        for (const auto& channel : group.Units) {
            const auto& boundChannels(*channel.ChannelInfo);
            kinds[TUnitKind{boundChannels.GetIOPS(), boundChannels.GetThroughput(), boundChannels.GetSize()}]++;
        }
    }

    void RenderHTMLPage(IOutputStream &out) {
        out << "<script>$('.container').css('width', 'auto');</script>";
        out << GetHivePagesLine(Self->TabletID(), Event.Get());

        if (Kinds) {
            out << "<p><a href=\"?TabletID=" << Self->HiveId << "&page=Storage&kinds=false\">Turn off kinds grouping</a></p>";
        } else {
            out << "<p><a href=\"?TabletID=" << Self->HiveId << "&page=Storage&kinds=true\">Turn on kinds grouping</a></p>";
        }
        out << "<table class='table hive-table-sortable'" << (Kinds ? " data-sort-mode='kinds'" : "") << ">";
        out << "<thead>";
        if (Kinds) {
            out << "<tr><th>Storage Pool</th><th>Group ID</th><th>Binding Kind</th><th>AUs</th><th>Acq. IOPS</th><th>Max. IOPS</th><th>Acq. Size</th><th>Max. Size</th>"
                   "<th>Acq. Thr.</th><th>Max. Thr.</th><th>Overcommit</th><th>Group Usage</th></tr>";
        } else {
            out << "<tr><th>Storage Pool</th><th>Group ID</th><th>AUs</th><th>Acq. IOPS</th><th>Max. IOPS</th><th>Acq. Size</th><th>Max. Size</th>"
                   "<th>Acq. Thr.</th><th>Max. Thr.</th><th>Allocated Size</th><th>Available Size</th><th>Overcommit</th><th>Group Usage</th></tr>";
        }
        out << "</thead>";
        out << "<tbody>";
        for (const auto& prStoragePool : Self->StoragePools) {
            for (const auto& prStorageGroup : prStoragePool.second.Groups) {
                if (Kinds) {
                    TKindMap kindMap;
                    GetUnitKinds(prStorageGroup.second, kindMap);
                    for (const auto& [kind, units] : kindMap) {
                        out << "<tr>";
                        out << "<td>" << EncodeHtmlPcdata(prStoragePool.second.Name) << "</td>";
                        out << "<td style='text-align:right'>" << prStorageGroup.second.Id << "</td>";
                        out << "<td style='text-align:right'>" << kind.ToString() << "</td>";
                        out << "<td style='text-align:right'>" << units << "</td>";
                        out << "<td style='text-align:right'>" << Sprintf("%.2f", kind.IOPS * units) << "</td>";
                        out << "<td style='text-align:right'>" << Sprintf("%.2f", prStorageGroup.second.MaximumResources.IOPS) << "</td>";
                        out << "<td style='text-align:right'>" << kind.Size * units << "</td>";
                        out << "<td style='text-align:right'>" << prStorageGroup.second.MaximumResources.Size << "</td>";
                        out << "<td style='text-align:right'>" << kind.Throughput * units << "</td>";
                        out << "<td style='text-align:right'>" << prStorageGroup.second.MaximumResources.Throughput << "</td>";
                        out << "<td style='text-align:right'>" << Sprintf("%.2f", prStorageGroup.second.StoragePool.GetOvercommit()) << "</td>";
                        out << "<td style='text-align:right'>" << Sprintf("%.2f", prStorageGroup.second.GetUsage()) << "</td>";
                        out << "</tr>";
                    }
                } else {
                    const TStorageGroupInfo& group = prStorageGroup.second;
                    out << "<tr>";
                    out << "<td>" << EncodeHtmlPcdata(prStoragePool.second.Name) << "</td>";
                    out << "<td style='text-align:right'>" << group.Id << "</td>";
                    out << "<td style='text-align:right'>" << group.Units.size() << "</td>";
                    out << "<td style='text-align:right'>" << Sprintf("%.2f", group.AcquiredResources.IOPS) << "</td>";
                    out << "<td style='text-align:right'>" << Sprintf("%.2f", group.MaximumResources.IOPS) << "</td>";
                    out << "<td style='text-align:right'>" << group.AcquiredResources.Size << "</td>";
                    out << "<td style='text-align:right'>" << group.MaximumResources.Size << "</td>";
                    out << "<td style='text-align:right'>" << group.AcquiredResources.Throughput << "</td>";
                    out << "<td style='text-align:right'>" << group.MaximumResources.Throughput << "</td>";
                    out << "<td style='text-align:right'>" << group.GroupParameters.GetAllocatedSize() << "</td>";
                    out << "<td style='text-align:right'>" << group.GroupParameters.GetAvailableSize() << "</td>";
                    out << "<td style='text-align:right'>" << Sprintf("%.2f", group.StoragePool.GetOvercommit()) << "</td>";
                    out << "<td style='text-align:right'>" << Sprintf("%.2f", group.GetUsage()) << "</td>";
                    out << "</tr>";
                }
            }
        }
        out << "</tbody>";
        out << "</table>";
        out << "</div></div>";
    }
};

class TTxMonEvent_Subactors
    : public TTransactionBase<THive>
    , public TLoggedMonTransaction
{
public:
    const TActorId Source;
    THolder<NMon::TEvRemoteHttpInfo> Event;
    TMaybe<TSubActorId> SubActorToStop;

    TTxMonEvent_Subactors(const TActorId &source, NMon::TEvRemoteHttpInfo::TPtr& ev, TSelf *hive)
        : TBase(hive)
        , TLoggedMonTransaction(ev, hive)
        , Source(source)
        , Event(ev->Release())
    {
        SubActorToStop = TryFromString<TSubActorId>(GetParams(Event.Get()).Get("stop"));
    }

    TTxType GetTxType() const override { return NHive::TXTYPE_MON_SUBACTORS; }

    bool Execute(TTransactionContext &txc, const TActorContext&) override {
        if (SubActorToStop && Event->GetMethod() == HTTP_METHOD_POST) {
            for (const auto* actor : Self->SubActors) {
                if (actor->GetId() == *SubActorToStop) {
                    NIceDb::TNiceDb db(txc.DB);
                    NJson::TJsonValue operation;
                    operation["Command"] = "StopSubactor";
                    operation["Phase"] = "Requested";
                    operation["Subactor"] = *SubActorToStop;
                    operation["Description"] = actor->GetDescription();
                    WriteOperation(db, operation, "Hive UI: subactor stop requested");
                    Self->StopSubActor(*SubActorToStop);
                    break;
                }
            }
        }
        return true;
    }

    void Complete(const TActorContext& ctx) override {
        TStringStream str;
        RenderHTMLPage(str);
        ctx.Send(Source, new NMon::TEvRemoteHttpInfoRes(str.Str()));
    }

    void RenderHTMLPage(IOutputStream& out) {
        out << "<head>";
        out << "<style>";
        out << "table.simple-table2 th { text-align: right; }";
        out << "table.simple-table2 tr:nth-child(1) > th:nth-child(2) { text-align: left; }";
        out << "table.simple-table2 tr:nth-child(1) > th:nth-child(3) { text-align: left; }";
        out << "table.simple-table2 tr:nth-child(1) > th:nth-child(4) { text-align: left; }";
        out << "table.simple-table2 td { text-align: right; }";
        out << "table.simple-table2 td:nth-child(2) { text-align: left; }";
        out << "table.simple-table2 td:nth-child(3) { text-align: left; }";
        out << "table.simple-table2 td:nth-child(4) { text-align: left; }";
        out << "</style>";
        out << "</head>";
        out << "<body>";
        out << GetHivePagesLine(Self->TabletID(), Event.Get());
        out << "<table class='table simple-table2'>";
        out << "<thead>";
        out << "<tr><th>Id</th><th>Description</th><th>Started at</th><th>Stop</th></tr>";
        out << "</thead>";
        out << "<tbody>";
        for (const auto* subActor: Self->SubActors) {
            out << "<tr>";
            out << "<td>" << subActor->GetId() << "</td>";
            out << "<td>" << EncodeHtmlPcdata(subActor->GetDescription()) << "</td>";
            out << "<td>" << subActor->StartTime << "</td>";
            out << "<td><form method='POST'>";
            out << "<input type='hidden' name='TabletID' value='" << Self->HiveId << "'/>";
            out << "<input type='hidden' name='page' value='Subactors'/>";
            out << "<input type='hidden' name='stop' value='" << subActor->GetId() << "'/>";
            out << "<button class='glyphicon glyphicon-remove-sign' title='Stop SubActor' type='submit'></span>";
            out << "</form></td>";
            out << "</tr>";
        }
        out << "</tbody>";
        out << "</table>";
        out << "</body>";
    }
};

// Read-only view of what a shrink is still waiting for: which tablets hold history in the pool being removed.
class TTxMonEvent_ShrinkPool : public TTransactionBase<THive> {
public:
    const TActorId Source;
    THolder<NMon::TEvRemoteHttpInfo> Event;

    TTxMonEvent_ShrinkPool(const TActorId& source, NMon::TEvRemoteHttpInfo::TPtr& ev, TSelf* hive)
        : TBase(hive)
        , Source(source)
        , Event(ev->Release())
    {
    }

    TTxType GetTxType() const override { return NHive::TXTYPE_MON_SHRINK_POOL; }

    bool Execute(TTransactionContext& /*txc*/, const TActorContext& ctx) override {
        TStringStream str;
        RenderHTMLPage(str);
        ctx.Send(Source, new NMon::TEvRemoteHttpInfoRes(str.Str()));
        return true;
    }

    void Complete(const TActorContext& /*ctx*/) override {
    }

    void RenderHTMLPage(IOutputStream& out) {
        out << "<body>";
        out << GetHivePagesLine(Self->TabletID(), Event.Get());
        out << "<h3>Storage pools being shrunk</h3>";
        bool anyPool = false;
        for (const auto& [name, pool] : Self->StoragePools) {
            if (pool.RemainingHistory.empty() && pool.GroupsToRemove.empty() && !pool.NeedShrinkFromTenant) {
                continue;
            }
            anyPool = true;
            std::map<TTabletId, std::vector<const TStoragePoolInfo::THistoryEntry*>> byTablet;
            for (const auto& entry : pool.RemainingHistory) {
                byTablet[entry.Tablet].push_back(&entry);
            }
            out << "<h4>" << EncodeHtmlPcdata(name) << "</h4>";
            out << "<p>inactive groups: " << pool.GroupsToRemove.size();
            for (size_t i = 0; i < pool.GroupsToRemove.size(); ++i) {
                out << (i ? ", " : " (") << pool.GroupsToRemove[i];
            }
            out << (pool.GroupsToRemove.empty() ? "" : ")")
                << " &middot; remaining entries: " << pool.RemainingHistory.size()
                << " &middot; tablets: " << byTablet.size() << " &middot; waiting for tenant: " << (pool.NeedShrinkFromTenant ? "yes" : "no")
                << "</p>";
            out << "<table class='table simple-table'>";
            out << "<thead><tr><th>Tablet</th><th>Type</th><th>Entries (channel:fromGeneration)</th></tr></thead><tbody>";
            for (const auto& [tabletId, entries] : byTablet) {
                const TLeaderTabletInfo* tablet = Self->FindTablet(tabletId);
                out << "<tr><td>" << tabletId << "</td><td>";
                out << (tablet ? TTabletTypes::TypeToStr(tablet->Type) : "?");
                out << "</td><td>";
                for (size_t i = 0; i < entries.size(); ++i) {
                    out << (i ? ", " : "") << entries[i]->Channel << ":" << entries[i]->Generation;
                }
                out << "</td></tr>";
            }
            out << "</tbody></table>";
        }
        if (!anyPool) {
            out << "<p>no pool is being shrunk</p>";
        }
        out << "<h3>MoveData in flight</h3>";
        bool anyActor = false;
        for (const auto* subActor : Self->SubActors) {
            const TString description = subActor->GetDescription();
            if (!description.StartsWith("MoveData(")) {
                continue;
            }
            anyActor = true;
            out << "<p>" << EncodeHtmlPcdata(description) << " &middot; started at " << subActor->StartTime << "</p>";
        }
        if (!anyActor) {
            out << "<p>no MoveData actor is running</p>";
        }
        out << "</body>";
    }
};

class TTxMonEvent_OperationsLog : public TTransactionBase<THive> {
public:
    const TActorId Source;
    THolder<NMon::TEvRemoteHttpInfo> Event;
    ui64 MaxCount = 100;

    TTxMonEvent_OperationsLog(const TActorId& source, NMon::TEvRemoteHttpInfo::TPtr& ev, TSelf* hive)
        : TBase(hive)
        , Source(source)
        , Event(ev->Release())
    {
        MaxCount = FromStringWithDefault(GetParams(Event.Get()).Get("max"), MaxCount);
    }

    bool Execute(TTransactionContext& txc, const TActorContext& ctx) override {
        TStringStream out;
        out << "<head>";
        out << "<style>";
        out << "table.simple-table2 th { text-align: right; }";
        out << "table.simple-table2 tr:nth-child(1) > th:nth-child(2) { text-align: left; }";
        out << "table.simple-table2 tr:nth-child(1) > th:nth-child(3) { text-align: left; }";
        out << "table.simple-table2 tr:nth-child(1) > th:nth-child(4) { text-align: left; }";
        out << "table.simple-table2 td { text-align: right; }";
        out << "table.simple-table2 td:nth-child(2) { text-align: left; }";
        out << "table.simple-table2 td:nth-child(3) { text-align: left; }";
        out << "table.simple-table2 td:nth-child(4) { text-align: left; }";
        out << "</style>";
        out << "</head>";
        out << "<body>";
        out << GetHivePagesLine(Self->TabletID(), Event.Get());
        out << "<table class='table simple-table2'>";
        out << "<thead>";
        out << "<tr><th>Timestamp</th><th>User</th><th>Description</th></tr>";
        out << "</thead>";
        out << "<tbody>";

        NIceDb::TNiceDb db(txc.DB);
        auto operationsRowset = db.Table<Schema::OperationsLog>().All().Reverse().Select();
        if (!operationsRowset.IsReady()) {
            return false;
        }
        for (ui64 cnt = 0; !operationsRowset.EndOfSet() && cnt < MaxCount; ++cnt) {
            TString user = operationsRowset.GetValue<Schema::OperationsLog::User>();
            out << "<tr>";
            out << "<td>";
            if (operationsRowset.HaveValue<Schema::OperationsLog::OperationTimestamp>()) {
                out << TInstant::MilliSeconds(operationsRowset.GetValue<Schema::OperationsLog::OperationTimestamp>());
            }
            out << "</td>";
            out << "<td>" << (user.empty() ? TString("anonymous") : EncodeHtmlPcdata(user)) << "</td>";
            out << "<td>";
            out << EncodeHtmlPcdata(operationsRowset.GetValue<Schema::OperationsLog::Operation>());
            out << "</td>";
            out << "</tr>";
            if (!operationsRowset.Next()) {
                return false;
            }
        }
        out << "</tbody>";
        out << "</table>";
        out << "</body>";
        ctx.Send(Source, new NMon::TEvRemoteHttpInfoRes(out.Str()));
        return true;
    }

    void Complete(const TActorContext&) override {}
};

// Recent events across the whole Hive: node and tablet events merged by time, filter with kind=node|tablet
class TTxMonEvent_Events : public TTransactionBase<THive> {
public:
    const TActorId Source;
    THolder<NMon::TEvRemoteHttpInfo> Event;
    ui64 MaxCount = THive::RECENT_TABLET_EVENTS_SIZE;
    bool Json = false;
    bool ShowNodes = true;
    bool ShowTablets = true;

    struct TEventView {
        const THiveEvent* Event;
        bool IsTablet;
        TNodeId NodeId;
        TFullTabletId TabletId;
    };

    TTxMonEvent_Events(const TActorId& source, NMon::TEvRemoteHttpInfo::TPtr& ev, TSelf* hive)
        : TBase(hive)
        , Source(source)
        , Event(ev->Release())
    {
        auto params = GetParams(Event.Get());
        MaxCount = FromStringWithDefault(params.Get("max"), MaxCount);
        Json = params.Get("format") == "json";
        const TString kind = params.Get("kind");
        ShowNodes = kind.empty() || kind == "node";
        ShowTablets = kind.empty() || kind == "tablet";
    }

    TTxType GetTxType() const override { return NHive::TXTYPE_MON_EVENTS; }

    // newest first across both rings, at most MaxCount items
    std::vector<TEventView> CollectEvents() const {
        std::vector<TEventView> views;
        if (ShowNodes) {
            ForEachNewestFirst(Self->RecentNodeEvents, MaxCount, [&](const TRecentNodeEvent& recent) {
                views.push_back({.Event = &recent.Event, .IsTablet = false, .NodeId = recent.NodeId, .TabletId = {}});
            });
        }
        if (ShowTablets) {
            ForEachNewestFirst(Self->RecentTabletEvents, MaxCount, [&](const TRecentTabletEvent& recent) {
                views.push_back({.Event = &recent.Event, .IsTablet = true, .NodeId = 0, .TabletId = recent.TabletId});
            });
        }
        std::stable_sort(views.begin(), views.end(), [](const TEventView& a, const TEventView& b) {
            return a.Event->TimestampMs > b.Event->TimestampMs;
        });
        if (views.size() > MaxCount) {
            views.resize(MaxCount);
        }
        return views;
    }

    bool Execute(TTransactionContext&, const TActorContext& ctx) override {
        const std::vector<TEventView> views = CollectEvents();
        if (Json) {
            NJson::TJsonValue json;
            NJson::TJsonValue& events = json["Events"];
            events.SetType(NJson::JSON_ARRAY);
            for (const TEventView& view : views) {
                NJson::TJsonValue& jsonEvent = events.AppendValue(EventToJson(*view.Event));
                if (view.IsTablet) {
                    jsonEvent["Kind"] = "Tablet";
                    jsonEvent["TabletId"] = view.TabletId.first;
                    // Preserve the numeric field for existing clients; JS clients use the exact decimal string.
                    jsonEvent["TabletIdString"] = ToString(view.TabletId.first);
                    jsonEvent["FollowerId"] = view.TabletId.second;
                    if (const TTabletInfo* tablet = Self->FindTablet(view.TabletId)) {
                        jsonEvent["TabletType"] = TTabletTypes::TypeToStr(tablet->GetTabletType());
                    }
                } else {
                    jsonEvent["Kind"] = "Node";
                    jsonEvent["NodeId"] = view.NodeId;
                    if (const TNodeInfo* node = Self->FindNode(view.NodeId)) {
                        jsonEvent["NodeName"] = node->Name;
                    }
                }
            }
            TStringStream out;
            NJson::WriteJson(&out, &json);
            ctx.Send(Source, new NMon::TEvRemoteJsonInfoRes(out.Str()));
            return true;
        }
        TStringStream out;
        out << "<head>";
        out << "<style>";
        out << "table.simple-table2 th { text-align: left; }";
        out << "table.simple-table2 td { text-align: left; white-space: nowrap; }";
        out << "table.simple-table2 td:last-child { white-space: normal; }";
        out << "</style>";
        out << "</head>";
        out << "<body>";
        out << GetHivePagesLine(Self->TabletID(), Event.Get());
        const TString maxParam = GetParams(Event.Get()).Has("max") ? "&max=" + ToString(MaxCount) : TString();
        out << "<p>Recent events kept in memory since Hive start: last " << THive::RECENT_NODE_EVENTS_SIZE << " node events and last "
            << THive::RECENT_TABLET_EVENTS_SIZE << " tablet events, merged by time. "
            << "Filter: <a href='?TabletID=" << Self->TabletID() << "&page=Events" << maxParam << "'>all</a> | "
            << "<a href='?TabletID=" << Self->TabletID() << "&page=Events&kind=node" << maxParam << "'>nodes</a> | "
            << "<a href='?TabletID=" << Self->TabletID() << "&page=Events&kind=tablet" << maxParam << "'>tablets</a>. "
            << "Click a node or tablet for its info and full history. Add &format=json for machine-readable output.</p>";
        out << "<table class='table simple-table2'>";
        out << "<thead>";
        out << "<tr><th>Timestamp</th><th>Kind</th><th>Subject</th><th>Event</th><th>Reason</th><th>Details</th></tr>";
        out << "</thead>";
        out << "<tbody>";
        for (const TEventView& view : views) {
            out << "<tr>";
            out << "<td>" << view.Event->GetTimestamp().ToString() << "</td>";
            if (view.IsTablet) {
                const TTabletInfo* tablet = Self->FindTablet(view.TabletId);
                out << "<td>Tablet</td>";
                out << "<td>" << GetTabletInfoLink(Self->TabletID(), view.TabletId)
                    << " " << (tablet ? TTabletTypes::TypeToStr(tablet->GetTabletType()) : "(deleted)") << "</td>";
            } else {
                const TNodeInfo* node = Self->FindNode(view.NodeId);
                out << "<td>Node</td>";
                out << "<td>" << GetNodeInfoLink(Self->TabletID(), view.NodeId)
                    << " " << (node ? EncodeHtmlPcdata(node->Name) : TString("(deleted)")) << "</td>";
            }
            out << "<td>" << EHiveEventTypeName(view.Event->Type) << "</td>"
                << "<td>" << EncodeHtmlPcdata(EHiveEventReasonName(view.Event->Reason)) << "</td>"
                << "<td>" << EncodeHtmlPcdata(view.Event->Details) << "</td>";
            out << "</tr>";
        }
        out << "</tbody>";
        out << "</table>";
        out << "</body>";
        ctx.Send(Source, new NMon::TEvRemoteHttpInfoRes(out.Str()));
        return true;
    }

    void Complete(const TActorContext&) override {}
};

// Everything Hive knows about one node plus the node's event history
class TTxMonEvent_NodeInfo : public TTransactionBase<THive> {
public:
    const TActorId Source;
    THolder<NMon::TEvRemoteHttpInfo> Event;
    TNodeId NodeId = 0;
    bool Json = false;

    size_t MaxTablets = 100; // per tablet type

    TTxMonEvent_NodeInfo(const TActorId& source, NMon::TEvRemoteHttpInfo::TPtr& ev, TSelf* hive)
        : TBase(hive)
        , Source(source)
        , Event(ev->Release())
    {
        auto params = GetParams(Event.Get());
        NodeId = FromStringWithDefault<TNodeId>(params.Get("node"), 0);
        Json = params.Get("format") == "json";
        MaxTablets = FromStringWithDefault(params.Get("tablets"), MaxTablets);
    }

    TTxType GetTxType() const override { return NHive::TXTYPE_MON_NODE_INFO; }

    TString GetHost() const {
        auto it = Self->NodesInfo.find(NodeId);
        if (it == Self->NodesInfo.end()) {
            return {};
        }
        const auto& ni = it->second;
        return ni.Host.empty() ? ni.Address : ni.Host;
    }

    TString GetDomainNames(const TVector<TSubDomainKey>& domains) const {
        TStringBuilder str;
        for (const auto& domain : domains) {
            if (!str.empty()) {
                str << ", ";
            }
            str << Self->GetDomainName(domain) << " (" << domain << ")";
        }
        return str;
    }

    // ordered list of (name, value) pairs rendered both as HTML and as JSON
    std::vector<std::pair<TString, TString>> CollectInfo(const TNodeInfo& node) const {
        TInstant now = TActivationContext::Now();
        std::vector<std::pair<TString, TString>> info;
        auto add = [&info](TString name, auto&& value) {
            info.emplace_back(std::move(name), TStringBuilder() << value);
        };
        add("Id", node.Id);
        add("Name", node.Name);
        add("Host", GetHost());
        add("Local", node.Local);
        add("State", TNodeInfo::EVolatileStateName(node.GetVolatileState()));
        add("Alive", node.IsAlive());
        add("Down", node.Down);
        add("BecomeUpOnRestart", node.BecomeUpOnRestart);
        add("Freeze", node.Freeze);
        add("Drain", node.Drain);
        add("DrainSeqNo", node.DrainSeqNo);
        add("DrainInitiators", node.DrainInitiators.size());
        add("ServicedDomains", GetDomainNames(node.ServicedDomains));
        add("LastSeenServicedDomains", GetDomainNames(node.LastSeenServicedDomains));
        add("DataCenter", node.GetDataCenter());
        add("Location", node.LocationAcquired ? GetLocationString(node.Location) : TString("(not acquired)"));
        add("BridgePile", node.BridgePileId);
        add("StartTime", node.StartTime ? node.StartTime.ToStringLocalUpToSeconds() : TString());
        add("Uptime", node.IsAlive() && node.StartTime ? GetDurationString(now - node.StartTime) : TString());
        add("LastAlive", node.Statistics.HasLastAliveTimestamp()
            ? TInstant::MilliSeconds(node.Statistics.GetLastAliveTimestamp()).ToStringLocalUpToSeconds() : TString());
        add("RestartsInPeriod", node.GetRestartsPerPeriod());
        add("RestartsRemembered", node.Statistics.RestartTimestampSize());
        add("DeletionScheduled", node.DeletionScheduled);
        add("PipeServers", node.PipeServers.size());
        for (const auto& [state, tablets] : node.Tablets) {
            add(TStringBuilder() << "Tablets" << TTabletInfo::EVolatileStateName(state), tablets.size());
        }
        {
            TStringBuilder byType;
            for (const auto& [type, tablets] : node.TabletsRunningByType) {
                if (!tablets.empty()) {
                    byType << (byType.empty() ? "" : ", ") << GetTabletTypeShortName(type) << "=" << tablets.size();
                }
            }
            add("TabletsRunningByType", byType);
        }
        add("LockedTablets", node.LockedTablets.size());
        add("FrozenTablets", node.FrozenTablets.size());
        add("HighImpactTablets", node.HighImpactTablets.size());
        add("Overloaded", node.IsOverloaded());
        add("NodeUsage", Sprintf("%.3f", node.GetNodeUsage()));
        add("NodeTotalUsage", Sprintf("%.3f", node.NodeTotalUsage));
        add("ResourceValues", GetResourceValuesText(node.ResourceValues));
        add("ResourceTotalValues", GetResourceValuesText(node.ResourceTotalValues));
        add("ResourceMaximumValues", GetResourceValuesText(node.ResourceMaximumValues));
        add("NamedResourceValues", node.NamedResourceValues.ToString());
        {
            TStringBuilder maximum;
            for (const auto& [name, value] : TMap<TString, ui64>(node.NamedResourceMaximum.begin(), node.NamedResourceMaximum.end())) {
                maximum << (maximum.empty() ? "" : ", ") << name << "=" << value;
            }
            add("NamedResourceMaximum", maximum);
        }
        add("MaxTabletsScheduled", node.GetMaxTabletsScheduled());
        {
            TStringBuilder availability;
            for (const auto& [type, avail] : node.TabletAvailability) {
                availability << (availability.empty() ? "" : ", ") << GetTabletTypeShortName(type) << "=";
                if (avail.EffectiveMaxCount == TNodeInfo::MAX_TABLET_COUNT_DEFAULT_VALUE) {
                    availability << "default";
                } else {
                    availability << avail.EffectiveMaxCount;
                }
                if (avail.FromLocal.GetMaxCount() != avail.EffectiveMaxCount) {
                    availability << " (local=" << avail.FromLocal.GetMaxCount() << ")";
                }
            }
            add("TabletAvailability", availability);
        }
        {
            TStringBuilder restrictions;
            for (const auto& [type, maxCount] : node.TabletAvailabilityRestrictions) {
                restrictions << (restrictions.empty() ? "" : ", ") << GetTabletTypeShortName(type) << "=";
                if (maxCount == TNodeInfo::MAX_TABLET_COUNT_DEFAULT_VALUE) {
                    restrictions << "allowed";
                } else {
                    restrictions << maxCount;
                }
            }
            add("TabletAvailabilityRestrictions", restrictions);
        }
        return info;
    }

    bool Execute(TTransactionContext&, const TActorContext& ctx) override {
        const TNodeInfo* node = Self->FindNode(NodeId);
        if (Json) {
            NJson::TJsonValue json;
            if (node == nullptr) {
                json["error"] = TStringBuilder() << "Node " << NodeId << " not found";
            } else {
                NJson::TJsonValue& jsonInfo = json["Node"];
                for (const auto& [name, value] : CollectInfo(*node)) {
                    jsonInfo[name] = value;
                }
                NJson::TJsonValue& jsonTablets = json["Tablets"];
                jsonTablets.SetType(NJson::JSON_MAP);
                for (const auto& [type, tablets] : node->TabletsRunningByType) {
                    if (tablets.empty()) {
                        continue;
                    }
                    NJson::TJsonValue& jsonType = jsonTablets[TTabletTypes::TypeToStr(type)];
                    jsonType["Count"] = tablets.size();
                    NJson::TJsonValue& ids = jsonType["Tablets"];
                    ids.SetType(NJson::JSON_ARRAY);
                    size_t listed = 0;
                    for (const TTabletInfo* tablet : tablets) {
                        if (listed++ == MaxTablets) {
                            break;
                        }
                        NJson::TJsonValue& jsonTablet = ids.AppendValue(NJson::TJsonValue());
                        jsonTablet["TabletId"] = tablet->GetFullTabletId().first;
                        jsonTablet["TabletIdString"] = ToString(tablet->GetFullTabletId().first);
                        jsonTablet["FollowerId"] = tablet->GetFullTabletId().second;
                        jsonTablet["State"] = TTabletInfo::EVolatileStateName(tablet->GetVolatileState());
                    }
                }
                NJson::TJsonValue& events = json["Events"];
                events.SetType(NJson::JSON_ARRAY);
                node->EventHistory.ForEachNewestFirst([&events](const THiveEvent& event) {
                    events.AppendValue(EventToJson(event));
                });
            }
            TStringStream out;
            NJson::WriteJson(&out, &json);
            if (node == nullptr) {
                ctx.Send(Source, MakeRawHttpEvent(THttpStatus::NOT_FOUND, out.Str()));
            } else {
                ctx.Send(Source, new NMon::TEvRemoteJsonInfoRes(out.Str()));
            }
            return true;
        }
        TStringStream out;
        out << "<head>";
        out << "<style>";
        out << "table.simple-table2 th { text-align: left; }";
        out << "table.simple-table2 td { text-align: left; white-space: nowrap; }";
        out << "table.simple-table2 td:last-child { white-space: normal; }";
        out << "</style>";
        out << "</head>";
        out << "<body>";
        if (node == nullptr) {
            out << "<p>Node " << NodeId << " is not known to this Hive.</p>";
            out << GetHivePagesLine(Self->TabletID(), Event.Get());
        } else {
            out << "<h3>Node " << NodeId << " " << EncodeHtmlPcdata(node->Name) << "</h3>";
            out << GetNodeMonitoringScript();
            out << "<p id='node-pages'>Node pages: <a href='/node/" << NodeId << "/'>Monitoring</a>"
                << " | <a href='/node/" << NodeId << "/tablets'>Tablets</a>"
                << " | <a href='/node/" << NodeId << "/actors/nodewarden'>Node warden</a>"
                << " | <a href='/node/" << NodeId << "/counters'>Counters</a>";
            out << "</p>";
            out << R"___(<script>
document.querySelectorAll('#node-pages a').forEach(function(link) {
    link.setAttribute('href', nodeMonitoringUrl(link.getAttribute('href')));
});
</script>)___";
            const TString tabletsParam = GetParams(Event.Get()).Has("tablets") ? "&tablets=" + ToString(MaxTablets) : TString();
            out << GetHivePagesLine(Self->TabletID(), Event.Get(), TStringBuilder()
                << "<a href='?TabletID=" << Self->TabletID() << "&page=Events&kind=node'>All recent node events</a>"
                << " | <a href='?TabletID=" << Self->TabletID() << "&page=NodeInfo&node=" << NodeId
                << "&format=json" << tabletsParam << "'>JSON</a>");
            out << "<table class='table simple-table2'>";
            out << "<tbody>";
            for (const auto& [name, value] : CollectInfo(*node)) {
                out << "<tr><th>" << name << "</th><td>" << EncodeHtmlPcdata(value) << "</td></tr>";
            }
            out << "</tbody>";
            out << "</table>";
            out << "<h4>Tablets</h4>";
            out << "<p>Starting and running tablets of this node by type (TabletsRunningByType above), at most " << MaxTablets << " per type are listed in no particular order (use &tablets=N to change).</p>";
            out << "<table class='table simple-table2'>";
            out << "<thead><tr><th>Type</th><th>Count</th><th>Tablets</th></tr></thead>";
            out << "<tbody>";
            for (const auto& [type, tablets] : node->TabletsRunningByType) {
                if (tablets.empty()) {
                    continue;
                }
                out << "<tr><td>" << TTabletTypes::TypeToStr(type) << "</td><td>" << tablets.size() << "</td><td style='white-space: normal'>";
                size_t listed = 0;
                for (const TTabletInfo* tablet : tablets) {
                    if (listed == MaxTablets) {
                        out << ", ... " << (tablets.size() - MaxTablets) << " more";
                        break;
                    }
                    out << (listed++ ? ", " : "") << GetTabletInfoLink(Self->TabletID(), tablet->GetFullTabletId())
                        << " (" << TTabletInfo::EVolatileStateName(tablet->GetVolatileState()) << ")";
                }
                out << "</td></tr>";
            }
            out << "</tbody>";
            out << "</table>";
            out << "<h4>Events</h4>";
            out << "<p>Last " << Self->GetNodeEventHistorySize() << " events of this node, newest first, kept in memory since Hive start.</p>";
            out << "<table class='table simple-table2'>";
            out << "<thead>";
            out << "<tr><th>Timestamp</th><th>Event</th><th>Reason</th><th>Details</th></tr>";
            out << "</thead>";
            out << "<tbody>";
            node->EventHistory.ForEachNewestFirst([&out](const THiveEvent& event) {
                out << "<tr>";
                RenderEventCells(out, event);
                out << "</tr>";
            });
            out << "</tbody>";
            out << "</table>";
        }
        out << "</body>";
        if (node == nullptr) {
            ctx.Send(Source, MakeRawHttpEvent(THttpStatus::NOT_FOUND, out.Str(), "text/html"));
        } else {
            ctx.Send(Source, new NMon::TEvRemoteHttpInfoRes(out.Str()));
        }
        return true;
    }

    void Complete(const TActorContext&) override {}
};

class TTxMonEvent_ManualOps : public TTransactionBase<THive> {
public:
    const TActorId Source;
    THolder<NMon::TEvRemoteHttpInfo> Event;

    TTxMonEvent_ManualOps(const TActorId& source, NMon::TEvRemoteHttpInfo::TPtr& ev, TSelf* hive)
        : TBase(hive)
        , Source(source)
        , Event(ev->Release())
    {
    }

    bool Execute(TTransactionContext&, const TActorContext& ctx) override {
        TStringStream out;
        out << "<div>";
        out << GetHivePagesLine(Self->TabletID(), Event.Get());
        out << "<form id='dynamicForm' method='POST' onsubmit='event.preventDefault(); prepareAndSubmit();'>";
        out << R"(
            <div class="form-group">
                <label for='page' style='display:block'>Operation type</label>
                <select id='page' name='page' onchange='toggleCustomInput()'>
                    <option>SetDown</option>
                    <option>SetFreeze</option>
                    <option>ReassignTablet</option>
                    <option>MoveData</option>
                    <option>InitMigration</option>
                    <option>MoveTablet</option>
                    <option>StopTablet</option>
                    <option>ResumeTablet</option>
        )";
        if (Self->GetEnableDestroyOperations()) {
            out << R"(
                    <option>ResetTablet</option>
                    <option>DeleteTablet</option>
            )";
        }
        out << R"(
                    <option>UpdateResources</option>
                    <option>StorageRebalance</option>
                    <option>TabletAvailability</option>
                    <option>SetDomain</option>
                    <option value="other">Other...</option>
                </select>
                <input type="text" id="custom_page" name="custom_page"
                       style='display:none'>
                <p>Flags for these commands accept 0, 1, false or true. SetDown requires a custom down parameter;
                    SetFreeze requires freeze. MoveData defaults to dryRun=0 and wait=0 when omitted.
                    StopDomain defaults to stop=1 when omitted.</p>
                <p id="migrationHelp" style="display:none">InitMigration sends JSON. To filter the migration,
                    add a custom parameter named MigrationFilter with a JSON object as its value.
                    Supported fields: FilterDomain (SchemeShard and PathId), NewOwnerID,
                    MaxTabletsToSeize and WaitForTabletsToRise. Leave it empty for an unfiltered request.</p>
            </div>
        )";

        for (auto& param : {"node", "tablet", "wait"}) {
            out << "<div class='form-group'>";
            out << "<label style='display:block' for='" << param << "'>" << param << "</label>";
            out << "<input type='text' id='" << param << "' name='" << param << "'>";
            out << "</div>";
        }

        out << R"(
            <div class="form-group">
                <label>Custom params</label>
                <p>Use Operation type (or Other...) to choose the command. Custom parameter names must be unique
                    and cannot replace page, TabletID or a filled field above. Leave an optional field blank
                    to supply it as a custom parameter.</p>
                <div id="keyValuePairs">
                    <div class="key-value-pair">
                        <input type="text" name="key[]" placeholder="key">
                        <input type="text" name="value[]" placeholder="value">
                        <button type='button' aria-label='Remove custom parameter' class='glyphicon glyphicon-remove-sign' onclick='removeKeyValuePair(this)' style='border:none'></button>
                    </div>
                </div>
                <button type='button' aria-label='Add custom parameter' class='glyphicon glyphicon-plus' onclick='addKeyValuePair()' style='border:none'></button>
            </div>
        )";

        out << "<button id='sendRequest' type='submit' class='btn btn-info'>Send request</button>";

        out << "</form></div>";

        out << "<script>";
        out << "var hiveId = '" << Self->TabletID() << "';";

        out << R"(
                var manualRequestInFlight = false;

                function setManualRequestInFlight(inFlight) {
                    manualRequestInFlight = inFlight;
                    document.getElementById('sendRequest').disabled = inFlight;
                }

                function toggleCustomInput() {
                    const pageSelect = document.getElementById('page');
                    const customInput = document.getElementById('custom_page');
                    document.getElementById('migrationHelp').style.display = pageSelect.value === 'InitMigration' ? 'block' : 'none';

                    if (pageSelect.value === 'other') {
                        customInput.style.display = 'block';
                        customInput.focus();
                    } else {
                        customInput.style.display = 'none';
                        customInput.value = '';
                    }
                }

                function addKeyValuePair() {
                    const container = document.getElementById('keyValuePairs');
                    const newPair = document.createElement('div');
                    newPair.className = 'key-value-pair';
                    newPair.innerHTML = `
                        <input type="text" name="key[]" placeholder="key">
                        <input type="text" name="value[]" placeholder="value">
                        <button type='button' aria-label='Remove custom parameter' class='glyphicon glyphicon-remove-sign' style='border:none' onclick='removeKeyValuePair(this)'></button>
                    `;
                    container.appendChild(newPair);
                }

                function removeKeyValuePair(button) {
                    button.parentElement.remove();
                }

                function getManualResponseError(xhr) {
                    let response = xhr.responseJSON;
                    if (response === undefined && xhr.responseText) {
                        try {
                            response = JSON.parse(xhr.responseText);
                        } catch (error) {
                            const contentType = xhr.getResponseHeader('Content-Type') || '';
                            return /\bjson\b/i.test(contentType) ? 'Invalid JSON response' : '';
                        }
                    }
                    if (!response || typeof response !== 'object') {
                        return '';
                    }

                    if (response.error) {
                        return typeof response.error === 'string' ? response.error : 'Request failed: ' + xhr.responseText;
                    }
                    const status = String(response.status || '').toLowerCase();
                    if (response.success === false || ['error', 'failed', 'failure', 'not_started'].includes(status)) {
                        return 'Request failed: ' + xhr.responseText;
                    }
                    return '';
                }

                function prepareAndSubmit() {
                    const form = document.getElementById('dynamicForm');
                    const formData = new FormData(form);
                    const data = Object.create(null);
                    data['TabletID'] = hiveId;

                    for (let [key, value] of formData.entries()) {
                        if (key === 'key[]' || key === 'value[]' || key === 'custom_page') {
                            continue;
                        }

                        if (key === 'page' && value === 'other') {
                            const customValue = document.getElementById('custom_page').value;
                            if (customValue.trim()) {
                                data[key] = customValue;
                            } else {
                                data[key] = value;
                            }
                        } else if (value !== '') {
                            data[key] = value;
                        }
                    }
                    const keys = formData.getAll('key[]');
                    const values = formData.getAll('value[]');
                    const usedKeys = new Set([...Object.keys(data), 'page', 'TabletID', 'custom_page']);

                    for (let i = 0; i < keys.length; i++) {
                        const key = keys[i];
                        if (usedKeys.has(key)) {
                            alert('Duplicate or reserved parameter: ' + key + '. Use the operation or field above, or remove the duplicate custom parameter.');
                            return;
                        }
                        if (data.page === 'InitMigration' && values[i] !== '' && !['MigrationFilter', 'wait'].includes(key)) {
                            alert('Unsupported InitMigration parameter: ' + (key || '(empty key)') + '. Use MigrationFilter for the filter.');
                            return;
                        }
                        if (key.trim()) {
                            usedKeys.add(key);
                            data[key] = values[i];
                        }
                    }
                    sendPostRequest(data);
                }

                function sendPostRequest(data) {
                    if (manualRequestInFlight) {
                        return;
                    }

                    const options = {
                        url: ('?TabletID=' + hiveId),
                        method: 'POST',
                        data: data,
                        dataType: 'text',
                        success: function(d, textStatus, xhr) {
                            alert(getManualResponseError(xhr) || xhr.responseText);
                        },
                        error: function(xhr) {
                            alert(getManualResponseError(xhr) || 'Request failed (HTTP ' + xhr.status + ')');
                        },
                        complete: function() {
                            setManualRequestInFlight(false);
                        }
                    };
                    if (data.page === 'InitMigration') {
                        for (const [key, value] of Object.entries(data)) {
                            if (!['TabletID', 'page', 'wait', 'MigrationFilter'].includes(key) && value !== '') {
                                alert('Unsupported InitMigration parameter: ' + key + '. Use MigrationFilter for the filter.');
                                return;
                            }
                        }
                        const query = {TabletID: hiveId, page: data.page};
                        if (Object.hasOwn(data, 'wait')) {
                            query.wait = data.wait;
                        }
                        options.url = '?' + $.param(query);
                        options.contentType = 'application/json';
                        options.data = '{}';
                        if (data.MigrationFilter) {
                            try {
                                const filter = JSON.parse(data.MigrationFilter);
                                if (!filter || typeof filter !== 'object' || Array.isArray(filter)) {
                                    throw new Error('Expected object');
                                }
                            } catch (error) {
                                alert('MigrationFilter must be a JSON object');
                                return;
                            }
                            // Send the original JSON to preserve 64-bit tablet IDs.
                            options.data = '{"MigrationFilter":' + data.MigrationFilter + '}';
                        }
                    }
                    setManualRequestInFlight(true);
                    try {
                        $.ajax(options);
                    } catch (error) {
                        setManualRequestInFlight(false);
                        throw error;
                    }
                }
            </script>
        )";

        ctx.Send(Source, new NMon::TEvRemoteHttpInfoRes(out.Str()));
        return true;
    }

    void Complete(const TActorContext&) override {}
};

TMaybe<TMonDestroyTarget> ValidateMonDestroyRequest(HTTP_METHOD method, bool enabled,
        const TCgiParameters& params, TString& error)
{
    if (method != HTTP_METHOD_POST) {
        error = "Must use POST request";
        return Nothing();
    }
    if (!enabled) {
        error = "destroy operations are disabled";
        return Nothing();
    }
    for (const auto* name : {"page", "tablet", "owner", "owner_idx", "key"}) {
        if (params.count(name) > 1) {
            error = "duplicate operation parameters";
            return Nothing();
        }
    }

    const bool reset = params.Get("page") == "ResetTablet";
    const bool byTablet = !params.Get("tablet").empty();
    const bool byOwner = !params.Get("owner").empty() || !params.Get("owner_idx").empty();
    TMonDestroyTarget target;
    const bool knownOperation = reset || params.Get("page") == "DeleteTablet";
    const bool invalidTarget = byTablet == byOwner || (reset && !byTablet);
    if (!knownOperation || invalidTarget) {
        error = "specify tablet or (owner, owner_idx); ResetTablet requires tablet";
        return Nothing();
    }
    if (byTablet) {
        if (!ParseMonUnsigned(params, "tablet", target.TabletId) || !target.TabletId) {
            error = "invalid tablet parameter";
            return Nothing();
        }
    } else if (params.Get("owner").empty() || params.Get("owner_idx").empty()
            || !ParseMonUnsigned(params, "owner", target.Owner)
            || !ParseMonUnsigned(params, "owner_idx", target.OwnerIdx))
    {
        error = "invalid owner or owner_idx parameter";
        return Nothing();
    }

    TStringBuilder keyData;
    keyData << params.Get("tablet") << params.Get("owner") << params.Get("owner_idx");
    if (MD5::Data(keyData) != params.Get("key")) {
        error = "key parameter is incorrect";
        return Nothing();
    }
    return target;
}

void THive::CreateEvMonitoring(NMon::TEvRemoteHttpInfo::TPtr& ev, const TActorContext& ctx) {
    if (!ReadyForConnections) {
        return Execute(new TTxMonEvent_NotReady(ev->Sender, this), ctx);
    }
    NMon::TEvRemoteHttpInfo* httpInfo = ev->Get();
    TCgiParameters cgi = GetParams(httpInfo);
    TString page = cgi.Has("page") ? cgi.Get("page") : "";
    if (page == "MemStateTablets")
        return Execute(new TTxMonEvent_MemStateTablets(ev->Sender, ev, this), ctx);
    if (page == "MemStateNodes")
        return Execute(new TTxMonEvent_MemStateNodes(ev->Sender, ev, this), ctx);
    if (page == "MemStateDomains")
        return Execute(new TTxMonEvent_MemStateDomains(ev->Sender, ev, this), ctx);
    if (page == "DbState")
        return Execute(new TTxMonEvent_DbState(ev->Sender, ev, this), ctx);
    if (page == "SetDown") {
        TNodeId nodeId = FromStringWithDefault<TNodeId>(cgi.Get("node"), 0);
        bool down = false;
        if (!ParseMonBool(cgi, "down", down, true)) {
            ctx.Send(ev->Sender, MakeRawHttpEvent(THttpStatus::BAD_REQUEST, R"({"error":"down is required and must be 0, 1, false or true"})"));
            return;
        }
        return Execute(new TTxMonEvent_SetDown(ev->Sender, nodeId, down, this, ev), ctx);
    }
    if (page == "SetFreeze") {
        TNodeId nodeId = FromStringWithDefault<TNodeId>(cgi.Get("node"), 0);
        bool freeze = false;
        if (!ParseMonBool(cgi, "freeze", freeze, true)) {
            ctx.Send(ev->Sender, MakeRawHttpEvent(THttpStatus::BAD_REQUEST, R"({"error":"freeze is required and must be 0, 1, false or true"})"));
            return;
        }
        return Execute(new TTxMonEvent_SetFreeze(ev->Sender, nodeId, freeze, this, ev), ctx);
    }
    if (page == "KickNode") {
        TNodeId nodeId = FromStringWithDefault<TNodeId>(cgi.Get("node"), 0);
        return Execute(new TTxMonEvent_KickNode(ev->Sender, nodeId, this, ev), ctx);
    }
    if (page == "DrainNode") {
        return Execute(new TTxMonEvent_DrainNode(ev->Sender, ev, this), ctx);
    }
    if (page == "Rebalance") {
        return Execute(new TTxMonEvent_Rebalance(ev->Sender, ev, this), ctx);
    }
    if (page == "RebalanceFromScratch") {
        return Execute(new TTxMonEvent_RebalanceFromScratch(ev->Sender, ev, this), ctx);
    }
    if (page == "LandingData") {
        return Execute(new TTxMonEvent_LandingData(ev->Sender, ev, this), ctx);
    }
    if (page == "ReassignTablet") {
        return Execute(new TTxMonEvent_ReassignTablet(ev->Sender, ev, this, GetParams(ev->Get())), ctx);
    }
    if (page == "MoveData") {
        return Execute(new TTxMonEvent_MoveData(ev->Sender, ev, this), ctx);
    }
    if (page == "InitMigration") {
        return Execute(new TTxMonEvent_InitMigration(ev->Sender, ev, this), ctx);
    }
    if (page == "QueryMigration") {
        return Execute(new TTxMonEvent_QueryMigration(ev->Sender, ev, this), ctx);
    }
    if (page == "MoveTablet") {
        return Execute(new TTxMonEvent_MoveTablet(ev->Sender, ev, this), ctx);
    }
    if (page == "StopTablet") {
        return Execute(new TTxMonEvent_StopTablet(ev->Sender, ev, this), ctx);
    }
    if (page == "StopDomain") {
        return Execute(new TTxMonEvent_StopDomain(ev->Sender, ev, this), ctx);
    }
    if (page == "ResumeTablet") {
        return Execute(new TTxMonEvent_ResumeTablet(ev->Sender, ev, this), ctx);
    }
    if (page == "FindTablet") {
        return Execute(new TTxMonEvent_FindTablet(ev->Sender, ev, this), ctx);
    }
    if (page == "TabletInfo") {
        return Execute(new TTxMonEvent_TabletInfo(ev->Sender, ev, this), ctx);
    }
    if (page == "ObjectStats") {
        return Execute(new TTxMonEvent_ObjectStats(ev->Sender, this), ctx);
    }
    if (page == "ResetTablet" || page == "DeleteTablet") {
        TString error;
        const auto target = ValidateMonDestroyRequest(httpInfo->GetMethod(), GetEnableDestroyOperations(), cgi, error);
        if (!target) {
            ctx.Send(ev->Sender, MakeRawHttpEvent(THttpStatus::BAD_REQUEST,
                TStringBuilder() << "{\"error\":\"" << error << "\"}"));
            return;
        }
        if (page == "ResetTablet") {
            return Execute(new TTxMonEvent_ResetTablet(ev->Sender, target->TabletId, GetMonUser(httpInfo), this), ctx);
        }

        NJson::TJsonValue operation;
        operation["Command"] = "DeleteTablet";
        operation["Phase"] = "Requested";
        if (!target->TabletId) {
            const auto it = OwnerToTablet.find({target->Owner, target->OwnerIdx});
            if (it == OwnerToTablet.end()) {
                ctx.Send(ev->Sender, MakeRawHttpEvent(THttpStatus::BAD_REQUEST, R"({"error":"Tablet not found"})"));
                return;
            }
            operation["Owner"] = target->Owner;
            operation["OwnerIdx"] = target->OwnerIdx;
            operation["Tablet"] = it->second;
            YDB_LOG_INFO("Hive UI: tablet delete requested",
                {"logPrefix", GetLogPrefix()},
                {"user", GetMonUserForLog(httpInfo)},
                {"owner", target->Owner},
                {"ownerIdx", target->OwnerIdx});
            Execute(new TTxMonEvent_ActorRequest(ev, this,
                new TDeleteTabletActor(ev->Sender, target->Owner, target->OwnerIdx, this), std::move(operation)), ctx);
        } else {
            if (!FindTablet(target->TabletId)) {
                ctx.Send(ev->Sender, MakeRawHttpEvent(THttpStatus::BAD_REQUEST, R"({"error":"Tablet not found"})"));
                return;
            }
            operation["Tablet"] = target->TabletId;
            YDB_LOG_INFO("Hive UI: tablet delete requested",
                {"logPrefix", GetLogPrefix()},
                {"user", GetMonUserForLog(httpInfo)},
                {"tabletId", target->TabletId});
            Execute(new TTxMonEvent_ActorRequest(ev, this,
                new TDeleteTabletActor(ev->Sender, target->TabletId, this), std::move(operation)), ctx);
        }
        return;
    }
    if (page == "Resources") {
        return Execute(new TTxMonEvent_Resources(ev->Sender, ev, this), ctx);
    }
    if (page == "Settings") {
        return Execute(new TTxMonEvent_Settings(ev->Sender, ev, this), ctx);
    }
    if (page == "Groups") {
        return Execute(new TTxMonEvent_Groups(ev->Sender, ev, this), ctx);
    }
    if (page == "ShrinkPool") {
        return Execute(new TTxMonEvent_ShrinkPool(ev->Sender, ev, this), ctx);
    }
    if (page == "UpdateResources") {
        TTabletId tabletId = FromStringWithDefault<TTabletId>(cgi.Get("tablet"), 0);
        TTabletInfo* tablet = FindTablet(tabletId);
        if (tablet != nullptr) {
            ui64 cpu = 0;
            ui64 kv = 0;
            ui64 memory = 0;
            ui64 network = 0;
            if (!ParseMonUnsigned(cgi, "cpu", cpu) || !ParseMonUnsigned(cgi, "kv", kv)
                || !ParseMonUnsigned(cgi, "memory", memory) || !ParseMonUnsigned(cgi, "network", network))
            {
                ctx.Send(ev->Sender, MakeRawHttpEvent(THttpStatus::BAD_REQUEST,
                    R"({"error":"cpu, kv, memory and network must be unsigned 64-bit integers"})"));
                return;
            }

            NKikimrHive::TTabletMetrics metrics;
            metrics.SetTabletID(tabletId);
            if (cgi.contains("cpu")) {
                metrics.MutableResourceUsage()->SetCPU(cpu);
            }
            if (cgi.contains("kv")) {
                metrics.MutableResourceUsage()->SetMemory(kv);
            }
            if (cgi.contains("memory")) {
                metrics.MutableResourceUsage()->SetMemory(memory);
            }
            if (cgi.contains("network")) {
                metrics.MutableResourceUsage()->SetNetwork(network);
            }
            YDB_LOG_INFO("Hive UI: tablet resource usage update requested",
                {"logPrefix", GetLogPrefix()},
                {"user", GetMonUserForLog(httpInfo)},
                {"metrics", metrics.ShortDebugString()});
            Execute(new TTxMonEvent_UpdateResources(ev, this, metrics), ctx);
            return;
        }
        ctx.Send(ev->Sender, MakeRawHttpEvent(THttpStatus::NOT_FOUND, R"({"error":"Tablet not found"})"));
        return;
    }
    if (page == "Storage") {
        return Execute(new TTxMonEvent_Storage(ev->Sender, ev, this), ctx);
    }
    if (page == "StorageRebalance") {
        return Execute(new TTxMonEvent_StorageRebalance(ev->Sender, ev, this), ctx);
    }
    if (page == "Subactors") {
        return Execute(new TTxMonEvent_Subactors(ev->Sender, ev, this), ctx);
    }
    if (page == "TabletAvailability") {
        return Execute(new TTxMonEvent_TabletAvailability(ev->Sender, ev, this), ctx);
    }
    if (page == "OperationsLog") {
        return Execute(new TTxMonEvent_OperationsLog(ev->Sender, ev, this), ctx);
    }
    if (page == "SetDomain") {
        return Execute(new TTxMonEvent_SetDomain(ev->Sender, ev, this), ctx);
    }
    if (page == "ManualOperations") {
        return Execute(new TTxMonEvent_ManualOps(ev->Sender, ev, this), ctx);
    }
    if (page == "Events") {
        return Execute(new TTxMonEvent_Events(ev->Sender, ev, this), ctx);
    }
    if (page == "NodeInfo") {
        return Execute(new TTxMonEvent_NodeInfo(ev->Sender, ev, this), ctx);
    }
    if (!page.empty()) {
        ctx.Send(ev->Sender, MakeRawHttpEvent(THttpStatus::BAD_REQUEST, R"({"error":"Unknown Hive page or operation"})"));
        return;
    }
    return Execute(new TTxMonEvent_Landing(ev->Sender, ev, this), ctx);
}

} // NHive
} // NKikimr
