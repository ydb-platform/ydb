#include "impl.h"
#include "cluster_balancing.h"

#include <ydb/core/blobstorage/pdisk/blobstorage_pdisk_util_space_color.h>
#include <ydb/core/util/format.h>

#include <library/cpp/json/json_writer.h>
#include <google/protobuf/util/json_util.h>
#include <ydb/core/base/mon_auth.h>

#include <util/generic/iterator_range.h>

#include <algorithm>
#include <iterator>

#define YDB_LOG_THIS_FILE_COMPONENT BS_CONTROLLER


namespace NKikimr {
namespace NBsController {

static const char *DataSizeSuffix[] = {"B", "KiB", "MiB", "GiB", nullptr};

static void RenderBytesCell(IOutputStream& out, ui64 bytes) {
    HTML(out) {
        TABLED_ATTRS({{"data-text", ToString(bytes)}}) {
            FormatHumanReadable(out, bytes, 1024, 2, DataSizeSuffix);
        }
    }
}

using ESpaceColor = NKikimrBlobStorage::TPDiskSpaceColor::E;

static void RenderSpaceColor(IOutputStream& out, std::optional<ESpaceColor> color) {
    if (!color) {
        out << "-";
        return;
    }
    const char *htmlColor = "black";
    switch (*color) {
        case NKikimrBlobStorage::TPDiskSpaceColor::GREEN:        htmlColor = "green";        break;
        case NKikimrBlobStorage::TPDiskSpaceColor::CYAN:         htmlColor = "darkcyan";     break;
        case NKikimrBlobStorage::TPDiskSpaceColor::LIGHT_YELLOW: htmlColor = "goldenrod";    break;
        case NKikimrBlobStorage::TPDiskSpaceColor::YELLOW:       htmlColor = "darkgoldenrod"; break;
        case NKikimrBlobStorage::TPDiskSpaceColor::LIGHT_ORANGE:
        case NKikimrBlobStorage::TPDiskSpaceColor::PRE_ORANGE:
        case NKikimrBlobStorage::TPDiskSpaceColor::ORANGE:       htmlColor = "darkorange";   break;
        case NKikimrBlobStorage::TPDiskSpaceColor::RED:          htmlColor = "red";          break;
        case NKikimrBlobStorage::TPDiskSpaceColor::BLACK:        htmlColor = "black";        break;
        default:                                                 break;
    }
    out << "<font color='" << htmlColor << "'>" << NKikimrBlobStorage::TPDiskSpaceColor::E_Name(*color) << "</font>";
}

template<typename T>
static TString PrintMaybe(const TMaybe<T>& m) {
    if (m) {
        return TStringBuilder() << *m;
    } else {
        return "&lt;<i>null</i>&gt;";
    }
}

struct TOperationLogEntry {
    using T = Schema::OperationLog;
    T::Index::Type Index;
    T::Timestamp::Type Timestamp;
    T::Request::Type Request;
    T::Response::Type Response;
    T::ExecutionTime::Type ExecutionTime;
};

class TBlobStorageController::TTxMonEvent_OperationLog : public TTransactionBase<TBlobStorageController> {
    const TActorId RespondTo;
    const TCgiParameters Params;

    TVector<TOperationLogEntry> Logs;
    ui64 NumRows = 0;

public:
    TTxMonEvent_OperationLog(const TActorId& sender, TCgiParameters params, TSelf *controller)
        : TBase(controller)
        , RespondTo(sender)
        , Params(std::move(params))
    {}

    TTxType GetTxType() const override { return NBlobStorageController::TXTYPE_MON_EVENT_OPERATION_LOG; }

    bool Execute(TTransactionContext& txc, const TActorContext&) override {
        ui64 count = FromStringWithDefault<ui64>(Params.Get("RowsCount"), 1000);
        ui64 offset = FromStringWithDefault<ui64>(Params.Get("RowsOffset"), Self->NextOperationLogIndex - 1);
        if (!count) {
            count = 1;
        }
        if (!LoadOperationLog(txc, count, offset)) {
            return false;
        }
        TStringStream str;
        RenderOperationLog(str, count, offset);
        TActivationContext::Send(new IEventHandle(RespondTo, Self->SelfId(), new NMon::TEvRemoteHttpInfoRes(str.Str())));
        return true;
    }

    void Complete(const TActorContext&) override
    {}

    bool LoadOperationLog(TTransactionContext& txc, ui64 count, ui64 offset) {
        NIceDb::TNiceDb db(txc.DB);
        using T = Schema::OperationLog;

        // obtain the very first record index
        ui64 firstRecordIndex = 0;
        {
            auto table = db.Table<T>().Select();
            if (!table.IsReady()) {
                return false;
            } else if (!table.EndOfSet()) {
                firstRecordIndex = table.GetValue<T::Index>();
                NumRows = Self->NextOperationLogIndex - firstRecordIndex;
            }
        }

        // scan the table
        auto table = db.Table<T>().Reverse().LessOrEqual(offset).Select();
        if (!table.IsReady()) {
            return false;
        }
        Logs.reserve(count);
        for (; !table.EndOfSet() && count; --count) {
            const auto& index = table.GetValue<Schema::OperationLog::Index>();
            const auto& timestamp = table.GetValue<Schema::OperationLog::Timestamp>();
            const auto& request = table.GetValue<Schema::OperationLog::Request>();
            const auto& response = table.GetValue<Schema::OperationLog::Response>();
            const auto& executionTime = table.GetValue<Schema::OperationLog::ExecutionTime>();
            Logs.emplace_back(TOperationLogEntry{index, timestamp, request, response, executionTime});
            if (!table.Next()) {
                return false;
            }
        }
        return true;
    }

    void RenderOperationLog(IOutputStream& out, const ui64 count, const ui64 offset) {
        Self->RenderHeader(out);

        HTML(out) {
            TAG(TH3) {
                out << "Operation Log";
            }
            TABLE_CLASS("table") {
                TABLEHEAD() {
                    TABLER() {
                        TABLEH() { out << "Index"; }
                        TABLEH() { out << "Timestamp"; }
                        TABLEH() { out << "Request"; }
                        TABLEH() { out << "Response"; }
                        TABLEH() { out << "Execution<br/>time"; }
                    }
                }
                TABLEBODY() {
                    for (size_t id = 0; id < Logs.size(); ++id) {
                        TABLER() {
                            const auto &entry = Logs[id];
                            NKikimrBlobStorage::TConfigRequest request;
                            NKikimrBlobStorage::TConfigResponse response;
                            Y_PROTOBUF_SUPPRESS_NODISCARD request.ParseFromString(entry.Request);
                            Y_PROTOBUF_SUPPRESS_NODISCARD response.ParseFromString(entry.Response);
                            TABLED() {
                                out << "<a href='?TabletID=" << Self->TabletID() << "&page=OperationLogEntry"
                                    "&RowIndex=" << entry.Index << "'>" << entry.Index << "</a>";
                            }
                            TABLED() { out << entry.Timestamp.ToRfc822String(); }
                            auto limitString = [] (const TString& str) {
                                const size_t STR_LIMIT = 4096;
                                if (str.size() > STR_LIMIT) {
                                    return TString(str, 0, STR_LIMIT) + "\n... truncated";
                                }
                                return str;
                            };
                            TABLED() {
                                out << "<input class='hide' id='request-" << id << "' type='checkbox'>"
                                   "<label for='request-" << id << "'>Show</label>"
                                   "<pre>" << limitString(RedactConfigRequest(std::move(request)).DebugString()) << "</pre>";
                            }
                            TABLED() {
                                out << "<input class='hide' id='response-" << id << "' type='checkbox'>"
                                   "<label for='response-" << id << "'>Show</label>"
                                   "<pre>" << limitString(response.DebugString()) << "</pre>";
                            }
                            TABLED() {
                                out << entry.ExecutionTime;
                            }
                        }
                    }
                }
            }
        }

        if (NumRows) {
            ui64 firstPageIndex = Self->NextOperationLogIndex - 1;
            ui64 lastPageIndex = firstPageIndex - (NumRows / count) * count;
            if (NumRows % count == 0) {
                lastPageIndex += count;
            }

            if (offset + count <= firstPageIndex) {
                out << "<a href='?TabletID=" << Self->TabletID() << "&page=OperationLog&RowsCount=" << count << "&RowsOffset="
                    << (offset + count) << "' style='padding-right: 15px;'>Previous</a>";
            }
            if (offset >= lastPageIndex + count) {
                out << "<a href='?TabletID=" << Self->TabletID() << "&page=OperationLog&RowsCount=" << count << "&RowsOffset="
                    << (offset - count) << "' style='padding-right: 15px;'>Next</a>";
            }

            out << "<a href='?TabletID=" << Self->TabletID() << "&page=OperationLog&RowsCount=" << count << "&RowsOffset="
                << firstPageIndex << "' style='padding-right: 15px;'>First page</a>";

            out << "<a href='?TabletID=" << Self->TabletID() << "&page=OperationLog&RowsCount=" << count << "&RowsOffset="
                << lastPageIndex << "' style='padding-right: 15px;'>Last page</a>";
        }

        Self->RenderFooter(out);
    }
};

class TBlobStorageController::TTxMonEvent_OperationLogEntry : public TTransactionBase<TBlobStorageController> {
    const TActorId RespondTo;
    const TCgiParameters Params;

    TOperationLogEntry Entry;
    ui64 RowIndex = 0;
    bool HasEntry = false;

public:
    TTxMonEvent_OperationLogEntry(const TActorId& sender, TCgiParameters params, TSelf *controller)
        : TBase(controller)
        , RespondTo(sender)
        , Params(std::move(params))
    {}

    TTxType GetTxType() const override { return NBlobStorageController::TXTYPE_MON_EVENT_OPERATION_LOG_ENTRY; }

    bool Execute(TTransactionContext& txc, const TActorContext&) override {
        RowIndex = FromStringWithDefault<ui64>(Params.Get("RowIndex"), Self->NextOperationLogIndex - 1);
        if (!LoadOperationLogEntry(txc)) {
            return false;
        }
        TStringStream str;
        RenderOperationLogEntry(str);
        TActivationContext::Send(new IEventHandle(RespondTo, Self->SelfId(), new NMon::TEvRemoteHttpInfoRes(str.Str())));
        return true;
    }

    void Complete(const TActorContext&) override
    {}

private:
    bool LoadOperationLogEntry(TTransactionContext& txc) {
        NIceDb::TNiceDb db(txc.DB);
        using T = Schema::OperationLog;

        auto table = db.Table<T>().Key(RowIndex).Select();
        if (!table.IsReady()) {
            return false;
        }

        if (table.EndOfSet()) {
            HasEntry = false;
            return true;
        }

        const auto& index = table.GetValue<Schema::OperationLog::Index>();
        const auto& timestamp = table.GetValue<Schema::OperationLog::Timestamp>();
        const auto& request = table.GetValue<Schema::OperationLog::Request>();
        const auto& response = table.GetValue<Schema::OperationLog::Response>();
        const auto& executionTime = table.GetValue<Schema::OperationLog::ExecutionTime>();

        Entry = TOperationLogEntry{index, timestamp, request, response, executionTime};
        HasEntry = true;
        return true;
    }

    void RenderOperationLogEntry(IOutputStream& out) {
        Self->RenderHeader(out);

        HTML(out) {
            TAG(TH3) {
                out << "Operation Log ";
                if (HasEntry) {
                    out << "(entry " << RowIndex << ")";
                } else {
                    out << "(missing entry)";
                }
            }
            TABLE_CLASS("table") {
                TABLEHEAD() {
                    TABLER() {
                        TABLEH() { out << "Index"; }
                        TABLEH() { out << "Timestamp"; }
                        TABLEH() { out << "Request"; }
                        TABLEH() { out << "Response"; }
                        TABLEH() { out << "Execution<br/>time"; }
                    }
                }
                if (HasEntry) {
                    TABLEBODY() {
                        TABLER() {
                            NKikimrBlobStorage::TConfigRequest request;
                            NKikimrBlobStorage::TConfigResponse response;
                            Y_PROTOBUF_SUPPRESS_NODISCARD request.ParseFromString(Entry.Request);
                            Y_PROTOBUF_SUPPRESS_NODISCARD response.ParseFromString(Entry.Response);
                            TABLED() { out << Entry.Index; }
                            TABLED() { out << Entry.Timestamp.ToRfc822String(); }
                            TABLED() { out << "<pre>" << RedactConfigRequest(std::move(request)).DebugString() << "</pre>"; }
                            TABLED() { out << "<pre>" << response.DebugString() << "</pre>"; }
                            TABLED() { out << Entry.ExecutionTime; }
                        }
                    }
                }
            }
        }

        Self->RenderFooter(out);
    }
};

class TBlobStorageController::TTxMonEvent_HealthEvents
    : public TTransactionBase<TBlobStorageController>
{
    const TActorId RespondTo;
    const bool Json;
    const ui64 Offset = 0;
    const ui64 NumRows = 1000;

    TInstant Since;

    struct TReassignItem {
        TVDiskID VDiskId;
        TVSlotId From;
        TVSlotId To;
        TString FromFqdn, FromPath;
        TString ToFqdn, ToPath;
    };

    struct TEvent {
        TInstant Timestamp;
        TString Message;
        std::vector<TReassignItem> Reassign;
        NJson::TJsonValue Json;

        TEvent(TInstant timestamp, TString message, std::vector<TReassignItem> reassign = {})
            : Timestamp(timestamp)
            , Message(message)
            , Reassign(std::move(reassign))
        {}
    };
    std::deque<TEvent> Events;

    static NJson::TJsonValue ToJson(const TVDiskID& vdiskId) {
        NJson::TJsonValue j(NJson::JSON_MAP);
        j["GroupId"] = vdiskId.GroupID.GetRawId();
        j["GroupGeneration"] = vdiskId.GroupGeneration;
        j["FailRealmIdx"] = vdiskId.FailRealm;
        j["FailDomainIdx"] = vdiskId.FailDomain;
        j["VDiskIdx"] = vdiskId.VDisk;
        return j;
    }

    static NJson::TJsonValue ToJson(const TPDiskId& pdiskId) {
        NJson::TJsonValue j(NJson::JSON_MAP);
        j["NodeId"] = pdiskId.NodeId;
        j["PDiskId"] = pdiskId.PDiskId;
        return j;
    }

    static NJson::TJsonValue ToJson(const TVSlotId& vslotId) {
        auto j = ToJson(vslotId.ComprisingPDiskId());
        j["VSlotId"] = vslotId.VSlotId;
        return j;
    }

    template<typename T>
    static NJson::TJsonValue ToJson(const std::optional<T>& x) {
        return x ? ToJson(*x) : NJson::TJsonValue(NJson::JSON_NULL);
    }

    template<typename T>
    static NJson::TJsonValue ToJsonOrNullOnDefault(const T& x) {
        return x != T() ? NJson::TJsonValue(x) : NJson::TJsonValue(NJson::JSON_NULL);
    }

public:
    TTxMonEvent_HealthEvents(const TActorId& sender, const TCgiParameters& cgi, TSelf *controller)
        : TBase(controller)
        , RespondTo(sender)
        , Json(cgi.Has("fmt") && cgi.Get("fmt") == "json")
        , Offset(FromStringWithDefault<ui64>(cgi.Get("RowsOffset"), 0))
        , NumRows(Max<ui64>(1, FromStringWithDefault<ui64>(cgi.Get("RowsCount"), 1000)))
    {}

    TTxType GetTxType() const override { return NBlobStorageController::TXTYPE_MON_EVENT_HEALTH_EVENTS; }

    bool Execute(TTransactionContext& txc, const TActorContext&) override {
        const TInstant now = TActivationContext::Now();
        Since = now - TDuration::Days(14) - TDuration::FromValue(now.GetValue() % TDuration::Days(1).GetValue());
        Events.clear();

        NIceDb::TNiceDb db(txc.DB);
        using T = Schema::OperationLog;
        auto table = db.Table<T>().Reverse().Select();
        if (!table.IsReady()) {
            return false;
        }
        while (table.IsValid()) {
            const TInstant timestamp = table.GetValue<T::Timestamp>();
            if (timestamp < Since) {
                break;
            }

            NKikimrBlobStorage::TConfigRequest request;
            NKikimrBlobStorage::TConfigResponse response;
            if (!request.ParseFromString(table.GetValue<T::Request>())) {
                Events.emplace_front(timestamp, Sprintf("Failed to parse Request Index# %" PRIu64, table.GetValue<T::Index>()));
            } else if (!response.ParseFromString(table.GetValue<T::Response>())) {
                Events.emplace_front(timestamp, Sprintf("Failed to parse Response Index# %" PRIu64, table.GetValue<T::Index>()));
            } else {
                for (size_t k = 0; k < request.CommandSize() && k < response.StatusSize(); ++k) {
                    const auto& r = response.GetStatus(k);
                    if (!r.GetSuccess()) {
                        continue;
                    }
                    std::vector<TReassignItem> reassign;
                    for (const auto& item : r.GetReassignedItem()) {
                        TReassignItem r;
                        r.VDiskId = VDiskIDFromVDiskID(item.GetVDiskId());
                        r.From = item.GetFrom();
                        r.To = item.GetTo();
                        r.FromFqdn = item.GetFromFqdn();
                        r.FromPath = item.GetFromPath();
                        r.ToFqdn = item.GetToFqdn();
                        r.ToPath = item.GetToPath();
                        reassign.push_back(std::move(r));
                    }

                    const auto& q = request.GetCommand(k);
                    switch (q.GetCommandCase()) {
                        case NKikimrBlobStorage::TConfigRequest::TCommand::kEnableSelfHeal: {
                            const auto& cmd = q.GetEnableSelfHeal();
                            const char *message = cmd.GetEnable() ? "Self-Heal enabled" : "Self-Heal disabled";
                            Events.emplace_front(timestamp, message);
                            auto& j = Events.front().Json;
                            j["Event"] = message;
                            break;
                        }

                        case NKikimrBlobStorage::TConfigRequest::TCommand::kReassignGroupDisk: {
                            const auto& cmd = q.GetReassignGroupDisk();

                            const TVDiskID vdiskId(TGroupId::FromProto(&cmd, &NKikimrBlobStorage::TReassignGroupDisk::GetGroupId), cmd.GetGroupGeneration(),
                                cmd.GetFailRealmIdx(), cmd.GetFailDomainIdx(), cmd.GetVDiskIdx());

                            std::optional<TPDiskId> pdiskId;
                            if (cmd.HasTargetPDiskId()) {
                                const auto& x = cmd.GetTargetPDiskId();
                                pdiskId.emplace(x.GetNodeId(), x.GetPDiskId());
                            }

                            TStringStream msg;
                            msg << "VDisk reassign request"
                                << "<br/>VDiskId# " << vdiskId
                                << "<br/>GroupId# " << vdiskId.GroupID;

                            if (pdiskId) {
                                msg << "<br/>PDiskId# " << *pdiskId;
                            }

                            Events.emplace_front(timestamp, msg.Str(), std::move(reassign));
                            auto& j = Events.front().Json;
                            j["Event"] = "ReassignGroupDisk";
                            j["VDiskId"] = ToJson(vdiskId);
                            j["TargetPDiskId"] = ToJson(pdiskId);
                            break;
                        }

                        case NKikimrBlobStorage::TConfigRequest::TCommand::kSanitizeGroup: {
                            const auto& cmd = q.GetSanitizeGroup();

                            const ui32 groupId = cmd.GetGroupId();
                            TStringStream msg;
                            msg << "Group sanitizing request"
                                << "<br/>GroupId# " << groupId;

                            Events.emplace_front(timestamp, msg.Str(), std::move(reassign));
                            auto& j = Events.front().Json;
                            j["Event"] = "SanitizeGroup";
                            j["GroupId"] = ToString(groupId);
                            break;
                        }

                        case NKikimrBlobStorage::TConfigRequest::TCommand::kUpdateDriveStatus: {
                            const auto& cmd = q.GetUpdateDriveStatus();

                            const auto& key = cmd.GetHostKey();
                            TString fqdn = key.GetFqdn();
                            i32 icPort = key.GetIcPort();
                            ui32 nodeId = key.GetNodeId();
                            if (!fqdn) {
                                if (auto x = Self->HostRecords->GetHostId(nodeId)) {
                                    std::tie(fqdn, icPort) = *x;
                                }
                            }
                            if (!nodeId) {
                                if (auto x = Self->HostRecords->ResolveNodeId(std::make_tuple(fqdn, icPort))) {
                                    nodeId = *x;
                                }
                            }

                            TStringStream msg;
                            msg << "Update drive status"
                                << "<br/>FQDN# " << (fqdn ? fqdn : "unknown")
                                << "<br/>NodeId# " << (nodeId ? ToString(nodeId) : "unknown")
                                << "<br/>Path# " << cmd.GetPath();

                            if (const auto& pdiskId = cmd.GetPDiskId()) {
                                msg << "<br/>PDiskId# " << pdiskId;
                            }

                            msg << "<br/>to " << NKikimrBlobStorage::EDriveStatus_Name(cmd.GetStatus());
                            Events.emplace_front(timestamp, msg.Str(), std::move(reassign));
                            auto& j = Events.front().Json;
                            j["Event"] = "UpdateDriveStatus";
                            j["FQDN"] = ToJsonOrNullOnDefault(fqdn);
                            j["IcPort"] = ToJsonOrNullOnDefault(icPort);
                            j["NodeId"] = ToJsonOrNullOnDefault(nodeId);
                            j["Path"] = ToJsonOrNullOnDefault(cmd.GetPath());
                            j["PDiskId"] = ToJsonOrNullOnDefault(cmd.GetPDiskId());
                            j["Status"] = NKikimrBlobStorage::EDriveStatus_Name(cmd.GetStatus());
                            break;
                        }

                        default:
                            break;
                    }
                }
            }

            if (!table.Next()) {
                return false;
            }
        }

        return true;
    }

    void Complete(const TActorContext&) override {
        TActivationContext::Send(new IEventHandle(RespondTo, Self->SelfId(), Json
            ? static_cast<IEventBase*>(new NMon::TEvRemoteJsonInfoRes(GenerateJson()))
            : static_cast<IEventBase*>(new NMon::TEvRemoteHttpInfoRes(GenerateHtml()))));
    }

    TString GenerateHtml() {
        TStringStream s;
        Self->RenderHeader(s);

        HTML(s) {
            ui64 offset = Offset;

            TAG(TH3) {
                s << "Health events";
            }
            TAG(TH3) {
                s << "Health-related operations since " << Since.ToRfc822StringLocal();
            }
            TABLE_CLASS("table") {
                TABLEHEAD() {
                    TABLER() {
                        TABLEH() { s << "UTC ts"; }
                        TABLEH() { s << "Local ts"; }
                        TABLEH() { s << "Message"; }
                        TABLEH() { s << "Reassign"; }
                    }
                }
                TABLEBODY() {
                    auto it = Events.begin();
                    std::advance(it, Min<size_t>(offset, Events.size()));
                    for (ui64 i = 0; i < NumRows && it != Events.end(); ++i, ++offset, ++it) {
                        const TEvent& event = *it;
                        TABLER() {
                            TABLED() { s << event.Timestamp.ToStringUpToSeconds(); }
                            TABLED() { s << event.Timestamp.ToRfc822StringLocal(); }
                            TABLED() { s << event.Message; }
                            TABLED() {
                                for (const TReassignItem& item : event.Reassign) {
                                    s << "<p>VDiskId# " << item.VDiskId << " (" << item.VDiskId.GroupID << ")"
                                        << "<br/>From# " << item.From
                                        << " " << item.FromFqdn << ":" << item.FromPath
                                        << "<br/>To# " << item.To
                                        << " " << item.ToFqdn << ":" << item.ToPath
                                        << "</p>";
                                }
                            }
                        }
                    }
                }
            }

            bool first = true;
            auto renderPageLink = [&](const char *name, ui64 offset) {
                s << "<a href='?TabletID=" << Self->TabletID() << "&page=HealthEvents&RowsCount=" << NumRows
                    << "&RowsOffset=" << offset << "'" << (first ? "" : " style='padding-left: 15px;'")
                    << ">" << name << "</a>";
                first = false;
            };

            if (Offset) {
                renderPageLink("Previous", Offset < NumRows ? 0 : Offset - NumRows);
            }
            if (offset != Events.size()) {
                renderPageLink("Next", offset);
            }
            if (Offset) {
                renderPageLink("First page", 0);
            }
            const ui64 lastPageOffset = Events.size() - Events.size() % NumRows;
            if (Offset < lastPageOffset) {
                renderPageLink("Last page", lastPageOffset);
            }
        }

        Self->RenderFooter(s);
        return s.Str();
    }

    TString GenerateJson() {
        NJson::TJsonValue json, events(NJson::JSON_ARRAY);
        for (auto& event : Events) {
            auto& j = event.Json;
            j["Timestamp"] = event.Timestamp.ToString();
            if (!event.Reassign.empty()) {
                NJson::TJsonValue reassign(NJson::JSON_ARRAY);
                for (const TReassignItem& item : event.Reassign) {
                    NJson::TJsonValue x;
                    x["VDiskId"] = ToJson(item.VDiskId);
                    x["From"] = ToJson(item.From);
                    x["From"]["FQDN"] = ToJsonOrNullOnDefault(item.FromFqdn);
                    x["From"]["Path"] = ToJsonOrNullOnDefault(item.FromPath);
                    x["To"] = ToJson(item.To);
                    x["To"]["FQDN"] = ToJsonOrNullOnDefault(item.ToFqdn);
                    x["To"]["Path"] = ToJsonOrNullOnDefault(item.ToPath);
                    reassign.AppendValue(std::move(x));
                }
                j["Reassign"] = std::move(reassign);
            }
            events.AppendValue(std::move(j));
        }
        json["Events"] = std::move(events);
        TStringStream s;
        NJson::WriteJson(&s, &json);
        return s.Str();
    }
};

class TBlobStorageController::TTxMonEvent_SetDown : public TTransactionBase<TBlobStorageController> {
public:
    const TActorId Source;
    const TGroupId GroupId;
    const bool Down;
    const bool Persist;
    TString Response;

    TTxMonEvent_SetDown(const TActorId& source, TGroupId groupId, bool down, bool persist, TSelf* bsc)
        : TBase(bsc)
        , Source(source)
        , GroupId(groupId)
        , Down(down)
        , Persist(persist)
    {}

    TTxType GetTxType() const override { return NBlobStorageController::TXTYPE_MON_EVENT_SET_DOWN; }

    bool Execute(TTransactionContext& txc, const TActorContext&) override {
        TGroupInfo* group = Self->FindGroup(GroupId);
        if (group == nullptr) {
            Response = "{\"Error\":\"Group " + ToString(GroupId.GetRawId()) + " not found\"}";
            return true;
        }
        group->Down = Down;
        if (Persist) {
            NIceDb::TNiceDb db(txc.DB);
            typename TGroupId::Type groupId = GroupId.GetRawId();
            db.Table<Schema::Group>().Key(groupId).Update<Schema::Group::Down>(Down);
            group->PersistedDown = Down;
        }
        Response = "{\"GroupId\":" + ToString(GroupId.GetRawId()) + ',' + "\"Down\":" + (Down ? "true" : "false") + "}";
        return true;
    }

    void Complete(const TActorContext&) override {
        YDB_LOG_DEBUG("TBlobStorageController::TTxMonEvent_SetDown",
            {"marker", "BSCTXMO01"},
            {"groupId", GroupId.GetRawId()},
            {"down", Down},
            {"persist", Persist},
            {"response", Response});
        TActivationContext::Send(new IEventHandle(Source, Self->SelfId(), new NMon::TEvRemoteJsonInfoRes(Response)));
    }
};

class TBlobStorageController::TTxMonEvent_GetDown : public TTransactionBase<TBlobStorageController> {
public:
    const TActorId Source;
    const TGroupId GroupId;
    TString Response;

    TTxMonEvent_GetDown(const TActorId& source, TGroupId groupId, TSelf* bsc)
        : TBase(bsc)
        , Source(source)
        , GroupId(groupId)
    {}

    TTxType GetTxType() const override { return NBlobStorageController::TXTYPE_MON_EVENT_GET_DOWN; }

    bool Execute(TTransactionContext&, const TActorContext&) override {
        NJson::TJsonValue json;

        auto reportGroup = [](const TGroupInfo& group) {
            NJson::TJsonValue item;
            item["GroupId"] = group.ID.GetRawId();
            item["Down"] = group.Down;
            item["PersistedDown"] = group.PersistedDown;
            return item;
        };

        if (GroupId.GetRawId()) {
            if (TGroupInfo* group = Self->FindGroup(GroupId)) {
                json = reportGroup(*group);
            } else {
                json["Error"] = Sprintf("GroupId# %" PRIu32 " not found", GroupId.GetRawId());
            }
        } else {
            for (const auto& kv : Self->GroupMap) {
                json.AppendValue(reportGroup(*kv.second));
            }
        }

        TStringStream stream;
        NJson::WriteJson(&stream, &json);
        Response = stream.Str();

        return true;
    }

    void Complete(const TActorContext&) override {
        YDB_LOG_DEBUG("TBlobStorageController::TTxMonEvent_GetDown",
            {"marker", "BSCTXMO02"},
            {"groupId", GroupId.GetRawId()},
            {"response", Response});
        TActivationContext::Send(new IEventHandle(Source, Self->SelfId(), new NMon::TEvRemoteJsonInfoRes(Response)));
    }
};

class TDisableSelfHealActor : public TActorBootstrapped<TDisableSelfHealActor> {
    const TActorId MonProxy;
    const TString Url;

public:
    TDisableSelfHealActor(TActorId monProxy, TString url)
        : MonProxy(monProxy)
        , Url(std::move(url))
    {}

    void Bootstrap(const TActorId& parent) {
        auto ev = MakeHolder<TEvBlobStorage::TEvControllerConfigRequest>();
        ev->Record.MutableRequest()->AddCommand()->MutableEnableSelfHeal()->SetEnable(false);
        Send(parent, ev.Release());
        Become(&TThis::StateFunc);
    }

    void HandleResponse() {
        Send(MonProxy, new NMon::TEvRemoteBinaryInfoRes(TStringBuilder()
            << NMonitoring::HTTPOKHTML
            << "<html><head><meta http-equiv=\"refresh\" content=\"0; " << Url << "\"></head></html>"
        ));
        PassAway();
    }

    STRICT_STFUNC(StateFunc,
        cFunc(TEvBlobStorage::EvControllerConfigResponse, HandleResponse)
    )
};

void TBlobStorageController::ProcessPostQuery(const NActorsProto::TRemoteHttpInfo& query, TActorId sender) {
    THttpHeaders headers;
    for (const auto& header : query.GetHeaders()) {
        headers.AddHeader(header.GetName(), header.GetValue());
    }

    TCgiParameters params;
    for (const auto& param : query.GetQueryParams()) {
        params.emplace(param.GetKey(), param.GetValue());
    }
    for (const auto& param : query.GetPostParams()) {
        params.emplace(param.GetKey(), param.GetValue());
    }

    auto sendResponse = [&](TString message, TString contentType, TString content) {
        Send(sender, new NMon::TEvRemoteBinaryInfoRes(TStringBuilder() << "HTTP/1.1 " << message << "\r\n"
            "Content-Type: " << contentType << "\r\n"
            "\r\n" << content));
    };

    if (params.count("exec")) {
        auto request = std::make_unique<TEvBlobStorage::TEvControllerConfigRequest>();
        auto *record = request->Record.MutableRequest();

        TString contentType;
        if (const auto *header = headers.FindHeader("Content-Type")) {
            TStringBuf value = header->Value();
            contentType = value.NextTok(';');
        }
        bool success = false;
        if (contentType == "application/x-protobuf-text") {
            NProtoBuf::TextFormat::Parser parser;
            success = parser.ParseFromString(query.GetPostContent(), record);
        } else if (contentType == "application/x-protobuf") {
            success = record->ParseFromString(query.GetPostContent());
        } else if (contentType == "application/json") {
            const auto status = google::protobuf::util::JsonStringToMessage(query.GetPostContent(), record);
            success = status.ok();
        } else {
            return sendResponse("400 Bad request", "text/plain", "unsupported Content-Type header value");
        }
        if (!success) {
            return sendResponse("400 Bad request", "text/plain", "failed to parse request");
        }

        TString accept = "application/x-protobuf-text";
        if (const auto *header = headers.FindHeader("Accept")) {
            accept = header->Value();
            if (accept == "*/*") {
                accept = "application/x-protobuf-text";
            }
            if (accept != "application/x-protobuf-text" && accept != "application/x-protobuf" && accept != "application/json") {
                return sendResponse("400 Bad request", "text/plain", "unsupported Accept header value");
            }
        }

        if (request) {
            class TQueryExecActor : public TActor<TQueryExecActor> {
                const TActorId Sender;
                const TString Accept;

            public:
                TQueryExecActor(const TActorId& sender, const TString& accept)
                    : TActor(&TThis::StateFunc)
                    , Sender(sender)
                    , Accept(accept)
                {}

                STRICT_STFUNC(StateFunc,
                    hFunc(TEvBlobStorage::TEvControllerConfigResponse, Handle)
                )

                void Handle(TEvBlobStorage::TEvControllerConfigResponse::TPtr ev) {
                    const auto& response = ev->Get()->Record.GetResponse();

                    TStringStream s;
                    s << "HTTP/1.1 200 OK\r\n"
                        "Content-Type: " << Accept << "\r\n"
                        "\r\n";

                    TString data;

                    if (Accept == "application/x-protobuf-text") {
                        NProtoBuf::TextFormat::Printer p;
                        p.SetSingleLineMode(true);
                        p.PrintToString(response, &data);
                    } else if (Accept == "application/x-protobuf") {
                        const bool success = response.SerializeToString(&data);
                        Y_ABORT_UNLESS(success);
                    } else if (Accept == "application/json") {
                        google::protobuf::util::MessageToJsonString(response, &data);
                    } else {
                        Y_ABORT();
                    }
                    s << data;

                    Send(Sender, new NMon::TEvRemoteBinaryInfoRes(s.Str()));
                    PassAway();
                }
            };

            const TActorId& processorId = Register(new TQueryExecActor(sender, accept));
            TActivationContext::Send(new IEventHandle(SelfId(), processorId, request.release()));
        }
    }
}

bool TBlobStorageController::OnRenderAppHtmlPage(NMon::TEvRemoteHttpInfo::TPtr ev, const TActorContext&) {
    if (!Executor() || !Executor()->GetStats().IsActive) {
        return false;
    }
    if (!ev) {
        return true;
    }
    const TCgiParameters& cgi(ev->Get()->Cgi());
    // BSController exposes no non-admin handlers.
    if (!IsTabletDevUiAccessAllowed(
            AppData(),
            ev->Get()->PathInfo(),
            ev->Get()->GetUserToken(),
            /*isMonitoringDevUiRequest=*/false))
    {
        Send(ev->Sender, new NMon::TEvRemoteBinaryInfoRes(NMonitoring::HTTPFORBIDDEN));
        return true;
    }
    if (const auto& ext = ev->Get()->ExtendedQuery; ext && ext->GetMethod() == HTTP_METHOD_POST) {
        ProcessPostQuery(*ext, ev->Sender);
        return true;
    }

    THolder<TTransactionBase<TBlobStorageController>> tx;
    TStringStream str;

    if (!cgi.count("page")) {
        RenderMonPage(str);
    } else {
        const TString& page = cgi.Get("page");
        if (page == "SetDown") {
            ui32 groupId = FromStringWithDefault<ui32>(cgi.Get("group"), 0);
            const bool down = FromStringWithDefault<i32>(cgi.Get("down"), 0);
            const bool persist = FromStringWithDefault<i32>(cgi.Get("persist"), 0);
            tx.Reset(new TTxMonEvent_SetDown(ev->Sender, TGroupId::FromValue(groupId), down, persist, this));
        } else if (page == "GetDown") {
            ui32 groupId = FromStringWithDefault<ui32>(cgi.Get("group"), 0);
            tx.Reset(new TTxMonEvent_GetDown(ev->Sender, TGroupId::FromValue(groupId), this));
        } else if (page == "OperationLog") {
            tx.Reset(new TTxMonEvent_OperationLog(ev->Sender, cgi, this));
        } else if (page == "OperationLogEntry") {
            tx.Reset(new TTxMonEvent_OperationLogEntry(ev->Sender, cgi, this));
        } else if (page == "HealthEvents") {
            tx.Reset(new TTxMonEvent_HealthEvents(ev->Sender, cgi, this));
        } else if (page == "SelfHeal") {
            bool hiddenAction = cgi.Has("action") && cgi.Get("action") == "disableSelfHeal";
            if (cgi.Has("disable") && cgi.Get("disable") == "1" && hiddenAction) {
                Register(new TDisableSelfHealActor(ev->Sender, TStringBuilder() << "?TabletID="
                    << TabletID() << "&page=SelfHeal"));
            } else {
                TActivationContext::Send(new IEventHandle(SelfHealId, ev->Sender, ev->Release().Release(), 0,
                    SelfHealEnable));
            }
            return true;
        } else if (page == "Groups") {
            const ui64 boxId = FromStringWithDefault<ui64>(cgi.Get("BoxId"), -1);
            const ui64 storagePoolId = FromStringWithDefault<ui64>(cgi.Get("StoragePoolId"), -1);
            RenderGroupsInStoragePool(str, TBoxStoragePoolId(boxId, storagePoolId));
        } else if (page == "GroupDetail") {
            const ui32 groupId = FromStringWithDefault<ui32>(cgi.Get("GroupId"), -1);
            RenderGroupDetail(str, TGroupId::FromValue(groupId));
        } else if (page == "Scrub") {
            ScrubState.Render(str);
        } else if (page == "Shred") {
            if (cgi.Has("startshred")) {
                class TStartShredActor : public TActorBootstrapped<TStartShredActor> {
                    TBlobStorageController* const Self;
                    std::weak_ptr<TLifetimeToken> LifetimeToken;
                    const ui64 Generation;
                    const TActorId Sender;
                    const TCgiParameters Cgi;
                    TStringStream Str;

                public:
                    TStartShredActor(TBlobStorageController *self, ui64 generation, TActorId sender, TCgiParameters cgi)
                        : Self(self)
                        , LifetimeToken(self->LifetimeToken)
                        , Generation(generation)
                        , Sender(sender)
                        , Cgi(std::move(cgi))
                    {}

                    void Bootstrap() {
                        if (LifetimeToken.expired()) {
                            Str << "BS_CONTROLLER has been terminated";
                            return PassAway();
                        }
                        Send(Self->SelfId(), new TEvBlobStorage::TEvControllerShredRequest(Generation));
                        Become(&TThis::StateFunc);
                    }

                    void Handle(TEvBlobStorage::TEvControllerShredResponse::TPtr /*ev*/) {
                        if (!LifetimeToken.expired()) {
                            Self->ShredState.Render(Str, Cgi);
                        }
                        PassAway();
                    }

                    void PassAway() override {
                        Send(Sender, new NMon::TEvRemoteHttpInfoRes(Str.Str()));
                        TActorBootstrapped::PassAway();
                    }

                    STRICT_STFUNC(StateFunc,
                        hFunc(TEvBlobStorage::TEvControllerShredResponse, Handle);
                    )
                };
                RegisterWithSameMailbox(new TStartShredActor(this, FromStringWithDefault<ui64>(cgi.Get("generation")),
                    ev->Sender, cgi));
                return true;
            } else {
                ShredState.Render(str, cgi);
            }
        } else if (page == "InternalTables") {
            RenderInternalTables(str, cgi);
        } else if (page == "Bridge") {
            RenderBridge(str);
        } else if (page == "VirtualGroups") {
            RenderVirtualGroups(str);
        } else if (page == "DatabaseSpace") {
            RenderDatabaseSpace(str);
        } else if (page == "StopGivingGroups") {
            StopGivingGroups = true;
            str << "OK";
        } else if (page == "StartGivingGroups") {
            StopGivingGroups = false;
            str << "OK";
        } else {
            str << "Invalid URL";
        }
    }

    if (tx) {
        Execute(tx.Release());
    } else {
        Send(ev->Sender, new NMon::TEvRemoteHttpInfoRes(str.Str()));
    }

    return true;
}

void TBlobStorageController::RenderResourceValues(IOutputStream& out, const TResourceRawValues& current) {
    RenderBytesCell(out, current.DataSize);
}

void TBlobStorageController::RenderHeader(IOutputStream& out) {
    out << "<html>";
    out << "<script>"
           "$('.container').toggleClass('container container-fluid');"
           "</script>";
    out << "<style>";
    out << ".hide, .hide + label ~ pre { display: none; }";
    out << ".hide + label, .hide:checked + label { padding: 0; user-select: none; "
           " cursor: pointer; color: red; cursor: pointer; border-bottom: 1px solid red; }";
    out << ".hide:checked + label { color: red; border-bottom: 0; }";
    out << ".hide:checked + label + pre { display: block; }";
    out << "</style>";
    out << "<h2>BlobStorage Controller</h2>";
}

void TBlobStorageController::RenderFooter(IOutputStream& out) {
    out << "</html>";
}

void TBlobStorageController::RenderMonPage(IOutputStream& out) {
    RenderHeader(out);

    out << "<a href='?TabletID=" << TabletID() << "&page=OperationLog'>Operation Log</a><br>";
    out << "<a href='?TabletID=" << TabletID() << "&page=SelfHeal'>Self Heal Status</a> (" <<
        (SelfHealEnable ? "enabled" : "disabled") << ")<br>";
    out << "<a href='?TabletID=" << TabletID() << "&page=HealthEvents'>Health events</a><br>";
    out << "<a href='?TabletID=" << TabletID() << "&page=Scrub'>Scrub state</a><br>";
    out << "<a href='?TabletID=" << TabletID() << "&page=Shred'>Shred state</a><br>";
    out << "<a href='?TabletID=" << TabletID() << "&page=Bridge'>Bridge state</a><br>";
    out << "<a href='?TabletID=" << TabletID() << "&page=VirtualGroups'>Virtual groups</a><br>";
    out << "<a href='?TabletID=" << TabletID() << "&page=DatabaseSpace'>Database space</a><br>";
    out << "<a href='?TabletID=" << TabletID() << "&page=InternalTables'>Internal tables</a><br>";

    HTML(out) {
        DIV_CLASS("panel panel-info") {
            DIV_CLASS("panel-heading") {
                out << "Settings";
            }
            DIV_CLASS("panel-body") {
                TABLE_CLASS("table table-condensed") {
                    TABLEHEAD() {
                        TABLER() {
                            TABLEH() { out << "Parameter"; }
                            TABLEH() { out << "Value"; }
                        }
                    }
                    TABLEBODY() {
                        TABLER() {
                            TABLED() { out << "Donor Mode"; }
                            TABLED() { out << (DonorMode ? "enabled" : "disabled"); }
                        }
                        TABLER() {
                            TABLED() { out << "Self Heal"; }
                            TABLED() { out << (SelfHealEnable ? "enabled" : "disabled"); }
                        }
                        TABLER() {
                            TABLED() { out << "Serial drive management stage"; }
                            TABLED() { out << SerialManagementStage; }
                        }
                        TABLER() {
                            TABLED() { out << "Default Max Slots"; }
                            TABLED() { out << DefaultMaxSlots; }
                        }
                        TABLER() {
                            TABLED() { out << "PDisk space margin (&#8240;)"; }
                            TABLED() { out << PDiskSpaceMarginPromille; }
                        }
                        TABLER() {
                            TABLED() { out << "PDisk space color border"; }
                            TABLED() { out << NKikimrBlobStorage::TPDiskSpaceColor::E_Name(PDiskSpaceColorBorder); }
                        }
                        TABLER() {
                            TABLED() { out << "Database space block color"; }
                            TABLED() { out << NKikimrBlobStorage::TPDiskSpaceColor::E_Name(DatabaseSpace.GetBlockColor()); }
                        }
                        TABLER() {
                            TABLED() { out << "Database space unblock color"; }
                            TABLED() { out << NKikimrBlobStorage::TPDiskSpaceColor::E_Name(DatabaseSpace.GetUnblockColor()); }
                        }
                        TABLER() {
                            TABLED() { out << "Separate database space errors"; }
                            TABLED() { out << (DatabaseSpace.GetSeparateErrors() ? "enabled" : "disabled"); }
                        }
                    }
                }

                DIV_CLASS("panel panel-info") {
                    DIV_CLASS("panel-heading") {
                        out << "Self Heal Settings";
                    }
                    DIV_CLASS("panel-body") {
                        TABLE_CLASS("table table-condensed") {
                            TABLEHEAD() {
                                TABLER() {
                                    TABLEH() { out << "Parameter"; }
                                    TABLEH() { out << "Value"; }
                                }
                            }

                            TABLEBODY() {
                                TABLER() {
                                    TABLED() { out << "Prefer less occupied rack"; }
                                    TABLED() { out << (SelfHealSettings.PreferLessOccupiedRack ? "enabled" : "disabled"); }
                                }
                                TABLER() {
                                    TABLED() { out << "With attention to replication"; }
                                    TABLED() { out << (SelfHealSettings.WithAttentionToReplication ? "enabled" : "disabled"); }
                                }
                            }
                        }
                    }
                }

                DIV_CLASS("panel panel-info") {
                    DIV_CLASS("panel-heading") {
                        out << "Cluster Balancing Settings";
                    }
                    DIV_CLASS("panel-body") {
                        TABLE_CLASS("table table-condensed") {
                            TABLEHEAD() {
                                TABLER() {
                                    TABLEH() { out << "Parameter"; }
                                    TABLEH() { out << "Value"; }
                                }
                            }

                            TABLEBODY() {
                                TABLER() {
                                    TABLED() { out << "Status"; }
                                    TABLED() { out << (ClusterBalancingSettings.Enable ? "enabled" : "disabled"); }
                                }
                                TABLER() {
                                    TABLED() { out << "Iteration interval (ms)"; }
                                    TABLED() { out << ClusterBalancingSettings.IterationIntervalMs; }
                                }
                                TABLER() {
                                    TABLED() { out << "Max replicating PDisks"; }
                                    TABLED() { out << ClusterBalancingSettings.MaxReplicatingPDisks; }
                                }
                                TABLER() {
                                    TABLED() { out << "Max replicating VDisks"; }
                                    TABLED() { out << ClusterBalancingSettings.MaxReplicatingVDisks; }
                                }
                                TABLER() {
                                    TABLED() { out << "Prefer less occupied rack"; }
                                    TABLED() { out << (ClusterBalancingSettings.PreferLessOccupiedRack ? "enabled" : "disabled"); }
                                }
                                TABLER() {
                                    TABLED() { out << "With attention to replication"; }
                                    TABLED() { out << (ClusterBalancingSettings.WithAttentionToReplication ? "enabled" : "disabled"); }
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    RenderFooter(out);
}

void TBlobStorageController::RenderInternalTables(IOutputStream& out, const TCgiParameters& cgi) {
    TString table = cgi.Has("table") ? cgi.Get("table") : "pdisks";
    size_t offset = FromStringWithDefault<size_t>(cgi.Get("RowsOffset"), 0);
    constexpr size_t MaxRows = 1000;
    size_t count = std::clamp<size_t>(FromStringWithDefault<size_t>(cgi.Get("RowsCount"), MaxRows), 1, MaxRows);
    bool hasNext = false;

    // Slice ordered maps before formatting metrics or constructing any row HTML.
    auto pageRows = [&](const auto& items) {
        if (offset >= items.size()) {
            return MakeIteratorRange(items.end(), items.end());
        }
        auto first = std::next(items.begin(), offset);
        auto last = std::next(first, Min(count, items.size() - offset));
        hasNext = last != items.end();
        return MakeIteratorRange(first, last);
    };

    RenderHeader(out);

    auto gen_li = [&](const TString& component) {
        out << "<li" << (component == table ? " class='active'" : "") << ">";
        out << "<a href='?TabletID=" << TabletID() << "&page=InternalTables&table=" << component << "'>";
        out << component << "</a>";
        out << "</li>";
    };

    out << "<ul class='nav nav-tabs'>";
    gen_li("pdisks");
    gen_li("vdisks");
    gen_li("groups");
    gen_li("boxes");
    gen_li("serials");
    out << "</ul>";

    HTML(out) {
        if (table == "pdisks") {
            TABLE_CLASS("table") {
                TABLEHEAD() {
                    TABLER() {
                        TAG_ATTRS(TTableH, {{"title", "NodeId:PDiskId"}}) { out << "Id"; }
                        TABLEH() { out << "Type"; }
                        TABLEH() { out << "Kind"; }
                        TABLEH() { out << "Path"; }
                        TABLEH() { out << "Guid"; }
                        TABLEH() { out << "BoxId"; }
                        TABLEH() { out << "Total Size"; }
                        TABLEH() { out << "Status"; }
                        TABLEH() { out << "State"; }
                        TABLEH() { out << "Decommit status"; }
                        TABLEH() { out << "Maintenance status"; }
                        TABLEH() { out << "ExpectedSerial"; }
                        TABLEH() { out << "LastSeenSerial"; }
                        TABLEH() { out << "LastSeenPath"; }
                    }
                }
                TABLEBODY() {
                    for (const auto& [pdiskId, pdisk] : pageRows(PDisks)) {
                        const auto& m = pdisk->Metrics;
                        TAG_ATTRS(TTableR, {{"title", m.DebugString()}}) {
                            TPDiskCategory category(pdisk->Kind);
                            TABLED() { out << pdiskId; }
                            TABLED() { out << category.TypeStrShort(); }
                            TABLED() { out << category.Kind(); }
                            TABLED() { out << pdisk->Path; }
                            TABLED() { out << pdisk->Guid; }
                            TABLED() { out << pdisk->BoxId; }
                            RenderBytesCell(out, m.GetTotalSize());
                            TABLED() { out << NKikimrBlobStorage::EDriveStatus_Name(pdisk->Status); }
                            TABLED() {
                                if (const auto& m = pdisk->Metrics; m.HasState()) {
                                    out << NKikimrBlobStorage::TPDiskState::E_Name(m.GetState());
                                }
                            }
                            TABLED() { out << NKikimrBlobStorage::EDecommitStatus_Name(pdisk->DecommitStatus); }
                            TABLED() { out << NKikimrBlobStorage::TMaintenanceStatus::E_Name(pdisk->MaintenanceStatus); }
                            TABLED() { out << pdisk->ExpectedSerial.Quote(); }
                            TABLED() {
                                TString color = pdisk->ExpectedSerial == pdisk->LastSeenSerial ? "green" : "red";
                                out << "<font color='" << color << "'>" << pdisk->LastSeenSerial.Quote() << "</font>";
                            }
                            TABLED() { out << pdisk->LastSeenPath; }
                        }
                    }
                }
            }
        } else if (table == "vdisks") {
            RenderVSlotTable(out, [&] {
                for (const auto& [key, value] : pageRows(VSlots)) {
                    RenderVSlotRow(out, *value);
                }
            });
        } else if (table == "groups") {
            RenderGroupTable(out, [&] {
                for (const auto& [key, value] : pageRows(GroupMap)) {
                    RenderGroupRow(out, *value);
                }
            });
        } else if (table == "boxes") {
            TABLE_CLASS("table") {
                TABLEHEAD() {
                    TABLER() {
                        TAG_ATTRS(TTableH, {{"colspan", "3"}}) { out << "Box attributes"; }
                        TAG_ATTRS(TTableH, {{"colspan", "10"}}) { out << "Storage pools"; }
                    }
                    TABLER() {
                        TABLEH() { out << "BoxId"; }
                        TABLEH() { out << "Name"; }
                        TABLEH() { out << "Generation"; }

                        TABLEH() { out << "StoragePoolId"; }
                        TABLEH() { out << "Name"; }
                        TABLEH() { out << "ErasureSpecies"; }
                        TABLEH() { out << "VDiskKind"; }
                        TABLEH() { out << "Kind"; }
                        TABLEH() { out << "NumGroups"; }
                        TAG_ATTRS(TTableH, {{"title", "The best space color among pool's groups"}}) { out << "Best color"; }
                        TAG_ATTRS(TTableH, {{"title", "The worst space color among pool's groups"}}) { out << "Worst color"; }
                        TAG_ATTRS(TTableH, {{"title", "Does the pool block writes to its database?"}}) { out << "Space exhausted"; }
                        TABLEH() { out << "Detail"; }
                    }
                }
                TABLEBODY() {
                    // Each pool is a row, and a box without pools contributes one row.
                    size_t row = 0;
                    for (const auto& [boxId, box] : Boxes) {
                        auto it = StoragePools.lower_bound({boxId, 0});
                        auto last = StoragePools.upper_bound({boxId, Max<ui64>()});
                        // Visit an empty range once for the box itself.
                        do {
                            if (row++ < offset) {
                                continue;
                            }
                            if (row - offset > count) {
                                hasNext = true;
                                break;
                            }
                            TABLER() {
                                TABLED() { out << boxId; }
                                TABLED() { out << box.Name; }
                                TABLED() { out << box.Generation.GetOrElse(0); }
                                if (it == last) {
                                    TABLED_ATTRS({{"colspan", "10"}, {"align", "center"}}) {
                                        out << "No storage pools";
                                    }
                                } else {
                                    TABLED() { out << std::get<1>(it->first); }
                                    TABLED() { out << it->second.Name; }
                                    TABLED() { out << TBlobStorageGroupType::ErasureSpeciesName(it->second.ErasureSpecies); }
                                    TABLED() { out << NKikimrBlobStorage::TVDiskKind::EVDiskKind_Name(it->second.VDiskKind); }
                                    TABLED() { out << it->second.Kind; }
                                    TABLED() { out << it->second.NumGroups; }
                                    std::optional<TDatabaseSpaceTracker::TPoolState> poolState = DatabaseSpace.GetPoolState(it->first);
                                    TABLED() { RenderSpaceColor(out, poolState ? poolState->BestColor : std::nullopt); }
                                    TABLED() { RenderSpaceColor(out, poolState ? poolState->WorstColor : std::nullopt); }
                                    TABLED() { out << (poolState && poolState->Exhausted ? "<strong>YES</strong>" : ""); }
                                    TABLED() {
                                        out << "<a href='?TabletID=" << TabletID()
                                            << "&page=Groups&BoxId=" << boxId
                                            << "&StoragePoolId=" << std::get<1>(it->first)
                                            << "'>Detail</a>";
                                    }
                                }
                            }
                        } while (it != last && ++it != last);
                        if (hasNext) {
                            break;
                        }
                    }
                }
            }
        } else if (table == "serials") {
            TABLE_CLASS("table") {
                TABLEHEAD() {
                    TABLER() {
                        TABLEH() { out << "Serial"; }
                        TAG_ATTRS(TTableH, {{"title", "NodeId:PDiskId"}}) { out << "PDisk id"; }
                        TABLEH() { out << "BoxId"; }
                        TABLEH() { out << "Guid"; }
                        TABLEH() { out << "LifeStage"; }
                        TABLEH() { out << "Kind"; }
                        TABLEH() { out << "PDiskType"; }
                        TABLEH() { out << "Path"; }
                    }
                }
                TABLEBODY() {
                    for (const auto& [serial, info] : pageRows(DrivesSerials)) {
                        TABLER() {
                            TABLED() { out << serial.Serial.Quote(); }
                            TABLED() { out << "(" << PrintMaybe(info->NodeId) << ":" << PrintMaybe(info->PDiskId) << ")"; }
                            TABLED() { out << info->BoxId; }
                            TABLED() { out << PrintMaybe(info->Guid); }
                            TABLED() { out << info->LifeStage; }
                            TABLED() { out << info->Kind; }
                            TABLED() { out << info->PDiskType; }
                            TABLED() { out << PrintMaybe(info->Path); }
                        }
                    }
                }
            }
        } else {
            RenderFooter(out);
            return;
        }
    }

    auto pageLink = [&](const char* label, size_t start) {
        out << "<a href='?TabletID=" << TabletID() << "&page=InternalTables&table=" << table
            << "&RowsCount=" << count << "&RowsOffset=" << start << "'>" << label << "</a> ";
    };
    if (offset) {
        pageLink("First page", 0);
        pageLink("Previous", offset > count ? offset - count : 0);
    }
    if (hasNext) {
        pageLink("Next", offset + count);
    }
    RenderFooter(out);
}

void TBlobStorageController::RenderDatabaseSpace(IOutputStream& out) {
    RenderHeader(out);

    auto renderPoolLink = [&](const TBoxStoragePoolId& poolId, const TString& name) {
        out << "<a href='?TabletID=" << TabletID() << "&page=Groups&BoxId=" << std::get<0>(poolId)
            << "&StoragePoolId=" << std::get<1>(poolId) << "'>" << name << "</a>";
    };

    HTML(out) {
        TAG(TH3) {
            out << "Database space";
        }

        out << "<p>Writes to a database get blocked when every group of any of its storage pools is at the block "
            "color or worse; they get unblocked when some group becomes better than the unblock color.</p>";

        TABLE_CLASS("table table-condensed") {
            TABLEBODY() {
                const auto block = DatabaseSpace.GetBlockColor();
                TABLER() {
                    TABLED() { out << "Block color"; }
                    TABLED() {
                        if (block == NKikimrBlobStorage::TPDiskSpaceColor::GREEN) {
                            out << "<strong>disabled</strong>";
                        } else {
                            RenderSpaceColor(out, block);
                        }
                    }
                }
                TABLER() {
                    TABLED() { out << "Unblock color"; }
                    TABLED() {
                        RenderSpaceColor(out, DatabaseSpace.GetEffectiveUnblockColor());
                    }
                }
                TABLER() {
                    TABLED() { out << "Separate database space errors"; }
                    TABLED() { out << (DatabaseSpace.GetSeparateErrors() ? "enabled" : "disabled"); }
                }
            }
        }

        TAG(TH4) {
            out << "Databases";
        }
        TABLE_CLASS("table") {
            TABLEHEAD() {
                TABLER() {
                    TAG_ATTRS(TTableH, {{"title", "SchemeShardId:PathId, as in ScopeId of storage pools"}}) { out << "Database"; }
                    TABLEH() { out << "Exhausted"; }
                    TABLEH() { out << "Storage pool"; }
                    TABLEH() { out << "Groups"; }
                    TABLEH() { out << "Best color"; }
                    TABLEH() { out << "Worst color"; }
                    TABLEH() { out << "Pool exhausted"; }
                    TABLEH() { out << "Subscribed nodes"; }
                }
            }
            TABLEBODY() {
                // databases with storage pools and those somebody is subscribed to
                std::set<TDatabaseSpaceTracker::TScope> scopes;
                for (const auto& [scope, pools] : DatabaseSpace.GetScopePools()) {
                    scopes.insert(scope);
                }
                for (const auto& [scope, nodes] : DatabaseSpace.GetSubscribers()) {
                    scopes.insert(scope);
                }

                for (const auto& scope : scopes) {
                    const bool exhausted = DatabaseSpace.IsExhausted(scope);

                    TStringBuilder nodes;
                    if (const auto *subscribers = DatabaseSpace.GetSubscribers(scope)) {
                        for (const TNodeId nodeId : *subscribers) {
                            nodes << (nodes ? " " : "") << nodeId;
                        }
                    }

                    std::vector<TBoxStoragePoolId> poolIds;
                    if (const auto it = DatabaseSpace.GetScopePools().find(scope); it != DatabaseSpace.GetScopePools().end()) {
                        poolIds.assign(it->second.begin(), it->second.end());
                    }
                    const TString rowspan = ToString(Max<size_t>(1, poolIds.size()));

                    auto renderDatabasePart = [&] {
                        TABLED_ATTRS({{"rowspan", rowspan}}) { out << scope.OwnerId << ":" << scope.LocalPathId; }
                        TABLED_ATTRS({{"rowspan", rowspan}}) { out << (exhausted ? "<strong>YES</strong>" : "no"); }
                    };

                    if (poolIds.empty()) {
                        TABLER() {
                            renderDatabasePart();
                            TABLED_ATTRS({{"colspan", "5"}, {"align", "center"}}) { out << "No storage pools"; }
                            TABLED() { out << nodes; }
                        }
                    }
                    for (size_t i = 0; i < poolIds.size(); ++i) {
                        const TBoxStoragePoolId& poolId = poolIds[i];
                        const auto poolState = DatabaseSpace.GetPoolState(poolId);
                        TABLER() {
                            if (!i) {
                                renderDatabasePart();
                            }
                            TABLED() {
                                const auto it = StoragePools.find(poolId);
                                renderPoolLink(poolId, it != StoragePools.end() ? it->second.Name : TString("?"));
                            }
                            TABLED() {
                                out << (poolState ? poolState->NumGroups : 0);
                                if (poolState && poolState->NumIncompleteGroups) {
                                    out << " (" << poolState->NumIncompleteGroups << " not fully reported)";
                                }
                            }
                            TABLED() { RenderSpaceColor(out, poolState ? poolState->BestColor : std::nullopt); }
                            TABLED() { RenderSpaceColor(out, poolState ? poolState->WorstColor : std::nullopt); }
                            TABLED() { out << (poolState && poolState->Exhausted ? "<strong>YES</strong>" : "no"); }
                            if (!i) {
                                TABLED_ATTRS({{"rowspan", rowspan}}) { out << nodes; }
                            }
                        }
                    }
                }
            }
        }
    }

    RenderFooter(out);
}

void TBlobStorageController::RenderGroupDetail(IOutputStream &out, TGroupId groupId) {
    RenderHeader(out);
    HTML(out) {
        TAG(TH3) {
            out << "VDisks for group " << groupId;
        }

        if (TGroupInfo *group = FindGroup(groupId)) {
            RenderVSlotTable(out, [&] {
                std::vector<const TVSlotInfo*> donors;
                for (const TVSlotInfo *slot : group->VDisksInGroup) {
                    RenderVSlotRow(out, *slot);
                    for (const TVSlotId& vslotId : slot->Donors) {
                        if (const auto *x = FindVSlot(vslotId)) {
                            donors.push_back(x);
                        }
                    }
                }
                for (const TVSlotInfo *slot : donors) {
                    RenderVSlotRow(out, *slot);
                }
            });
        }
    }
    RenderFooter(out);
}

void TBlobStorageController::RenderGroupsInStoragePool(IOutputStream &out, const TBoxStoragePoolId& id) {
    RenderHeader(out);
    HTML(out) {
        TAG(TH3) {
            TString name;
            if (const auto it = StoragePools.find(id); it != StoragePools.end()) {
                name = it->second.Name;
            }
            out << "Groups in storage pool " << name << " (" << std::get<0>(id) << ", " << std::get<1>(id) << ")";
        }
        RenderGroupTable(out, [&] {
            for (auto it = StoragePoolGroups.lower_bound({id, Min<TGroupId>()});
                    it != StoragePoolGroups.end() && it->first == id; ++it) {
                if (TGroupInfo *group = FindGroup(it->second)) {
                    RenderGroupRow(out, *group);
                }
            }
        });
    }
    RenderFooter(out);
}

void TBlobStorageController::RenderVSlotTable(IOutputStream& out, std::function<void()> callback) {
    HTML(out) {
        TABLE_CLASS("table") {
            TABLEHEAD() {
                TABLER() {
                    TAG_ATTRS(TTableH, {{"colspan", "11"}}) { out << "VDisk attributes"; }
                    TAG_ATTRS(TTableH, {{"colspan", "1"}}) { out << "Current"; }
                    TAG_ATTRS(TTableH, {{"colspan", "1"}}) { out << "Maximum"; }
                }
                TABLER() {
                    TAG_ATTRS(TTableH, {{"title", "ID:Gen:Ring:Domain:VDisk"}}) { out << "VDisk id"; }
                    TABLEH() { out << "PDisk id"; }
                    TABLEH() { out << "Kind"; }
                    TABLEH() { out << "VSlot id"; }
                    TABLEH() { out << "Allocated"; }
                    TABLEH() { out << "Available"; }
                    TABLEH() { out << "Status"; }
                    TABLEH() { out << "Space color"; }
                    TABLEH() { out << "IsReady"; }
                    TABLEH() { out << "LastSeenReady"; }
                    TABLEH() { out << "ReplicationTime"; }
                    TABLEH() { out << "Donors"; }

                    TABLEH() { out << "Data Size"; }

                    TABLEH() { out << "Data Size"; }
                }
            }
            TABLEBODY() {
                callback();
            }
        }
    }
}

void TBlobStorageController::RenderVSlotRow(IOutputStream& out, const TVSlotInfo& vslot) {
    HTML(out) {
        TAG_ATTRS(TTableR, {{"title", vslot.Metrics.DebugString()}, {"id", vslot.GetVDiskId().ToString()}}) {
            TABLED() {
                out << vslot.GetVDiskId();
            }
            TABLED() {
                out << vslot.VSlotId.ComprisingPDiskId();
            }
            TABLED() {
                out << vslot.Kind;
            }
            TABLED() {
                out << vslot.VSlotId;
            }
            RenderBytesCell(out, vslot.Metrics.GetAllocatedSize());
            RenderBytesCell(out, vslot.Metrics.GetAvailableSize());
            TABLED() { out << vslot.GetStatusString(); }
            TABLED() {
                RenderSpaceColor(out, StatusFlagToValidSpaceColor(vslot.Metrics.GetStatusFlags()));
            }
            TABLED() { out << (vslot.IsReady ? "YES" : ""); }
            TABLED() {
                if (vslot.LastSeenReady != TInstant::Zero()) {
                    out << vslot.LastSeenReady;
                }
            }
            TABLED() {
                TDuration time = vslot.ReplicationTime;
                if (vslot.GetStatus() == NKikimrBlobStorage::EVDiskStatus::REPLICATING) {
                    time += TActivationContext::Now() - vslot.LastGotReplicating;
                }
                out << time;
            }
            TABLED() {
                // GroupDetail contains both rows even when the VDisk list is paginated.
                auto renderVDiskLink = [&](const TVDiskID& id, const auto& label) {
                    out << "<a href='?TabletID=" << TabletID() << "&page=GroupDetail&GroupId=" << id.GroupID.GetRawId()
                        << "#" << id << "'>" << label << "</a>";
                };
                if (vslot.Mood == TMood::Donor) {
                    const TVSlotInfo* acceptor = FindAcceptor(vslot);
                    out << "<strong>donor for ";
                    renderVDiskLink(acceptor->GetVDiskId(), acceptor->VSlotId);
                    out << "</strong>";
                } else {
                    bool first = true;
                    for (const TVSlotId& donorVSlotId : vslot.Donors) {
                        out << (std::exchange(first, false) ? "" : "<br/>");
                        TVDiskID donorId = FindVSlot(donorVSlotId)->GetVDiskId();
                        renderVDiskLink(donorId, donorId);
                        out << " at " << donorVSlotId;
                    }
                }
            }
            RenderResourceValues(out, vslot.GetResourceCurrentValues());
            RenderResourceValues(out, vslot.GetResourceMaximumValues());
        }
    }
}

void TBlobStorageController::RenderGroupTable(IOutputStream& out, std::function<void()> callback) {
    HTML(out) {
        TABLE_CLASS("table") {
            TABLEHEAD() {
                TABLER() {
                    TAG_ATTRS(TTableH, {{"title", "GroupId:Gen"}}) { out << "ID"; }
                    TABLEH() { out << "Erasure species"; }
                    TABLEH() { out << "Storage pool"; }
                    TABLEH() { out << "Encryption mode"; }
                    TABLEH() { out << "Life cycle phase"; }
                    TABLEH() { out << "Allocated size"; }
                    TABLEH() { out << "Available size"; }
                    TAG_ATTRS(TTableH, {{"title", "Data Size"}}) { out << "Data<br/>Size"; }
                    TAG_ATTRS(TTableH, {{"title", "PutTabletLog Latency"}}) { out << "PutTabletLog<br/>Latency"; }
                    TAG_ATTRS(TTableH, {{"title", "PutUserData Latency"}}) { out << "PutUserData<br/>Latency"; }
                    TAG_ATTRS(TTableH, {{"title", "GetFast Latency"}}) { out << "GetFast<br/>Latency"; }
                    TABLEH() { out << "Seen operational"; }
                    TABLEH() { out << "Layout correct"; }
                    TABLEH() { out << "Operating<br/>status"; }
                    TABLEH() { out << "Expected<br/>status"; }
                    TAG_ATTRS(TTableH, {{"title", "The worst space color among group's VDisks"}}) { out << "Space<br/>color"; }
                    TABLEH() { out << "Donors"; }
                    TABLEH() { out << "Bridge"; }
                }
            }
            TABLEBODY() {
                callback();
            }
        }
    }
}

void TBlobStorageController::RenderGroupRow(IOutputStream& out, const TGroupInfo& group) {
    HTML(out) {
        ui64 allocatedSize = 0;
        ui64 availableSize = 0;
        ui32 satisfactionRank = 0;
        for (const TVSlotInfo *vslot : group.VDisksInGroup) {
            const auto& m = vslot->Metrics;
            allocatedSize += m.GetAllocatedSize();
            availableSize += m.GetAvailableSize();
            satisfactionRank = std::max(satisfactionRank, m.GetSatisfactionRank());
        }

        auto renderLatency = [&](const auto& perc) {
            TABLED() {
                if (perc) {
                    out << perc->ToString();
                } else {
                    out << "-";
                }
            }
        };

        TGroupInfo::TGroupFinder finder = [this](TGroupId groupId) { return FindGroup(groupId); };

        TABLER() {
            TString storagePool = "<strong>none</strong>";
            if (auto it = StoragePools.find(group.StoragePoolId); it != StoragePools.end()) {
                storagePool = TStringBuilder() << "<a href='?TabletID=" << TabletID()
                    << "&page=Groups&BoxId=" << std::get<0>(group.StoragePoolId)
                    << "&StoragePoolId=" << std::get<1>(group.StoragePoolId)
                    << "'>" << it->second.Name << "</a>";
            }

            TABLED() {
                out << "<a href='?TabletID=" << TabletID() << "&page=GroupDetail&GroupId=" << group.ID << "'>";
                out << group.ID;
                out << "</a>:" << group.Generation;
            }

            TABLED() { out << TBlobStorageGroupType::ErasureSpeciesName(group.ErasureSpecies); }
            TABLED() { out << storagePool; }
            TABLED() { out << group.EncryptionMode; }
            TABLED() { out << group.LifeCyclePhase; }
            RenderBytesCell(out, allocatedSize);
            RenderBytesCell(out, availableSize);
            RenderResourceValues(out, group.GetResourceCurrentValues());
            renderLatency(group.LatencyStats.PutTabletLog);
            renderLatency(group.LatencyStats.PutUserData);
            renderLatency(group.LatencyStats.GetFast);
            TABLED() { out << (group.SeenOperational ? "YES" : ""); }
            TABLED() { out << (group.IsLayoutCorrect(finder) ? "" : "NO"); }

            const auto& status = group.GetStatus(finder, BridgeInfo.get());
            TABLED() { out << NKikimrBlobStorage::TGroupStatus::E_Name(status.OperatingStatus); }
            TABLED() { out << NKikimrBlobStorage::TGroupStatus::E_Name(status.ExpectedStatus); }
            TABLED() { RenderSpaceColor(out, StatusFlagToValidSpaceColor(group.StatusFlags.Raw)); }
            TABLED() {
                ui32 numDonors = 0;
                for (const auto& vdisk : group.VDisksInGroup) {
                    numDonors += vdisk->Donors.size();
                }
                out << numDonors;
            }

            TStringBuilder bridge;
            if (group.BridgeGroupInfo) {
                for (const auto& pile : group.BridgeGroupInfo->GetBridgeGroupState().GetPile()) {
                    if (bridge) {
                        bridge << ' ';
                    }
                    if (pile.GetAbsent()) {
                        bridge << '-'; // the group has no part in this pile
                        continue;
                    }
                    bridge << pile.GetGroupId() << ':' << pile.GetGroupGeneration()
                        << '#' << NKikimrBridge::TGroupState::EStage_Name(pile.GetStage())
                        << '@' << pile.GetBecameUnsyncedGeneration();
                }
            }
            TABLED() {
                out << bridge;
            }
        }
    }
}

} // NBlobStorageController
} // NKikimr
