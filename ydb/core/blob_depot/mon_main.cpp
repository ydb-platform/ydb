#include "blob_depot_tablet.h"
#include "data.h"
#include "garbage_collection.h"
#include "blocks.h"
#include "space_monitor.h"
#include "mon_main.h"
#include "s3.h"
#include "types.h"
#include <ydb/public/api/protos/ydb_export.pb.h>
#include <ydb/core/protos/s3_settings.pb.h>
#include <ydb/core/protos/blob_depot_config.pb.h>

namespace NKikimr::NBlobDepot {

    class TBlobDepot::TTxMonData : public NTabletFlatExecutor::TTransactionBase<TBlobDepot> {
        std::unique_ptr<NMon::TEvRemoteHttpInfo::THandle> Request;
        TStringStream Stream;

        enum class ETable {
            Data,
            RefCount,
            Trash,
            Barriers,
            Blocks,
            Storage,
        };

        static constexpr const char *TableName(ETable table) {
            switch (table) {
                case ETable::Data: return "data";
                case ETable::RefCount: return "refcount";
                case ETable::Trash: return "trash";
                case ETable::Barriers: return "barriers";
                case ETable::Blocks: return "blocks";
                case ETable::Storage: return "storage";
            }
        }

        static ETable TableByName(const TString& name) {
            for (const ETable table : {ETable::Data, ETable::RefCount, ETable::Trash, ETable::Barriers, ETable::Blocks,
                    ETable::Storage}) {
                if (name == TableName(table)) {
                    return table;
                }
            }
            return ETable::Data;
        }

    public:
        TTxType GetTxType() const override { return NKikimrBlobDepot::TXTYPE_MON_DATA; }

        TTxMonData(TBlobDepot *self, NMon::TEvRemoteHttpInfo::TPtr ev)
            : TTransactionBase(self)
            , Request(ev.Release())
        {}

        bool Execute(TTransactionContext& /*txc*/, const TActorContext&) override {
            const TCgiParameters& cgi = Request->Get()->Cgi();
            const ETable table = TableByName(cgi.Get("table"));

            void (TTxMonData::*render)(bool) = nullptr;
            switch (table) {
                case ETable::Data:
                    render = &TTxMonData::RenderDataTable;
                    break;

                case ETable::RefCount:
                    render = &TTxMonData::RenderRefCountTable;
                    break;

                case ETable::Trash:
                    render = &TTxMonData::RenderTrashTable;
                    break;

                case ETable::Barriers:
                    render = &TTxMonData::RenderBarriersTable;
                    break;

                case ETable::Blocks:
                    render = &TTxMonData::RenderBlocksTable;
                    break;

                case ETable::Storage:
                    render = &TTxMonData::RenderStorageTable;
                    break;
            }
            if (!render) {
                Y_ABORT();
            }

            HTML(Stream) {
                Stream << "<a href='app?TabletID=" << Self->TabletID() << "'>Back to main page</a>";
                DIV_CLASS("panel panel-info") {
                    DIV_CLASS("panel-heading") {
                        Stream << "Data";
                    }
                    DIV_CLASS("panel-body") {
                        Stream << "<ul class='nav nav-tabs'>";
                        for (const ETable tab : {ETable::Data, ETable::RefCount, ETable::Trash, ETable::Barriers,
                                ETable::Blocks, ETable::Storage}) {
                            Stream << "<li" << (table == tab ? " class='active'" : "") << ">"
                                << "<a href='app?TabletID=" << Self->TabletID() << "&page=data&table="
                                << TableName(tab) << "'>" << TableName(tab) << "</a></li>";
                        }
                        Stream << "</ul>";

                        TABLE_CLASS("table") {
                            TABLEHEAD() {
                                TABLER() {
                                    (this->*render)(true);
                                }
                            }
                            TABLEBODY() {
                                (this->*render)(false);
                            }
                        }
                    }
                }
            }

            return true;
        }

        void RenderDataTable(bool header) {
            std::optional<TData::TKey> seek;
            ui32 rowsAfter = 100;
            ui32 rowsBefore = 0;

            HTML(Stream) {
                if (header) {
                    TABLEH() { Stream << "key"; }
                    TABLEH() { Stream << "value chain"; }
                    TABLEH() { Stream << "keep state"; }
                    TABLEH() { Stream << "barrier"; }
                } else {
                    const TCgiParameters& cgi = Request->Get()->Cgi();
                    if (cgi.Has("seek")) {
                        if (const TString& value = cgi.Get("seek")) {
                            if (Self->Config.HasVirtualGroupId()) {
                                TString error;
                                TLogoBlobID id;
                                if (TLogoBlobID::Parse(id, value, error)) {
                                    seek.emplace(id);
                                } else {
                                    DIV() {
                                        Stream << "invalid seek value: " << error;
                                    }
                                }
                            } else {
                                seek.emplace(value);
                            }
                        }
                    }
                    if (cgi.Has("rowsBefore") && !TryFromString(cgi.Get("rowsBefore"), rowsBefore)) {
                        DIV() {
                            Stream << "invalid rowsBefore value";
                        }
                    }
                    if (cgi.Has("rowsAfter") && !TryFromString(cgi.Get("rowsAfter"), rowsAfter)) {
                        DIV() {
                            Stream << "invalid rowsAfter value";
                        }
                    }

                    FORM_CLASS("form-horizontal") {
                        DIV_CLASS("control-group") {
                            LABEL_CLASS_FOR("control-label", "inputSeek") {
                                Stream << "Seek";
                            }
                            DIV_CLASS("controls") {
                                Stream << "<input id='inputSeek' name='seek' type='text' value='" << cgi.Get("seek") << "'/>";
                            }
                        }
                        DIV_CLASS("control-group") {
                            LABEL_CLASS_FOR("control-label", "inputRowsBefore") {
                                Stream << "Rows before";
                            }
                            DIV_CLASS("controls") {
                                Stream << "<input id='inputRowsBefore' name='rowsBefore' type='number' value='" <<
                                    rowsBefore << "'/>";
                            }
                        }
                        DIV_CLASS("control-group") {
                            LABEL_CLASS_FOR("control-label", "inputRowsAfter") {
                                Stream << "Rows after";
                            }
                            DIV_CLASS("controls") {
                                Stream << "<input id='inputRowsAfter' name='rowsAfter' type='number' value='" <<
                                   rowsAfter << "'/>";
                            }
                        }
                        DIV_CLASS("control-group") {
                            DIV_CLASS("controls") {
                                Stream << "<input type='hidden' name='TabletID' value='" << Self->TabletID() << "'/>";
                                Stream << "<input type='hidden' name='page' value='data'/>";
                                Stream << "<input type='hidden' name='table' value='data'/>";
                                Stream << "<button type='submit' class='btn btn-default'>Show</button>";
                            }
                        }
                    }

                    Self->Data->ShowRange(seek, rowsBefore, rowsAfter, [&](const TData::TKey& key, const TData::TValue& value) {
                        TABLER() {
                            TABLED() {
                                key.Output(Stream);
                            }
                            TABLED() {
                                for (bool first = true; const auto& item : value.ValueChain) {
                                    if (first) {
                                        first = false;
                                    } else {
                                        Stream << "<br/>";
                                    }
                                    if (item.HasBlobLocator()) {
                                        Stream << TBlobSeqId::FromProto(item.GetBlobLocator().GetBlobSeqId()).ToString();
                                    }
                                    if (item.HasS3Locator()) {
                                        Stream << TS3Locator::FromProto(item.GetS3Locator()).ToString();
                                    }
                                    if (item.HasSubrangeBegin() || item.HasSubrangeEnd()) {
                                        Stream << "[";
                                        if (item.HasSubrangeBegin()) {
                                            Stream << item.GetSubrangeBegin();
                                        }
                                        Stream << ":";
                                        if (item.HasSubrangeEnd()) {
                                            Stream << item.GetSubrangeEnd();
                                        }
                                        Stream << "]";
                                    }
                                }
                            }
                            TABLED() {
                                Stream << NKikimrBlobDepot::EKeepState_Name(value.KeepState);
                            }
                            TABLED() {
                                if (Self->Config.HasVirtualGroupId()) {
                                    bool underSoft, underHard;
                                    Self->BarrierServer->GetBlobBarrierRelation(key.GetBlobId(), &underSoft, &underHard);
                                    Stream << (underSoft ? 'S' : '-') << (underHard ? 'H' : '-');
                                }
                            }
                        }
                    });
                }
            }
        }

        void RenderRefCountTable(bool header) {
            HTML(Stream) {
                if (header) {
                    TABLEH() { Stream << "blob id"; }
                    TABLEH() { Stream << "refcount"; }
                } else {
                    Self->Data->EnumerateRefCount([&](const auto& id, ui32 count) {
                        TABLER() {
                            TABLED() { Stream << id.ToString(); }
                            TABLED() { Stream << count; }
                        }
                    });
                }
            }
        }

        void RenderTrashTable(bool header) {
            HTML(Stream) {
                if (header) {
                    TABLEH() { Stream << "group id"; }
                    TABLEH() { Stream << "blob id"; }
                    TABLEH() { Stream << "in flight"; }
                } else {
                    Self->Data->EnumerateTrash([&](ui32 groupId, TLogoBlobID blobId, bool inFlight) {
                        TABLER() {
                            TABLED() { Stream << groupId; }
                            TABLED() { Stream << blobId; }
                            TABLED() { Stream << (inFlight ? "*" : ""); }
                        }
                    });
                }
            }
        }

        void RenderBarriersTable(bool header) {
            HTML(Stream) {
                if (header) {
                    TABLEH() { Stream << "tablet id"; }
                    TABLEH() { Stream << "channel"; }
                    TABLEH() { Stream << "soft"; }
                    TABLEH() { Stream << "hard"; }
                } else {
                    Self->BarrierServer->Enumerate([&](ui64 tabletId, ui8 channel, TGenStep softGenCtr, TGenStep soft,
                            TGenStep hardGenCtr, TGenStep hard) {
                        TABLER() {
                            TABLED() { Stream << tabletId; }
                            TABLED() { Stream << int(channel); }
                            TABLED() { softGenCtr.Output(Stream); Stream << " => "; soft.Output(Stream); }
                            TABLED() { hardGenCtr.Output(Stream); Stream << " => "; hard.Output(Stream); }
                        }
                    });
                }
            }
        }

        void RenderBlocksTable(bool header) {
            HTML(Stream) {
                if (header) {
                    TABLEH() { Stream << "tablet id"; }
                    TABLEH() { Stream << "blocked generation"; }
                } else {
                    Self->BlocksManager->Enumerate([&](ui64 tabletId, ui32 blockedGeneration) {
                        TABLER() {
                            TABLED() { Stream << tabletId; }
                            TABLED() { Stream << blockedGeneration; }
                        }
                    });
                }
            }
        }

        void RenderStorageTable(bool header) {
            HTML(Stream) {
                if (header) {
                    TABLEH() { Stream << "group id"; }
                    TABLEH() { Stream << "bytes stored<br>in current generation"; }
                    TABLEH() { Stream << "bytes stored<br>total"; }
                    TABLEH() { Stream << "status flag"; }
                    TABLEH() { Stream << "free space share"; }
                } else {
                    const ui32 generation = Self->Executor()->Generation();
                    auto *info = Self->Info();
                    std::map<ui32, std::tuple<ui64, ui64>> space;

                    Self->Data->EnumerateRefCount([&](const auto& key, ui32) {
                        TOverloaded callback{
                            [&](TLogoBlobID id) {
                                const ui32 groupId = info->GroupFor(id.Channel(), id.Generation());
                                auto& [current, total] = space[groupId];
                                total += id.BlobSize();
                                if (id.Generation() == generation) {
                                    current += id.BlobSize();
                                }
                            },
                            [&](TS3Locator) {}
                        };
                        callback(key);
                    });

                    for (const auto& [groupId, _] : Self->SpaceMonitor->Groups) {
                        space.try_emplace(groupId);
                    }

                    for (const auto& [groupId, value] : space) {
                        const auto& [current, total] = value;
                        TABLER() {
                            TABLED() { Stream << groupId; }
                            TABLED() { Stream << FormatByteSize(current); }
                            TABLED() { Stream << FormatByteSize(total); }

                            const auto it = Self->SpaceMonitor->Groups.find(groupId);
                            if (it != Self->SpaceMonitor->Groups.end()) {
                                const auto& groupInfo = it->second;
                                TABLED() {
                                    Stream << groupInfo.StatusFlags.ToString();
                                }
                                TABLED() {
                                    if (groupInfo.ApproximateFreeSpaceShare) {
                                        Stream << Sprintf("%.1f %%", 100 * groupInfo.ApproximateFreeSpaceShare);
                                    } else {
                                        Stream << "<unknown>";
                                    }
                                }
                            } else {
                                TABLED() {}
                                TABLED() {}
                            }
                        }
                    }
                }
            }
        }

        void Complete(const TActorContext&) override {
            TActivationContext::Send(IEventHandle::Create(Request->Sender, Self->SelfId(), new NMon::TEvRemoteHttpInfoRes(
                Stream.Str()), 0, Request->Cookie));
        }
    };

    class TBlobDepot::TTxMonS3Config : public NTabletFlatExecutor::TTransactionBase<TBlobDepot> {
        std::unique_ptr<NMon::TEvRemoteHttpInfo::THandle> Request;
        TStringStream Stream;

    public:
        TTxType GetTxType() const override { return NKikimrBlobDepot::TXTYPE_MON_DATA; }

        TTxMonS3Config(TBlobDepot *self, NMon::TEvRemoteHttpInfo::TPtr ev)
            : TTransactionBase(self)
            , Request(ev.Release())
        {}

        bool Execute(TTransactionContext& /*txc*/, const TActorContext&) override {
            HTML(Stream) {
                Stream << "<a href='app?TabletID=" << Self->TabletID() << "'>Back to main page</a>";
                DIV_CLASS("panel panel-info") {
                    DIV_CLASS("panel-heading") {
                        Stream << "S3 Configuration";
                    }
                    DIV_CLASS("panel-body") {
                        TABLE_CLASS("table") {
                            TABLEHEAD() {
                                TABLER() {
                                    TABLEH() { Stream << "Setting"; }
                                    TABLEH() { Stream << "Value"; }
                                }
                            }
                            TABLEBODY() {
                                // Check if S3 is configured
                                if (!Self->Config.HasS3BackendSettings()) {
                                    TABLER() {
                                        TABLED() { Stream << "Status"; }
                                        TABLED() { Stream << "S3 not configured"; }
                                    }
                                    return true;
                                }

                                const auto& s3BackendSettings = Self->Config.GetS3BackendSettings();

#define BD_MON_TABLE_ROW(key, value) \
        do { \
            TABLER() { \
                TABLED() { Stream << key ;} \
                TABLED() { Stream << (value); } \
            } \
        } while(false)

#define BD_MON_TABLE_ROW_WITH_FORMATTER(config, key, formatter) \
        do { \
            if (config.Has##key()) { \
                BD_MON_TABLE_ROW(#key, formatter(config.Get##key())); \
            } \
        } while(false)


                                if (!s3BackendSettings.HasSettings()) {
                                    BD_MON_TABLE_ROW("Status", "S3 settings not configured");
                                    return true;
                                }

                                const auto& s3Settings = s3BackendSettings.GetSettings();

                                TString mode;
                                if (s3BackendSettings.HasAsyncMode()) {
                                    mode = "Async";
                                } else if (s3BackendSettings.HasSyncMode()) {
                                    mode = "Sync";
                                } else {
                                    mode = "Unknown";
                                }
                                BD_MON_TABLE_ROW("Mode", mode);
                                if (Self->Config.HasBridgeGroupGeneration()) {
                                    BD_MON_TABLE_ROW("Bridge group generation", Self->Config.GetBridgeGroupGeneration());
                                    BD_MON_TABLE_ROW("Backup configuration revision", Self->Config.GetBackupConfigRevision());
                                }

                                auto id_formatter = [] (auto x) { return x; };

                                // Display async mode settings if applicable
                                if (s3BackendSettings.HasAsyncMode()) {
                                    const auto& asyncMode = s3BackendSettings.GetAsyncMode();

                                    auto formatBytePerSecond = [](ui64 bytes) -> TString {
                                        return FormatByteSize(bytes) + "/s";
                                    };

                                    BD_MON_TABLE_ROW_WITH_FORMATTER(asyncMode, MaxPendingBytes, FormatByteSize);
                                    BD_MON_TABLE_ROW_WITH_FORMATTER(asyncMode, ThrottleStartBytes, FormatByteSize);
                                    BD_MON_TABLE_ROW_WITH_FORMATTER(asyncMode, ThrottleMaxBytesPerSecond, formatBytePerSecond);
                                    BD_MON_TABLE_ROW("Cooling enabled", Self->IsDataCoolingEnabled() ? "yes" : "no");
                                    BD_MON_TABLE_ROW("HotTargetBytes", FormatByteSize(asyncMode.GetHotTargetBytes()));
                                    BD_MON_TABLE_ROW("TargetObjectBytes", FormatByteSize(asyncMode.GetTargetObjectBytes()));
                                    BD_MON_TABLE_ROW("RepackBelowLivePercent", asyncMode.GetRepackBelowLivePercent());
                                    BD_MON_TABLE_ROW("UploadPutsInFlight", asyncMode.GetUploadPutsInFlight());
                                    if (Self->Data->IsLoaded()) {
                                        const ui64 hot = Self->Data->GetTotalStoredDataSize();
                                        BD_MON_TABLE_ROW("Hot data", FormatByteSize(hot));
                                        BD_MON_TABLE_ROW("Hot data above target", FormatByteSize(hot - Min(hot, asyncMode.GetHotTargetBytes())));
                                        if (Self->IsHotWriteAdmissionEnabled()) {
                                            BD_MON_TABLE_ROW("Write headroom", FormatByteSize(Self->GetHotWriteHeadroom()));
                                            BD_MON_TABLE_ROW("Available write credit", FormatByteSize(Self->GetAvailableHotWriteBytes()));
                                        }
                                    }
                                }

                                BD_MON_TABLE_ROW("Endpoint", s3Settings.GetEndpoint());

                                TString schemeStr;
                                if (s3Settings.HasScheme()) {
                                    switch (s3Settings.GetScheme()) {
                                    case NKikimrSchemeOp::TS3Settings::HTTPS:
                                        schemeStr = "https";
                                        break;
                                    case NKikimrSchemeOp::TS3Settings::HTTP:
                                        schemeStr = "http";
                                        break;
                                    }
                                } else {
                                    schemeStr = "unspecified";
                                }
                                BD_MON_TABLE_ROW("Scheme", schemeStr);

                                BD_MON_TABLE_ROW("Bucket", s3Settings.GetBucket());

                                                                // Helper function to mask sensitive data
                                auto maskSensitive = [](const TString& value) -> TString {
                                    if (value.empty()) {
                                        return value;
                                    }
                                    if (value.size() <= 12) {
                                        return TString(4, '*');
                                    }
                                    return value.substr(0, 2) + "****" + value.substr(value.size() - 2);
                                };
                                BD_MON_TABLE_ROW("AccessKey", maskSensitive(s3Settings.GetAccessKey()));
                                BD_MON_TABLE_ROW("SecretKey", maskSensitive(s3Settings.GetSecretKey()));

                                BD_MON_TABLE_ROW_WITH_FORMATTER(s3Settings, Region, id_formatter);
                                BD_MON_TABLE_ROW_WITH_FORMATTER(s3Settings, StorageClass, Ydb::Export::ExportToS3Settings::StorageClass_Name);
                                BD_MON_TABLE_ROW_WITH_FORMATTER(s3Settings, UseVirtualAddressing, ToString);
                                BD_MON_TABLE_ROW_WITH_FORMATTER(s3Settings, VerifySSL, ToString);
                                BD_MON_TABLE_ROW_WITH_FORMATTER(s3Settings, ProxyHost, id_formatter);
                                BD_MON_TABLE_ROW_WITH_FORMATTER(s3Settings, ProxyPort, id_formatter);
                                BD_MON_TABLE_ROW_WITH_FORMATTER(s3Settings, ConnectionTimeoutMs, id_formatter);
                                BD_MON_TABLE_ROW_WITH_FORMATTER(s3Settings, RequestTimeoutMs, id_formatter);
                                BD_MON_TABLE_ROW_WITH_FORMATTER(s3Settings, HttpRequestTimeoutMs, id_formatter);
                                BD_MON_TABLE_ROW_WITH_FORMATTER(s3Settings, ExecutorThreadsCount, id_formatter);
                                BD_MON_TABLE_ROW_WITH_FORMATTER(s3Settings, MaxConnectionsCount, id_formatter);
                            }
                        }
                    }
                }
            }

            return true;
        }

        void Complete(const TActorContext&) override {
            TActivationContext::Send(IEventHandle::Create(Request->Sender, Self->SelfId(), new NMon::TEvRemoteHttpInfoRes(
                Stream.Str()), 0, Request->Cookie));
        }
    };

    bool TBlobDepot::OnRenderAppHtmlPage(NMon::TEvRemoteHttpInfo::TPtr ev, const TActorContext&) {
        if (!Executor() || !Executor()->GetStats().IsActive) {
            return false;
        } else if (!ev) {
            return true;
        }

        TStringStream s;

        const TCgiParameters& cgi = ev->Get()->Cgi();

        if (cgi.Has("json")) {
            JsonHandler.ProcessRenderPage(cgi, ev->Sender, ev->Cookie);
            return true;
        } else if (cgi.Has("page")) {
            const TString& page = cgi.Get("page");
            if (page == "data") {
                Execute(std::make_unique<TTxMonData>(this, ev));
                return true;
            } if (page == "s3config") {
                Execute(std::make_unique<TTxMonS3Config>(this, ev));
                return true;
            } else {
                Send(ev->Sender, new NMon::TEvRemoteBinaryInfoRes(TStringBuilder()
                    << "HTTP/1.1 403 Page not found\r\n"
                    << "Content-Type: text/html\r\n"
                    << "Connection: close\r\n"
                    << "\r\n"
                    << "<html><body>Page " << page << " is not found</body></html>"), ev->Cookie);
                return true;
            }
        } else {
            TString nonce = NActors::NMon::GenerateCspNonce();
            RenderMainPage(s, nonce);
            auto* res = new NMon::TEvRemoteHttpInfoRes(s.Str());
            res->Nonce = nonce;
            Send(ev->Sender, res, 0, ev->Cookie);
            return true;
        }
    }

    void TBlobDepot::RenderMainPage(IOutputStream& s, const TString& nonce) {
        HTML(s) {
            if (S3Manager) {
                s << "<a href='app?TabletID=" << TabletID() << "&page=s3config'>S3 config</a><br>";
            }

            s << "<a href='app?TabletID=" << TabletID() << "&page=data'>Contained data</a><br>";

            s << "<script nonce='" << nonce << "'>";
            s << R"(
function ready() {
    doFetch();
}

function doFetch(gen, sequence) {
    var p = {
        "TabletID": ")" << TabletID() << R"(",
        "json": 1,
        "pretty": 1
    };
    if (gen !== undefined) {
        p.generation = gen;
    }
    if (sequence !== undefined) {
        p.sequence = sequence;
    }
    const params = new URLSearchParams(p);
    var url = "app?" + params.toString();
    fetch(url)
        .then((r) => {
            try {
                return r.json();
            } catch {
                document.getElementById("error").textContent = "failed to fetch JSON";
            }
        })
        .then((json) => { processJson(json); });
}

function processJson(json) {
    //console.log("received " + JSON.stringify(json));
    if (json.error !== undefined) {
        alert("json error: " + json.error);
        location.reload();
        return;
    } else if (!json.no_change) {
        var data = json.data;
        if (data !== undefined) {
            for (const key in data) {
                var elem = document.getElementById(key);
                if (elem) {
                    elem.textContent = data[key];
                } else {
                    console.log("element not found: " + key);
                }
            }
        }
    }
    doFetch(json.generation, json.sequence);
}

document.addEventListener("DOMContentLoaded", ready);
</script>
)";

#define UP(NAME, VALUE) "<div class=synced id=" << NAME << '>' << VALUE << "</div>"

            s << "<strong><font color='red'><div id='error'/></font></strong>";

            DIV_CLASS("panel panel-info") {
                DIV_CLASS("panel-heading") {
                    s << "Stats";
                }
                DIV_CLASS("panel-body") {
                    KEYVALUE_TABLE({
                        KEYVALUE_UP("Data, bytes", "data", FormatByteSize(Data->GetTotalStoredDataSize()));
                        KEYVALUE_UP("Data in S3, bytes", "data_s3", FormatByteSize(Data->GetTotalS3DataSize()));
                        KEYVALUE_UP("Live S3 ranges, bytes", "s3_live_range_bytes", FormatByteSize(Data->GetTotalS3LiveBytes()));
                        KEYVALUE_UP("Hot write credits, bytes", "hot_write_credit_bytes", FormatByteSize(
                            TabletCounters->Simple()[NKikimrBlobDepot::COUNTER_HOT_WRITE_CREDIT_BYTES].Get()));
                        KEYVALUE_UP("Hot write waiters", "hot_write_waiters",
                            TabletCounters->Simple()[NKikimrBlobDepot::COUNTER_HOT_WRITE_WAITERS].Get());
                        KEYVALUE_UP("Cooling uploads in flight", "cooling_uploads_in_flight",
                            TabletCounters->Simple()[NKikimrBlobDepot::COUNTER_COOLING_UPLOADS_IN_FLIGHT].Get());
                        KEYVALUE_UP("Cooling upload failures", "cooling_upload_failures",
                            TabletCounters->Cumulative()[NKikimrBlobDepot::COUNTER_COOLING_UPLOAD_FAILURES].Get());
                        KEYVALUE_UP("Trash in flight, bytes", "trash_in_flight", FormatByteSize(Data->GetInFlightTrashSize()));
                        KEYVALUE_UP("Loaded trash pending, bytes", "trash_pending", FormatByteSize(Data->GetTotalStoredTrashSize()));

                        std::vector<ui32> groups;
                        for (const auto& [groupId, _] : Groups) {
                            groups.push_back(groupId);
                        }
                        std::sort(groups.begin(), groups.end());
                        for (const ui32 groupId : groups) {
                            TGroupInfo& group = Groups[groupId];
                            KEYVALUE_UP(TStringBuilder() << "Data in GroupId# " << groupId << ", bytes",
                                TStringBuilder() << 'g' << groupId, FormatByteSize(group.AllocatedBytes));
                        }
                    })
                }
            }

            if (Configured && Config.GetIsDecommittingGroup()) {
                DIV_CLASS("panel panel-info") {
                    DIV_CLASS("panel-heading") {
                        s << "Decommission";
                    }
                    DIV_CLASS("panel-body") {
                        KEYVALUE_TABLE({
                            if (Config.HasRecommissionGeneration() && !Config.GetCancelRecommission()) {
                                KEYVALUE_UP("Restore generation", "r.generation", Config.GetRecommissionGeneration());
                                KEYVALUE_UP("Restore phase", "r.phase", GetRecommissionPhase());
                                KEYVALUE_UP("Restored bytes on this boot", "r.copied", FormatByteSize(RecommissionBytesCopied));
                                KEYVALUE_UP("Restore bytes in flight", "r.pending", FormatByteSize(RecommissionBytesInFlight));
                                KEYVALUE_UP("Catch-up passes", "r.passes", RecommissionCatchUpPasses);
                                KEYVALUE_UP("Pending changes", "r.changes", GetRecommissionChanges());
                                KEYVALUE_UP("Restore error", "r.error", "");
                            }
                            KEYVALUE_UP("Decommit state", "d.state", DecommitState);
                            KEYVALUE_UP("Assimilator state", "d.running", GroupAssimilatorId ? "running" : "stopped");
                            KEYVALUE_UP("Last assimilated blob id", "d.last_assimilated_blob_id",
                                Data->LastAssimilatedBlobId ?  Data->LastAssimilatedBlobId->ToString() : "<null>");
                            KEYVALUE_UP("Skip blocks up to", "d.skip_blocks_up_to",
                                AsStats.SkipBlocksUpTo ? ToString(*AsStats.SkipBlocksUpTo) : "<null>");
                            KEYVALUE_UP("Skip barriers up to", "d.skip_barriers_up_to",
                                AsStats.SkipBarriersUpTo ? TStringBuilder() << std::get<0>(*AsStats.SkipBarriersUpTo)
                                << ':' << (int)std::get<1>(*AsStats.SkipBarriersUpTo) : "<null>"_sb);
                            KEYVALUE_UP("Skip blobs up to", "d.skip_blobs_up_to",
                                AsStats.SkipBlobsUpTo ? AsStats.SkipBlobsUpTo->ToString() : "<null>");
                            KEYVALUE_UP("Copy iteration", "d.copy_iteration", AsStats.CopyIteration);
                            KEYVALUE_UP("Bytes to copy", "d.bytes_to_copy", FormatByteSize(AsStats.BytesToCopy));
                            KEYVALUE_UP("Bytes already copied", "d.bytes_copied", FormatByteSize(AsStats.BytesCopied));
                            KEYVALUE_UP("Copy speed, bytes per second", "d.copy_speed", FormatByteSize(AsStats.CopySpeed) + "/s");
                            KEYVALUE_UP("Copy time remaining", "d.copy_time_remaining", AsStats.CopyTimeRemaining);
                            KEYVALUE_UP("Last read blob id", "d.last_read_blob_id", AsStats.LastReadBlobId);
                            KEYVALUE_UP("Latest successful get", "d.latest_ok_get", AsStats.LatestOkGet);
                            KEYVALUE_UP("Latest erroneous get", "d.latest_error_get", AsStats.LatestErrorGet);
                            KEYVALUE_UP("Latest successful put", "d.latest_ok_put", AsStats.LatestOkPut);
                            KEYVALUE_UP("Latest erroneous put", "d.latest_error_put", AsStats.LatestErrorPut);
                            KEYVALUE_UP("Blobs read with OK", "d.blobs_read_ok", AsStats.BlobsReadOk);
                            KEYVALUE_UP("Blobs read with NODATA", "d.blobs_read_nodata", AsStats.BlobsReadNoData);
                            KEYVALUE_UP("Blobs read with error", "d.blobs_read_error", AsStats.BlobsReadError);
                            KEYVALUE_UP("Blobs put with OK", "d.blobs_put_ok", AsStats.BlobsPutOk);
                            KEYVALUE_UP("Blobs put with error", "d.blobs_put_error", AsStats.BlobsPutError);
                            KEYVALUE_UP("CollectGarbage in flight", "d.collect_garbage_in_flight", AsStats.CollectGarbageInFlight);
                            KEYVALUE_UP("CollectGarbage queue", "d.collect_garbage_queue", AsStats.CollectGarbageQueue);
                            KEYVALUE_UP("CollectGarbage OK", "d.collect_garbage_ok", AsStats.CollectGarbageOK);
                            KEYVALUE_UP("CollectGarbage error", "d.collect_garbage_error", AsStats.CollectGarbageError);
                        })
                    }
                }
            }

            if (MoveData.IsInProgress()) {
                DIV_CLASS("panel panel-info") {
                    auto formatGroups = [](const THashSet<ui32>& groups) {
                        TStringStream str;
                        for (const ui32 groupId : groups) {
                            str << groupId << " ";
                        }
                        return str.Str();
                    };
                    auto formatPhase = [](TMoveDataState::EPhase phase) {
                        switch (phase) {
                            case TMoveDataState::EPhase::Idle:
                                return "Idle";
                            case TMoveDataState::EPhase::ScanningIndex:
                                return "Scanning index";
                            case TMoveDataState::EPhase::CopyingBlob:
                                return "Copying blob";
                            case TMoveDataState::EPhase::UpdatingIndex:
                                return "Updating index";
                            case TMoveDataState::EPhase::PreparingTrashCheck:
                                return "Preparing trash check";
                            case TMoveDataState::EPhase::CheckingTrash:
                                return "Checking trash";
                            case TMoveDataState::EPhase::Vacuum:
                                return "Vacuum";
                        }
                    };
                    auto formatLocator = [](const NKikimrBlobDepot::TBlobLocator& locator) {
                        return TStringBuilder() << locator.GetGroupId()
                            << " " << TBlobSeqId::FromProto(locator.GetBlobSeqId()).ToString();
                    };
                    DIV_CLASS("panel-heading") {
                        s << "Move data operation";
                    }
                    const auto& state = MoveData;
                    DIV_CLASS("panel-body") {
                        KEYVALUE_TABLE({
                            KEYVALUE_P("State", formatPhase(state.Phase));
                            KEYVALUE_P("Groups", formatGroups(state.Groups));
                            KEYVALUE_P("Key", state.Key ? TData::TKey::FromBinaryKey(*state.Key, Config).MakeTextualKey() : "<null>");
                            KEYVALUE_P("Value chain index", state.ValueChainIndex);
                            KEYVALUE_P("Value version", state.ValueVersion);
                            KEYVALUE_P("Record touched", state.RecordTouched ? "true" : "false");
                            KEYVALUE_P("Needs another pass", state.NeedsAnotherPass ? "true" : "false");
                            KEYVALUE_P("Blob id", state.BlobId.ToString());
                            KEYVALUE_P("Blob locator", formatLocator(state.BlobLocator));
                            KEYVALUE_P("New blob locator", formatLocator(state.NewBlobLocator));
                            KEYVALUE_P("New blob seq id", state.NewBlobSeqId.ToString());
                            KEYVALUE_P("Blob id to new locator count", state.BlobIdToNewLocator.size());
                            KEYVALUE_P("Protected blob seq ids count", state.ProtectedBlobSeqIds.size());
                            KEYVALUE_P("Records scanned", state.RecordsScanned);
                        })
                    }
                }
            }

            // These two tables are rendered once per page load (they are not part of the incremental JSON
            // refresh above), which is enough: they exist to answer "who is pinning garbage collection" and
            // "who is holding the S3 write slots" when a tablet looks stuck.
            DIV_CLASS("panel panel-info") {
                DIV_CLASS("panel-heading") {
                    s << "Channels";
                }
                DIV_CLASS("panel-body") {
                    const ui32 generation = Executor()->Generation();
                    TABLE_CLASS("table") {
                        TABLEHEAD() {
                            TABLER() {
                                TABLEH() { s << "channel"; }
                                TABLEH() { s << "group"; }
                                TABLEH() { s << "kind"; }
                                TABLEH() { s << "NextBlobSeqId"; }
                                TABLEH() { s << "given id ranges"; }
                                TABLEH() { s << "commits in flight"; }
                                TABLEH() { s << "assimilated in flight"; }
                                TABLEH() { s << "least expected blob id"; }
                            }
                        }
                        TABLEBODY() {
                            for (const TChannelInfo& channel : Channels) {
                                if (!channel.KindPtr) {
                                    continue; // system channel, no blobs of ours there
                                }
                                TABLER() {
                                    TABLED() { s << int(channel.Index); }
                                    TABLED() { s << channel.GroupId; }
                                    TABLED() { s << NKikimrBlobDepot::TChannelKind::E_Name(channel.ChannelKind); }
                                    TABLED() { s << channel.NextBlobSeqId; }
                                    TABLED() {
                                        if (channel.GivenIdRanges.IsEmpty()) {
                                            s << "-";
                                        } else {
                                            s << channel.GivenIdRanges.GetNumAvailableItems() << " item(s), min "
                                                << channel.GivenIdRanges.GetMinimumValue();
                                        }
                                    }
                                    TABLED() {
                                        s << channel.SequenceNumbersInFlight.size();
                                        if (!channel.SequenceNumbersInFlight.empty()) {
                                            s << ", min " << *channel.SequenceNumbersInFlight.begin();
                                        }
                                    }
                                    TABLED() {
                                        s << channel.AssimilatedBlobsInFlight.size();
                                        if (!channel.AssimilatedBlobsInFlight.empty()) {
                                            s << ", min " << *channel.AssimilatedBlobsInFlight.begin();
                                        }
                                    }
                                    TABLED() { s << channel.PeekLeastExpectedBlobId(generation).ToString(); }
                                }
                            }
                        }
                    }
                }
            }

            DIV_CLASS("panel panel-info") {
                DIV_CLASS("panel-heading") {
                    s << "Agents";
                }
                DIV_CLASS("panel-body") {
                    TABLE_CLASS("table") {
                        TABLEHEAD() {
                            TABLER() {
                                TABLEH() { s << "node"; }
                                TABLEH() { s << "state"; }
                                TABLEH() { s << "instance id"; }
                                TABLEH() { s << "given id ranges"; }
                                TABLEH() { s << "steps to invalidate"; }
                                TABLEH() { s << "push requests in flight"; }
                                TABLEH() { s << "blocks to deliver"; }
                                TABLEH() { s << "S3 writes in flight"; }
                            }
                        }
                        TABLEBODY() {
                            std::vector<ui32> nodeIds;
                            for (const auto& [nodeId, _] : Agents) {
                                nodeIds.push_back(nodeId);
                            }
                            std::sort(nodeIds.begin(), nodeIds.end());
                            for (const ui32 nodeId : nodeIds) {
                                const TAgent& agent = Agents.find(nodeId)->second;
                                TABLER() {
                                    TABLED() { s << nodeId; }
                                    TABLED() {
                                        if (agent.Connection) {
                                            s << "connected";
                                        } else if (agent.ExpirationTimestamp == TInstant::Max()) {
                                            s << "disconnected";
                                        } else {
                                            s << "disconnected, expires at " << agent.ExpirationTimestamp;
                                        }
                                    }
                                    TABLED() {
                                        if (agent.AgentInstanceId) {
                                            s << *agent.AgentInstanceId;
                                        } else {
                                            s << "-";
                                        }
                                    }
                                    TABLED() {
                                        std::map<ui8, const TGivenIdRange*> ranges;
                                        for (const auto& [channel, range] : agent.GivenIdRanges) {
                                            if (!range.IsEmpty()) {
                                                ranges.emplace(channel, &range);
                                            }
                                        }
                                        if (ranges.empty()) {
                                            s << "-";
                                        } else {
                                            for (const auto& [channel, range] : ranges) {
                                                s << "ch" << int(channel) << ": "
                                                    << range->GetNumAvailableItems() << " item(s), min "
                                                    << range->GetMinimumValue() << "<br/>";
                                            }
                                        }
                                    }
                                    TABLED() {
                                        std::map<ui8, ui32> steps(agent.InvalidatedStepInFlight.begin(),
                                            agent.InvalidatedStepInFlight.end());
                                        if (steps.empty()) {
                                            s << "-";
                                        } else {
                                            for (const auto& [channel, step] : steps) {
                                                s << "ch" << int(channel) << ": " << step << "<br/>";
                                            }
                                        }
                                    }
                                    TABLED() { s << agent.InvalidateStepRequests.size(); }
                                    TABLED() { s << agent.BlockToDeliver.size(); }
                                    TABLED() { s << agent.S3WritesInFlight.size(); }
                                }
                            }
                        }
                    }
                }
            }

            DIV_CLASS("panel panel-info") {
                DIV_CLASS("panel-heading") {
                    s << "Data";
                }
                DIV_CLASS("panel-body") {
                    Data->RenderMainPage(s);
                }
            }
        }
    }

    NJson::TJsonValue TBlobDepot::RenderJson(bool pretty) {
        NJson::TJsonMap json;

        const auto formatSize = [&](ui64 size) -> NJson::TJsonValue {
            if (pretty) {
                return FormatByteSize(size);
            } else {
                return size;
            }
        };

        const auto trashLoadState = TData::TrashLoadStateToString(Data->GetTrashLoadState());

        NJson::TJsonMap data{
            {"data", formatSize(Data->GetTotalStoredDataSize())},
            {"data_s3", formatSize(Data->GetTotalS3DataSize())},
            {"s3_live_range_bytes", formatSize(Data->GetTotalS3LiveBytes())},
            {"hot_write_credit_bytes", formatSize(TabletCounters->Simple()[NKikimrBlobDepot::COUNTER_HOT_WRITE_CREDIT_BYTES].Get())},
            {"hot_write_waiters", TabletCounters->Simple()[NKikimrBlobDepot::COUNTER_HOT_WRITE_WAITERS].Get()},
            {"cooling_uploads_in_flight", TabletCounters->Simple()[NKikimrBlobDepot::COUNTER_COOLING_UPLOADS_IN_FLIGHT].Get()},
            {"cooling_upload_failures", TabletCounters->Cumulative()[NKikimrBlobDepot::COUNTER_COOLING_UPLOAD_FAILURES].Get()},
            {"trash_in_flight", formatSize(Data->GetInFlightTrashSize())},
            {"trash_pending", formatSize(Data->GetTotalStoredTrashSize())},
            {"trash_load_state", trashLoadState},
            {"loaded_trash_blobs", Data->GetLoadedTrashRecords()},
        };

        for (const auto& [groupId, group] : Groups) {
            data[TStringBuilder() << 'g' << groupId] = formatSize(group.AllocatedBytes);
        }

        if (Configured && Config.GetIsDecommittingGroup()) {
            data["d.running"] = GroupAssimilatorId ? "running" : "stopped";
            data["d.state"] = TStringBuilder() << DecommitState;
            data["d.last_assimilated_blob_id"] = Data->LastAssimilatedBlobId ? Data->LastAssimilatedBlobId->ToString() : "<null>";
            AsStats.ToJson(data, pretty);
            if (Config.HasRecommissionGeneration() && !Config.GetCancelRecommission()) {
                data["r.generation"] = Config.GetRecommissionGeneration();
                data["r.phase"] = GetRecommissionPhase();
                data["r.copied"] = formatSize(RecommissionBytesCopied);
                data["r.pending"] = formatSize(RecommissionBytesInFlight);
                data["r.passes"] = RecommissionCatchUpPasses;
                data["r.changes"] = GetRecommissionChanges();
                data["r.error"] = RecommissionError;
            }
        }

        json["data"] = std::move(data);

        return json;
    }

    TJsonHandler::TJsonHandler(TRenderJson renderJson, ui32 timerEv, ui32 updateEv)
        : RenderJson(renderJson)
        , TimerEv(timerEv)
        , UpdateEv(updateEv)
    {}

    void TJsonHandler::Setup(TActorId selfId, ui32 generation) {
        SelfId = selfId;
        Generation = generation;
    }

    void TJsonHandler::ProcessRenderPage(const TCgiParameters& cgi, TActorId sender, ui64 cookie) {
        const TMonotonic now = TActivationContext::Monotonic();

        auto issueResponse = [&](const NJson::TJsonValue& json) {
            TStringStream s;
            NJson::WriteJson(&s, &json);
            TActivationContext::Send(IEventHandle::Create(sender, SelfId, new NMon::TEvRemoteJsonInfoRes(s.Str()), 0, cookie));
        };

        auto issueError = [&](TString message) {
            issueResponse(NJson::TJsonMap{{"error", std::move(message)}});
        };

        if (!cgi.Has("pretty")) {
            return issueResponse(RenderJson(false));
        }

        UpdateHistory(now);

        if (cgi.Has("generation")) {
            ui32 gen;
            if (!TryFromString(cgi.Get("generation"), gen)) {
                return issueError("incorrect 'generation' parameter");
            } else if (gen != Generation) {
                return issueError("generation mismatch");
            }
        }

        if (cgi.Has("sequence")) {
            ui64 seq;
            if (!TryFromString(cgi.Get("sequence"), seq)) {
                return issueError("incorrect 'sequence' parameter");
            } else if (seq == Sequence) {
                const TMonotonic when = now + LongPollTimeout;
                LongPolls.emplace_back(TJsonHandler::TLongPoll{when, sender, cookie, seq});
                if (!LongPollTimerPending) {
                    TActivationContext::Schedule(when, IEventHandle::Create(TimerEv, 0, SelfId, {}, nullptr, 0));
                    LongPollTimerPending = true;
                }
                return;
            } else {
                return IssueResponse({TMonotonic(), sender, cookie, seq});
            }
        }

        IssueResponse({TMonotonic(), sender, cookie, 0});
    }

    void TJsonHandler::Invalidate() {
        Invalid = true;
        if (!LongPolls.empty() && !UpdateTimerPending) {
            const TMonotonic when = LastUpdatedTimestamp + UpdateTimeout;
            TActivationContext::Schedule(when, IEventHandle::Create(UpdateEv, 0, SelfId, {}, nullptr, 0));
            UpdateTimerPending = true;
        }
    }

    void TJsonHandler::HandleTimer() {
        Y_ABORT_UNLESS(LongPollTimerPending);

        NJson::TJsonMap json{{"no_change", true}, {"generation", Generation}, {"sequence", Sequence}};
        TStringStream s;
        NJson::WriteJson(&s, &json);

        const TMonotonic now = TActivationContext::Monotonic();
        for (; !LongPolls.empty() && LongPolls.front().When <= now; LongPolls.pop_front()) {
            const auto& item = LongPolls.front();
            TActivationContext::Send(IEventHandle::Create(item.Sender, SelfId, new NMon::TEvRemoteJsonInfoRes(s.Str()), 0, item.Cookie));
        }

        if (LongPolls.empty()) {
            LongPollTimerPending = false;
        } else {
            TActivationContext::Schedule(LongPolls.front().When, IEventHandle::Create(TimerEv, 0, SelfId, {}, nullptr, 0));
        }
    }

    void TJsonHandler::HandleUpdate() {
        Y_ABORT_UNLESS(UpdateTimerPending);
        UpdateTimerPending = false;
        if (!LongPolls.empty()) {
            UpdateHistory(TActivationContext::Monotonic());
        }
    }

    void TJsonHandler::UpdateHistory(TMonotonic now) {
        if (LastUpdatedTimestamp + UpdateTimeout <= now && Invalid) {
            NJson::TJsonValue json = RenderJson(true);
            json["generation"] = Generation;
            json["sequence"] = Sequence;
            if (History.empty() || json != History.back().Json) {
                json["sequence"] = ++Sequence;
                History.emplace_back(THistory{Sequence, std::move(json)});
                while (History.size() > 3) {
                    History.pop_front();
                }

                TStringStream s;
                NJson::WriteJson(&s, &History.back().Json);

                for (const auto& lp : LongPolls) {
                    IssueResponse(lp);
                }
                LongPolls.clear();
            }

            LastUpdatedTimestamp = now;
            Invalid = false;
        }
        if (Invalid && !UpdateTimerPending) {
            const TMonotonic when = LastUpdatedTimestamp + UpdateTimeout;
            TActivationContext::Schedule(when, IEventHandle::Create(UpdateEv, 0, SelfId, {}, nullptr, 0));
            UpdateTimerPending = true;
        }
    }

    void TJsonHandler::IssueResponse(const TLongPoll& lp) {
        const NJson::TJsonValue *base = nullptr;

        if (lp.BaseSequence) {
            auto comp = [](const THistory& item, ui64 sequence) { return item.Sequence < sequence; };
            auto it = std::lower_bound(History.begin(), History.end(), lp.BaseSequence, comp);
            if (it != History.end() && it->Sequence == lp.BaseSequence) {
                base = &it->Json;
            }
        }

        Y_ABORT_UNLESS(!History.empty());

        auto issueResponse = [&](const NJson::TJsonValue& json) {
            TStringStream s;
            NJson::WriteJson(&s, &json);
            TActivationContext::Send(IEventHandle::Create(lp.Sender, SelfId, new NMon::TEvRemoteJsonInfoRes(s.Str()), 0,
                lp.Cookie));
        };

        if (base) {
            NJson::TJsonValue response = History.back().Json;
            const auto& baseMap = (*base)["data"].GetMapSafe();
            auto& map = response["data"].GetMapSafe();
            for (auto it = map.begin(); it != map.end(); ) {
                if (const auto jt = baseMap.find(it->first); jt != baseMap.end() && jt->second == it->second) {
                    map.erase(it++);
                } else {
                    ++it;
                }
            }
            issueResponse(response);
        } else {
            issueResponse(History.back().Json);
        }
    }

} // NKikimr::NBlobDepot
