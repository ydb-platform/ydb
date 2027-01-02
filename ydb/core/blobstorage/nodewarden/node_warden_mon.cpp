#include "node_warden_impl.h"

#include <ydb/core/blobstorage/groupinfo/blobstorage_groupinfo.h>

#include <ydb/core/blobstorage/syncer/syncer.h>

#include <ydb/core/util/format.h>

#include <ydb/library/pdisk_io/file_params.h>
#include <library/cpp/json/json_writer.h>

#include <util/string/split.h>
#include <util/string/strip.h>

using namespace NKikimr;
using namespace NStorage;

void TNodeWarden::Handle(NMon::TEvHttpInfo::TPtr &ev) {
    const TCgiParameters &cgi = ev->Get()->Request.GetParams();

    if (cgi.Get("page") == "distconf") {
        TActivationContext::Send(ev->Forward(DistributedConfigKeeperId));
        return;
    } else if (cgi.Get("page") == "localrecoverybroker") {
        TActivationContext::Send(ev->Forward(MakeBlobStorageLocalRecoveryBrokerID()));
        return;
    } else if (cgi.Get("page") == "startupdatasyncbroker") {
        TActivationContext::Send(ev->Forward(MakeBlobStorageStartupDataSyncBrokerID()));
        return;
    }

    TStringBuf pathInfo = ev->Get()->Request.GetPathInfo();
    TStringStream out;
    std::unique_ptr<NMon::TEvHttpInfoRes> result;
    if (pathInfo.StartsWith("/json")) {
        if (pathInfo.EndsWith("all")) {
        } else if (pathInfo.EndsWith("groups")) {
            std::set<ui32> groupsIds;
            if (cgi.Has("ids")) {
                StringSplitter(cgi.Get("ids")).SplitBySet(" ,;\n").SkipEmpty().Consume([&](TStringBuf token) {
                    i64 groupId = FromStringWithDefault<i64>(StripString(token), -1);
                    if (groupId != -1) {
                        groupsIds.emplace(groupId);
                    }
                });
            }
            RenderJsonGroupInfo(out, groupsIds);
        }
        result = NActors::MakeEventUnique<NMon::TEvHttpInfoRes>(NMonitoring::HTTPOKJSON + out.Str(), 0,
                NMon::IEvHttpInfoRes::EContentType::Custom);
    } else {
        RenderWholePage(out);
        result = NActors::MakeEventUnique<NMon::TEvHttpInfoRes>(out.Str());
    }
    Send(ev->Sender, result.release());
}

void TNodeWarden::RenderJsonGroupInfo(IOutputStream& out, const std::set<ui32>& groupIds) {
    std::set<ui32> allGroups;
    if (groupIds.empty()) {
        allGroups.insert(EjectedGroups.begin(), EjectedGroups.end());
        for (const auto& [groupId, _] : Groups) {
            allGroups.emplace(groupId);
        }
    }

    NJson::TJsonArray array;
    for (auto& groupId : (!groupIds.empty() ? groupIds : allGroups)) {
        NJson::TJsonValue groupInfo;

        groupInfo["GroupId"] = groupId;

        if (EjectedGroups.count(groupId)) {
            groupInfo["Status"] = "ejected";
        } else {
            TGroupRecord& group = Groups[groupId];
            groupInfo["Status"] = group.ProxyId ? "started" : "stopped";

            if (const auto& info = group.Info) {
                groupInfo["Generation"] = info->GroupGeneration;
                groupInfo["ErasureType"] = info->Type.ToString();
                groupInfo["EncryptionMode"] = TStringBuilder() << info->GetEncryptionMode();
                groupInfo["LifeCyclePhase"] = TStringBuilder() << info->GetLifeCyclePhase();

                NJson::TJsonArray vdisks;
                for (ui32 i = 0; i < info->GetTotalVDisksNum(); ++i) {
                    vdisks.AppendValue(info->GetVDiskId(i).ToString());
                }
                groupInfo["VDisks"] = std::move(vdisks);
            }
        }

        array.AppendValue(std::move(groupInfo));
    }
    NJson::WriteJson(&out, &array);
}

void TNodeWarden::RenderWholePage(IOutputStream& out) {
    HTML (out) {
        out << R"__(
            <style>
                table.oddgray > tbody > tr:nth-child(odd) {
                    background-color: #f0f0f0;
                }
            </style>
            )__";

        TAG(TH2) { out << "NodeWarden on node " << LocalNodeId; }

        TAG(TH3) {
            DIV() {
                out << "<a href=\"?page=distconf\">Distributed Config Keeper</a>";
            }
        }

        TAG(TH3) { out << "VDisk Brokers"; }
        DIV() {
            out << "<a href=\"?page=localrecoverybroker\">VDisk Local Recovery Broker</a><br>";
            out << "<a href=\"?page=startupdatasyncbroker\">VDisk Startup Data Sync Broker</a>";
        }

        TAG(TH3) { out << "StorageConfig"; }
        DIV() {
            out << "<p>Self-management enabled: " << (SelfManagementEnabled ? "yes" : "no") << "</p>";
            out << "<pre>";
            OutputPrettyMessage(out, *StorageConfig);
            out << "</pre>";
        }

        TAG(TH3) { out << "Static service set"; }
        DIV() {
            out << "<pre>";
            OutputPrettyMessage(out, StaticServices);
            out << "</pre>";
        }

        TAG(TH3) { out << "Dynamic service set"; }
        DIV() {
            out << "<pre>";
            OutputPrettyMessage(out, DynamicServices);
            out << "</pre>";
        }

        RenderLocalDrives(out);

        TAG(TH3) { out << "PDisks"; }
        TABLE_CLASS("table oddgray") {
            TABLEHEAD() {
                TABLER() {
                    TABLEH() { out << "Id (NodeId, PDiskId)"; }
                    TABLEH() { out << "Path"; }
                    TABLEH() { out << "Guid"; }
                    TABLEH() { out << "Category"; }
                    TABLEH() { out << "Temporary"; }
                    TABLEH() { out << "Pending"; }
                    TABLEH() { out << "PDiskConfig warning"; }
                }
            }
            TABLEBODY() {
                for (auto& [key, value] : LocalPDisks) {
                    TString pending;
                    if (const auto it = PDiskByPath.find(value.Record.GetPath()); it != PDiskByPath.end()) {
                        if (it->second.Pending) {
                            pending = TStringBuilder() << "PDiskId# " << it->second.Pending->GetPDiskID();
                        } else {
                            pending = "<none>";
                        }
                    } else {
                        pending = "<path not found>"; // this is strange
                    }

                    TABLER() {
                        TABLED() { out << "[" << key.NodeId << ":" << key.PDiskId << "]"; }
                        TABLED() { out << value.Record.GetPath(); }
                        TABLED() { out << value.Record.GetPDiskGuid(); }
                        TABLED() { out << value.Record.GetPDiskCategory(); }
                        TABLED() { out << value.Temporary; }
                        TABLED() { out << pending; }
                        TABLED() { out << value.PDiskConfigWarning; }
                    }
                }
            }
        }
        if (!PDiskRestartInFlight.empty()) {
            DIV() {
                out << "PDiskRestartInFlight# [";
                for (const auto& item : PDiskRestartInFlight) {
                    out << "pdiskId:" << item.first << " -> needsAnotherRestart: " << item.second.RequiresAnotherRestart
                        << " phase: " << (item.second.Phase == TPDiskRestart::EPhase::WaitingForDDisks ? "waiting for DDisks" : "restart sent")
                        << " waitingFor: " << FormatList(item.second.WaitingFor) << ", ";
                }
                out << "]";
            }
        }
        if (!PDisksWaitingToStart.empty()) {
            DIV() {
                out << "PDisksWaitingToStart# " << FormatList(PDisksWaitingToStart);
            }
        }

        TAG(TH3) { out << "VDisks"; }
        TABLE_CLASS("table oddgray") {
            TABLEHEAD() {
                TABLER() {
                    TABLEH() { out << "Location"; }
                    TABLEH() { out << "VDiskId"; }
                    TABLEH() { out << "Running"; }
                    TABLEH() { out << "StoragePoolName"; }
                    TABLEH() { out << "DonorMode"; }
                    TABLEH() { out << "CurrentStatus"; }
                    TABLEH() { out << "ReportedVDiskStatus"; }
                }
            }
            TABLEBODY() {
                for (auto& [key, value] : LocalVDisks) {
                    TABLER() {
                        TABLED() { out << "[" << key.NodeId << ":" << key.PDiskId << ":" << key.VDiskSlotId << "]"; }
                        TABLED() { out << value.GetVDiskId(); }
                        TABLED() { out << (value.RuntimeData ? "true" : "false"); }
                        TABLED() { out << value.Config.GetStoragePoolName(); }
                        TABLED() { out << (value.Config.HasDonorMode() ? "true" : "false"); }
                        TABLED() {
                            out << value.Status;
                        }
                        TABLED() {
                            if (value.ReportedVDiskStatus) {
                                out << *value.ReportedVDiskStatus;
                            } else {
                                out << "(unknown)";
                            }
                        }
                    }
                }
            }
        }

        TAG(TH3) { out << "Bridge syncers"; }
        TABLE_CLASS("table oddgray") {
            TABLEHEAD() {
                TABLER() {
                    TABLEH() { out << "Group"; }
                    TABLEH() { out << "Finished"; }
                    TABLEH() { out << "ErrorReason"; }
                    TABLEH() { out << "Start/Stop/OK/Error"; }
                    TABLEH() { out << "LastErrorReason"; }
                    TABLEH() { out << "Percent"; }
                    TABLEH() { out << "Bytes"; }
                    TABLEH() { out << "Blobs"; }
                }
            }
            TABLEBODY() {
                for (const auto& syncer : WorkingSyncers) {
                    out << "<a name='syncer-" << syncer.TargetGroupId << "'>";
                    TABLER() {
                        TABLED() {
                            out << "proxy: " << syncer.BridgeProxyGroupId << ':' << syncer.BridgeProxyGroupGeneration << "<br/>";
                            out << "from: " << syncer.SourceGroupId << "<br/>";
                            out << "to: " << syncer.TargetGroupId;
                            if (syncer.Reconcile) {
                                out << "<br/>" << (syncer.Thorough ? "thorough reconcile" : "reconcile");
                            }
                        }
                        TABLED() { out << syncer.Finished; }
                        TABLED() { out << syncer.ErrorReason; }
                        TABLED() {
                            out << syncer.NumStart << '/' << syncer.NumStop << '/' << syncer.NumFinishOK << '/'
                                << syncer.NumFinishError;
                        }
                        TABLED() { out << syncer.LastErrorReason; }

                        auto& stats = *syncer.SyncerDataStats;
                        // The syncer counts each blob before processing it. Read the growing totals last
                        // so they include every completion and error observed here.
                        const ui64 bytesDone = stats.BytesDone;
                        const ui64 bytesError = stats.BytesError;
                        const ui64 blobsDone = stats.BlobsDone;
                        const ui64 blobsError = stats.BlobsError;
                        const ui64 bytesTotal = stats.BytesTotal;
                        const ui64 blobsTotal = stats.BlobsTotal;

                        TABLED() {
                            if (bytesTotal) {
                                const int percent = bytesDone * 10'000 / bytesTotal;
                                out << Sprintf("%d.%02d%%", percent / 100, percent % 100);
                            } else {
                                out << "?";
                            }
                        }
                        TABLED() {
                            static const char *bytesSuffixes[] = {"B", "KiB", "MiB", "GiB", nullptr};
                            FormatHumanReadable(out, bytesDone, 1024, 1, bytesSuffixes);
                            out << '/';
                            FormatHumanReadable(out, bytesTotal, 1024, 1, bytesSuffixes);
                            out << '(';
                            FormatHumanReadable(out, bytesError, 1024, 1, bytesSuffixes);
                            out << ')';
                        }
                        TABLED() {
                            static const char *blobsSuffixes[] = {"", "K", "M", nullptr};
                            FormatHumanReadable(out, blobsDone, 1000, 1, blobsSuffixes);
                            out << '/';
                            FormatHumanReadable(out, blobsTotal, 1000, 1, blobsSuffixes);
                            out << '(';
                            FormatHumanReadable(out, blobsError, 1000, 1, blobsSuffixes);
                            out << ')';
                        }
                    }
                    out << "</a>";
                }
            }
        }

        RenderDSProxies(out);
    }
}

void TNodeWarden::RenderDSProxies(IOutputStream& out) {
    HTML(out) {
        out << R"_(
            <script>
                function loadGroups(status) {
                    $.ajax({
                        url: document.URL + "/json/groups",
                        success: printGroupTable.bind(this, status)
                    });
                }

                function getOrEmpty(val) {
                    return val !== undefined ? val : "(empty)";
                }

                function printGroupTable(status, result) {
                    var tbody = document.getElementById(status + 'DSProxiesTBody');
                    tbody.innerHTML = "";
                    for (var i = 0; i < result.length; ++i) {
                        var html = '';
                        var group = result[i];
                        if (group['Status'] == status) {
                            html += "<td>" + getOrEmpty(group['GroupId']) + "</td>";
                            html += "<td>" + getOrEmpty(group['Generation']) + "</td>";
                            html += "<td>" + getOrEmpty(group['ErasureType']) + "</td>";
                            html += "<td>" + getOrEmpty(group['EncryptionMode']) + "</td>";
                            html += "<td>" + getOrEmpty(group['LifeCyclePhase']) + "</td>";
                            html += "<td>";
                            if (group['VDisks'] !== undefined) {
                                html += group['VDisks'].join('<br>');
                            } else {
                                html += "(empty)";
                            }
                            html += "</td>";
                        }
                        tbody.insertRow(-1).innerHTML = html;
                    }

                    //document.getElementById(status + 'DSProxiesButton').remove();
                }
            </script>
        )_";

        auto createTable = [&](IOutputStream& out, const TString& status, const ui64 rows) {
            out << "<table class='table oddgray'>";
            out << R"_( <thead>
                            <tr>
                                <th>GroupId</th>
                                <th>Generation</th>
                                <th>ErasureType</th>
                                <th>EncryptionMode</th>
                                <th>LifeCyclePhase</th>
                                <th>VDisks</th>
                            </tr>
                        </thead>
            )_";
            out << "<tbody id='" << status << "DSProxiesTBody'><tr><td colspan=6 style='text-align:center'>";
            out << "<button style='margin-top:30px;margin-bottom:30px' onclick='loadGroups(\"" << status << "\");'>";
            out << "Load, approx. rows " << rows;
            out << "</button>";
            out << "</td></tr></tbody>";
            out << "</table>";
        };

        ui32 numStarted = 0, numEjected = EjectedGroups.size();
        for (const auto& [groupId, group] : Groups) {
            numStarted += bool(group.ProxyId);
        }

        TAG(TH3) { out << "Started DSProxies"; }
        createTable(out, "started", numStarted);

        TAG(TH3) { out << "Ejected DSProxies"; }
        createTable(out, "ejected", numEjected);
    }
}

void TNodeWarden::RenderLocalDrives(IOutputStream& out) {
    TVector<NPDisk::TDriveData> onlineLocalDrives = ListLocalDrives();

    HTML(out) {
        TAG(TH3) { out << "LocalDrives"; }
        out << "\n";
        TABLE_CLASS("table oddgray") {
            TABLEHEAD() {
                TABLER() {
                    TABLEH() { out << "SentToBSC"; }
                    TABLEH() { out << "Online"; }
                    TABLEH() { out << "Path"; }
                    TABLEH() { out << "Serial"; }
                    TABLEH() { out << "DeviceType"; }
                }
            }
            out << "\n";
            TABLEBODY() {
                auto initialIt = WorkingLocalDrives.begin();
                auto onlineIt = onlineLocalDrives.begin();
                while (initialIt != WorkingLocalDrives.end() || onlineIt != onlineLocalDrives.end()) {
                    TABLER() {
                        NPDisk::TDriveData *initialData = nullptr;
                        NPDisk::TDriveData *onlineData = nullptr;
                        if (initialIt == WorkingLocalDrives.end()) {
                            onlineData = &*onlineIt;
                            ++onlineIt;
                        } else if (onlineIt == onlineLocalDrives.end()) {
                            initialData = &*initialIt;
                            ++initialIt;
                        } else {
                            if (initialIt->Path < onlineIt->Path) {
                                initialData = &*initialIt;
                                ++initialIt;
                            } else if (initialIt->Path > onlineIt->Path) {
                                onlineData = &*onlineIt;
                                ++onlineIt;
                            } else {
                                if (initialIt->SerialNumber == onlineIt->SerialNumber) {
                                    initialData = &*initialIt;
                                    ++initialIt;
                                    onlineData = &*onlineIt;
                                    ++onlineIt;
                                } else {
                                    initialData = &*initialIt;
                                    ++initialIt;
                                }
                            }
                        }
                        TABLED() { out << (initialData ? "true" : "<b style='color: red'>false</b>"); }
                        TABLED() { out << (onlineData ? "true" : "<b style='color: red'>false</b>"); }
                        NPDisk::TDriveData *data = initialData ? initialData : onlineData ? onlineData : nullptr;
                        if (data) {
                            TABLED() { out << data->Path; }
                            TABLED() { out << data->SerialNumber.Quote(); }
                            TABLED() {
                                out << NPDisk::DeviceTypeStr(data->DeviceType, true);
                                out << (data->IsMock ? "(mock)" : "");
                            }
                        }
                    }
                    out << "\n";
                }
            }
        }
    }
}

void NKikimr::NStorage::EscapeHtmlString(IOutputStream& out, const TString& s) {
    size_t begin = 0;
    auto dump = [&](size_t end) {
        out << TStringBuf(s.data() + begin, end - begin);
        begin = end + 1;
    };
    for (size_t i = 0, len = s.size(); i < len; ++i) {
        char ch = s[i];
        switch (ch) {
            case '&':
                dump(i);
                out << "&amp;";
                break;

            case '<':
                dump(i);
                out << "&lt;";
                break;

            case '>':
                dump(i);
                out << "&gt;";
                break;

            case '\'':
                dump(i);
                out << "&#39;";
                break;

            case '"':
                dump(i);
                out << "&quot;";
                break;
        }
    }
    dump(s.size());
}

void NKikimr::NStorage::OutputPrettyMessage(IOutputStream& out, const NProtoBuf::Message& message) {
    class TFieldPrinter : public NProtoBuf::TextFormat::FastFieldValuePrinter {
    public:
        void PrintBytes(const TProtoStringType& value, NProtoBuf::TextFormat::BaseTextGenerator *generator) const override {
            TStringStream newValue;
            constexpr size_t maxPrintedLen = 32;
            for (size_t i = 0; i < Min<size_t>(value.size(), maxPrintedLen); ++i) {
                if (i) {
                    newValue << ' ';
                }
                newValue << Sprintf("%02x", static_cast<std::byte>(value[i]));
            }
            if (value.size() > maxPrintedLen) {
                newValue << " ... (total " << value.size() << " bytes)";
            }
            TString& s = newValue.Str();
            generator->Print(s.data(), s.size());
        }
    };

    NProtoBuf::TextFormat::Printer p;
    p.SetDefaultFieldValuePrinter(new TFieldPrinter);

    TString s;
    p.PrintToString(message, &s);
    EscapeHtmlString(out, s);
}
