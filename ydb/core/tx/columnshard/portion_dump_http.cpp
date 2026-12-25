#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::TX_COLUMNSHARD

#include "columnshard_impl.h"
#include "portion_dump_http.h"

#include "portion_dump/format.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/tx/columnshard/blobs_reader/actor.h>
#include <ydb/core/tx/columnshard/blobs_reader/task.h>
#include <ydb/core/tx/columnshard/data_accessor/abstract/collector.h>
#include <ydb/core/tx/columnshard/engines/column_engine_logs.h>

#include <util/string/builder.h>
#include <util/string/cast.h>

#include <algorithm>

namespace NKikimr::NColumnShard {

namespace {

constexpr ui32 MaxPortions = 256;
constexpr ui64 MaxBlobBytes = 1ull << 30;
constexpr TDuration DownloadTimeout = TDuration::Seconds(180);

enum : ui32 {
    EvAccessors = EventSpaceBegin(TEvents::ES_PRIVATE) + 1901,
    EvBlobs = EventSpaceBegin(TEvents::ES_PRIVATE) + 1902,
    EvFail = EventSpaceBegin(TEvents::ES_PRIVATE) + 1903,
};

struct TEvAccessors: public NActors::TEventLocal<TEvAccessors, EvAccessors> {
    std::vector<std::shared_ptr<NOlap::TPortionDataAccessor>> Accessors;

    explicit TEvAccessors(std::vector<std::shared_ptr<NOlap::TPortionDataAccessor>>&& accessors)
        : Accessors(std::move(accessors))
    {
    }
};

struct TEvBlobs: public NActors::TEventLocal<TEvBlobs, EvBlobs> {
    THashMap<NOlap::TBlobRange, TString> Blobs;

    explicit TEvBlobs(THashMap<NOlap::TBlobRange, TString>&& blobs)
        : Blobs(std::move(blobs))
    {
    }
};

struct TEvFail: public NActors::TEventLocal<TEvFail, EvFail> {
    TString Error;

    explicit TEvFail(TString error)
        : Error(std::move(error))
    {
    }
};

TString EscapeHtml(const TString& in) {
    TString out;
    out.reserve(in.size());
    for (char c : in) {
        switch (c) {
            case '&':
                out += "&amp;";
                break;
            case '<':
                out += "&lt;";
                break;
            case '>':
                out += "&gt;";
                break;
            case '"':
                out += "&quot;";
                break;
            default:
                out.push_back(c);
                break;
        }
    }
    return out;
}

TString ErrorHtml(const ui64 tabletId, const TString& error) {
    return TStringBuilder() << "<h3>Download Portions</h3><p>" << EscapeHtml(error)
                            << "</p><p><a href=\"app?page=portions&amp;TabletID=" << tabletId << "\">Back to portions</a></p>";
}

class TReadTask: public NOlap::NBlobOperations::NRead::ITask {
private:
    const NActors::TActorId Owner;

    bool DoOnError(const TString& storageId, const NOlap::TBlobRange& range, const NOlap::IBlobsReadingAction::TErrorStatus& status) override {
        const TString error = TStringBuilder() << "blob read failed, storage " << storageId << ", range " << range.ToString() << ": "
                                               << status.GetErrorMessage();
        TActivationContext::Send(new IEventHandle(Owner, {}, new TEvFail(error)));
        return false;
    }

    void DoOnDataReady(const std::shared_ptr<NOlap::NResourceBroker::NSubscribe::TResourcesGuard>& /*resourcesGuard*/) override {
        auto data = ExtractBlobsData();
        THashMap<NOlap::TBlobRange, TString> blobs;
        for (auto&& storage : data) {
            for (auto&& blob : storage.second) {
                blobs.emplace(blob.first, std::move(blob.second));
            }
        }
        TActivationContext::Send(new IEventHandle(Owner, {}, new TEvBlobs(std::move(blobs))));
    }

public:
    TReadTask(const NOlap::TReadActionsCollection& actions, const NActors::TActorId& owner)
        : ITask(actions, "portion_dump", "portion_dump")
        , Owner(owner)
    {
    }
};

class TPortionDumpActor: public NActors::TActorBootstrapped<TPortionDumpActor> {
private:
    const NActors::TActorId HttpSender;
    const NActors::TActorId Tablet;
    const ui64 TabletId;
    const NOlap::TInternalPathId PathId;
    const ui64 PortionStart;
    const ui64 PortionEnd;
    const std::vector<ui64> PortionIds;
    const std::shared_ptr<const NOlap::TVersionedIndex> Index;
    const std::shared_ptr<NOlap::IStoragesManager> Storages;
    std::vector<std::shared_ptr<NOlap::TPortionDataAccessor>> Accessors;
    std::shared_ptr<NOlap::NBlobOperations::NRead::ITask> ReadTask;
    bool Replied = false;

    void ReplyHtml(const TString& html) {
        if (Replied) {
            return;
        }
        Replied = true;
        Send(HttpSender, new NMon::TEvRemoteHttpInfoRes(html));
        PassAway();
    }

    void ReplyError(const TString& error) {
        ReplyHtml(ErrorHtml(TabletId, error));
    }

    void ReplyFile(const TString& body) {
        if (Replied) {
            return;
        }
        Replied = true;
        const TString fileName = TStringBuilder() << "portions_" << PortionStart << "_" << PortionEnd << ".ydbportion";
        TString response;
        response.append("HTTP/1.1 200 OK\r\n");
        response.append("Content-Type: application/octet-stream\r\n");
        response.append("Content-Disposition: attachment; filename=\"");
        response.append(fileName);
        response.append("\"\r\nContent-Length: ");
        response.append(ToString(body.size()));
        response.append("\r\nConnection: close\r\n\r\n");
        response.append(body);
        Send(HttpSender, new NMon::TEvRemoteBinaryInfoRes(response));
        PassAway();
    }

    void FinishFromBlobs(const THashMap<NOlap::TBlobRange, TString>& blobs) {
        std::vector<NOlap::NPortionDump::TDumpPortion> portions;
        portions.reserve(Accessors.size());
        for (const auto& accessor : Accessors) {
            const auto schema = accessor->GetPortionInfo().GetSchema(*Index);
            auto built = NOlap::NPortionDump::BuildDumpPortion(*accessor, schema->GetIndexInfo(), blobs);
            if (!built) {
                ReplyError(built.GetErrorMessage());
                return;
            }
            portions.push_back(std::move(built.DetachResult()));
        }
        ReplyFile(NOlap::NPortionDump::SerializeDump(portions));
    }

    void StartRead() {
        THashMap<TString, THashSet<NOlap::TBlobRange>> ranges;
        ui64 bytes = 0;
        for (const auto& accessor : Accessors) {
            const auto schema = accessor->GetPortionInfo().GetSchema(*Index);
            THashMap<TString, THashSet<NOlap::TBlobRange>> portionRanges;
            accessor->FillBlobRangesByStorage(portionRanges, schema->GetIndexInfo());
            for (auto&& [storageId, storageRanges] : portionRanges) {
                for (const NOlap::TBlobRange& range : storageRanges) {
                    bytes += range.GetSize();
                    ranges[storageId].insert(range);
                }
            }
        }
        if (bytes > MaxBlobBytes) {
            ReplyError(
                TStringBuilder() << "portion blobs are " << bytes << " bytes, the limit is " << MaxBlobBytes << ". Narrow the portion id range");
            return;
        }
        if (ranges.empty()) {
            FinishFromBlobs({});
            return;
        }

        std::vector<std::shared_ptr<NOlap::IBlobsReadingAction>> actions;
        for (auto&& [storageId, storageRanges] : ranges) {
            auto action = Storages->GetOperatorVerified(storageId)->StartReadingAction(NOlap::NBlobOperations::EConsumer::SCAN);
            for (const NOlap::TBlobRange& range : storageRanges) {
                action->AddRange(range);
            }
            actions.push_back(std::move(action));
        }
        auto task = std::make_shared<TReadTask>(NOlap::TReadActionsCollection(actions), SelfId());
        ReadTask = task;
        Register(new NOlap::NBlobOperations::NRead::TActor(task));
    }

    void Handle(TEvAccessors::TPtr& ev) {
        if (Replied) {
            return;
        }
        Accessors = std::move(ev->Get()->Accessors);
        if (Accessors.size() != PortionIds.size()) {
            ReplyError(TStringBuilder() << "loaded metadata for " << Accessors.size() << " of " << PortionIds.size()
                                        << " portions. A portion may have been removed");
            return;
        }
        std::sort(Accessors.begin(), Accessors.end(), [](const auto& left, const auto& right) {
            return left->GetPortionInfo().GetPortionId() < right->GetPortionInfo().GetPortionId();
        });
        StartRead();
    }

    void Handle(TEvBlobs::TPtr& ev) {
        if (Replied) {
            return;
        }
        FinishFromBlobs(ev->Get()->Blobs);
    }

    void Handle(TEvFail::TPtr& ev) {
        ReplyError(ev->Get()->Error);
    }

    void HandleTimeout() {
        if (ReadTask) {
            ReadTask->Abort();
        }
        ReplyError("portion download timed out");
    }

public:
    TPortionDumpActor(const NActors::TActorId& httpSender, const NActors::TActorId& tablet, const ui64 tabletId,
        const NOlap::TInternalPathId pathId, const ui64 portionStart, const ui64 portionEnd, std::vector<ui64> portionIds,
        std::shared_ptr<const NOlap::TVersionedIndex> index, std::shared_ptr<NOlap::IStoragesManager> storages)
        : HttpSender(httpSender)
        , Tablet(tablet)
        , TabletId(tabletId)
        , PathId(pathId)
        , PortionStart(portionStart)
        , PortionEnd(portionEnd)
        , PortionIds(std::move(portionIds))
        , Index(std::move(index))
        , Storages(std::move(storages))
    {
    }

    void Bootstrap() {
        class TCallback: public NOlap::NDataAccessorControl::IAccessorCallback {
        private:
            const NActors::TActorId Owner;

            void OnAccessorsFetched(std::vector<std::shared_ptr<NOlap::TPortionDataAccessor>>&& accessors) override {
                TActivationContext::Send(new IEventHandle(Owner, {}, new TEvAccessors(std::move(accessors))));
            }

        public:
            explicit TCallback(const NActors::TActorId& owner)
                : Owner(owner)
            {
            }
        };

        Become(&TThis::StateWork);
        Schedule(DownloadTimeout, new TEvents::TEvWakeup());

        THashMap<NOlap::TInternalPathId, NOlap::NDataAccessorControl::TPortionsByConsumer> request;
        auto& consumer = request[PathId].UpsertConsumer(NOlap::NBlobOperations::EConsumer::SCAN);
        for (const ui64 portionId : PortionIds) {
            consumer.AddPortion(portionId);
        }
        Send(Tablet, new TEvPrivate::TEvAskTabletDataAccessors(std::move(request), std::make_shared<TCallback>(SelfId())));
    }

    STFUNC(StateWork) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvAccessors, Handle);
            hFunc(TEvBlobs, Handle);
            hFunc(TEvFail, Handle);
            cFunc(TEvents::TSystem::Wakeup, HandleTimeout);
            default:
                break;
        }
    }
};

bool ParseId(const TString& text, ui64& value) {
    return TryFromString<ui64>(text, value);
}

}   // namespace

bool TryHandlePortionDownload(TColumnShard& shard, const NMon::TEvRemoteHttpInfo::TPtr& ev, const NActors::TActorContext& ctx) {
    const auto& cgi = ev->Get()->Cgi();
    const ui64 tabletId = shard.TabletID();
    auto reply = [&](const TString& error) {
        ctx.Send(ev->Sender, new NMon::TEvRemoteHttpInfoRes(ErrorHtml(tabletId, error)));
        return true;
    };

    if (!shard.HasIndex()) {
        return reply("column index is not ready");
    }
    auto& engine = shard.MutableIndexAs<NOlap::TColumnEngineForLogs>();
    const auto& tables = shard.GetTablesManager().GetTables();
    NOlap::TInternalPathId pathId;
    if (cgi.Has("pathId") && cgi.Get("pathId")) {
        ui64 raw = 0;
        if (!ParseId(cgi.Get("pathId"), raw) || !raw) {
            return reply("pathId is not a number");
        }
        pathId = NOlap::TInternalPathId::FromRawValue(raw);
    } else if (tables.size() == 1) {
        pathId = tables.begin()->first;
    } else {
        return reply("select a table pathId");
    }
    if (!engine.GetGranuleOptional(pathId)) {
        return reply(TStringBuilder() << "table pathId " << pathId.GetRawValue() << " is not on this tablet");
    }

    ui64 start = 0;
    if (!ParseId(cgi.Get("portionIdStart"), start)) {
        return reply("Portion id start is required and must be a number");
    }
    ui64 end = start;
    if (cgi.Has("portionIdEnd") && cgi.Get("portionIdEnd")) {
        if (!ParseId(cgi.Get("portionIdEnd"), end)) {
            return reply("Portion id end must be a number");
        }
    }
    if (end < start) {
        return reply("Portion id end is less than Portion id start");
    }

    const auto granule = engine.GetGranuleOptional(pathId);
    std::vector<ui64> ids;
    for (const auto& [portionId, portion] : granule->GetPortions()) {
        if (portionId >= start && portionId <= end && !portion->HasRemoveSnapshot()) {
            ids.push_back(portionId);
        }
    }
    std::sort(ids.begin(), ids.end());
    if (ids.empty()) {
        return reply(TStringBuilder() << "no committed portions with id in [" << start << ", " << end << "]");
    }
    if (ids.size() > MaxPortions) {
        return reply(TStringBuilder() << ids.size() << " portions match, the limit is " << MaxPortions << ". Narrow the id range");
    }

    ctx.Register(new TPortionDumpActor(ev->Sender, ctx.SelfID, tabletId, pathId, start, end, std::move(ids),
        engine.GetVersionedIndexReadonlyCopy(), shard.GetStoragesManager()));
    return true;
}

}   // namespace NKikimr::NColumnShard
