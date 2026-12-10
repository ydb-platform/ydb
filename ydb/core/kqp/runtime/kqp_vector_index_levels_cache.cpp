#include "kqp_vector_index_levels_cache.h"
#include "kqp_read_iterator_common.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/base/domain.h>
#include <ydb/core/base/tablet_pipecache.h>
#include <ydb/core/mon/mon.h>
#include <ydb/core/scheme/scheme_tablecell.h>
#include <ydb/core/tx/scheme_board/events.h>
#include <ydb/core/tx/scheme_board/subscriber.h>
#include <ydb/core/resource_pools/resource_pool_settings.h>
#include <ydb/core/cms/console/events/configs_dispatcher.h>
#include <ydb/core/cms/console/events/console.h>

#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>
#include <ydb/library/actors/core/log.h>
#include <ydb/library/services/services.pb.h>

#include <library/cpp/monlib/service/pages/templates.h>

#include <util/generic/algorithm.h>
#include <util/generic/hash.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::KQP_COMPUTE

namespace NKikimr::NKqp {

namespace {

constexpr ui64 LevelCacheTxId = std::numeric_limits<ui64>::max() - 1;

class TVectorIndexLevelsCacheMaintainer
    : public TActorBootstrapped<TVectorIndexLevelsCacheMaintainer>
{
    using TBase = TActorBootstrapped<TVectorIndexLevelsCacheMaintainer>;

public:
    explicit TVectorIndexLevelsCacheMaintainer(
        TIntrusivePtr<TVectorIndexLevelsCache> cache,
        std::shared_ptr<NRm::IKqpResourceManager> rm,
        const NKikimrConfig::TTableServiceConfig::TResourceManager& initialConfig)
        : Cache_(std::move(cache))
        , ResourceManager(rm)
        , Tx(MakeIntrusive<NRm::TTxState>(ResourceManager, LevelCacheTxId, TInstant::Now(), NKikimr::NResourcePool::DEFAULT_POOL_ID, 100.0, AppData()->TenantName, false))
        , RmConfig(initialConfig)
    {}

    struct TEvPrivate {
        enum EEv {
            EvIncreaseCacheSize = EventSpaceBegin(TEvents::ES_PRIVATE),
        };

        struct TEvIncreaseCacheSize: public TEventLocal<TEvIncreaseCacheSize, EEv::EvIncreaseCacheSize> {};
    };

    void Bootstrap() {
        Become(&TThis::StateWork);
        UpdateCacheSize();

        ui32 tableServiceConfigKind = (ui32) NKikimrConsole::TConfigItem::TableServiceConfigItem;
        Send(NConsole::MakeConfigsDispatcherID(SelfId().NodeId()),
            new NConsole::TEvConfigsDispatcher::TEvSetConfigSubscriptionRequest({tableServiceConfigKind}),
            IEventHandle::FlagTrackDelivery);
    }

    STATEFN(StateWork) {
        switch (ev->GetTypeRewrite()) {
            IgnoreFunc(NConsole::TEvConfigsDispatcher::TEvSetConfigSubscriptionResponse);
            hFunc(NConsole::TEvConsole::TEvConfigNotificationRequest, Handle);
            hFunc(TEvents::TEvUndelivered, Handle);
            cFunc(TEvents::TSystem::Poison, PassAway);
            cFunc(TEvPrivate::EvIncreaseCacheSize, UpdateCacheSize);
        }
    }

    void PassAway() override {
        TBase::PassAway();
    }

    void Handle(TEvents::TEvUndelivered::TPtr& ev) {
        switch (ev->Get()->SourceType) {
            case NConsole::TEvConfigsDispatcher::EvSetConfigSubscriptionRequest:
                YDB_LOG_ERROR("VectorIndexLevelsCacheMaintainer: Failed to deliver subscription request to config dispatcher");
                break;
            case NConsole::TEvConsole::EvConfigNotificationResponse:
                YDB_LOG_ERROR("VectorIndexLevelsCacheMaintainer: Failed to deliver config notification response");
                break;
            default:
                YDB_LOG_ERROR("VectorIndexLevelsCacheMaintainer: Undelivered event with unexpected source",
                    {"type", ev->Get()->SourceType});
                break;
        }
    }

    void Handle(NConsole::TEvConsole::TEvConfigNotificationRequest::TPtr& ev) {
        auto &event = ev->Get()->Record;

        auto newConfig = event.GetConfig().GetTableServiceConfig();

        RmConfig.Swap(newConfig.MutableResourceManager());
        UpdateCacheSize();
    }

    void UpdateCacheSize() {
        i64 maxCurrentSizeBytes = Cache_->MaxBytes();
        i64 leftBytes = static_cast<i64>(maxCurrentSizeBytes) - static_cast<i64>(Cache_->Bytes());
        ui64 increaseBatchSize = RmConfig.GetKqpLevelCacheIncreaseBatchSizeBytes();

        ui64 maxAllowedSizeBytes = RmConfig.GetKqpLevelCacheMaxSizeBytes();

        if ((maxCurrentSizeBytes == 0 || leftBytes < static_cast<i64>(increaseBatchSize))
            && static_cast<ui64>(maxCurrentSizeBytes) + increaseBatchSize <= maxAllowedSizeBytes) {

            auto res = ResourceManager->AllocateResources(*Tx, 1, NRm::TKqpResourcesRequest{.Memory=increaseBatchSize});
            if (res) {
                Cache_->SetMaxBytes(maxCurrentSizeBytes + increaseBatchSize);
                YDB_LOG_NOTICE("Vector index levels cache max size increased",
                    {"newMaxSize", HumanReadableSize(maxCurrentSizeBytes + increaseBatchSize, ESizeFormat::SF_BYTES)},
                    {"previousMaxSize", HumanReadableSize(maxCurrentSizeBytes, ESizeFormat::SF_BYTES)});
            }

        } else if (maxAllowedSizeBytes < static_cast<ui64>(maxCurrentSizeBytes)) {
            ui64 deficit = static_cast<ui64>(maxCurrentSizeBytes) - maxAllowedSizeBytes;
            ui64 change = std::min(increaseBatchSize, deficit);
            ResourceManager->FreeResources(*Tx, 1, NRm::TKqpResourcesRequest{.Memory=change});
            i64 newSize = maxCurrentSizeBytes - static_cast<i64>(change);
            Cache_->SetMaxBytes(newSize);
            YDB_LOG_NOTICE("Vector index levels cache max size decreased",
                {"newMaxSize", HumanReadableSize(newSize, ESizeFormat::SF_BYTES)},
                {"previousMaxSize", HumanReadableSize(maxCurrentSizeBytes, ESizeFormat::SF_BYTES)});
        }

        Schedule(TDuration::Seconds(1), new TEvPrivate::TEvIncreaseCacheSize);
    }

private:
    TIntrusivePtr<TVectorIndexLevelsCache> Cache_;

    std::shared_ptr<NRm::IKqpResourceManager> ResourceManager;
    TIntrusivePtr<NRm::TTxState> Tx;
    NKikimrConfig::TTableServiceConfig::TResourceManager RmConfig;
};

} // anonymous namespace

TEvKqp::TCachedLevelTableDataPtr TVectorIndexLevelsCache::Get(const TPathId& tableId, const TString& serializedKeys) {
    TWriteGuard guard(Lock_);

    TLevelTableCacheKey key{tableId, serializedKeys};
    auto it = Cache_.Find(key);
    if (it != Cache_.End()) {
        Hits_->Inc();
        return it.Value().Data;
    }
    Misses_->Inc();
    return nullptr;
}

void TVectorIndexLevelsCache::Put(const TPathId& tableId, const TString& serializedKeys, TEvKqp::TCachedLevelTableDataPtr data) {
    if (!data) {
        return;
    }

    // Check if centroids are sorted by ID (most of the time they are)
    bool sorted = true;
    ui64 lastClusterId = 0;
    for (TConstArrayRef<TCell> row : data->BatchRows) {
        ui64 clusterId = row[0].AsValue<ui64>();
        if (clusterId < lastClusterId) {
            sorted = false;
            break;
        }
        lastClusterId = clusterId;
    }
    if (!sorted) {
        // Sort them
        TVector<size_t> indexes;
        indexes.reserve(data->BatchRows.Size());
        for (size_t i = 0; i < data->BatchRows.Size(); i++) {
            indexes.push_back(i);
        }
        std::sort(indexes.begin(), indexes.end(), [&](size_t a, size_t b) -> bool {
            return data->BatchRows[a][0].AsValue<ui64>() < data->BatchRows[b][0].AsValue<ui64>();
        });
        TOwnedCellVecBatch sorted;
        for (size_t i: indexes) {
            sorted.Append(data->BatchRows[i]);
        }
        data->BatchRows = std::move(sorted);
    }

    TWriteGuard guard(Lock_);

    TLevelTableCacheKey key{tableId, serializedKeys};

    if (auto existing = Cache_.FindWithoutPromote(key); existing != Cache_.End()) {
        return;
    }

    const size_t bytes = EstimateCachedDataBytes(*data);
    Evict(bytes);
    Cache_.Insert(key, TLevelTableCacheEntry(std::move(data), bytes));
    BytesTotal_ += bytes;
    Inserts_->Inc();
    RefreshGauges();
}

void TVectorIndexLevelsCache::Evict(ui64 bytesToAdd) {
    // Byte-cap eviction. The TLRUCache only caps by entry count; with
    // multi-KB rows (embedding columns) one entry can be megabytes, so
    // the entry-count cap alone can let total bytes balloon.
    auto maxBytes = MaxCacheBytes_.load();
    while (BytesTotal_ + bytesToAdd > maxBytes && Cache_.Size() >= 1) {
        auto oldest = Cache_.FindOldest();
        Y_ENSURE(oldest != Cache_.End());
        BytesTotal_ -= oldest.Value().ByteSize;
        Cache_.Erase(oldest);
        Invalidations_->Inc();
    }
}

IActor* CreateVectorIndexLevelsCacheMaintainer(
    TIntrusivePtr<TVectorIndexLevelsCache> cache,
    std::shared_ptr<NRm::IKqpResourceManager> rm,
    const NKikimrConfig::TTableServiceConfig::TResourceManager& initialConfig)
{
    return new TVectorIndexLevelsCacheMaintainer(std::move(cache), std::move(rm), initialConfig);
}

} // namespace NKikimr::NKqp
