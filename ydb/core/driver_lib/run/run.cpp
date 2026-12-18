#include "auto_config_initializer.h"
#include "run.h"
#include "grpc_servers_manager.h"
#include "service_initializer.h"
#include "kikimr_services_initializers.h"

#include <ydb/core/cms/console/log_settings_configurator.h>
#include <ydb/core/driver_lib/federated_query/grpc/grpc_factory.h>
#include <ydb/core/driver_lib/federated_query/init/initializers.h>
#include <ydb/core/driver_lib/kqp/init/initializers.h>
#include <ydb/core/driver_lib/workload_manager/init/initializers.h>
#include <ydb/core/kqp/common/warmup/warmup.h>
#include <ydb/core/kqp/common/dynamic_function_registry/dynamic_function_registry.h>
#include <ydb/core/kqp/common/simple/services.h>
#include <ydb/core/kqp/event_log/audit_event_log_writer.h>
#include <ydb/core/kqp/event_log/kqp_event_log_writer.h>
#include <ydb/core/kqp/event_log/tli_event_log_writer.h>
#include <ydb/core/kqp/runtime/kqp_arrow_memory_pool.h>
#include <ydb/core/memory_controller/memory_controller.h>
#include <ydb/core/path_aliasing/path_normalizer.h>
#include <ydb/core/persqueue/pqtablet/blob/header.h>
#include <ydb/library/actors/core/callstack.h>
#include <ydb/library/actors/core/events.h>
#include <ydb/library/actors/core/hfunc.h>
#include <ydb/library/actors/core/event_local.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/mon.h>
#include <ydb/library/actors/core/mon_stats.h>
#include <ydb/library/actors/core/monotonic_provider.h>
#include <ydb/library/actors/core/process_stats.h>
#include <ydb/library/actors/core/log.h>
#include <ydb/library/actors/core/log_settings.h>

#include <ydb/library/actors/core/executor_pool_basic.h>
#include <ydb/library/actors/core/executor_pool_io.h>
#include <ydb/library/actors/core/scheduler_basic.h>

#include <ydb/library/actors/struct_log/otel/base_otel_log_sink.h>
#include <ydb/library/actors/struct_log/otel/full_otel_log_sink.h>

#include <ydb/library/actors/interconnect/interconnect.h>
#include <ydb/library/actors/interconnect/poller/poller_tcp.h>
#include <ydb/library/actors/interconnect/interconnect_tcp_proxy.h>
#include <ydb/library/actors/interconnect/interconnect_tcp_server.h>
#include <ydb/library/actors/interconnect/interconnect_mon.h>
#include <ydb/core/config/init/dummy.h>

#include <ydb/core/control/immediate_control_board_actor.h>

#include <ydb/library/actors/protos/services_common.pb.h>
#include <ydb/core/audit/audit_config/audit_config.h>
#include <ydb/core/cms/console/grpc_library_helper.h>
#include <ydb/core/keyvalue/keyvalue.h>
#include <ydb/core/formats/clickhouse_block.h>
#include <ydb/core/grpc_services/grpc_request_proxy.h>
#include <ydb/core/grpc_services/grpc_mon.h>
#include <ydb/core/log_backend/log_backend.h>
#include <ydb/core/mon/mon.h>
#include <ydb/core/mon/crossref.h>
#include <ydb/core/mon_alloc/profiler.h>

#include <ydb/library/actors/util/affinity.h>

#include <ydb/core/base/appdata.h>
#include <ydb/core/base/counters.h>
#include <ydb/core/base/tabletid.h>
#include <ydb/core/base/channel_profiles.h>
#include <ydb/core/base/config_metrics.h>
#include <ydb/core/base/domain.h>
#include <ydb/core/base/storage_pool_kinds.h>
#include <ydb/core/base/feature_flags.h>
#include <ydb/core/base/nameservice.h>
#include <ydb/core/base/tablet_types.h>
#include <ydb/core/base/resource_profile.h>
#include <ydb/core/base/event_filter.h>
#include <ydb/core/base/statestorage_impl.h>
#include <ydb/library/services/services.pb.h>
#include <ydb/core/protos/alloc.pb.h>
#include <ydb/core/protos/bootstrap.pb.h>
#include <ydb/core/protos/cms.pb.h>
#include <ydb/core/protos/config_metrics.pb.h>
#include <ydb/core/protos/datashard_config.pb.h>
#include <ydb/core/protos/http_config.pb.h>
#include <ydb/core/protos/node_broker.pb.h>
#include <ydb/core/protos/recoveryshard_config.pb.h>
#include <ydb/core/protos/replication.pb.h>
#include <ydb/core/protos/schemeshard_config.pb.h>
#include <ydb/core/protos/stream.pb.h>
#include <ydb/core/protos/workload_manager_config.pb.h>
#include <ydb/core/protos/long_tx_service_config.pb.h>
#include <ydb/core/protos/data_integrity_trails.pb.h>

#if defined(YDB_EMBEDDED_NBS_ENABLED)
#include <ydb/core/nbs/cloud/blockstore/bootstrap/bootstrap.h>
#endif

#include <ydb/core/mind/local.h>
#include <ydb/core/mind/tenant_pool.h>
#include <ydb/core/mind/node_broker.h>
#include <ydb/core/base/hive.h>

#include <ydb/core/base/tablet_resolver.h>
#include <ydb/core/security/login_page.h>
#include <ydb/core/sys_view/factory.h>
#include <ydb/core/tx/schemeshard/sql_backup/impl/factory.h>
#include <ydb/core/tablet/bootstrapper.h>
#include <ydb/core/tablet/resource_broker.h>
#include <ydb/core/tablet/node_tablet_monitor.h>
#include <ydb/core/tablet/tablet_list_renderer.h>
#include <ydb/core/tablet/tablet_monitoring_proxy.h>
#include <ydb/core/tablet/tablet_counters_aggregator.h>

#include <ydb/core/tx/tx.h>
#include <ydb/core/tx/datashard/datashard.h>
#include <ydb/core/tx/tx_proxy/proxy.h>
#include <ydb/core/tx/time_cast/time_cast.h>
#include <ydb/core/tx/long_tx_service/public/snapshot_registry.h>

#include <ydb/core/tablet_flat/tablet_flat_executed.h>

#include <ydb/core/mind/bscontroller/bsc.h>

#include <ydb/core/blobstorage/other/mon_get_blob_page.h>
#include <ydb/core/blobstorage/other/mon_blob_range_page.h>
#include <ydb/core/blobstorage/other/mon_check_integrity.h>
#include <ydb/core/blobstorage/other/mon_vdisk_stream.h>

#include <ydb/public/lib/deprecated/client/msgbus_client.h>
#include <ydb/core/client/minikql_compile/mkql_compile_service.h>
#include <ydb/core/client/server/msgbus_server_pq_metacache.h>

#include <ydb/library/grpc/server/actors/logger.h>

#include <ydb/services/auth/grpc_service.h>
#include <ydb/services/bridge/grpc_service.h>
#include <ydb/services/cms/grpc_service.h>
#include <ydb/services/config/grpc_service.h>
#include <ydb/services/database_management/grpc_service.h>
#include <ydb/services/dynamic_config/grpc_service.h>
#include <ydb/services/datastreams/grpc_service.h>
#include <ydb/services/discovery/grpc_service.h>
#include <ydb/services/kesus/grpc_service.h>
#include <ydb/services/keyvalue/grpc_service_v1.h>
#include <ydb/services/keyvalue/grpc_service_v2.h>
#include <ydb/services/local_discovery/grpc_service.h>
#include <ydb/services/maintenance/grpc_service.h>
#include <ydb/services/monitoring/grpc_service.h>
#include <ydb/services/persqueue_cluster_discovery/grpc_service.h>
#include <ydb/services/deprecated/persqueue_v0/persqueue.h>
#include <ydb/services/persqueue_v1/persqueue.h>
#include <ydb/services/persqueue_v1/topic.h>
#include <ydb/services/persqueue_v1/topic_deferred_publish.h>
#include <ydb/services/rate_limiter/grpc_service.h>
#include <ydb/services/replication/grpc_service.h>
#include <ydb/services/distributed_storage/grpc_service.h>
#include <ydb/services/test_shard/grpc_service.h>
#include <ydb/services/ydb/ydb_clickhouse_internal.h>
#include <ydb/services/ydb/ydb_dummy.h>
#include <ydb/services/ydb/ydb_export.h>
#include <ydb/services/ydb/ydb_import.h>
#include <ydb/services/backup/grpc_service.h>
#include <ydb/services/ydb/ydb_logstore.h>
#include <ydb/services/ydb/ydb_operation.h>
#include <ydb/services/ydb/ydb_debug.h>
#include <ydb/services/ydb/ydb_query.h>
#include <ydb/services/ydb/ydb_scheme.h>
#include <ydb/services/ydb/ydb_secret.h>
#include <ydb/services/ydb/ydb_scripting.h>
#include <ydb/services/ydb/ydb_table.h>
#include <ydb/services/ydb/ydb_udf.h>
#include <ydb/services/ydb/ydb_object_storage.h>
#include <ydb/services/tablet/ydb_tablet.h>
#include <ydb/services/view/grpc_service.h>

#if defined(YDB_EMBEDDED_NBS_ENABLED)
#include <ydb/services/nbs/classic_grpc_service_factory.h>
#include <ydb/services/nbs/grpc_service.h>
#endif

#include <library/cpp/logger/global/global.h>
#include <library/cpp/sighandler/async_signals_handler.h>
#include <library/cpp/svnversion/svnversion.h>
#include <library/cpp/malloc/api/malloc.h>
#include <library/cpp/protobuf/json/proto2json.h>
#include <library/cpp/json/json_writer.h>
#include <library/cpp/json/json_reader.h>

#include <ydb/core/util/sig.h>

#include <ydb/core/node_whiteboard/node_whiteboard.h>
#include <ydb/core/tablet/node_tablet_monitor.h>

#include <ydb/library/actors/util/memory_track.h>
#include <ydb/library/actors/prof/tag.h>
#include <ydb/library/security/ydb_credentials_provider_factory.h>
#if !defined(_win_)
#include <ydb/library/signal_backtrace/signal_backtrace.h>
#endif
#include <yql/essentials/minikql/invoke_builtins/mkql_builtins.h>
#include <yql/essentials/minikql/mkql_alloc.h>

#include <arrow/memory_pool.h>

#include <util/charset/wide.h>
#include <util/folder/dirut.h>
#include <util/generic/hash_set.h>
#include <util/system/file.h>
#include <util/system/getpid.h>
#include <util/system/hostname.h>

#include <ydb/core/tracing/tablet_info.h>

#include <ydb/core/blobstorage/base/blobstorage_events.h>

#define YDB_LOG_THIS_FILE_COMPONENT NActorsServices::GLOBAL

namespace {

const TString DefaultSinkName("Default");

}

namespace NKikimr {

namespace {

// client_certificate_authorization (request/required) applies to grpc_config.ssl_port only.
void FillGrpcSslDataFromClientCertificateAuthorization(
    NYdbGrpc::TSslData& sslData,
    const NKikimrConfig::TAppConfig& appConfig
) {
    const auto& clientCertificateAuthorization = appConfig.GetClientCertificateAuthorization();
    sslData.DoRequestClientCertificate = clientCertificateAuthorization.GetRequestClientCertificate();
    sslData.ClientCertificateRequired = clientCertificateAuthorization.GetClientCertificateRequired();
}

template <typename TFunc>
void ForEachGRpcServer(TGRpcServersWrapper& wrapper, TFunc&& func) {
    for (auto* servers : {&wrapper.Servers, &wrapper.RetiredServers}) {
        for (auto& [_, server] : *servers) {
            if (server) {
                func(*server);
            }
        }
    }
}

// Disables TGRpcServersManager and stops accepting new requests.
// Completion queues keep polling, so actors can still reply to in-flight requests.
void StopAcceptingGRpcRequests(std::weak_ptr<TGRpcServersWrapper> grpcServersWrapper) {
    auto wrapper = grpcServersWrapper.lock();
    if (!wrapper || wrapper->IsDisabled.exchange(true, std::memory_order_acq_rel)) {
        return;
    }

    TGuard<TMutex> guard = wrapper->Guard();
    ForEachGRpcServer(*wrapper, [](NYdbGrpc::TGRpcServer& server) { server.StopAcceptingRequests(); });
}

void StopGRpcServers(std::weak_ptr<TGRpcServersWrapper> grpcServersWrapper) {
    auto wrapper = grpcServersWrapper.lock();
    if (!wrapper) {
        return;
    }

    TGuard<TMutex> guard = wrapper->Guard();
    ForEachGRpcServer(*wrapper, [](NYdbGrpc::TGRpcServer& server) { server.Stop(); });

    // Do not destroy TGRpcServer objects here.
    // KikimrStop() calls StopGRpcServers() before ActorSystem->Cleanup(), so destroying the
    // servers here would leave dangling TServer* pointers in any
    // TGRpcStreamingRequest objects that are still alive when the actor system
    // destroys their holding actors. The servers are destroyed later when
    // GRpcServersWrapper (a shared_ptr member of TKikimrRunner) is released in
    // ~TKikimrRunner(), which runs after ActorSystem.Destroy().
}

// Destroys retired servers that no request context references anymore.
// Their completion queues keep polling until then, so stop them first.
void ReleaseDrainedServers(TGRpcServers& retired) {
    for (auto it = retired.begin(); it != retired.end();) {
        if (it->second && it->second->RequestsInProgress()) {
            ++it;
            continue;
        }
        if (it->second) {
            it->second->Stop();
        }
        it = retired.erase(it);
    }
}

// Prepare the wrapper for a new generation of servers created by
// TGRpcServersManager::Start(). The servers being replaced were stopped (or, on
// the very first start, never started), but actors may still hold request
// contexts referencing them, so they must not be destroyed while any request is
// still registered. Servers without registered requests are destroyed right
// away; the rest are moved to RetiredServers and stay there until they drain
// (checked periodically and on the next restart) or the wrapper is destroyed in ~TKikimrRunner().
void RetireReplacedServers(TGRpcServersWrapper& wrapper) {
    auto drained = [](const TAutoPtr<NYdbGrpc::TGRpcServer>& server) {
        return !server || server->RequestsInProgress() == 0;
    };

    auto& servers = wrapper.Servers;
    for (auto it = servers.begin(); it != servers.end();) {
        it = drained(it->second) ? servers.erase(it) : std::next(it);
    }

    auto& retired = wrapper.RetiredServers;
    ReleaseDrainedServers(retired);

    for (auto& [name, server] : servers) {
        // TAutoPtr "copies" transfer ownership, so move the server explicitly
        retired.emplace_back(name, TAutoPtr<NYdbGrpc::TGRpcServer>(server.Release()));
    }
    servers.clear();
}

} // anonymous namespace

class TGRpcServersManager : public TActorBootstrapped<TGRpcServersManager> {
    std::weak_ptr<TGRpcServersWrapper> GRpcServersWrapper;
    TIntrusivePtr<NMemory::IProcessMemoryInfoProvider> ProcessMemoryInfoProvider;
    bool Started = false;
    bool BridgeAllowsStart = true;
    bool StopScheduled = false;
    bool RetiredServersCheckScheduled = false;
    THashSet<TActorId> DisconnectRequests;
    TDuration WarmupTimeout = TDuration::Zero();
    bool WarmupReceived = false;

public:
    enum {
        EvStop = EventSpaceBegin(TEvents::ES_PRIVATE),
        EvWarmupTimeout,
    };

    struct TEvStop : TEventLocal<TEvStop, EvStop> {
        TManualEvent *Event;

        TEvStop(TManualEvent *event)
            : Event(event)
        {}
    };

    struct TEvWarmupTimeout : TEventLocal<TEvWarmupTimeout, EvWarmupTimeout> {};

public:
    TGRpcServersManager(std::weak_ptr<TGRpcServersWrapper> grpcServersWrapper,
            TIntrusivePtr<NMemory::IProcessMemoryInfoProvider> processMemoryInfoProvider,
            TDuration warmupTimeout = TDuration::Zero())
        : GRpcServersWrapper(std::move(grpcServersWrapper))
        , ProcessMemoryInfoProvider(std::move(processMemoryInfoProvider))
        , WarmupTimeout(warmupTimeout)
    {}

    void Bootstrap() {
        Become(&TThis::StateFunc);
        Send(MakeBlobStorageNodeWardenID(SelfId().NodeId()), new TEvNodeWardenQueryStorageConfig(true));

        if (!WarmupTimeout) {
            Start();
        } else {
            Schedule(WarmupTimeout, new TEvWarmupTimeout());
        }
    }

    void Handle(TEvNodeWardenStorageConfig::TPtr ev) {
        if (const auto& bridgeInfo = ev->Get()->BridgeInfo) {
            BridgeAllowsStart = NBridge::PileStateTraits(bridgeInfo->SelfNodePile->State).RequiresConfigQuorum;
            if (BridgeAllowsStart) {
                Start();
            } else if (!StopScheduled) {
                StopScheduled = true;
                CheckAndExecuteStop();
            }
        }
    }

    void Handle(TEvGRpcServersManager::TEvDisconnectRequestStarted::TPtr& ev) {
        DisconnectRequests.insert(ev->Sender);
    }

    void Handle(TEvGRpcServersManager::TEvDisconnectRequestFinished::TPtr& ev) {
        DisconnectRequests.erase(ev->Sender);
        CheckAndExecuteStop();
    }

    void HandleWarmupComplete(NKqp::TEvKqpWarmupComplete::TPtr&) {
        if (!WarmupReceived) {
            WarmupReceived = true;
            Start();
        }
    }

    void HandleWarmupTimeout() {
        if (!WarmupReceived) {
            WarmupReceived = true;
            Start();
        }
    }

    void CheckAndExecuteStop() {
        if (StopScheduled && DisconnectRequests.empty()) {
            StopScheduled = false;
            Stop();
        }
    }

    void Start() {
        if (!BridgeAllowsStart) {
            return;
        }
        StopScheduled = false;
        if (Started) {
            return;
        }
        Started = true;
        auto wrapper = GRpcServersWrapper.lock();
        if (!wrapper) {
            return;
        }
        if (wrapper->IsDisabled.load(std::memory_order_acquire)) {
            return;
        }
        TGuard<TMutex> guard = wrapper->Guard();
        RetireReplacedServers(*wrapper);
        wrapper->Servers = wrapper->GrpcServersFactory();
        for (auto& [name, server] : wrapper->Servers) {
            if (!server) {
                continue;
            }

            server->Start();

            TString endpoint;
            if (server->GetHost() != "[::]") {
                endpoint = server->GetHost();
            }

            endpoint += Sprintf(":%d", server->GetPort());

            Send(NNodeWhiteboard::MakeNodeWhiteboardServiceId(SelfId().NodeId()),
                new NNodeWhiteboard::TEvWhiteboard::TEvSystemStateAddEndpoint(name, endpoint));

            if (ProcessMemoryInfoProvider) {
                auto memInfo = ProcessMemoryInfoProvider->Get();
                NKikimrWhiteboard::TSystemStateInfo systemStateInfo;
                if (memInfo.CGroupLimit) {
                    systemStateInfo.SetMemoryLimit(*memInfo.CGroupLimit);
                } else if (memInfo.MemTotal) {
                    systemStateInfo.SetMemoryLimit(*memInfo.MemTotal);
                }
                Send(NNodeWhiteboard::MakeNodeWhiteboardServiceId(SelfId().NodeId()),
                    new NNodeWhiteboard::TEvWhiteboard::TEvSystemStateUpdate(systemStateInfo));
            }
        }
    }

    void Stop() {
        if (!Started) {
            return;
        }
        Started = false;
        auto wrapper = GRpcServersWrapper.lock();
        if (!wrapper || wrapper->IsDisabled.load(std::memory_order_acquire)) {
            return;
        }
        TGuard<TMutex> guard = wrapper->Guard();
        for (auto& [name, server] : wrapper->Servers) {
            if (server) {
                // Requests still in flight must be able to finish their grpc calls on this server
                server->StopAcceptingRequests();
            }
            wrapper->RetiredServers.emplace_back(name, TAutoPtr<NYdbGrpc::TGRpcServer>(server.Release()));
        }
        wrapper->Servers.clear();
        ScheduleRetiredServersCheck();
    }

    void ScheduleRetiredServersCheck() {
        if (!RetiredServersCheckScheduled) {
            RetiredServersCheckScheduled = true;
            Schedule(TDuration::Seconds(1), new TEvents::TEvWakeup());
        }
    }

    void HandleRetiredServersCheck() {
        RetiredServersCheckScheduled = false;
        auto wrapper = GRpcServersWrapper.lock();
        if (!wrapper || wrapper->IsDisabled.load(std::memory_order_acquire)) {
            return;
        }
        TGuard<TMutex> guard = wrapper->Guard();
        ReleaseDrainedServers(wrapper->RetiredServers);
        if (!wrapper->RetiredServers.empty()) {
            ScheduleRetiredServersCheck();
        }
    }

    void HandleStop(TEvStop::TPtr ev) {
        Stop();
        ev->Get()->Event->Signal();
        PassAway();
    }

    STRICT_STFUNC(StateFunc,
        hFunc(TEvNodeWardenStorageConfig, Handle)
        hFunc(TEvStop, HandleStop)
        hFunc(TEvGRpcServersManager::TEvDisconnectRequestStarted, Handle)
        hFunc(TEvGRpcServersManager::TEvDisconnectRequestFinished, Handle)
        hFunc(NKqp::TEvKqpWarmupComplete, HandleWarmupComplete)
        cFunc(EvWarmupTimeout, HandleWarmupTimeout)
        cFunc(TEvents::TSystem::Wakeup, HandleRetiredServersCheck)
        cFunc(TEvents::TSystem::PoisonPill, PassAway)
    )
};

class TDomainsInitializer : public IAppDataInitializer {
    const NKikimrConfig::TAppConfig& Config;

public:
    TDomainsInitializer(const TKikimrRunConfig& runConfig)
        : Config(runConfig.AppConfig)
    {
    }

    virtual void Initialize(NKikimr::TAppData* appData) override
    {
        appData->DomainsConfig = Config.GetDomainsConfig();
        // setup domain info
        appData->DomainsInfo = new TDomainsInfo();
        for (const NKikimrConfig::TDomainsConfig::TDomain &domain : Config.GetDomainsConfig().GetDomain()) {
            const ui32 domainId = domain.GetDomainId();
            const ui64 schemeRoot = domain.HasSchemeRoot() ? domain.GetSchemeRoot() : 0;
            const ui64 planResolution = domain.HasPlanResolution() ? domain.GetPlanResolution() : 500;
            const TString domainName = domain.HasName() ? domain.GetName() : Sprintf("domain-%" PRIu32, domainId);
            TDomainsInfo::TDomain::TStoragePoolKinds poolTypes;
            for (auto &type : domain.GetStoragePoolTypes()) {
                Y_ABORT_UNLESS(!poolTypes.contains(type.GetKind()), "duplicated slot type");
                poolTypes[type.GetKind()] = type.GetPoolConfig();
            }

            bool isExplicitTabletIds = domain.ExplicitCoordinatorsSize() + domain.ExplicitMediatorsSize() + domain.ExplicitAllocatorsSize();
            Y_ABORT_UNLESS(domain.SSIdSize() == 0 || (domain.SSIdSize() == 1 && domain.GetSSId(0) == 1));
            Y_ABORT_UNLESS(domain.HiveUidSize() == 0 || (domain.HiveUidSize() == 1 && domain.GetHiveUid(0) == 1));

            TDomainsInfo::TDomain::TPtr domainPtr = nullptr;
            if (isExplicitTabletIds) {
                domainPtr = TDomainsInfo::TDomain::ConstructDomainWithExplicitTabletIds(domainName, domainId, schemeRoot,
                    planResolution, domain.GetExplicitCoordinators(), domain.GetExplicitMediators(),
                    domain.GetExplicitAllocators(), poolTypes);
            } else { // compatibility code
                std::vector<ui64> coordinators, mediators, allocators;
                for (ui64 x : domain.GetCoordinator()) {
                    coordinators.push_back(TDomainsInfo::MakeTxCoordinatorID(domainId, x));
                }
                for (ui64 x : domain.GetMediator()) {
                    mediators.push_back(TDomainsInfo::MakeTxMediatorID(domainId, x));
                }
                for (ui64 x : domain.GetProxy()) {
                    allocators.push_back(TDomainsInfo::MakeTxAllocatorID(domainId, x));
                }
                domainPtr = TDomainsInfo::TDomain::ConstructDomainWithExplicitTabletIds(domainName, domainId, schemeRoot,
                    planResolution, coordinators, mediators, allocators, poolTypes);
            }

            appData->DomainsInfo->AddDomain(domainPtr.Release());
        }

        for (const NKikimrConfig::TDomainsConfig::THiveConfig &hiveConfig : Config.GetDomainsConfig().GetHiveConfig()) {
            appData->DomainsInfo->AddHive(hiveConfig.GetHive());
        }

        for (const NKikimrConfig::TDomainsConfig::TNamedCompactionPolicy &policy : Config.GetDomainsConfig().GetNamedCompactionPolicy()) {
            appData->DomainsInfo->AddCompactionPolicy(policy.GetName(), new NLocalDb::TCompactionPolicy(policy.GetPolicy()));
        }

        const auto& securityConfig(Config.GetDomainsConfig().GetSecurityConfig());
        appData->EnforceUserTokenRequirement = securityConfig.GetEnforceUserTokenRequirement();
        appData->EnforceUserTokenCheckRequirement = securityConfig.GetEnforceUserTokenCheckRequirement();
        appData->AlwaysSetSystemOwner = securityConfig.GetAlwaysSetSystemOwner();
        if (securityConfig.AdministrationAllowedSIDsSize() > 0) {
            TVector<TString> administrationAllowedSIDs(securityConfig.GetAdministrationAllowedSIDs().begin(), securityConfig.GetAdministrationAllowedSIDs().end());
            appData->AdministrationAllowedSIDs = std::move(administrationAllowedSIDs);
        }
        if (securityConfig.DefaultUserSIDsSize() > 0) {
            TVector<TString> defaultUserSIDs(securityConfig.GetDefaultUserSIDs().begin(), securityConfig.GetDefaultUserSIDs().end());
            appData->DefaultUserSIDs = std::move(defaultUserSIDs);
        }
        appData->AllAuthenticatedUsers = Strip(securityConfig.GetAllAuthenticatedUsers());
        if (securityConfig.RegisterDynamicNodeAllowedSIDsSize() > 0) {
            const auto& allowedSids = securityConfig.GetRegisterDynamicNodeAllowedSIDs();
            TVector<TString> registerDynamicNodeAllowedSIDs(allowedSids.cbegin(), allowedSids.cend());
            appData->RegisterDynamicNodeAllowedSIDs = std::move(registerDynamicNodeAllowedSIDs);
        }
        if (securityConfig.BootstrapAllowedSIDsSize() > 0) {
            const auto& allowedSids = securityConfig.GetBootstrapAllowedSIDs();
            TVector<TString> bootstrapAllowedSIDs(allowedSids.cbegin(), allowedSids.cend());
            appData->BootstrapAllowedSIDs = std::move(bootstrapAllowedSIDs);
        }

        appData->InitFeatureFlags(Config.GetFeatureFlags());
        NPQ::InitMaxHeaderSize(appData->FeatureFlags);
        appData->AllowHugeKeyValueDeletes = Config.GetFeatureFlags().GetAllowHugeKeyValueDeletes();
        appData->EnableKqpSpilling = Config.GetTableServiceConfig().GetSpillingServiceConfig().GetLocalFileConfig().GetEnable();

        appData->CompactionConfig = Config.GetCompactionConfig();
        appData->BackgroundCleaningConfig = Config.GetBackgroundCleaningConfig();
        appData->ShredConfig = Config.GetDataErasureConfig();
    }
};


class TChannelProfilesInitializer : public IAppDataInitializer {
    const NKikimrConfig::TAppConfig& Config;

public:
    TChannelProfilesInitializer(const TKikimrRunConfig& runConfig)
        : Config(runConfig.AppConfig)
    {
    }

    virtual void Initialize(NKikimr::TAppData* appData) override
    {
        if (!Config.HasChannelProfileConfig()) {
            return;
        }
        // setup channel profiles
        appData->ChannelProfiles = new TChannelProfiles();
        ui32 idx = 0;
        Y_ABORT_UNLESS(Config.GetChannelProfileConfig().ProfileSize() > 0);
        for (const NKikimrConfig::TChannelProfileConfig::TProfile &profile : Config.GetChannelProfileConfig().GetProfile()) {
            const ui32 profileId = profile.GetProfileId();
            Y_ABORT_UNLESS(profileId == idx, "Duplicate, missing or out of order profileId %" PRIu32 " (expected %" PRIu32 ")",
                profileId, idx);
            ++idx;
            const ui32 channels = profile.ChannelSize();
            Y_ABORT_UNLESS(channels >= 2);

            appData->ChannelProfiles->Profiles.emplace_back();
            TChannelProfiles::TProfile &outProfile = appData->ChannelProfiles->Profiles.back();
            for (const NKikimrConfig::TChannelProfileConfig::TProfile::TChannel &channel : profile.GetChannel()) {
                Y_ABORT_UNLESS(channel.HasErasureSpecies());
                Y_ABORT_UNLESS(channel.HasPDiskCategory());
                TString name = channel.GetErasureSpecies();
                TBlobStorageGroupType::EErasureSpecies erasure;
                if (!TBlobStorageGroupType::ParseErasureName(erasure, name)) {
                    ythrow yexception() << "wrong erasure species \"" << name << "\"";
                }
                const ui64 pDiskCategory = channel.GetPDiskCategory();
                const NKikimrBlobStorage::TVDiskKind::EVDiskKind vDiskCategory = static_cast<NKikimrBlobStorage::TVDiskKind::EVDiskKind>(channel.GetVDiskCategory());

                const TString kind = channel.GetStoragePoolKind();
                outProfile.Channels.push_back(TChannelProfiles::TProfile::TChannel(erasure, pDiskCategory, vDiskCategory, kind));
            }
        }
    }

};


class TProxySchemeCacheInitializer : public IAppDataInitializer {
    const NKikimrConfig::TAppConfig& Config;

public:
    TProxySchemeCacheInitializer(const TKikimrRunConfig& runConfig)
        : Config(runConfig.AppConfig)
    {
    }

    virtual void Initialize(NKikimr::TAppData* appData) override
    {
        if (Config.HasBootstrapConfig()) {
            if (Config.GetBootstrapConfig().HasProxySchemeCacheNodes())
                appData->ProxySchemeCacheNodes = Config.GetBootstrapConfig().GetProxySchemeCacheNodes();
            if (Config.GetBootstrapConfig().HasProxySchemeCacheDistNodes())
                appData->ProxySchemeCacheDistrNodes = Config.GetBootstrapConfig().GetProxySchemeCacheDistNodes();
        }
    }
};


class TDynamicNameserviceInitializer : public IAppDataInitializer {
    const NKikimrConfig::TAppConfig& Config;

public:
    TDynamicNameserviceInitializer(const TKikimrRunConfig& runConfig)
        : Config(runConfig.AppConfig)
    {
    }

    virtual void Initialize(NKikimr::TAppData* appData) override
    {
        auto &dnConfig = Config.GetDynamicNameserviceConfig();
        TIntrusivePtr<TDynamicNameserviceConfig> config = new TDynamicNameserviceConfig;
        config->MaxStaticNodeId = dnConfig.GetMaxStaticNodeId();
        config->MinDynamicNodeId = dnConfig.GetMinDynamicNodeId();
        config->MaxDynamicNodeId = dnConfig.GetMaxDynamicNodeId();
        appData->DynamicNameserviceConfig = config;
    }
};


class TCmsInitializer : public IAppDataInitializer {
    const NKikimrConfig::TAppConfig& Config;

public:
    TCmsInitializer(const TKikimrRunConfig& runConfig)
        : Config(runConfig.AppConfig)
    {
    }

    virtual void Initialize(NKikimr::TAppData* appData) override
    {
        if (Config.HasCmsConfig())
            appData->DefaultCmsConfig = MakeHolder<NKikimrCms::TCmsConfig>(Config.GetCmsConfig());
    }
};

class TLabelsInitializer : public IAppDataInitializer {
    const NKikimrConfig::TAppConfig& Config;

public:
    TLabelsInitializer(const TKikimrRunConfig& runConfig)
        : Config(runConfig.AppConfig)
    {
    }

    virtual void Initialize(NKikimr::TAppData* appData) override
    {
        for (const auto& label : Config.GetLabels()) {
            appData->Labels[label.GetName()] = label.GetValue();
        }
    }
};

class TClusterNameInitializer : public IAppDataInitializer {
    const TKikimrRunConfig& Config;

public:
    TClusterNameInitializer(const TKikimrRunConfig& runConfig)
        : Config(runConfig)
    {
    }

    virtual void Initialize(NKikimr::TAppData* appData) override
    {
        appData->ClusterName = Config.ClusterName;
    }
};

class TYamlConfigInitializer : public IAppDataInitializer {
    const NKikimrConfig::TAppConfig& Config;

public:
    TYamlConfigInitializer(const TKikimrRunConfig& runConfig)
        : Config(runConfig.AppConfig)
    {
    }

    virtual void Initialize(NKikimr::TAppData* appData) override
    {
        appData->YamlConfigEnabled = Config.GetYamlConfigEnabled();
    }
};

TKikimrRunner::TKikimrRunner(std::shared_ptr<TModuleFactories> factories)
    : ModuleFactories(std::move(factories))
    , Counters(MakeIntrusive<::NMonitoring::TDynamicCounters>())
    , PollerThreads(MakeIntrusive<NInterconnect::TPollerThreads>())
    , ProcessMemoryInfoProvider(MakeIntrusive<NMemory::TProcessMemoryInfoProvider>())
{
}

TKikimrRunner::~TKikimrRunner() {
    if (ActorSystem) {
        ActorSystem->Stop();
        ActorSystem.Destroy();
    }
}

void TKikimrRunner::AddGlobalObject(std::shared_ptr<void> object) {
    GlobalObjects.push_back(std::move(object));
}

void TKikimrRunner::InitializeMonitoring(const TKikimrRunConfig& runConfig, bool includeHostName)
{
    const auto& appConfig = runConfig.AppConfig;
    NActors::TMon::TConfig monConfig;
    monConfig.Port = appConfig.HasMonitoringConfig() ? appConfig.GetMonitoringConfig().GetMonitoringPort() : 0;
    if (monConfig.Port) {
        monConfig.Title = appConfig.GetMonitoringConfig().GetMonitoringCaption();
        monConfig.Threads = appConfig.GetMonitoringConfig().GetMonitoringThreads();
        monConfig.Address = appConfig.GetMonitoringConfig().GetMonitoringAddress();
        monConfig.Certificate = appConfig.GetMonitoringConfig().GetMonitoringCertificate();
        monConfig.MaxRequestsPerSecond = appConfig.GetMonitoringConfig().GetMaxRequestsPerSecond();
        monConfig.InactivityTimeout = TDuration::Parse(appConfig.GetMonitoringConfig().GetInactivityTimeout());
        monConfig.CertificateFile = appConfig.GetMonitoringConfig().GetMonitoringCertificateFile();
        monConfig.PrivateKeyFile = appConfig.GetMonitoringConfig().GetMonitoringPrivateKeyFile();
        monConfig.CaFile = appConfig.GetMonitoringConfig().GetMonitoringCaFile();
        monConfig.ClientCertificateRequired = appConfig.GetMonitoringConfig().GetClientCertificateRequired();
        monConfig.RedirectMainPageTo = appConfig.GetMonitoringConfig().GetRedirectMainPageTo();
        monConfig.RequireCountersAuthentication = appConfig.GetMonitoringConfig().GetRequireCountersAuthentication();
        if (appConfig.GetMonitoringConfig().CompressContentTypesSize() > 0) {
            monConfig.CompressContentTypes.clear();
            std::ranges::copy(appConfig.GetMonitoringConfig().GetCompressContentTypes(), std::back_inserter(monConfig.CompressContentTypes));
        }
        if (includeHostName) {
            if (appConfig.HasNameserviceConfig() && appConfig.GetNameserviceConfig().NodeSize() > 0) {
                for (const auto& it : appConfig.GetNameserviceConfig().GetNode()) {
                    if (it.HasNodeId() && it.GetNodeId() == runConfig.NodeId) {
                        if (it.HasHost()) {
                            monConfig.Host = it.GetHost();
                        }
                        break;
                    }
                }
            }
            if (monConfig.Host) {
                monConfig.Title += " - " + monConfig.Host;
            }
        }

        const auto& securityConfig(runConfig.AppConfig.GetDomainsConfig().GetSecurityConfig());
        if (securityConfig.MonitoringAllowedSIDsSize() > 0) {
            monConfig.AllowedSIDs.assign(securityConfig.GetMonitoringAllowedSIDs().begin(), securityConfig.GetMonitoringAllowedSIDs().end());
        }
        if (securityConfig.AdministrationAllowedSIDsSize() > 0) {
            monConfig.AllowedSIDs.insert(monConfig.AllowedSIDs.end(), securityConfig.GetAdministrationAllowedSIDs().begin(), securityConfig.GetAdministrationAllowedSIDs().end());
        }
        monConfig.AllowOrigin = appConfig.GetMonitoringConfig().GetAllowOrigin();

        if (ModuleFactories && ModuleFactories->MonitoringFactory) {
            Monitoring = ModuleFactories->MonitoringFactory(std::move(monConfig), appConfig);
        } else {
            Monitoring = new NActors::TMon(std::move(monConfig));
        }
        if (Monitoring) {
            Monitoring->RegisterCountersPage("counters", "Counters", Counters);
            ActorsMonPage = Monitoring->RegisterIndexPage("actors", "Actors");
        }
    }
}

void TKikimrRunner::InitializeMonitoringLogin(const TKikimrRunConfig&)
{
    if (Monitoring) {
        Monitoring->RegisterActorHandler({
            .Path = "/login",
            .Handler = MakeWebLoginServiceId(),
            .AuthMode = TMon::EAuthMode::Disabled, // we don't require token for the login page - it's the page to get the token
        });
        Monitoring->RegisterActorHandler({
            .Path = "/logout",
            .Handler = MakeWebLoginServiceId(),
        });
    }
}

void TKikimrRunner::InitializeControlBoard(const TKikimrRunConfig& runConfig)
{
    if (Monitoring) {
        Monitoring->RegisterActorPage(ActorsMonPage, "icb", "Immediate Control Board", false, ActorSystem.Get(), MakeIcbId(runConfig.NodeId));
    }
}

static TString ReadFile(const TString& fileName) {
    TFileInput f(fileName);
    return f.ReadAll();
}

void TKikimrRunner::InitializeGracefulShutdown(const TKikimrRunConfig& runConfig) {
    GracefulShutdownSupported = true;
    DrainTimeout = TDuration::Seconds(30);
    CheckForStopInterval = TDuration::MilliSeconds(100);
    const auto& config = runConfig.AppConfig.GetShutdownConfig();
    if (config.HasMinDelayBeforeShutdownSeconds()) {
        MinDelayBeforeShutdown = TDuration::Seconds(config.GetMinDelayBeforeShutdownSeconds());
    }
    if (config.HasDrainTimeoutSeconds()) {
        DrainTimeout = TDuration::Seconds(config.GetDrainTimeoutSeconds());
    }
    if (config.HasCheckForStopIntervalMilliseconds()) {
        CheckForStopInterval = TDuration::MilliSeconds(config.GetCheckForStopIntervalMilliseconds());
    }
}

void TKikimrRunner::InitializeKqpController(const TKikimrRunConfig& runConfig) {
    if (runConfig.ServicesMask.EnableKqp) {
        auto& tableServiceConfig = runConfig.AppConfig.GetTableServiceConfig();
        auto& featureFlags = runConfig.AppConfig.GetFeatureFlags();
        KqpShutdownController.Reset(new NKqp::TKqpShutdownController(runConfig.NodeId, tableServiceConfig, featureFlags.GetEnableGracefulShutdown()));
        KqpShutdownController->Initialize(ActorSystem.Get());
    }
}

void TKikimrRunner::InitializeGRpc(const TKikimrRunConfig& runConfig) {
    const auto& appConfig = runConfig.AppConfig;
    EnabledGrpcService = appConfig.HasGRpcConfig() && appConfig.GetGRpcConfig().GetStartGRpcProxy();

    if (!GRpcServersWrapper) {
        GRpcServersWrapper = std::make_shared<TGRpcServersWrapper>();
    }

    // Open the gRPC port immediately: a node must be reachable while its cache warms (slow on a v2 cold bootstrap); cold queries are instead held at the query layer (KqpProxy) until warmup completes.
    GRpcServersWrapper->GrpcServersFactory = [runConfig, this] { return CreateGRpcServers(runConfig); };
}

TGRpcServers TKikimrRunner::CreateGRpcServers(const TKikimrRunConfig& runConfig) {
    const auto& appConfig = runConfig.AppConfig;

    TGRpcServers grpcServers;

    auto fillFn = [&](const NKikimrConfig::TGRpcConfig& grpcConfig, NYdbGrpc::TGRpcServer& server, NYdbGrpc::TServerOptions& opts) {
        const auto& services = grpcConfig.GetServices();
        const auto& rlServicesEnabled = grpcConfig.GetRatelimiterServicesEnabled();
        const auto& rlServicesDisabled = grpcConfig.GetRatelimiterServicesDisabled();

        class TServiceCfg {
        public:
            TServiceCfg(bool enabled)
                : ServiceEnabled(enabled)
            { }
            operator bool() const {
                return ServiceEnabled;
            }
            bool IsRlAllowed() const {
                return RlAllowed;
            }
            void SetRlAllowed(bool allowed) {
                RlAllowed = allowed;
            }
        private:
            bool ServiceEnabled = false;
            bool RlAllowed = false;
        };

        std::unordered_map<TString, TServiceCfg*> names;

        TServiceCfg hasLegacy = opts.SslData.Empty() && services.empty();
        names["legacy"] = &hasLegacy;
        TServiceCfg hasScripting = services.empty();
        names["scripting"] = &hasScripting;
        TServiceCfg hasCms = services.empty();
        names["cms"] = &hasCms;
        TServiceCfg hasMaintenance = services.empty();
        names["maintenance"] = &hasMaintenance;
        TServiceCfg hasDatabaseManagement = false;
        names["database_management"] = &hasDatabaseManagement;
        TServiceCfg hasKesus = services.empty();
        names["locking"] = names["kesus"] = &hasKesus;
        TServiceCfg hasMonitoring = services.empty();
        names["monitoring"] = &hasMonitoring;
        TServiceCfg hasDiscovery = services.empty();
        names["discovery"] = &hasDiscovery;
        TServiceCfg hasLocalDiscovery = false;
        names["local_discovery"] = &hasLocalDiscovery;
        TServiceCfg hasTableService = services.empty();
        names["table_service"] = &hasTableService;
        TServiceCfg hasSchemeService = false;
        TServiceCfg hasOperationService = false;
        TServiceCfg hasYql = false;
        names["yql"] = &hasYql;
        TServiceCfg hasYqlInternal = services.empty();
        names["yql_internal"] = &hasYqlInternal;
        TServiceCfg hasPQ = services.empty();
        names["pq"] = &hasPQ;
        TServiceCfg hasPQv1 = services.empty();
        names["pqv1"] = &hasPQv1;
        TServiceCfg hasTopic = services.empty();
        names["topic"] = &hasTopic;
        TServiceCfg hasPQCD = services.empty();
        names["pqcd"] = &hasPQCD;
        TServiceCfg hasObjectStorage = services.empty();
        names["object_storage"] = &hasObjectStorage;
        TServiceCfg hasClickhouseInternal = services.empty();
        names["clickhouse_internal"] = &hasClickhouseInternal;
        TServiceCfg hasRateLimiter = services.empty();
        names["rate_limiter"] = &hasRateLimiter;
        TServiceCfg hasExport = services.empty();
        names["export"] = &hasExport;
        TServiceCfg hasImport = services.empty();
        names["import"] = &hasImport;
        TServiceCfg hasAnalytics = false;
        names["analytics"] = &hasAnalytics;
        TServiceCfg hasDataStreams = false;
        names["datastreams"] = &hasDataStreams;
        TServiceCfg hasYandexQuery = false;
        names["yq"] = &hasYandexQuery;
        TServiceCfg hasYandexQueryPrivate = false;
        names["yq_private"] = &hasYandexQueryPrivate;
        TServiceCfg hasLogStore = false;
        names["logstore"] = &hasLogStore;
        TServiceCfg hasAuth = services.empty();
        names["auth"] = &hasAuth;
        TServiceCfg hasQueryService = services.empty();
        names["query_service"] = &hasQueryService;
        TServiceCfg hasKeyValue = services.empty();
        names["keyvalue"] = &hasKeyValue;
        TServiceCfg hasReplication = services.empty();
        names["replication"] = &hasReplication;
        TServiceCfg hasTabletService = services.empty();
        names["tablet_service"] = &hasTabletService;
        TServiceCfg hasView = services.empty();
        names["view"] = &hasView;
        TServiceCfg hasConfig = services.empty();
        names["config"] = &hasConfig;
        TServiceCfg hasBridge = services.empty();
        names["bridge"] = &hasBridge;
        TServiceCfg hasDistributedStorage = services.empty();
        names["distributed_storage"] = &hasDistributedStorage;
        TServiceCfg hasTestShard = services.empty();
        names["test_shard"] = &hasTestShard;
#if defined(YDB_EMBEDDED_NBS_ENABLED)
        TServiceCfg hasNbs = services.empty();
        names["nbs"] = &hasNbs;
#endif
        TServiceCfg hasSecretService = services.empty();
        names["secret"] = &hasSecretService;
        TServiceCfg hasUdfService = services.empty();
        names["udf"] = &hasUdfService;

        std::unordered_set<TString> enabled;
        for (const auto& name : services) {
            enabled.insert(name);
        }
        for (const auto& name : grpcConfig.GetServicesEnabled()) {
            enabled.insert(name);
        }

        std::unordered_set<TString> disabled;
        for (const auto& name : grpcConfig.GetServicesDisabled()) {
            disabled.insert(name);
        }

        for (const auto& name : enabled) {
            auto itName = names.find(name);
            if (itName != names.end()) {
                *(itName->second) = true;
            } else if (!ModuleFactories || !ModuleFactories->GrpcServiceFactory.Has(name)) {
                Cerr << "Unknown grpc service \"" << name << "\" was not enabled!" << Endl;
            }
        }

        for (const auto& name : disabled) {
            auto itName = names.find(name);
            if (itName != names.end()) {
                *(itName->second) = false;
            } else if (!ModuleFactories || !ModuleFactories->GrpcServiceFactory.Has(name)) {
                Cerr << "Unknown grpc service \"" << name << "\" was not disabled!" << Endl;
            }
        }

        // dependencies
        if (hasRateLimiter) {
            hasKesus = true;
        }

        if (hasYql) {
            hasTableService = true;
            hasYqlInternal = true;
        }

        if (hasTableService || hasYqlInternal || hasPQ || hasKesus || hasPQv1 || hasExport || hasImport || hasTopic) {
            hasSchemeService = true;
            hasOperationService = true;
            // backward compatability
            hasExport = true;
        }

        if (hasExport || hasImport) {
            hasExport = true;
            hasImport = true;
        }

        if (hasTableService || hasYql) {
            hasQueryService = true;
        }

        if (hasLegacy) {
            // Enable new public services when the legacy service is enabled
            hasTabletService = true;
        }

        // Enable RL for all services if enabled list is empty
        if (rlServicesEnabled.empty()) {
            for (auto& [name, cfg] : names) {
                Y_ABORT_UNLESS(cfg);
                cfg->SetRlAllowed(true);
            }
        } else {
            for (const auto& name : rlServicesEnabled) {
                auto itName = names.find(name);
                if (itName != names.end()) {
                    Y_ABORT_UNLESS(itName->second);
                    itName->second->SetRlAllowed(true);
                } else if (!ModuleFactories || !ModuleFactories->GrpcServiceFactory.Has(name)) {
                    Cerr << "Unknown grpc service \"" << name << "\" rl was not enabled" << Endl;
                }
            }
        }

        for (const auto& name : rlServicesDisabled) {
            auto itName = names.find(name);
            if (itName != names.end()) {
                Y_ABORT_UNLESS(itName->second);
                itName->second->SetRlAllowed(false);
            } else if (!ModuleFactories || !ModuleFactories->GrpcServiceFactory.Has(name)) {
                Cerr << "Unknown grpc service \"" << name << "\" rl was not disabled" << Endl;
            }
        }

        for (const auto& [name, isEnabled] : names) {
            if (*isEnabled) {
                enabled.insert(name);
            } else {
                disabled.insert(name);
            }
        }


        // TODO: for now we pass multiple proxies only to the table service
        const size_t proxyCount = Max(ui32{1}, grpcConfig.GetGRpcProxyCount());
        TVector<TActorId> grpcRequestProxies;
        grpcRequestProxies.reserve(proxyCount);
        for (size_t i = 0; i < proxyCount; ++i) {
            grpcRequestProxies.push_back(NGRpcService::CreateGRpcRequestProxyId(i));
        }

        if (hasLegacy) {
            // start legacy service
            auto grpcService = new NGRpcProxy::TGRpcService(grpcRequestProxies[0]);
            auto future = grpcService->Prepare(ActorSystem.Get(), NMsgBusProxy::CreatePersQueueMetaCacheV2Id(), NMsgBusProxy::CreateMsgBusProxyId(), Counters);
            auto startCb = [grpcService](NThreading::TFuture<void> result) {
                if (result.HasException()) {
                    try {
                        result.GetValue();
                    }
                    catch (const std::exception& ex) {
                        Y_ABORT("Unable to prepare GRpc service: %s", ex.what());
                    }
                }
                else {
                    grpcService->Start();
                }
            };

            future.Subscribe(startCb);
            server.AddService(grpcService);
        }

        if (hasTableService) {
            server.AddService(new NGRpcService::TGRpcYdbTableService(ActorSystem.Get(), Counters, AppData->InFlightLimiterRegistry,
                grpcRequestProxies, hasTableService.IsRlAllowed(), grpcConfig.GetHandlersPerCompletionQueue()));
        }

        if (hasClickhouseInternal) {
            server.AddService(new NGRpcService::TGRpcYdbClickhouseInternalService(ActorSystem.Get(), Counters,
                AppData->InFlightLimiterRegistry, grpcRequestProxies[0], hasClickhouseInternal.IsRlAllowed()));
        }

        if (hasObjectStorage) {
            server.AddService(new NGRpcService::TGRpcYdbObjectStorageService(ActorSystem.Get(), Counters,
                grpcRequestProxies[0], hasObjectStorage.IsRlAllowed()));
        }

        if (hasScripting) {
            server.AddService(new NGRpcService::TGRpcYdbScriptingService(ActorSystem.Get(), Counters,
                grpcRequestProxies[0], hasScripting.IsRlAllowed()));
        }

        if (hasSchemeService) {
            // RPC RL enabled
            // We have no way to disable or enable this service explicitly
            server.AddService(new NGRpcService::TGRpcYdbSchemeService(ActorSystem.Get(), Counters,
                grpcRequestProxies[0], true /*hasSchemeService.IsRlAllowed()*/));
        }

        if (hasSecretService) {
            server.AddService(new NGRpcService::TGRpcYdbSecretService(ActorSystem.Get(), Counters,
                grpcRequestProxies[0], hasSecretService.IsRlAllowed()));
        }

        if (hasUdfService) {
            server.AddService(new NGRpcService::TGRpcYdbUdfService(ActorSystem.Get(), Counters,
                grpcRequestProxies[0], hasUdfService.IsRlAllowed()));
        }

        if (hasOperationService) {
            server.AddService(new NGRpcService::TGRpcOperationService(ActorSystem.Get(), Counters,
                grpcRequestProxies[0], hasOperationService.IsRlAllowed()));
        }

        if (hasExport) {
            server.AddService(new NGRpcService::TGRpcYdbExportService(ActorSystem.Get(), Counters,
                grpcRequestProxies[0], hasExport.IsRlAllowed()));
        }

        if (hasImport) {
            server.AddService(new NGRpcService::TGRpcYdbImportService(ActorSystem.Get(), Counters,
                grpcRequestProxies[0], hasImport.IsRlAllowed()));
        }

        if (hasImport && hasExport && appConfig.GetFeatureFlags().GetEnableBackupService()) {
            server.AddService(new NGRpcService::TGRpcBackupService(ActorSystem.Get(), Counters,
                grpcRequestProxies[0], hasExport.IsRlAllowed()));
        }

        if (hasKesus) {
            server.AddService(new NKesus::TKesusGRpcService(ActorSystem.Get(), Counters,
                AppData->InFlightLimiterRegistry, grpcRequestProxies[0], hasKesus.IsRlAllowed()));
        }

        if (hasPQ) {
            server.AddService(new NKikimr::NGRpcService::TGRpcPersQueueService(ActorSystem.Get(), Counters, NMsgBusProxy::CreatePersQueueMetaCacheV2Id()));
        }

        if (hasPQv1) {
            server.AddService(new NGRpcService::V1::TGRpcPersQueueService(ActorSystem.Get(), Counters, NMsgBusProxy::CreatePersQueueMetaCacheV2Id(),
                grpcRequestProxies[0], hasPQv1.IsRlAllowed()));
        }

        if (hasPQv1 || hasTopic) {
            server.AddService(new NGRpcService::V1::TGRpcTopicService(ActorSystem.Get(), Counters, NMsgBusProxy::CreatePersQueueMetaCacheV2Id(),
                grpcRequestProxies[0], hasTopic.IsRlAllowed() || hasPQv1.IsRlAllowed()));
        }

        if (hasTopic) {
            server.AddService(new NGRpcService::V1::TGRpcTopicDeferredPublishService(ActorSystem.Get(), Counters,
                grpcRequestProxies[0], hasTopic.IsRlAllowed()));
        }

        if (hasPQCD) {
            // the service has its own flag since it should be capable of using custom grpc port
            const auto& pqcdConfig = AppData->PQClusterDiscoveryConfig;
            TMaybe<ui64> inflightLimit = Nothing();
            if (pqcdConfig.HasRequestInflightLimit() && pqcdConfig.GetRequestInflightLimit() > 0) {
                inflightLimit = pqcdConfig.GetRequestInflightLimit();
            }
            server.AddService(new NGRpcService::TGRpcPQClusterDiscoveryService(
                    ActorSystem.Get(), Counters, grpcRequestProxies[0], inflightLimit
            ));
        }

        if (hasCms) {
            server.AddService(new NGRpcService::TGRpcCmsService(ActorSystem.Get(), Counters,
                grpcRequestProxies[0], hasCms.IsRlAllowed()));

            server.AddService(new NGRpcService::TGRpcDynamicConfigService(ActorSystem.Get(), Counters,
                grpcRequestProxies[0], hasCms.IsRlAllowed()));
        }

        if (hasMaintenance) {
            server.AddService(new NGRpcService::TGRpcMaintenanceService(ActorSystem.Get(), Counters,
                grpcRequestProxies[0], hasMaintenance.IsRlAllowed()));
        }

        if (hasDatabaseManagement) {
            server.AddService(new NGRpcService::TGRpcDatabaseManagementService(ActorSystem.Get(), Counters,
                grpcRequestProxies[0], hasDatabaseManagement.IsRlAllowed()));
        }

        if (hasDiscovery) {
            server.AddService(new NGRpcService::TGRpcDiscoveryService(ActorSystem.Get(), Counters,grpcRequestProxies[0], hasDiscovery.IsRlAllowed()));
        }

        if (hasLocalDiscovery) {
            server.AddService(new NGRpcService::TGRpcLocalDiscoveryService(grpcConfig, ActorSystem.Get(), Counters, grpcRequestProxies[0]));
        }

        if (hasRateLimiter) {
            server.AddService(new NQuoter::TRateLimiterGRpcService(ActorSystem.Get(), Counters, grpcRequestProxies[0]));
        }

        if (hasMonitoring) {
            server.AddService(new NGRpcService::TGRpcMonitoringService(ActorSystem.Get(), Counters,
                grpcRequestProxies[0], hasMonitoring.IsRlAllowed()));
        }

        if (hasAuth) {
            server.AddService(new NGRpcService::TGRpcAuthService(ActorSystem.Get(), Counters,
                grpcRequestProxies[0], hasAuth.IsRlAllowed()));
        }

        if (hasDataStreams) {
            server.AddService(new NGRpcService::TGRpcDataStreamsService(ActorSystem.Get(), Counters,
                grpcRequestProxies[0], hasDataStreams.IsRlAllowed()));
        }

        if (hasYandexQuery || hasYandexQueryPrivate) {
            Y_ENSURE(ModuleFactories && ModuleFactories->FederatedQueryGrpcServicesFactory,
                "Federated Query gRPC services are not configured");
            const TFederatedQueryGrpcConfig fqConfig{
                .Public = hasYandexQuery,
                .Private = hasYandexQueryPrivate,
                .Table = hasTableService,
                .Scheme = hasSchemeService,
            };
            for (const auto& service : ModuleFactories->FederatedQueryGrpcServicesFactory->CreateGrpcServices(
                fqConfig, ActorSystem.Get(), Counters, grpcRequestProxies[0]))
            {
                server.AddService(service);
            }
        }

        if (hasQueryService) {
            server.AddService(new NGRpcService::TGRpcYdbQueryService(ActorSystem.Get(), Counters,
                grpcRequestProxies, hasDataStreams.IsRlAllowed(), grpcConfig.GetHandlersPerCompletionQueue()));
        }

        server.AddService(new NGRpcService::TGRpcYdbDebugService(ActorSystem.Get(), Counters,
            grpcRequestProxies, hasDataStreams.IsRlAllowed(), grpcConfig.GetHandlersPerCompletionQueue()));

        if (hasLogStore) {
            server.AddService(new NGRpcService::TGRpcYdbLogStoreService(ActorSystem.Get(), Counters,
                grpcRequestProxies[0], hasLogStore.IsRlAllowed()));
        }

        if (hasKeyValue) {
            server.AddService(new NGRpcService::TKeyValueGRpcServiceV1(ActorSystem.Get(), Counters,
                grpcRequestProxies[0]));
            server.AddService(new NGRpcService::TKeyValueGRpcServiceV2(ActorSystem.Get(), Counters,
                grpcRequestProxies[0]));
        }

        if (hasReplication) {
            server.AddService(new NGRpcService::TGRpcReplicationService(ActorSystem.Get(), Counters,
                grpcRequestProxies[0], hasReplication.IsRlAllowed()));
        }

        if (hasTabletService) {
            server.AddService(new NGRpcService::TGRpcYdbTabletService(ActorSystem.Get(), Counters, grpcRequestProxies,
                hasTabletService.IsRlAllowed(), grpcConfig.GetHandlersPerCompletionQueue()));
        }

        if (hasView) {
            server.AddService(new NGRpcService::TGRpcViewService(ActorSystem.Get(), Counters,
                grpcRequestProxies[0], hasView.IsRlAllowed()));
        }

        if (hasConfig) {
            server.AddService(new NGRpcService::TConfigGRpcService(ActorSystem.Get(), Counters, grpcRequestProxies[0]));
        }

        if (hasBridge) {
            server.AddService(new NGRpcService::TBridgeGRpcService(ActorSystem.Get(), Counters, grpcRequestProxies[0]));
        }

        if (hasDistributedStorage) {
            server.AddService(new NGRpcService::TDistributedStorageGRpcService(ActorSystem.Get(), Counters, grpcRequestProxies[0]));
        }

        if (hasTestShard) {
            server.AddService(new NGRpcService::TTestShardSetGRpcService(ActorSystem.Get(), Counters, grpcRequestProxies[0]));
        }
#if defined(YDB_EMBEDDED_NBS_ENABLED)
        if (hasNbs) {
            server.AddService(new NGRpcService::TNbsGRpcService(ActorSystem.Get(), Counters, grpcRequestProxies[0]));
        }
#endif
        if (ModuleFactories) {
            for (const auto& service : ModuleFactories->GrpcServiceFactory.Create(enabled, disabled, ActorSystem.Get(), Counters, grpcRequestProxies[0])) {
                server.AddService(service);
            }
        }
    };

    if (appConfig.HasGRpcConfig() && appConfig.GetGRpcConfig().GetStartGRpcProxy()) {
        const auto& grpcConfig = appConfig.GetGRpcConfig();

        NYdbGrpc::TServerOptions opts;
        opts.SetHost(grpcConfig.GetHost());
        opts.SetPort(grpcConfig.GetPort());
        opts.SetWorkerThreads(grpcConfig.GetWorkerThreads());
        opts.SetWorkersPerCompletionQueue(grpcConfig.GetWorkersPerCompletionQueue());
        opts.SetGRpcMemoryQuotaBytes(grpcConfig.GetGRpcMemoryQuotaBytes());
        opts.SetEnableGRpcMemoryQuota(grpcConfig.GetEnableGRpcMemoryQuota());
        opts.SetMaxMessageSize(grpcConfig.HasMaxMessageSize() ? grpcConfig.GetMaxMessageSize() : NYdb::NGrpc::DEFAULT_GRPC_MESSAGE_SIZE_LIMIT);
        opts.SetMaxGlobalRequestInFlight(grpcConfig.GetMaxInFlight());
        opts.SetLogger(NYdbGrpc::CreateActorSystemLogger(*ActorSystem.Get(), NKikimrServices::GRPC_SERVER));
        switch(grpcConfig.GetDefaultCompressionAlgorithm()) {
            case NKikimrConfig::TGRpcConfig::YDB_GRPC_COMPRESS_NONE: {
                opts.SetDefaultCompressionAlgorithm(GRPC_COMPRESS_NONE);
                break;
            }
            case NKikimrConfig::TGRpcConfig::YDB_GRPC_COMPRESS_DEFLATE: {
                opts.SetDefaultCompressionAlgorithm(GRPC_COMPRESS_DEFLATE);
                break;
            }
            case NKikimrConfig::TGRpcConfig::YDB_GRPC_COMPRESS_GZIP: {
                opts.SetDefaultCompressionAlgorithm(GRPC_COMPRESS_GZIP);
                break;
            }
        }

        switch(grpcConfig.GetDefaultCompressionLevel()) {
            case NKikimrConfig::TGRpcConfig::YDB_GRPC_COMPRESS_LEVEL_NONE: {
                opts.SetDefaultCompressionLevel(GRPC_COMPRESS_LEVEL_NONE);
                break;
            }

            case NKikimrConfig::TGRpcConfig::YDB_GRPC_COMPRESS_LEVEL_LOW: {
                opts.SetDefaultCompressionLevel(GRPC_COMPRESS_LEVEL_LOW);
                break;
            }
            case NKikimrConfig::TGRpcConfig::YDB_GRPC_COMPRESS_LEVEL_MED: {
                opts.SetDefaultCompressionLevel(GRPC_COMPRESS_LEVEL_MED);
                break;
            }
            case NKikimrConfig::TGRpcConfig::YDB_GRPC_COMPRESS_LEVEL_HIGH: {
                opts.SetDefaultCompressionLevel(GRPC_COMPRESS_LEVEL_HIGH);
                break;
            }
        }

        if (appConfig.HasDomainsConfig() &&
            appConfig.GetDomainsConfig().HasSecurityConfig() &&
            appConfig.GetDomainsConfig().GetSecurityConfig().HasEnforceUserTokenRequirement()) {
            opts.SetUseAuth(appConfig.GetDomainsConfig().GetSecurityConfig().GetEnforceUserTokenRequirement());
        }

        if (grpcConfig.GetKeepAliveEnable()) {
            opts.SetKeepAliveEnable(true);
            opts.SetKeepAliveIdleTimeoutTriggerSec(grpcConfig.GetKeepAliveIdleTimeoutTriggerSec());
            opts.SetKeepAliveMaxProbeCount(grpcConfig.GetKeepAliveMaxProbeCount());
            opts.SetKeepAliveProbeIntervalSec(grpcConfig.GetKeepAliveProbeIntervalSec());
        } else {
            opts.SetKeepAliveEnable(false);
        }

        if (grpcConfig.HasEndpointId()) {
            opts.SetEndpointId(grpcConfig.GetEndpointId());
        }

        NConsole::SetGRpcLibraryFunction();

#define GET_PATH_TO_FILE(GRPC_CONFIG, PRIMARY_FIELD, SECONDARY_FIELD) \
        (GRPC_CONFIG.Has##PRIMARY_FIELD() ? GRPC_CONFIG.Get##PRIMARY_FIELD() : GRPC_CONFIG.Get##SECONDARY_FIELD())

        NYdbGrpc::TServerOptions sslOpts = opts;
        if (grpcConfig.HasSslPort() && grpcConfig.GetSslPort()) {
            const auto& pathToCaFile = GET_PATH_TO_FILE(grpcConfig, PathToCaFile, CA);
            const auto& pathToCertificateFile = GET_PATH_TO_FILE(grpcConfig, PathToCertificateFile, Cert);
            const auto& pathToPrivateKeyFile = GET_PATH_TO_FILE(grpcConfig, PathToPrivateKeyFile, Key);

            Y_ABORT_UNLESS(!pathToCaFile.empty(), "CA not set");
            Y_ABORT_UNLESS(!pathToCertificateFile.empty(), "Cert not set");
            Y_ABORT_UNLESS(!pathToPrivateKeyFile.empty(), "Key not set");
            sslOpts.SetPort(grpcConfig.GetSslPort());
            NYdbGrpc::TSslData sslData;
            sslData.Root = ReadFile(pathToCaFile);
            sslData.Cert = ReadFile(pathToCertificateFile);
            sslData.Key = ReadFile(pathToPrivateKeyFile);
            FillGrpcSslDataFromClientCertificateAuthorization(sslData, appConfig);
            sslOpts.SetSslData(sslData);

            grpcServers.push_back({ "grpcs", new NYdbGrpc::TGRpcServer(sslOpts, Counters) });

            fillFn(grpcConfig, *grpcServers.back().second, sslOpts);
        }

        if (grpcConfig.GetPort()) {
            grpcServers.push_back({ "grpc", new NYdbGrpc::TGRpcServer(opts, Counters) });

            auto& server = *grpcServers.back().second;
            fillFn(grpcConfig, server, opts);

#if defined(YDB_EMBEDDED_NBS_ENABLED)
            if (auto blockStore = NYdb::NBS::NBlockStore::GetNbsFrontendBlockStore()) {
                server.AddService(NGRpcService::CreateClassicNbsGrpcService(
                    std::move(blockStore)));
            }
#endif
        }

        for (auto &ex : grpcConfig.GetExtEndpoints()) {
            // todo: check uniq
            if (ex.GetPort()) {
                NYdbGrpc::TServerOptions xopts = opts;
                xopts.SetPort(ex.GetPort());
                if (ex.GetHost())
                    xopts.SetHost(ex.GetHost());

                if (ex.HasEndpointId()) {
                    xopts.SetEndpointId(ex.GetEndpointId());
                }

                grpcServers.push_back({ "grpc", new NYdbGrpc::TGRpcServer(xopts, Counters) });
                fillFn(ex, *grpcServers.back().second, xopts);
            }

            if (ex.HasSslPort() && ex.GetSslPort()) {
                NYdbGrpc::TServerOptions xopts = opts;
                xopts.SetPort(ex.GetSslPort());

                if (ex.HasEndpointId()) {
                    xopts.SetEndpointId(ex.GetEndpointId());
                }

                NYdbGrpc::TSslData sslData;

                auto pathToCaFile = GET_PATH_TO_FILE(ex, PathToCaFile, CA);
                if (pathToCaFile.empty()) {
                    pathToCaFile = GET_PATH_TO_FILE(grpcConfig, PathToCaFile, CA);
                }
                sslData.Root = ReadFile(pathToCaFile);

                auto pathToCertificateFile = GET_PATH_TO_FILE(ex, PathToCertificateFile, Cert);
                if (pathToCertificateFile.empty()) {
                    pathToCertificateFile = GET_PATH_TO_FILE(grpcConfig, PathToCertificateFile, Cert);
                }
                sslData.Cert = ReadFile(pathToCertificateFile);

                auto pathToPrivateKeyFile = GET_PATH_TO_FILE(ex, PathToPrivateKeyFile, Key);
                if (pathToPrivateKeyFile.empty()) {
                    pathToPrivateKeyFile = GET_PATH_TO_FILE(grpcConfig, PathToPrivateKeyFile, Key);
                }
                sslData.Key = ReadFile(pathToPrivateKeyFile);
                // client_certificate_authorization applies to the main grpcs port only.
                // ext_endpoints need their own mTLS settings (not implemented yet).
#undef GET_PATH_TO_FILE

                xopts.SetSslData(sslData);

                Y_ABORT_UNLESS(xopts.SslData->Root, "CA not set");
                Y_ABORT_UNLESS(xopts.SslData->Cert, "Cert not set");
                Y_ABORT_UNLESS(xopts.SslData->Key, "Key not set");

                grpcServers.push_back({ "grpcs", new NYdbGrpc::TGRpcServer(xopts, Counters) });
                fillFn(ex, *grpcServers.back().second, xopts);
            }
        }
    }

    return grpcServers;
}

void TKikimrRunner::InitializeXdsBootstrapConfig(const TKikimrRunConfig& runConfig) {
    class TXdsBootstrapConfigBuilder {
    private:
        ::NKikimrConfig::TGRpcConfig::TXdsBootstrap ConfigYaml;
        TString JsonConfig;

    public:
        TXdsBootstrapConfigBuilder(const ::NKikimrConfig::TGRpcConfig::TXdsBootstrap& config)
            : ConfigYaml(config)
        {
            NJson::TJsonValue xdsBootstrapConfigJson;
            NProtobufJson::Proto2Json(ConfigYaml, xdsBootstrapConfigJson, {.FieldNameMode = NProtobufJson::TProto2JsonConfig::FldNameMode::FieldNameSnakeCaseDense});
            BuildFieldNode(&xdsBootstrapConfigJson);
            BuildFieldXdsServers(&xdsBootstrapConfigJson);
            JsonConfig = NJson::WriteJson(xdsBootstrapConfigJson, false);
        }

        TString Build() const {
            return JsonConfig;
        }

    private:
        void BuildFieldNode(NJson::TJsonValue* const json) const {
            NJson::TJsonValue& nodeJson = (*json)["node"];
            if (ConfigYaml.GetNode().HasMeta()) {
                // Message in protobuf can not contain field with name "metadata", so
                // Create field "meta" with string in JSON format
                // Convert string from field "meta" to JsonValue struct and write to field "metadata"
                ConvertStringToJsonValue(nodeJson["meta"].GetString(), &nodeJson["metadata"]);
                nodeJson.EraseValue("meta");
            }
        }

        void BuildFieldXdsServers(NJson::TJsonValue* const json) const {
            NJson::TJsonValue& xdsServersJson = *json;
            NJson::TJsonValue::TArray xdsServers;
            xdsServersJson["xds_servers"].GetArray(&xdsServers);
            xdsServersJson.EraseValue("xds_servers");
            for (auto& xdsServerJson : xdsServers) {
                NJson::TJsonValue::TArray channelCreds;
                xdsServerJson["channel_creds"].GetArray(&channelCreds);
                xdsServerJson.EraseValue("channel_creds");
                for (auto& channelCredJson : channelCreds) {
                    if (channelCredJson.Has("config")) {
                        const TString configJson = channelCredJson["config"].GetString();
                        ConvertStringToJsonValue(configJson, &channelCredJson["config"]);
                    }
                    xdsServerJson["channel_creds"].AppendValue(channelCredJson);
                }
                xdsServersJson["xds_servers"].AppendValue(xdsServerJson);
            }
        }

        void ConvertStringToJsonValue(const TString& jsonString, NJson::TJsonValue* const out) const {
            NJson::TJsonReaderConfig jsonConfig;
            if (!NJson::ReadJsonTree(jsonString, &jsonConfig, out)) {
                Cerr << "Warning: Failed to parse JSON string in ConvertStringToJsonValue: \"" << jsonString << "\"" << Endl;
                *out = NJson::TJsonValue();
            }
        }
    };

    static const TString XDS_BOOTSTRAP_ENV = "GRPC_XDS_BOOTSTRAP";
    static const TString XDS_BOOTSTRAP_CONFIG_ENV = "GRPC_XDS_BOOTSTRAP_CONFIG";
    if (GetEnv(XDS_BOOTSTRAP_ENV).empty() && GetEnv(XDS_BOOTSTRAP_CONFIG_ENV).empty() && runConfig.AppConfig.GetGRpcConfig().HasXdsBootstrap()) {
        SetEnv(XDS_BOOTSTRAP_CONFIG_ENV, TXdsBootstrapConfigBuilder(runConfig.AppConfig.GetGRpcConfig().GetXdsBootstrap()).Build());
    }
}

void TKikimrRunner::InitializeAllocator(const TKikimrRunConfig& runConfig) {
    const auto& cfg = runConfig.AppConfig;
    const auto& allocConfig = cfg.GetAllocatorConfig();
    for (const auto& a : allocConfig.GetParam()) {
        NMalloc::MallocInfo().SetParam(a.first.c_str(), a.second.c_str());
    }

    const bool useQuotedArrowPool = allocConfig.GetEnableArrowQuotedAllocator();
    if (useQuotedArrowPool) {
        NKikimr::SetArrowAllocator(NMiniKQL::GetQuotedArrowMemoryPool());
    }
#if defined(ALLOW_DEFAULT_ALLOCATOR)
    if (allocConfig.GetEnableDefaultAllocator()) {
        if (!useQuotedArrowPool) {
            NKikimr::SetArrowAllocator(arrow::default_memory_pool());
        }
        NKikimr::UseDefaultAllocator();
    }
#endif
}

void TKikimrRunner::InitializeAppData(const TKikimrRunConfig& runConfig)
{
    const auto& cfg = runConfig.AppConfig;

    bool useAutoConfig = !cfg.HasActorSystemConfig() || NeedToUseAutoConfig(cfg.GetActorSystemConfig());
    bool useSharedThreads = useAutoConfig && cfg.GetActorSystemConfig().GetUseSharedThreads();
    NAutoConfigInitializer::TASPools pools = NAutoConfigInitializer::GetASPools(cfg.GetActorSystemConfig(), useAutoConfig);
    TMap<TString, ui32> servicePools = NAutoConfigInitializer::GetServicePools(cfg.GetActorSystemConfig(), useAutoConfig);

    if (useSharedThreads) {
        pools.SystemPoolId = 0;
        pools.UserPoolId = 1;
        pools.BatchPoolId = 2;
        pools.IOPoolId = 3;
        pools.ICPoolId = 4;
        servicePools.clear();
        servicePools["Interconnect"] = 4;
    }

    AppData.Reset(new TAppData(pools.SystemPoolId, pools.UserPoolId, pools.IOPoolId, pools.BatchPoolId,
                               servicePools,
                               TypeRegistry.Get(),
                               FunctionRegistry.Get(),
                               FormatFactory.Get(),
                               &KikimrShouldContinue));

    const auto& pathMapping = runConfig.AppConfig.GetResourcePathPrefixMapping();
    if (pathMapping.RulesSize()) {
        AppData->SetPathNormalizer(std::make_shared<NPathAliasing::TPathNormalizer>(pathMapping, Counters));
    }
    AppData->DataShardExportFactory = ModuleFactories ? ModuleFactories->DataShardExportFactory.get() : nullptr;
    AppData->SqsEventsWriterFactory = ModuleFactories ? ModuleFactories->SqsEventsWriterFactory.get() : nullptr;
    if (ModuleFactories && !ModuleFactories->PersQueueMirrorReaderFactory && runConfig.AppConfig.GetFeatureFlags().GetEnableInsecureMirrorFactory()) {
        ModuleFactories->PersQueueMirrorReaderFactory =
             std::make_shared<NKikimr::NPQ::TPersQueueInsecureMirrorReaderFactory>();
    }
    AppData->PersQueueMirrorReaderFactory = ModuleFactories ? ModuleFactories->PersQueueMirrorReaderFactory.get() : nullptr;
    AppData->PersQueueGetReadSessionsInfoWorkerFactory = ModuleFactories ? ModuleFactories->PQReadSessionsInfoWorkerFactory.get() : nullptr;
    AppData->IoContextFactory = ModuleFactories ? ModuleFactories->IoContextFactory.get() : nullptr;
    AppData->SchemeOperationFactory = ModuleFactories ? ModuleFactories->SchemeOperationFactory.get() : nullptr;
    // TODO: Remove this backward-compatible initialization once all applications
    // explicitly configure their system-view scan factory.
    if (!ModuleFactories) {
        ModuleFactories = std::make_shared<TModuleFactories>();
    }
    if (!ModuleFactories->SystemViewScanFactory) {
        ModuleFactories->SystemViewScanFactory.reset(NSysView::CreateSystemViewScanFactory());
    }
    AppData->SystemViewScanFactory = ModuleFactories->SystemViewScanFactory.get();
    // TODO: Remove this backward-compatible initialization once all applications
    // explicitly configure their SQL backup provider.
    if (!ModuleFactories->SqlBackupProvider) {
        ModuleFactories->SqlBackupProvider.reset(NSchemeShard::NSqlBackup::CreateProvider());
    }
    AppData->SqlBackupProvider = ModuleFactories->SqlBackupProvider.get();
    // TODO: Remove this backward-compatible initialization once all applications
    // explicitly configure their Federated Query gRPC services factory.
    if (!ModuleFactories->FederatedQueryGrpcServicesFactory) {
        ModuleFactories->FederatedQueryGrpcServicesFactory.reset(CreateFederatedQueryGrpcServicesFactory());
    }
    AppData->ConfigSwissKnife = ModuleFactories ? ModuleFactories->ConfigSwissKnife.get() : nullptr;

    AppData->TransferWriterFactory = ModuleFactories ? ModuleFactories->TransferWriterFactory : nullptr;

    AppData->SqsAuthFactory = ModuleFactories
        ? ModuleFactories->SqsAuthFactory.get()
        : nullptr;

    AppData->DataStreamsAuthFactory = ModuleFactories
        ? ModuleFactories->DataStreamsAuthFactory.get()
        : nullptr;

    AppData->FolderServiceFactory = ModuleFactories
        ? ModuleFactories->FolderServiceFactory
        : nullptr;

    if (runConfig.ServicesMask.EnableLongTxService) {
        AppData->SnapshotRegistryHolder = CreateImmutableSnapshotRegistryHolder();
    }

    AppData->Counters = Counters;
    AppData->Mon = Monitoring.Get();
    AppData->PollerThreads = PollerThreads;
    AppData->LocalScopeId = runConfig.ScopeId;

    // setup streaming config
    if (runConfig.AppConfig.GetGRpcConfig().HasStreamingConfig()) {
        AppData->StreamingConfig.CopyFrom(runConfig.AppConfig.GetGRpcConfig().GetStreamingConfig());
    }

    if (runConfig.AppConfig.HasPQConfig()) {
        AppData->PQConfig.CopyFrom(runConfig.AppConfig.GetPQConfig());
    }

    if (runConfig.AppConfig.HasPQClusterDiscoveryConfig()) {
        AppData->PQClusterDiscoveryConfig.CopyFrom(runConfig.AppConfig.GetPQClusterDiscoveryConfig());
    }

    if (runConfig.AppConfig.HasKafkaProxyConfig()) {
        AppData->KafkaProxyConfig.CopyFrom(runConfig.AppConfig.GetKafkaProxyConfig());
    }

    if (runConfig.AppConfig.HasHttpProxyConfig()) {
        AppData->HttpProxyConfig.CopyFrom(runConfig.AppConfig.GetHttpProxyConfig());
    }

    if (runConfig.AppConfig.HasNetClassifierConfig()) {
        AppData->NetClassifierConfig.CopyFrom(runConfig.AppConfig.GetNetClassifierConfig());
    }

    if (runConfig.AppConfig.HasSqsConfig()) {
        AppData->SqsConfig.CopyFrom(runConfig.AppConfig.GetSqsConfig());
    }

    if (runConfig.AppConfig.HasAuthConfig()) {
        AppData->AuthConfig.CopyFrom(runConfig.AppConfig.GetAuthConfig());
    }

    if (runConfig.AppConfig.HasKeyConfig()) {
        AppData->KeyConfig.CopyFrom(runConfig.AppConfig.GetKeyConfig());
    }

    if (runConfig.AppConfig.HasPDiskKeyConfig()) {
        AppData->PDiskKeyConfig.CopyFrom(runConfig.AppConfig.GetPDiskKeyConfig());
    }

    if (runConfig.AppConfig.HasHiveConfig()) {
        AppData->HiveConfig.CopyFrom(runConfig.AppConfig.GetHiveConfig());
    }

    if (runConfig.AppConfig.HasDataShardConfig()) {
        AppData->DataShardConfig = runConfig.AppConfig.GetDataShardConfig();
    }

    if (runConfig.AppConfig.HasColumnShardConfig()) {
        AppData->ColumnShardConfig = runConfig.AppConfig.GetColumnShardConfig();
    }

    if (runConfig.AppConfig.HasSmallBlobsQuotaConfig()) {
        AppData->SmallBlobsQuotaConfig = runConfig.AppConfig.GetSmallBlobsQuotaConfig();
    }

    if (runConfig.AppConfig.HasSchemeShardConfig()) {
        AppData->SchemeShardConfig = runConfig.AppConfig.GetSchemeShardConfig();
    }

    if (runConfig.AppConfig.HasMeteringConfig()) {
        AppData->MeteringConfig = runConfig.AppConfig.GetMeteringConfig();
    }

    if (runConfig.AppConfig.HasAuditConfig()) {
        AppData->AuditConfig = runConfig.AppConfig.GetAuditConfig();
    }

    AppData->TenantName = runConfig.TenantName;

    if (runConfig.AppConfig.GetDynamicNodeConfig().GetNodeInfo().HasName()) {
        AppData->NodeName = runConfig.AppConfig.GetDynamicNodeConfig().GetNodeInfo().GetName();
    }

    if (runConfig.AppConfig.HasBootstrapConfig()) {
        AppData->BootstrapConfig = runConfig.AppConfig.GetBootstrapConfig();
    }

    if (runConfig.AppConfig.HasSharedCacheConfig()) {
        AppData->SharedCacheConfig = runConfig.AppConfig.GetSharedCacheConfig();
    }

    if (runConfig.AppConfig.HasAwsCompatibilityConfig()) {
        AppData->AwsCompatibilityConfig = runConfig.AppConfig.GetAwsCompatibilityConfig();
    }

    if (runConfig.AppConfig.HasAwsClientConfig()) {
        AppData->AwsClientConfig = runConfig.AppConfig.GetAwsClientConfig();
    }

    if (runConfig.AppConfig.HasS3ProxyResolverConfig()) {
        AppData->S3ProxyResolverConfig = runConfig.AppConfig.GetS3ProxyResolverConfig();
    }

    if (runConfig.AppConfig.HasGraphConfig()) {
        AppData->GraphConfig.CopyFrom(runConfig.AppConfig.GetGraphConfig());
    }

    if (runConfig.AppConfig.HasMetadataCacheConfig()) {
        AppData->MetadataCacheConfig.CopyFrom(runConfig.AppConfig.GetMetadataCacheConfig());
    }

    if (runConfig.AppConfig.HasMemoryControllerConfig()) {
        AppData->MemoryControllerConfig.CopyFrom(runConfig.AppConfig.GetMemoryControllerConfig());
    }

    if (runConfig.AppConfig.HasReplicationConfig()) {
        AppData->ReplicationConfig = runConfig.AppConfig.GetReplicationConfig();
    }

    if (runConfig.AppConfig.HasHealthCheckConfig()) {
        AppData->HealthCheckConfig = runConfig.AppConfig.GetHealthCheckConfig();
    }

    if (runConfig.AppConfig.HasWorkloadManagerConfig()) {
        AppData->WorkloadManagerConfig = runConfig.AppConfig.GetWorkloadManagerConfig();
    }

    if (runConfig.AppConfig.HasQueryServiceConfig()) {
        AppData->QueryServiceConfig = runConfig.AppConfig.GetQueryServiceConfig();
    }

    if (runConfig.AppConfig.HasBridgeConfig()) {
        AppData->BridgeConfig = runConfig.AppConfig.GetBridgeConfig();
        AppData->BridgeModeEnabled = true;
    }

    if (runConfig.AppConfig.HasStatisticsConfig()) {
        AppData->StatisticsConfig = runConfig.AppConfig.GetStatisticsConfig();
    }

    if (runConfig.AppConfig.HasMetricsConfig()) {
        AppData->MetricsConfig.InitializeFromProto(runConfig.AppConfig.GetMetricsConfig());
    }

    if (runConfig.AppConfig.HasSystemTabletBackupConfig()) {
        AppData->SystemTabletBackupConfig = runConfig.AppConfig.GetSystemTabletBackupConfig();
    }

    if (runConfig.AppConfig.HasDataIntegrityTrailsConfig()) {
        AppData->DataIntegrityTrailsConfig = runConfig.AppConfig.GetDataIntegrityTrailsConfig();
    }

    if (runConfig.AppConfig.HasRecoveryShardConfig()) {
        AppData->RecoveryShardConfig = runConfig.AppConfig.GetRecoveryShardConfig();
    }

    // setup resource profiles
    AppData->ResourceProfiles = new TResourceProfiles;
    if (runConfig.AppConfig.GetBootstrapConfig().ResourceProfilesSize()) {
        AppData->ResourceProfiles->LoadProfiles(runConfig.AppConfig.GetBootstrapConfig().GetResourceProfiles());
    }

    if (runConfig.AppConfig.GetBootstrapConfig().HasEnableIntrospection()) {
        AppData->EnableIntrospection = runConfig.AppConfig.GetBootstrapConfig().GetEnableIntrospection();
    }

    if (runConfig.AppConfig.HasClusterDiagnosticsConfig()) {
        AppData->ClusterDiagnosticsConfig.CopyFrom(runConfig.AppConfig.GetClusterDiagnosticsConfig());
    }

    if (runConfig.AppConfig.HasLongTxServiceConfig()) {
        AppData->LongTxServiceConfig.CopyFrom(runConfig.AppConfig.GetLongTxServiceConfig());
    }

    if (runConfig.AppConfig.HasUdfStoreConfig()) {
        AppData->UdfStoreConfig.CopyFrom(runConfig.AppConfig.GetUdfStoreConfig());
    }

    auto initializerFactories = ModuleFactories
        ? ModuleFactories->AppDataInitializerFactories
        : TVector<TAppDataInitializersFactory>{};
    // TODO: Remove the compatibility default after all server entry points supply their app-data initializers.
    if (initializerFactories.empty()) {
        initializerFactories = {CreateKqpAppDataInitializer};
    }
    for (const auto& factory : initializerFactories) {
        if (auto initializer = factory({runConfig.AppConfig, this})) {
            initializer->Initialize(AppData.Get());
        }
    }

    TAppDataInitializersList appDataInitializers;
    // setup domain info
    appDataInitializers.AddAppDataInitializer(new TDomainsInitializer(runConfig));
    // setup channel profiles
    appDataInitializers.AddAppDataInitializer(new TChannelProfilesInitializer(runConfig));
    // setup proxy scheme cache
    appDataInitializers.AddAppDataInitializer(new TProxySchemeCacheInitializer(runConfig));
    // setup dynamic nameservice
    appDataInitializers.AddAppDataInitializer(new TDynamicNameserviceInitializer(runConfig));
    // setup cms
    appDataInitializers.AddAppDataInitializer(new TCmsInitializer(runConfig));
    // setup labels
    appDataInitializers.AddAppDataInitializer(new TLabelsInitializer(runConfig));
    // setup cluster name
    appDataInitializers.AddAppDataInitializer(new TClusterNameInitializer(runConfig));
    // setup yaml config info
    appDataInitializers.AddAppDataInitializer(new TYamlConfigInitializer(runConfig));

    appDataInitializers.Initialize(AppData.Get());

#if defined(PROFILE_MEMORY_ALLOCATIONS)
    NKikimr::NMiniKQL::InitializeGlobalPagedBufferCounters(AppData->Counters);
#endif
}

void TKikimrRunner::InitializeLogSettings(const TKikimrRunConfig& runConfig)
{
    auto logBackend = CreateLogBackendWithUnifiedAgent(runConfig, Counters);
    LogBackend.reset(logBackend.Release());

    if (!runConfig.AppConfig.HasLogConfig())
        return;

    auto logConfig = runConfig.AppConfig.GetLogConfig();
    LogSettings.Reset(new NActors::NLog::TSettings(NActors::TActorId(runConfig.NodeId, "logger"),
        NActorsServices::LOGGER,
        (NActors::NLog::EPriority)logConfig.GetDefaultLevel(),
        (NActors::NLog::EPriority)logConfig.GetDefaultSamplingLevel(),
        logConfig.GetDefaultSamplingRate(),
        logConfig.GetTimeThresholdMs()));

    LogSettings->Append(
        NActorsServices::EServiceCommon_MIN,
        NActorsServices::EServiceCommon_MAX,
        NActorsServices::EServiceCommon_Name
    );
    LogSettings->Append(
        NKikimrServices::EServiceKikimr_MIN,
        NKikimrServices::EServiceKikimr_MAX,
        NKikimrServices::EServiceKikimr_Name
    );

    LogSettings->ClusterName = logConfig.HasClusterName() ? logConfig.GetClusterName() : "";
    LogSettings->TenantName = runConfig.TenantName;
    LogSettings->NodeId = runConfig.NodeId;

    if (logConfig.GetFormat() == "full") {
        LogSettings->Format = NLog::TSettings::PLAIN_FULL_FORMAT;
    } else if (logConfig.GetFormat() == "short") {
        LogSettings->Format = NLog::TSettings::PLAIN_SHORT_FORMAT;
    } else if (logConfig.GetFormat() == "json") {
        LogSettings->Format = NLog::TSettings::JSON_FORMAT;
    } else {
        Y_ABORT("Unknown log format: \"%s\"", logConfig.GetFormat().data());
    }

    if (logConfig.HasAllowDropEntries()) {
        LogSettings->SetAllowDrop(logConfig.GetAllowDropEntries());
    }

    if (logConfig.HasEnableStructuredLogInJson()) {
        LogSettings->SetEnableStructuredLogInJson(logConfig.GetEnableStructuredLogInJson());
    }

    if (logConfig.HasUseLocalTimestamps()) {
        LogSettings->SetUseLocalTimestamps(logConfig.GetUseLocalTimestamps());
    }

    // Configure short host name in all log formats
    TString fullHostName = HostName();
    size_t firstDot = fullHostName.find_first_of('.');
    LogSettings->ShortHostName = fullHostName.substr(0, firstDot);
}

std::optional<NActors::NStructuredLog::TBaseOtelLogSink::TOtelSettings>
GetBaseOtelSettings(const NKikimrConfig::TLogConfig_TSink& effective) {

    NActors::NStructuredLog::TBaseOtelLogSink::TOtelSettings settings;
    settings.CollectorUri = effective.GetCollectorUri();
    settings.ScopeName = effective.GetScopeName();
    settings.RpcTimeout = TDuration::MilliSeconds(effective.GetRpcTimeout());
    settings.MaxFlushBatchSize = effective.GetMaxBatchSize();
    settings.AutoFlushBatchSize = effective.GetFlushBatchSize();
    settings.AutoFlushInterval = TDuration::MilliSeconds(effective.GetFlushBatchTimeout());
    settings.MaxActiveRequests = effective.GetMaxActiveWrites();
    settings.MaxQueuedMessages = effective.GetMaxQueueSize();
    settings.FirstRetryBackoff = TDuration::MilliSeconds(effective.GetFirstRetryTimeout());
    settings.LastRetryBackoff = TDuration::MilliSeconds(effective.GetMaxRetryTimeout());
    settings.MaxRetryCount = effective.GetMaxWriteAttempts();

    return settings;
}

std::optional<NKikimr::NKqp::NEventLog::TBaseColumnShardLogWriter::TDatabaseSettings>
GetColumnShardDatabaseSettings(const NKikimrConfig::TLogConfig_TSink& effective) {

    NKikimr::NKqp::NEventLog::TBaseColumnShardLogWriter::TDatabaseSettings settings;

    settings.DatabasePath = effective.GetDatabasePath();
    settings.TableName = effective.GetTableName();
    if (settings.TableName.empty()) {
        static std::map<std::string,std::string> defaultTableNames {
            {"kqp-requests", "kqp_requests"},
            {"audit-schemeshard", "audit_schemeshard"},
            {"audit-grpc-proxy", "audit_grpc_proxy"},
            {"audit-grpc-conn", "audit_grpc_conn"},
            {"audit-grpc-login", "audit_grpc_login"},
            {"audit-monitoring", "audit_monitoring"},
            {"audit-heartbeat", "audit_heartbeat"},
            {"audit-bsc", "audit_bsc"},
            {"audit-distconf", "audit_distconf"},
            {"audit-web-login", "audit_web_login"},
            {"audit-console", "audit_console"},
            {"tli-datashard", "tli_datashard"},
            {"tli-session", "tli_session"}
        };
        auto it = defaultTableNames.find(effective.GetSource());
        if (it != end(defaultTableNames)) {
            settings.TableName = it->second;
        } else {
            Cerr << "LogSinksConfig: Table name is not specified and unknown default table for source=" << effective.GetSource() << Endl;
            return {};
        }
    }
    settings.MaxBatchSize = effective.GetMaxBatchSize();
    settings.FlushBatchSize = effective.GetFlushBatchSize();

    settings.FlushTimeout = TDuration::MilliSeconds(effective.GetFlushBatchTimeout());

    settings.TableShardsCount = effective.GetTableShardsCount();
    settings.MaxWriteAttempts = effective.GetMaxWriteAttempts();
    settings.MaxActiveWrites = effective.GetMaxActiveWrites();
    settings.TryCreateTimeout = TDuration::MilliSeconds(effective.GetTryCreateTimeout());
    return settings;
}

std::shared_ptr<NActors::NStructuredLog::ILogSink> CreateLogSink(const NKikimrConfig::TLogConfig_TSink& sink) {

    auto eventSource = sink.GetSource();
    auto destination = sink.GetDestination();

#define TRY_CREATE_SINK(Class, GetSettings) if (eventSource == Class :: GetSinkSourceName()    \
             && destination == Class :: GetSinkDestinationName()) {                            \
        auto settings = GetSettings(sink);                                                     \
        if (!settings.has_value()) {                                                           \
            return nullptr;                                                                    \
        }                                                                                      \
        return std::make_shared<Class>(settings.value());                                      \
    }

// Create event sinks
#define TRY_CREATE_EVENT_SINK(TemplateClass, LogClass, GetSettings) \
    TRY_CREATE_SINK(TemplateClass <LogClass>, GetSettings);

#define TRY_CREATE_EVENT_SINKS(TemplateClass, GetSettings)                                                \
    TRY_CREATE_EVENT_SINK(TemplateClass, NKqp::NEventLog::TKqpEventLog, GetSettings);                     \
    TRY_CREATE_EVENT_SINK(TemplateClass, NKqp::NEventLog::TDataShardTliEventLog, GetSettings);            \
    TRY_CREATE_EVENT_SINK(TemplateClass, NKqp::NEventLog::TSessionTliEventLog, GetSettings);              \
    TRY_CREATE_EVENT_SINK(TemplateClass, NKqp::NEventLog::NAudit::TSchemeShardEventLog, GetSettings);     \
    TRY_CREATE_EVENT_SINK(TemplateClass, NKqp::NEventLog::NAudit::TGrpcProxyEventLog, GetSettings);       \
    TRY_CREATE_EVENT_SINK(TemplateClass, NKqp::NEventLog::NAudit::TGrpcConnEventLog, GetSettings);        \
    TRY_CREATE_EVENT_SINK(TemplateClass, NKqp::NEventLog::NAudit::TGrpcLoginEventLog, GetSettings);       \
    TRY_CREATE_EVENT_SINK(TemplateClass, NKqp::NEventLog::NAudit::TMonitoringEventLog, GetSettings);      \
    TRY_CREATE_EVENT_SINK(TemplateClass, NKqp::NEventLog::NAudit::TAuditServiceEventLog, GetSettings);    \
    TRY_CREATE_EVENT_SINK(TemplateClass, NKqp::NEventLog::NAudit::TBscEventLog, GetSettings);             \
    TRY_CREATE_EVENT_SINK(TemplateClass, NKqp::NEventLog::NAudit::TDistconfEventLog, GetSettings);        \
    TRY_CREATE_EVENT_SINK(TemplateClass, NKqp::NEventLog::NAudit::TWebLoginEventLog, GetSettings);        \
    TRY_CREATE_EVENT_SINK(TemplateClass, NKqp::NEventLog::NAudit::TConsoleEventLog, GetSettings);

    // Common logs to otel
    TRY_CREATE_SINK(NActors::NStructuredLog::TFullOtelLogSink, GetBaseOtelSettings);

    // Write event logs to otel
    TRY_CREATE_EVENT_SINKS(NKqp::NEventLog::TSimpleOtelLogWriter, GetBaseOtelSettings);
    TRY_CREATE_EVENT_SINKS(NKqp::NEventLog::TFullOtelLogWriter, GetBaseOtelSettings);

    // Write event logs to columnshard
    TRY_CREATE_EVENT_SINKS(NKqp::NEventLog::TColumnShardLogWriter, GetColumnShardDatabaseSettings);

#undef TRY_CREATE_SINK
#undef TRY_CREATE_EVENT_SINK
#undef TRY_CREATE_EVENT_SINKS

    return nullptr;
}

void ApplyLogSinkSettings(const NKikimrConfig::TLogConfig &config, NLog::TSettings& logSettings) {
    NActors::NLog::TSettings::TLogSinkMap sinks;

    const NKikimrConfig::TLogConfig_TSink* defaultSinkPtr{nullptr};
    TString defaultSinkConfig;
    for(const auto& sink: config.GetSink()) {
        if (sink.GetSource() == DefaultSinkName) {
            defaultSinkConfig = sink.ShortDebugString();
            defaultSinkPtr = & sink;
            break;
        }
    }

    std::set<TString> keys;
    for(const auto& sink: config.GetSink()) {
        if (&sink == defaultSinkPtr) {
            continue;
        }

        NKikimrConfig::TLogConfig_TSink effectiveSettings;
        if (defaultSinkPtr != nullptr) {
            effectiveSettings.CopyFrom(*defaultSinkPtr);
        }
        effectiveSettings.MergeFrom(sink);

        auto sinkConfig = effectiveSettings.ShortDebugString();

        if (!sink.HasSource()) {
            Cerr << "LogSinksConfig: Source is not specified for config=" << sinkConfig << Endl;
            continue;
        }

        if (keys.contains(sinkConfig)) {
            Cerr << "LogSinksConfig: Configuration has duplicate sinks config=" << sinkConfig << Endl;
            continue;
        }
        keys.insert(sinkConfig);

        auto sinkPtr = CreateLogSink(effectiveSettings);
        if (sinkPtr != nullptr) {
            sinks[sinkConfig] = sinkPtr;
        } else {
            Cerr << "LogSinksConfig: Can't create sink config=" << sinkConfig << Endl;
        }
    }

    logSettings.Sinks.atomic_store(MakeTrueAtomicShared<NLog::TSettings::TLogSinkMap>(std::move(sinks)));
}

void TKikimrRunner::ApplyLogSettings(const TKikimrRunConfig& runConfig)
{
    if (!runConfig.AppConfig.HasLogConfig())
        return;

    auto logConfig = runConfig.AppConfig.GetLogConfig();
    for (const auto& entry : logConfig.GetEntry()) {
        const TString& componentName = entry.GetComponent();

        NLog::EComponent component;
        if (componentName.empty()) {
            component = NLog::InvalidComponent;
        } else {
            component = LogSettings->FindComponent(componentName);

            if (logConfig.GetIgnoreUnknownComponents()
                    && component == NLog::InvalidComponent)
            {
                continue;
            }

            Y_ABORT_UNLESS(component != NLog::InvalidComponent, "Invalid component name in log configuration file: \"%s\"",
                componentName.data());
        }

        TString explanation;
        if (entry.HasLevel()) {
            auto prio = (NLog::EPriority)entry.GetLevel();
            Y_ABORT_UNLESS(LogSettings->SetLevel(prio, component, explanation) == 0);

            if (component == NKikimrServices::GRPC_LIBRARY) {
                NConsole::SetGRpcLibraryLogVerbosity(prio);
            }
        }
        if (entry.HasSamplingLevel()) {
            Y_ABORT_UNLESS(LogSettings->SetSamplingLevel((NLog::EPriority)entry.GetSamplingLevel(), component, explanation) == 0);
        }
        if (entry.HasSamplingRate()) {
            Y_ABORT_UNLESS(LogSettings->SetSamplingRate(entry.GetSamplingRate(), component, explanation) == 0);
        }
    }

    ApplyLogSinkSettings(logConfig, *LogSettings);
}

void TKikimrRunner::InitializeActorSystem(
    const TKikimrRunConfig& runConfig,
    TIntrusivePtr<TServiceInitializersList> serviceInitializers,
    const TBasicKikimrServicesMask& servicesMask)
{
    THolder<TActorSystemSetup> setup(new TActorSystemSetup());

    serviceInitializers->InitializeServices(setup.Get(), AppData.Get());

    if (Monitoring) {
        setup->LocalServices.emplace_back(MakeWebLoginServiceId(), TActorSetupCmd(CreateWebLoginService(),
            TMailboxType::HTSwap, AppData->UserPoolId));
        setup->LocalServices.emplace_back(NCrossRef::MakeCrossRefActorId(), TActorSetupCmd(NCrossRef::CreateCrossRefActor(),
            TMailboxType::HTSwap, AppData->SystemPoolId));
        setup->LocalServices.emplace_back(MakeMonVDiskStreamId(), TActorSetupCmd(CreateMonVDiskStreamActor(),
            TMailboxType::HTSwap, AppData->SystemPoolId));
        setup->LocalServices.emplace_back(MakeMonGetBlobId(), TActorSetupCmd(CreateMonGetBlobActor(),
            TMailboxType::HTSwap, AppData->SystemPoolId));
        setup->LocalServices.emplace_back(MakeMonBlobRangeId(), TActorSetupCmd(CreateMonBlobRangeActor(),
            TMailboxType::HTSwap, AppData->SystemPoolId));
        setup->LocalServices.emplace_back(MakeMonCheckIntegrityId(), TActorSetupCmd(CreateMonCheckIntegrityActor(),
            TMailboxType::HTSwap, AppData->SystemPoolId));
    }

    ApplyLogSettings(runConfig);

    ActorSystem.Reset(new TActorSystem(setup, AppData.Get(), LogSettings));

    if (Monitoring) {
        if (servicesMask.EnableLogger) {
            Monitoring->RegisterActorPage(
                ActorsMonPage,
                "logger",
                "Logger",
                false,
                ActorSystem.Get(),
                LogSettings->LoggerActorId);
        }

        if (servicesMask.EnableProfiler) {
            Monitoring->RegisterActorPage(
                ActorsMonPage,
                "profiler",
                "Profiler",
                false,
                ActorSystem.Get(),
                MakeProfilerID(runConfig.NodeId));
        }

        if (servicesMask.EnableLoadService) {
            Monitoring->RegisterActorPage(
                ActorsMonPage,
                "load",
                "Load",
                false,
                ActorSystem.Get(),
                MakeLoadServiceID(runConfig.NodeId));
        }

        if (servicesMask.EnableFailureInjectionService) {
            Monitoring->RegisterActorPage(
                ActorsMonPage,
                "failure_injection",
                "Failure Injection",
                false,
                ActorSystem.Get(),
                MakeBlobStorageFailureInjectionID(runConfig.NodeId));
        }

        Monitoring->RegisterActorPage(
                nullptr,
                "get_blob",
                TString(),
                false,
                ActorSystem.Get(),
                MakeMonGetBlobId());

        Monitoring->RegisterActorPage(
                ActorsMonPage,
                "persistent_buffer",
                "Persistent Buffer",
                false,
                ActorSystem.Get(),
                MakeMonPersistentBufferID(runConfig.NodeId));

        Monitoring->RegisterActorPage(
                nullptr,
                "blob_range",
                TString(),
                false,
                ActorSystem.Get(),
                MakeMonBlobRangeId());

        Monitoring->RegisterActorPage(
                nullptr,
                "check_integrity",
                TString(),
                false,
                ActorSystem.Get(),
                MakeMonCheckIntegrityId());

        Monitoring->RegisterActorPage(
                nullptr,
                "vdisk_stream",
                TString(),
                false,
                ActorSystem.Get(),
                MakeMonVDiskStreamId());

        Monitoring->RegisterActorPage(
                ActorsMonPage->RegisterIndexPage("interconnect", "Interconnect"),
                "overview",
                "Interconnect overview",
                false,
                ActorSystem.Get(),
                NInterconnect::MakeInterconnectMonActorId(runConfig.NodeId));

        if (servicesMask.EnableGRpcService) {
            Monitoring->RegisterActorPage(nullptr, "grpc", "GRPC", false, ActorSystem.Get(), NGRpcService::GrpcMonServiceId());
        }
    }

    if (servicesMask.EnableSqs && AppData->SqsConfig.GetEnableSqs()) {
        if (AppData->SqsConfig.GetHttpServerConfig().GetPort()) {

            SqsHttp.Reset(new NSQS::TAsyncHttpServer(AppData->SqsConfig));
            SqsHttp->Initialize(ActorSystem.Get(),
                                GetServiceCounters(AppData->Counters, "sqs"),
                                GetServiceCounters(AppData->Counters, "ymq_public"),
                                AppData->UserPoolId);
        }
    }

    if (runConfig.AppConfig.HasGRpcConfig()) {
        ui32 port = runConfig.AppConfig.GetGRpcConfig().GetPort();

        if (!port) {
            port = runConfig.AppConfig.GetGRpcConfig().GetSslPort();
        }

        if (port) {
            auto driverConfig = NYdb::TDriverConfig().SetEndpoint(TStringBuilder() << "localhost:" << port);
            YdbDriver.Reset(new NYdb::TDriver(driverConfig));
            AppData->YdbDriver = YdbDriver.Get();
        }
    }

    if (ModuleServiceInitializers) {
        ModuleServiceInitializers->OnActorSystemCreated(ActorSystem.Get());
    }

    if (runConfig.AppConfig.HasPQConfig()) {
        const auto& pqConfig = runConfig.AppConfig.GetPQConfig();
        if (pqConfig.GetEnabled() && pqConfig.GetMirrorConfig().GetEnabled()) {
            if (AppData->PersQueueMirrorReaderFactory) {
                AppData->PersQueueMirrorReaderFactory->Initialize(
                    ActorSystem.Get(),
                    pqConfig.GetMirrorConfig().GetPQLibSettings()
                );
            }
        }
    }
}

void TKikimrRunner::RecordEmptyDomainSensor() {
    const auto& labels = AppData->Labels;
    const auto it = labels.find("empty_domain_during_node_registration");
    if (it != labels.end() && it->second == "true") {
        GetServiceCounters(AppData->Counters, "ydb")
            ->GetSubgroup("subsystem", "nodeRegistration")
            ->GetCounter("EmptyDomainName")->Inc();
    }
}

TIntrusivePtr<TServiceInitializersList> TKikimrRunner::CreateServiceInitializersList(
    const TKikimrRunConfig& runConfig,
    const TBasicKikimrServicesMask& serviceMask) {

    using namespace NKikimrServicesInitializers;
    TIntrusivePtr<TServiceInitializersList> sil(new TServiceInitializersList);
    const auto actorSystemInfo = std::make_shared<TActorSystemInitializationInfo>();

    if (serviceMask.EnableMemoryLog) {
        sil->AddServiceInitializer(new TMemoryLogInitializer(runConfig));
    }

    if (serviceMask.EnableBasicServices) {
        sil->AddServiceInitializer(new TBasicServicesInitializer(runConfig, ModuleFactories, actorSystemInfo));
    }
    if (serviceMask.EnableIcbService) {
        sil->AddServiceInitializer(new TImmediateControlBoardInitializer(runConfig));
    }
    if (serviceMask.EnableWhiteBoard) {
        sil->AddServiceInitializer(new TWhiteBoardServiceInitializer(runConfig));
    }
    if (serviceMask.EnableBSNodeWarden) {
        sil->AddServiceInitializer(new TBSNodeWardenInitializer(runConfig));
    }
    if (serviceMask.EnableSchemeBoardMonitoring) {
        sil->AddServiceInitializer(new TSchemeBoardMonitoringInitializer(runConfig));
    }
    if (serviceMask.EnableStateStorageService) {
        sil->AddServiceInitializer(new TStateStorageServiceInitializer(runConfig));
    }
    if (serviceMask.EnableLocalService) {
        sil->AddServiceInitializer(new TLocalServiceInitializer(runConfig));
    }
    if (serviceMask.EnableSharedCache) {
        sil->AddServiceInitializer(new TSharedCacheInitializer(runConfig));
    }
    if (serviceMask.EnableBlobCache) {
        sil->AddServiceInitializer(new TBlobCacheInitializer(runConfig));
    }
    if (serviceMask.EnableLogger) {
        sil->AddServiceInitializer(new TLoggerInitializer(runConfig, LogSettings, LogBackend));
    }
    if (serviceMask.EnableSchedulerActor) {
        sil->AddServiceInitializer(new TSchedulerActorInitializer(runConfig));
    }
    if (serviceMask.EnableProfiler) {
        sil->AddServiceInitializer(new TProfilerInitializer(runConfig));
    }
    if (serviceMask.EnableResourceBroker) {
        sil->AddServiceInitializer(new TResourceBrokerInitializer(runConfig));
    }
    if (serviceMask.EnableTabletResolver) {
        sil->AddServiceInitializer(new TTabletResolverInitializer(runConfig));
        sil->AddServiceInitializer(new TTabletPipePerNodeCachesInitializer(runConfig));
    }
    if (serviceMask.EnableTabletMonitoringProxy) {
        sil->AddServiceInitializer(new TTabletMonitoringProxyInitializer(runConfig));
    }
    if (serviceMask.EnableTabletCountersAggregator) {
        sil->AddServiceInitializer(new TTabletCountersAggregatorInitializer(runConfig));
    }
    if (serviceMask.EnableGRpcProxyStatus) {
        sil->AddServiceInitializer(new TGRpcProxyStatusInitializer(runConfig));
    }
    if (serviceMask.EnableRestartsCountPublisher) {
        sil->AddServiceInitializer(new TRestartsCountPublisher(runConfig));
    }
    if (serviceMask.EnableBootstrapper) {
        sil->AddServiceInitializer(new TBootstrapperInitializer(runConfig));
    }
    if (serviceMask.EnableMediatorTimeCastProxy) {
        sil->AddServiceInitializer(new TMediatorTimeCastProxyInitializer(runConfig));
    }
    if (serviceMask.EnableTxProxy) {
        sil->AddServiceInitializer(new TTxProxyInitializer(runConfig));
    }

    if (serviceMask.EnableSecurityServices) {
        sil->AddServiceInitializer(new TSecurityServicesInitializer(runConfig, ModuleFactories));
    }
    if (serviceMask.EnablePersQueueClusterTracker) {
        sil->AddServiceInitializer(new TPersQueueClusterTrackerInitializer(runConfig));
    }

    sil->AddServiceInitializer(new TWriteSessionsQuoterInitializer(runConfig));
    sil->AddServiceInitializer(new TTopicDeferredPublishRegistryInitializer(runConfig));

    if (serviceMask.EnablePersQueueDirectReadCache) {
        sil->AddServiceInitializer(new TPersQueueDirectReadCacheInitializer(runConfig));
    }

    if (serviceMask.EnableIcNodeCacheService) {
        sil->AddServiceInitializer(new TIcNodeCacheServiceInitializer(runConfig));
    }

    if (serviceMask.EnableMiniKQLCompileService) {
        sil->AddServiceInitializer(new TMiniKQLCompileServiceInitializer(runConfig));
    }

    if (serviceMask.EnableHealthCheckService) {
        sil->AddServiceInitializer(new THealthCheckInitializer(runConfig));
    }

    if (serviceMask.EnableCountersInfoProvider) {
        sil->AddServiceInitializer(new TCountersInfoProviderInitializer(runConfig));
    }

    if (serviceMask.EnableGRpcService) {
        sil->AddServiceInitializer(new TGRpcServicesInitializer(runConfig, ModuleFactories));
    }

#ifdef ACTORSLIB_COLLECT_EXEC_STATS
    if (serviceMask.EnableStatsCollector) {
        sil->AddServiceInitializer(new TStatsCollectorInitializer(runConfig));
    }
#endif
    if (serviceMask.EnableSelfPing) {
        sil->AddServiceInitializer(new TSelfPingInitializer(runConfig));
    }
    if (serviceMask.EnableTabletMonitor) {
        sil->AddServiceInitializer(new NKikimrServicesInitializers::TTabletMonitorInitializer(
            runConfig,
            new NNodeTabletMonitor::TTabletStateClassifier(),
            new NNodeTabletMonitor::TTabletListRenderer()));
    }

    if (serviceMask.EnableViewerService) {
        sil->AddServiceInitializer(new TViewerInitializer(runConfig, ModuleFactories));
    }
    if (serviceMask.EnableLoadService) {
        sil->AddServiceInitializer(new TLoadInitializer(runConfig));
    }
    if (serviceMask.EnableFailureInjectionService) {
        sil->AddServiceInitializer(new TFailureInjectionInitializer(runConfig));
    }
    if (serviceMask.EnablePersQueueL2Cache) {
        sil->AddServiceInitializer(new TPersQueueL2CacheInitializer(runConfig));
    }
    if (serviceMask.EnableNetClassifier) {
        sil->AddServiceInitializer(new TNetClassifierInitializer(runConfig));
    }

    sil->AddServiceInitializer(new TMonPersistentBufferInitializer(runConfig));

    sil->AddServiceInitializer(new TMemProfMonitorInitializer(runConfig, ProcessMemoryInfoProvider));

#if defined(ENABLE_MEMORY_TRACKING)
    if (serviceMask.EnableMemoryTracker) {
        sil->AddServiceInitializer(new TMemoryTrackerInitializer(runConfig));
    }
#endif

    sil->AddServiceInitializer(new TMemoryControllerInitializer(runConfig, ProcessMemoryInfoProvider));

    if (serviceMask.EnableKqp || serviceMask.EnableYandexQuery) {
        sil->AddServiceInitializer(new TYqlLogsInitializer(runConfig));
    }

    auto initializerFactories = ModuleFactories
        ? ModuleFactories->ServiceInitializerFactories
        : TVector<TServiceInitializersFactory>{};
    // TODO: Remove the compatibility defaults after all server entry points supply their initializers.
    if (initializerFactories.empty()) {
        TFederatedQueryDependencies fqDependencies;
        if (ModuleFactories) {
            fqDependencies.PqCmConnections = ModuleFactories->PqCmConnections;
            fqDependencies.FolderServiceFactory = ModuleFactories->FolderServiceFactory;
            fqDependencies.AdditionalComputationNodeFactories = ModuleFactories->AdditionalComputationNodeFactories;
        }
        initializerFactories = {
            CreateWorkloadManagerServiceInitializer,
            CreateFederatedQueryServiceInitializerFactory(std::move(fqDependencies)),
            CreateKqpServiceInitializer,
        };
    }

    const TServiceInitializerContext context{
        runConfig.AppConfig, serviceMask, runConfig.NodeId, AppData.Get(), actorSystemInfo, this,
        ModuleFactories ? ModuleFactories->QueryReplayBackendFactory : nullptr,
        MakeGRpcServersManagerId(runConfig.NodeId)};
    ModuleServiceInitializers = MakeIntrusive<TServiceInitializersList>();
    for (const auto& factory : initializerFactories) {
        if (auto initializer = factory(context)) {
            ModuleServiceInitializers->AddServiceInitializer(std::move(initializer));
        }
    }
    sil->AddServiceInitializer(ModuleServiceInitializers);

    if (serviceMask.EnableMetadataProvider) {
        sil->AddServiceInitializer(new TMetadataProviderInitializer(runConfig));
    }

    if (serviceMask.EnableCompDiskLimiter) {
        sil->AddServiceInitializer(new TCompDiskLimiterInitializer(runConfig));
    }

    if (serviceMask.EnableGroupedMemoryLimiter) {
        sil->AddServiceInitializer(new TScanGroupedMemoryLimiterInitializer(runConfig));
        sil->AddServiceInitializer(new TCompGroupedMemoryLimiterInitializer(runConfig));
        sil->AddServiceInitializer(new TDeduplicationGroupedMemoryLimiterInitializer(runConfig));
    }

    if (serviceMask.EnableCompPriorities) {
        sil->AddServiceInitializer(new TCompPrioritiesInitializer(runConfig));
    }

    if (serviceMask.EnableCompConveyor || serviceMask.EnableInsertConveyor || serviceMask.EnableScanConveyor) {
        sil->AddServiceInitializer(new TCompositeConveyorInitializer(runConfig));
    }

    if (serviceMask.EnableGeneralCachePortionsMetadata) {
        sil->AddServiceInitializer(new TGeneralCachePortionsMetadataInitializer(runConfig));
    }

    if (serviceMask.EnableGeneralCacheColumnData) {
        sil->AddServiceInitializer(new TGeneralCacheColumnDataInitializer(runConfig));
    }

    if (serviceMask.EnableCms) {
        sil->AddServiceInitializer(new TCmsServiceInitializer(runConfig));
    }

    if (serviceMask.EnableSqs) {
        sil->AddServiceInitializer(new TSqsServiceInitializer(runConfig, ModuleFactories));
    }

    if (serviceMask.EnableHttpProxy) {
        sil->AddServiceInitializer(new THttpProxyServiceInitializer(runConfig, ModuleFactories));
    }

    if (serviceMask.EnableConfigsDispatcher) {
        sil->AddServiceInitializer(new TConfigsDispatcherInitializer(runConfig));
    }

    if (serviceMask.EnableConfigsCache) {
        sil->AddServiceInitializer(new TConfigsCacheInitializer(runConfig));
    }

    if (serviceMask.EnableTabletInfo) {
        sil->AddServiceInitializer(new TTabletInfoInitializer(runConfig));
    }

    sil->AddServiceInitializer(new TLeaseHolderInitializer(runConfig));
    sil->AddServiceInitializer(new TConfigValidatorsInitializer(runConfig));

    if (serviceMask.EnableQuoterService) {
        sil->AddServiceInitializer(new TQuoterServiceInitializer(runConfig));
    }

    if (serviceMask.EnableSysViewService) {
        sil->AddServiceInitializer(new TSysViewServiceInitializer(runConfig));
    }

    if (serviceMask.EnableMeteringWriter) {
        sil->AddServiceInitializer(new TMeteringWriterInitializer(runConfig));
    }

    if (serviceMask.EnableAuditWriter) {
        sil->AddServiceInitializer(new TAuditWriterInitializer(runConfig));
    }

    if (serviceMask.EnableLongTxService) {
        sil->AddServiceInitializer(new TLongTxServiceInitializer(runConfig));
    }

    if (serviceMask.EnableSequenceProxyService) {
        sil->AddServiceInitializer(new TSequenceProxyServiceInitializer(runConfig));
    }

    if (serviceMask.EnableReplicationService) {
        sil->AddServiceInitializer(new TReplicationServiceInitializer(runConfig));
    }

    if (serviceMask.EnableKafkaProxy) {
        sil->AddServiceInitializer(new TKafkaProxyServiceInitializer(runConfig));
    }

    sil->AddServiceInitializer(new TStatServiceInitializer(runConfig));

    if (serviceMask.EnableDatabaseMetadataCache) {
        sil->AddServiceInitializer(new TDatabaseMetadataCacheInitializer(runConfig));
    }

    if (serviceMask.EnableGraphService) {
        sil->AddServiceInitializer(new TGraphServiceInitializer(runConfig));
    }

    if (serviceMask.EnableAwsService) {
        sil->AddServiceInitializer(new TAwsApiInitializer(*this));
    }

    if (serviceMask.EnableOverloadManager) {
        sil->AddServiceInitializer(new TOverloadManagerInitializer(runConfig));
    }

    if (serviceMask.EnableCsFlowControlManager) {
        sil->AddServiceInitializer(new TFlowControlManagerInitializer(runConfig));
    }

#if defined(YDB_EMBEDDED_NBS_ENABLED)
    if (serviceMask.EnableNBSService) {
        sil->AddServiceInitializer(new TNbsServiceInitializer(runConfig));
    }
#endif

    if (serviceMask.EnableUdfStore) {
        Y_ABORT_UNLESS(NKqp::AsDynamicFunctionRegistry(FunctionRegistry.Get()),
            "FunctionRegistry must implement NKqp::IDynamicFunctionRegistry for UDF store");
        sil->AddServiceInitializer(new TUdfStoreInitializer(runConfig, FunctionRegistry));
    }

    return sil;
}

void TKikimrRunner::KikimrStart() {
    for (auto plugin: Plugins) {
        plugin->Start();
    }

    if (!!PollerThreads) {
        PollerThreads->Start();
    }

    ThreadSigmask(SIG_BLOCK);
    if (ActorSystem) {
        ActorSystem->Start();
        YDB_LOG_NOTICE_CTX(*ActorSystem, GetProgramSvnVersion());
    }

    if (!!Monitoring) {
        Monitoring->Start(ActorSystem.Get());
    }

    if (GRpcServersWrapper) {
        GRpcServersWrapper->Servers = GRpcServersWrapper->GrpcServersFactory();
        GRpcServersManager = ActorSystem->Register(new TGRpcServersManager(
            GRpcServersWrapper, ProcessMemoryInfoProvider, TDuration::Zero()));
        ActorSystem->RegisterLocalService(NKikimr::MakeGRpcServersManagerId(ActorSystem->NodeId), GRpcServersManager);
    }

    if (SqsHttp) {
        SqsHttp->Start();
    }

#if defined(YDB_EMBEDDED_NBS_ENABLED)
    NYdb::NBS::NBlockStore::StartNbsService();
#endif

    EnableActorCallstack();
    ThreadSigmask(SIG_UNBLOCK);
}

void TKikimrRunner::KikimrStop(bool graceful) {
    Y_UNUSED(graceful);

    bool enableReleaseNodeNameOnGracefulShutdown = AppData->FeatureFlags.GetEnableReleaseNodeNameOnGracefulShutdown();

    if (enableReleaseNodeNameOnGracefulShutdown) {
        using namespace NKikimr::NNodeBroker;
        using TEvent = TEvNodeBroker::TEvGracefulShutdownRequest;

        const ui32 nodeId = ActorSystem->NodeId;
        bool isDynamicNode = AppData->DynamicNameserviceConfig->MinDynamicNodeId <= nodeId;

        if (isDynamicNode) {
            NTabletPipe::TClientConfig pipeConfig;
            pipeConfig.RetryPolicy = {.RetryLimitCount = 10};
            auto pipe = NTabletPipe::CreateClient({}, MakeNodeBrokerID(), pipeConfig);
            TActorId nodeBrokerPipe = ActorSystem->Register(pipe);
            THolder<TEvent> event = MakeHolder<TEvent>();
            event->Record.SetNodeId(nodeId);

            auto pipeEv = new IEventHandle(nodeBrokerPipe, TActorId(), event.Release());
            pipeEv->Rewrite(TEvTabletPipe::EvSend, nodeBrokerPipe);
            ActorSystem->Send(pipeEv);
        }
    }

    if (EnabledGrpcService) {
        ActorSystem->Send(new IEventHandle(NGRpcService::CreateGrpcPublisherServiceActorId(), {}, new TEvents::TEvPoisonPill));
    }

    THPTimer timer;
    TIntrusivePtr<TDrainProgress> drainProgress;;
    if (AppData->FeatureFlags.GetEnableDrainOnShutdown() && GracefulShutdownSupported && ActorSystem) {
        drainProgress = new TDrainProgress();
        drainProgress->OnSend();
        ActorSystem->Send(new IEventHandle(MakeTenantPoolRootID(), {}, new TEvLocal::TEvLocalDrainNode(drainProgress)));
    }

    if (KqpShutdownController) {
        KqpShutdownController->Stop();
    }

    DisableActorCallstack();

#if defined(YDB_EMBEDDED_NBS_ENABLED)
    NYdb::NBS::NBlockStore::StopNbsService();
#endif

    if (drainProgress) {
        ui32 maxTicks = DrainTimeout.MilliSeconds() / 100;
        for (ui32 i = 0; i < maxTicks; i++) {
            auto cnt = drainProgress->GetOnlineTabletsEstimate();
            if (cnt > 0) {
                Cerr << "Waiting for drain to complete: " << cnt << " tablets are online on node." << Endl;
            }

            if (drainProgress->CheckCompleted() || cnt == 0) {
                Cerr << "Drain completed." << Endl;
                break;
            }

            Sleep(TDuration::MilliSeconds(100));
        }

        auto stillOnline = drainProgress->GetOnlineTabletsEstimate();
        if (stillOnline > 0) {
            Cerr << "Drain completed, but " << *stillOnline << " tablet(s) are online." << Endl;
        }
    }

    // Wait for a minimum delay to make sure that clients forget about this node
    auto passedTime = TDuration::Seconds(timer.Passed());
    if (MinDelayBeforeShutdown > passedTime) {
        Sleep(MinDelayBeforeShutdown - passedTime);
    }

    if (ActorSystem) {
        ActorSystem->BroadcastToProxies([](const TActorId& proxyId) {
            return new IEventHandle(proxyId, {}, new TEvInterconnect::TEvTerminate);
        });
        ActorSystem->Send(new IEventHandle(MakeInterconnectListenerActorId(false), {}, new TEvents::TEvPoisonPill));
        ActorSystem->Send(new IEventHandle(MakeInterconnectListenerActorId(true), {}, new TEvents::TEvPoisonPill));
    }

    if (SqsHttp) {
        SqsHttp->Shutdown();
    }

    if (Monitoring) {
        Monitoring->Stop();
    }

    if (PollerThreads) {
        PollerThreads->Stop();
    }

    if (SqsHttp) {
        SqsHttp.Destroy();
    }

    // stop processing grpc requests/response - we must stop feeding ActorSystem
    if (GRpcServersManager) {
        StopAcceptingGRpcRequests(GRpcServersWrapper);
    }

    if (ModuleServiceInitializers) {
        ModuleServiceInitializers->Stop();
    }

    if (ActorSystem) {
        ActorSystem->Stop();
    }

    // Actors may reply to in-flight requests until the actor system stops;
    // grpc threads must stop before ActorSystem->Cleanup() destroys mailboxes they send to.
    if (GRpcServersManager) {
        StopGRpcServers(GRpcServersWrapper);
    }

    if (ModuleFactories) {
        if (ModuleFactories->DataShardExportFactory) {
            ModuleFactories->DataShardExportFactory->Shutdown();
        }
    }

    for (auto plugin: Plugins) {
        plugin->Stop();
    }

    if (ActorSystem) {
        ActorSystem->Cleanup();
    }

#if defined(YDB_EMBEDDED_NBS_ENABLED)
    // Disconnect tasks posted during actor shutdown have run on the NBS
    // executors. Join those threads before ~TKikimrRunner frees TActorSystem.
    NYdb::NBS::NBlockStore::StopNbsExecutors();
#endif

    if (YdbDriver) {
        YdbDriver->Stop(true);
    }
}

void TKikimrRunner::BusyLoop() {
    auto shouldContinueState = KikimrShouldContinue.PollState();
    while (shouldContinueState == TProgramShouldContinue::Continue) {
        Sleep(CheckForStopInterval);
        shouldContinueState = KikimrShouldContinue.PollState();
    }
}

TProgramShouldContinue TKikimrRunner::KikimrShouldContinue;

void TKikimrRunner::OnTerminate(int) {
    KikimrShouldContinue.ShouldStop(0);
}

void TKikimrRunner::SetSignalHandlers() {
#ifdef _unix_
    signal(SIGPIPE, SIG_IGN);
#endif
    signal(SIGINT, &TKikimrRunner::OnTerminate);
    signal(SIGTERM, &TKikimrRunner::OnTerminate);

#if !defined(_win_)
    if (IsTrue(GetEnv("YDB_ENABLE_SIGNAL_BACKTRACE"))) {
        Singleton<TTraceCollector>(TTraceCollector::DEFAULT_SIGNALS);
    }

    SetAsyncSignalHandler(SIGHUP, [](int) {
        TLogBackend::ReopenAllBackends();
    });
#endif
}

void TKikimrRunner::InitializeRegistries(const TKikimrRunConfig& runConfig) {
    TypeRegistry.Reset(new NScheme::TKikimrTypeRegistry());
    TypeRegistry->CalculateMetadataEtag();

    FunctionRegistry = NKqp::CreateDynamicFunctionRegistry(NMiniKQL::CreateBuiltinRegistry());
    FormatFactory.Reset(new TFormatFactory);

    const TString& udfsDir = runConfig.AppConfig.GetUDFsDir();

    TVector<TString> udfsPaths;
    if (!udfsDir.empty()) {
        if (NFs::Exists(udfsDir) && IsDir(udfsDir)) {
            NMiniKQL::FindUdfsInDir(udfsDir, &udfsPaths);
            if (udfsPaths.empty()) {
                Cout << "UDF directory " << udfsDir << " contains no dynamic UDFs." << Endl;
            } else {
                Cout << "UDF directory " << udfsDir << " contains " << udfsPaths.size() << " dynamic UDFs." << Endl;
            }
            NMiniKQL::TUdfModuleRemappings remappings;
            for (const auto& udfPath : udfsPaths) {
                FunctionRegistry->LoadUdfs(udfPath, remappings, 0);
            }
        } else {
            Cout << "UDF directory " << udfsDir << " doesn't exist, no dynamic UDFs will be loaded." << Endl;
        }
    } else {
        Cout << "UDFsDir is not specified, no dynamic UDFs will be loaded." << Endl;
    }

    NKikimr::NMiniKQL::FillStaticModules(*FunctionRegistry);

    NKikHouse::RegisterFormat(*FormatFactory);
}

void TKikimrRunner::InitializePlugins(const TKikimrRunConfig& runConfig) {
    for (const auto& initializer: runConfig.Plugins) {
        if (auto plugin = initializer->CreatePlugin()) {
            Plugins.push_back(plugin);
        }
    }
}

TIntrusivePtr<TKikimrRunner> TKikimrRunner::CreateKikimrRunner(
        const TKikimrRunConfig& runConfig,
        std::shared_ptr<TModuleFactories> factories) {
    TIntrusivePtr<TKikimrRunner> runner(new TKikimrRunner(factories));
    runner->InitializeXdsBootstrapConfig(runConfig);
    runner->InitializeAllocator(runConfig);
    runner->InitializeRegistries(runConfig);
    runner->InitializeMonitoring(runConfig);
    runner->InitializeControlBoard(runConfig);
    runner->InitializeAppData(runConfig);
    runner->InitializeLogSettings(runConfig);
    runner->RecordEmptyDomainSensor();
    TIntrusivePtr<TServiceInitializersList> sil(runner->CreateServiceInitializersList(runConfig, runConfig.ServicesMask));
    runner->InitializeActorSystem(runConfig, sil, runConfig.ServicesMask);
    runner->InitializeMonitoringLogin(runConfig);
    runner->InitializeKqpController(runConfig);
    runner->InitializeGracefulShutdown(runConfig);
    runner->InitializeGRpc(runConfig);
    runner->InitializePlugins(runConfig);
    return runner;
}

int MainRun(const TKikimrRunConfig& runConfig, std::shared_ptr<TModuleFactories> factories) {
#ifdef _win32_
    WSADATA dummy;
    WSAStartup(MAKEWORD(2, 2), &dummy);
#endif

    TKikimrRunner::SetSignalHandlers();
    Cout << "Starting YDB server" << Endl;
    Cout << Strip(GetProgramSvnVersion()) << Endl;

    TIntrusivePtr<TKikimrRunner> runner = TKikimrRunner::CreateKikimrRunner(runConfig, std::move(factories));
    if (runner) {
        runner->KikimrStart();
        runner->BusyLoop();
        // exit busy loop by a signal
        Cout << "Shutting YDB server down" << Endl;
        runner->KikimrStop(false);
    }

    return 0;
}

} // namespace NKikimr
