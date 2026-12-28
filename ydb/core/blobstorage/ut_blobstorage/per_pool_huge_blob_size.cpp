#include <ydb/core/blobstorage/ut_blobstorage/lib/env.h>
#include <ydb/core/blobstorage/dsproxy/group_sessions.h>
#include <ydb/core/blobstorage/vdisk/hulldb/base/blobstorage_blob.h>
#include <util/string/subst.h>

namespace {

TFeatureFlags PoolThresholdFlag() {
    TFeatureFlags flags;
    flags.SetEnablePerPoolHugeBlobSize(true);
    return flags;
}

void SetPoolThreshold(TEnvironmentSetup& env, std::optional<ui32> size, TStringBuf error = {}) {
    NKikimrBlobStorage::TConfigRequest request;
    auto* cmd = request.AddCommand()->MutableUpdateStoragePoolSettings();
    cmd->SetBoxId(1);
    cmd->SetStoragePoolId(1);
    if (size) {
        cmd->MutableSettings()->SetMinHugeBlobSizeInBytes(*size);
    } else {
        cmd->AddReset("MinHugeBlobSizeInBytes");
    }
    const auto response = env.Invoke(request);
    UNIT_ASSERT_VALUES_EQUAL_C(response.GetSuccess(), error.empty(), response.DebugString());
    if (error) {
        UNIT_ASSERT_STRING_CONTAINS(response.GetErrorDescription(), error);
    }
}

NKikimrBlobStorage::TDefineStoragePool ReadPool(TEnvironmentSetup& env, ui64 poolId = 1) {
    NKikimrBlobStorage::TConfigRequest request;
    auto* cmd = request.AddCommand()->MutableReadStoragePool();
    cmd->SetBoxId(1);
    cmd->AddStoragePoolId(poolId);
    const auto response = env.Invoke(request);
    UNIT_ASSERT_C(response.GetSuccess(), response.DebugString());
    UNIT_ASSERT_VALUES_EQUAL(response.GetStatus(0).StoragePoolSize(), 1);
    return response.GetStatus(0).GetStoragePool(0);
}

ui32 ReadinessCutoff(TEnvironmentSetup& env, const TActorId& vdisk) {
    const auto edge = env.Runtime->AllocateEdgeActor(vdisk.NodeId());
    env.Runtime->Send(IEventHandle::Create(vdisk, edge, new TEvBlobStorage::TEvVCheckReadiness), vdisk.NodeId());
    const auto result = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvVCheckReadinessResult>(edge, true,
        env.Now() + TDuration::Seconds(5));
    UNIT_ASSERT(result);
    UNIT_ASSERT_VALUES_EQUAL(result->Get()->Record.GetStatus(), NKikimrProto::OK);
    const ui32 cutoff = result->Get()->Record.GetCostSettings().GetMinHugeBlobInBytes();
    UNIT_ASSERT_GT(cutoff, 1);
    return cutoff;
}

ui32 RestartVDiskAndReadCutoff(TEnvironmentSetup& env, const TActorId& service, const TVDiskID& vdisk) {
    const auto [node, pdisk, slot] = DecomposeVDiskServiceId(service);
    const auto& system = env.Runtime->GetNode(node)->ActorSystem;
    const auto before = system->LookupLocalService(service);
    env.Runtime->Send(IEventHandle::Create(MakeBlobStorageNodeWardenID(node), {},
        NActors::NewEvent<TEvBlobStorage::TEvAskRestartVDisk>(pdisk, vdisk)), node);
    env.Sim(TDuration::Seconds(5));
    UNIT_ASSERT_UNEQUAL(system->LookupLocalService(service), before);
    return ReadinessCutoff(env, service);
}

TLogoBlobID CheckPlacement(TEnvironmentSetup& env, ui32 group, ui32 step, ui32 size, bool huge) {
    const auto vdisk = env.GetGroupInfo(group)->GetVDiskId(0);
    const TLogoBlobID id(group, 1, step, 0, size, 0, 1);
    env.WithQueueId(vdisk, NKikimrBlobStorage::PutTabletLog, [&](TActorId queue) {
        const auto result = env.SyncQuery<TEvBlobStorage::TEvVPutResult, TEvBlobStorage::TEvVPut>(
            queue, id, TRope(TString(size, 'x')), vdisk, false, nullptr, TInstant::Max(), NKikimrBlobStorage::TabletLog, false);
        UNIT_ASSERT_VALUES_EQUAL(result->Record.GetStatus(), NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL_C(!result->WrittenLocation.Empty(), huge, id);
    });
    return id;
}

void SetHddThreshold(TEnvironmentSetup& env, ui32 size) {
    const auto edge = env.Runtime->AllocateEdgeActor(1);
    auto notification = std::make_unique<NConsole::TEvConsole::TEvConfigNotificationRequest>();
    auto* rot = notification->Record.MutableConfig()->MutableBlobStorageConfig()
        ->MutableVDiskPerformanceSettings()->AddVDiskTypes();
    rot->SetPDiskType(NKikimrBlobStorage::ROT);
    rot->SetMinHugeBlobSizeInBytes(size);
    env.Runtime->Send(IEventHandle::Create(NConsole::MakeConfigsDispatcherID(1), edge, notification.release()), 1);
    env.WaitForEdgeActorEvent<NConsole::TEvConsole::TEvConfigNotificationResponse>(edge);
}

enum class EPutMode { Single, LegacyBatch, PerPoolBatch };

TIntrusivePtr<TGroupQueues> GetProxyQueues(TEnvironmentSetup& env, ui32 group) {
    const auto proxy = env.Runtime->GetNode(1)->ActorSystem->LookupLocalService(MakeBlobStorageProxyID(group));
    return env.SyncQuery<TEvProxySessionsState, TEvRequestProxySessionsState>(proxy)->GroupQueues;
}

TActorId SendProxyPutPair(TEnvironmentSetup& env, ui32 group, ui32& step, ui32 size,
        NKikimrBlobStorage::EPutHandleClass handleClass) {
    const auto edge = env.Runtime->AllocateEdgeActor(1);
    for (ui32 i = 0; i != 2; ++i) {
        TLogoBlobID id(1000, 1, step++, 0, size, 0);
        env.Runtime->Send(IEventHandle::Create(MakeBlobStorageProxyID(group), edge,
            NActors::NewEvent<TEvBlobStorage::TEvPut>(id, TString(size, 'b'), TInstant::Max(), handleClass)), 1);
    }
    return edge;
}

void WaitForPutPair(TEnvironmentSetup& env, const TActorId& edge) {
    for (ui32 i = 0; i != 2; ++i) {
        const auto res = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvPutResult>(edge, i == 1,
            env.Now() + TDuration::Seconds(10));
        UNIT_ASSERT(res);
        UNIT_ASSERT_VALUES_EQUAL_C(res->Get()->Status, NKikimrProto::OK, res->Get()->ToString());
    }
}

void CheckProxyPutPair(TEnvironmentSetup& env, ui32 group, ui32& step, ui32 size,
        NKikimrBlobStorage::EPutHandleClass handleClass, EPutMode expected) {
    const auto service = env.GetGroupInfo(group)->GetActorId(0);
    const auto front = env.Runtime->GetNode(service.NodeId())->ActorSystem->LookupLocalService(service);
    ui32 singles = 0, batches = 0;
    env.Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
        if (ev->GetRecipientRewrite() == front) {
            if (ev->GetTypeRewrite() == TEvBlobStorage::EvVMultiPut) {
                const auto& record = ev->Get<TEvBlobStorage::TEvVMultiPut>()->Record;
                UNIT_ASSERT_VALUES_EQUAL(record.ItemsSize(), 2);
                UNIT_ASSERT_VALUES_EQUAL(record.GetUsesPerPoolHugeBlobSize(), expected == EPutMode::PerPoolBatch);
                ++batches;
            } else if (ev->GetTypeRewrite() == TEvBlobStorage::EvVPut) {
                ++singles;
            }
        }
        return true;
    };
    Y_DEFER { env.Runtime->FilterFunction = {}; };
    const auto edge = SendProxyPutPair(env, group, step, size, handleClass);
    WaitForPutPair(env, edge);
    UNIT_ASSERT_VALUES_EQUAL_C(batches, expected == EPutMode::Single ? 0 : 1, "step# " << step << " cutoff# " << size);
    UNIT_ASSERT_VALUES_EQUAL_C(singles, expected == EPutMode::Single ? 2 : 0, "step# " << step << " cutoff# " << size);
}

} // namespace

Y_UNIT_TEST_SUITE(PerPoolHugeBlobSize) {
    Y_UNIT_TEST(ControllerSettings) {
        TEnvironmentSetup env({.NodeCount = 1, .DiskType = NPDisk::DEVICE_TYPE_ROT, .MinHugeBlobInBytes = 16_KB});
        env.CreateBoxAndPool(1, 1);
        auto& flags = env.Runtime->GetNode(1)->AppData->FeatureFlags;
        UNIT_ASSERT(!ReadPool(env).GetSettings().HasMinHugeBlobSizeInBytes());
        SetPoolThreshold(env, 1, "EnablePerPoolHugeBlobSize is disabled");
        flags.SetEnablePerPoolHugeBlobSize(true);
        SetPoolThreshold(env, 1);
        UNIT_ASSERT_VALUES_EQUAL(ReadPool(env).GetSettings().GetMinHugeBlobSizeInBytes(), 1);
        SetPoolThreshold(env, 512_KB);
        SetPoolThreshold(env, 512_KB + 1, "exceeds");

        flags.SetEnablePerPoolHugeBlobSize(false);
        NKikimrBlobStorage::TConfigRequest btree;
        auto* update = btree.AddCommand()->MutableUpdateStoragePoolSettings();
        update->SetBoxId(1);
        update->SetStoragePoolId(1);
        update->MutableSettings()->SetVDiskFreshLogoBlobBTreeNumLeadingDisks(1);
        const auto response = env.Invoke(btree);
        UNIT_ASSERT_C(response.GetSuccess(), response.DebugString());

        auto pool = ReadPool(env);
        pool.MutableSettings()->SetMinHugeBlobSizeInBytes(1);
        NKikimrBlobStorage::TConfigRequest define;
        *define.AddCommand()->MutableDefineStoragePool() = pool;
        UNIT_ASSERT(env.Invoke(define).GetSuccess());
        env.RebootTablet(env.TabletId);
        const auto persisted = ReadPool(env).GetSettings();
        UNIT_ASSERT_VALUES_EQUAL(persisted.GetMinHugeBlobSizeInBytes(), 512_KB);
        UNIT_ASSERT_VALUES_EQUAL(persisted.GetVDiskFreshLogoBlobBTreeNumLeadingDisks(), 1);
        const ui32 group = env.GetGroups().at(0);
        CheckPlacement(env, group, 1, 64_KB, false);
        SetPoolThreshold(env, 512_KB, "EnablePerPoolHugeBlobSize is disabled");
        SetPoolThreshold(env, 0);
        const auto reset = ReadPool(env).GetSettings();
        UNIT_ASSERT(!reset.HasMinHugeBlobSizeInBytes());
        UNIT_ASSERT_VALUES_EQUAL(reset.GetVDiskFreshLogoBlobBTreeNumLeadingDisks(), 1);
        env.Sim(TDuration::Seconds(1));
        CheckPlacement(env, group, 2, 64_KB, true);
        flags.SetEnablePerPoolHugeBlobSize(true);
        SetPoolThreshold(env, 1);
        flags.SetEnablePerPoolHugeBlobSize(false);
        SetPoolThreshold(env, std::nullopt);
        UNIT_ASSERT(!ReadPool(env).GetSettings().HasMinHugeBlobSizeInBytes());
    }

    Y_UNIT_TEST(LivePlacementAndInheritance) {
        TVector<TIntrusiveConstPtr<TVDiskConfig>> startupConfigs;
        TEnvironmentSetup env({.NodeCount = 1,
            .VDiskConfigPreprocessor = [&](TVDiskConfig& config) { startupConfigs.emplace_back(&config); },
            .FeatureFlags = PoolThresholdFlag(),
            .DiskType = NPDisk::DEVICE_TYPE_ROT, .MinHugeBlobInBytes = 16_KB, .UseFakeConfigDispatcher = true});
        env.CreateBoxAndPool(1, 1);
        env.CreatePoolInBox(1, 2, "other");
        env.Sim(TDuration::Seconds(30));
        const ui32 first = env.GetGroups().at(0);
        const auto base = env.FetchBaseConfig();
        UNIT_ASSERT_VALUES_EQUAL(base.GroupSize(), 2);
        const auto& other = base.GetGroup(base.GetGroup(0).GetGroupId() == first ? 1 : 0);
        const ui32 second = other.GetGroupId();
        const auto service = env.GetGroupInfo(first)->GetActorId(0);
        auto incarnation = [&] { return env.Runtime->GetNode(1)->ActorSystem->LookupLocalService(service); };
        const TActorId originalActor = incarnation();
        UNIT_ASSERT(originalActor);

        const auto oldHuge = CheckPlacement(env, first, 1, 32_KB, true);
        SetPoolThreshold(env, 128_KB);
        env.Sim(TDuration::Seconds(1));
        const auto oldInline = CheckPlacement(env, first, 2, 32_KB, false);
        CheckPlacement(env, second, 1, 32_KB, true);
        UNIT_ASSERT_VALUES_EQUAL(env.GetGroupInfo(second)->GroupGeneration, other.GetGroupGeneration());

        auto notification = std::make_unique<NConsole::TEvConsole::TEvConfigNotificationRequest>();
        auto* perf = notification->Record.MutableConfig()->MutableBlobStorageConfig()->MutableVDiskPerformanceSettings();
        auto* rot = perf->AddVDiskTypes();
        rot->SetPDiskType(NKikimrBlobStorage::ROT);
        rot->SetMinHugeBlobSizeInBytes(64_KB);
        auto* ssd = perf->AddVDiskTypes();
        ssd->SetPDiskType(NKikimrBlobStorage::SSD);
        ssd->SetMinHugeBlobSizeInBytes(8_KB);
        const auto edge = env.Runtime->AllocateEdgeActor(1);
        env.Runtime->Send(IEventHandle::Create(NConsole::MakeConfigsDispatcherID(1), edge, notification.release()), 1);
        env.WaitForEdgeActorEvent<NConsole::TEvConsole::TEvConfigNotificationResponse>(edge);
        CheckPlacement(env, first, 3, 96_KB, false);
        CheckPlacement(env, second, 2, 32_KB, false);
        UNIT_ASSERT(!startupConfigs.empty());
        for (const auto& config : startupConfigs) {
            UNIT_ASSERT_VALUES_EQUAL(config->MinHugeBlobInBytes, 16_KB);
        }
        SetPoolThreshold(env, 0);
        env.Sim(TDuration::Seconds(1));
        CheckPlacement(env, first, 4, 32_KB, false);
        CheckPlacement(env, first, 5, 96_KB, true);

        SetPoolThreshold(env, 128_KB);
        env.Sim(TDuration::Seconds(1));
        CheckPlacement(env, first, 6, 96_KB, false);
        NKikimrBlobStorage::TConfigRequest request;
        auto* move = request.AddCommand()->MutableMoveGroups();
        move->SetBoxId(1);
        move->SetOriginStoragePoolId(1);
        move->SetOriginStoragePoolGeneration(ReadPool(env, 1).GetItemConfigGeneration());
        move->SetTargetStoragePoolId(2);
        move->SetTargetStoragePoolGeneration(ReadPool(env, 2).GetItemConfigGeneration());
        move->AddExplicitGroupId(first);
        const auto response = env.Invoke(request);
        UNIT_ASSERT_C(response.GetSuccess(), response.DebugString());
        env.Sim(TDuration::Seconds(1));
        CheckPlacement(env, first, 7, 96_KB, true);
        UNIT_ASSERT_VALUES_EQUAL(incarnation(), originalActor);

        env.CompactVDisk(service);
        env.RestartNode(1);
        env.Sim(TDuration::Seconds(30));
        const auto info = env.GetGroupInfo(first);
        for (const auto& id : {oldHuge, oldInline}) {
            env.CheckBlob(service, info->GetVDiskId(0), id, TString(id.BlobSize(), 'x'));
        }
    }

    Y_UNIT_TEST(CacheOnlyStartupAndIncrementalWrite) {
        TEnvironmentSetup env({.NodeCount = 3, .ControllerNodeId = 3, .Cache = true, .FeatureFlags = PoolThresholdFlag(),
            .DiskType = NPDisk::DEVICE_TYPE_ROT, .MinHugeBlobInBytes = 128_KB});
        env.CreateBoxAndPool(1, 1, 1);
        env.Sim(TDuration::Seconds(30));
        const auto service = env.GetGroupInfo(env.GetGroups().at(0))->GetActorId(0);
        const ui32 inherited = ReadinessCutoff(env, service);
        auto& cache = env.Cache.at(service.NodeId());
        const TString unknown = "\nFutureSetting { Enabled: true }\n100001: 7\n";
        cache += unknown;
        SetPoolThreshold(env, 16_KB);
        env.Sim(TDuration::Seconds(5));
        const ui32 overridden = ReadinessCutoff(env, service);
        UNIT_ASSERT_LT(overridden, inherited);
        NKikimrBlobStorage::TNodeWardenCache persisted;
        UNIT_ASSERT(google::protobuf::TextFormat::ParseFromString(cache, &persisted));
        UNIT_ASSERT_VALUES_EQUAL(persisted.GetServiceSet().PDisksSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(persisted.GetServiceSet().VDisksSize(), 1);
        UNIT_ASSERT_STRING_CONTAINS(cache, "MinHugeBlobSizeInBytes: 16384");

        env.StopNode(3);
        env.StopNode(service.NodeId());
        env.StartNode(service.NodeId());
        env.Sim(TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(ReadinessCutoff(env, service), overridden);

        env.StopNode(service.NodeId());
        // Protobuf text can also represent wire fields by number.
        UNIT_ASSERT_VALUES_EQUAL(SubstGlobal(cache, "MinHugeBlobSizeInBytes:", "23:"), 1);
        cache += unknown;
        env.StartNode(service.NodeId());
        env.Sim(TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(ReadinessCutoff(env, service), overridden);
    }

    Y_UNIT_TEST(ConnectedProxyRefreshesBatchCutoff) {
        TEnvironmentSetup env({.NodeCount = 1,
            .VDiskConfigPreprocessor = [](TVDiskConfig& cfg) { cfg.BlobHeaderMode = EBlobHeaderMode::XXH3_64BIT_HEADER; },
            .FeatureFlags = PoolThresholdFlag(), .DiskType = NPDisk::DEVICE_TYPE_ROT, .MinHugeBlobInBytes = 128_KB});
        env.CreateBoxAndPool(1, 1);
        const ui32 group = env.GetGroups().at(0);
        env.PutBlob(group, TLogoBlobID(1000, 1, 1, 0, 1, 0), "x"); // establish the proxy's queues
        const auto service = env.GetGroupInfo(group)->GetActorId(0);
        SetPoolThreshold(env, 16_KB);
        env.Sim(TDuration::Seconds(1));
        const ui32 size = ReadinessCutoff(env, service);
        UNIT_ASSERT_LT(size, 32_KB);
        ui32 step = 2;
        // The first UserData reply carries fresh settings even within a minute of readiness.
        CheckProxyPutPair(env, group, step, size, NKikimrBlobStorage::UserData, EPutMode::PerPoolBatch); // the connected proxy still uses the old cutoff
        CheckProxyPutPair(env, group, step, size, NKikimrBlobStorage::UserData, EPutMode::Single); // the batch reply included the header adjustment
        SetPoolThreshold(env, 0);
        env.Sim(TDuration::Seconds(1));
        // The first AsyncBlob reply sees the same cutoff as readiness, but the proxy learned a smaller one.
        CheckProxyPutPair(env, group, step, size, NKikimrBlobStorage::AsyncBlob, EPutMode::Single);
        CheckProxyPutPair(env, group, step, size, NKikimrBlobStorage::AsyncBlob, EPutMode::PerPoolBatch);
        SetPoolThreshold(env, 16_KB);
        env.Sim(TDuration::Seconds(61));
        // UserData was idle during the reset. Its periodic sample sees the same cutoff it last reported.
        CheckProxyPutPair(env, group, step, size, NKikimrBlobStorage::UserData, EPutMode::PerPoolBatch);
        CheckProxyPutPair(env, group, step, size, NKikimrBlobStorage::UserData, EPutMode::Single);
    }

    Y_UNIT_TEST(DelayedCostSampleAfterQueueReconnect) {
        for (const bool liveSample : {false, true}) {
            const ui32 initial = liveSample ? 8_KB : 128_KB;
            TEnvironmentSetup env({.NodeCount = 1, .DiskType = NPDisk::DEVICE_TYPE_ROT,
                .MinHugeBlobInBytes = initial, .UseFakeConfigDispatcher = true});
            env.CreateBoxAndPool(1, 1);
            const ui32 group = env.GetGroups().at(0);
            env.PutBlob(group, TLogoBlobID(1000, 1, 1, 0, 1, 0), "x");
            const auto info = env.GetGroupInfo(group);
            const auto edge = env.Runtime->AllocateEdgeActor(1);
            const auto queues = GetProxyQueues(env, group);
            const auto& disk = *queues->DisksByOrderNumber.at(0);
            const auto slow = disk.Queues.PutAsyncBlob.ActorId;
            auto& flags = env.Runtime->GetNode(1)->AppData->FeatureFlags;
            flags.SetEnablePerPoolHugeBlobSize(liveSample);
            if (liveSample) {
                // Idle legacy queues retain 8 KiB when the next readiness reply confirms 16 KiB.
                SetHddThreshold(env, 128_KB);
                env.Sim(TDuration::Seconds(1));
            }
            std::unique_ptr<IEventHandle> held;
            env.Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
                if (ev->GetRecipientRewrite() == slow && ev->GetTypeRewrite() == TEvBlobStorage::EvVPutResult) {
                    const auto& qos = ev->Get<TEvBlobStorage::TEvVPutResult>()->Record.GetMsgQoS();
                    UNIT_ASSERT_GT(qos.GetCostSettings().GetMinHugeBlobInBytes(), 20_KB);
                    UNIT_ASSERT_VALUES_EQUAL(qos.GetCostSettings().GetUsesPerPoolHugeBlobSize(), liveSample);
                    held = std::move(ev);
                    return false;
                }
                return true;
            };
            const TLogoBlobID id(1000, 1, 2, 0, 1, 0, 1);
            env.Runtime->Send(IEventHandle::Create(slow, edge, new TEvBlobStorage::TEvVPut(id, TRope(TString("x")),
                info->GetVDiskId(0), false, nullptr, TInstant::Max(), NKikimrBlobStorage::AsyncBlob, false)), 1);
            env.Sim(TDuration::Seconds(1));
            UNIT_ASSERT(held);
            env.Runtime->FilterFunction = {};

            flags.SetEnablePerPoolHugeBlobSize(false);
            SetHddThreshold(env, 16_KB);
            env.Runtime->Send(IEventHandle::Create(disk.Queues.PutUserData.ActorId, {}, NActors::NewEvent<TEvBSQueueResetConnection>()), 1);
            env.Sim(TDuration::Seconds(5));
            UNIT_ASSERT_LT(disk.Queues.PutUserData.CostModel->GetMinHugeBlobPayloadSize(), 20_KB);

            env.Runtime->Send(held.release(), 1);
            const auto reply = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvVPutResult>(edge);
            UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Record.GetStatus(), NKikimrProto::OK);
            ui32 step = 3;
            CheckProxyPutPair(env, group, step, 20_KB, NKikimrBlobStorage::UserData, EPutMode::Single);
            CheckProxyPutPair(env, group, step, 2_KB, NKikimrBlobStorage::UserData,
                liveSample ? EPutMode::PerPoolBatch : EPutMode::LegacyBatch);
        }
    }

    Y_UNIT_TEST(IdleProxySeesOverrideAndDisabledReset) {
        TEnvironmentSetup env({.NodeCount = 1, .DiskType = NPDisk::DEVICE_TYPE_ROT, .MinHugeBlobInBytes = 128_KB,
            .UseFakeConfigDispatcher = true});
        env.CreateBoxAndPool(1, 1);
        const ui32 group = env.GetGroups().at(0);
        env.PutBlob(group, TLogoBlobID(1000, 1, 1, 0, 1, 0), "x");
        auto& flags = env.Runtime->GetNode(1)->AppData->FeatureFlags;
        flags.SetEnablePerPoolHugeBlobSize(true);
        SetPoolThreshold(env, 128_KB);
        env.Sim(TDuration::Seconds(1));
        SetHddThreshold(env, 16_KB);
        flags.SetEnablePerPoolHugeBlobSize(false);
        SetPoolThreshold(env, 0);
        env.Sim(TDuration::Seconds(1));
        UNIT_ASSERT_LT(ReadinessCutoff(env, env.GetGroupInfo(group)->GetActorId(0)), 20_KB);
        ui32 step = 2;
        CheckProxyPutPair(env, group, step, 20_KB, NKikimrBlobStorage::UserData, EPutMode::PerPoolBatch);
        CheckProxyPutPair(env, group, step, 20_KB, NKikimrBlobStorage::UserData, EPutMode::Single);
    }

    Y_UNIT_TEST(BatchFromIdleQueueKeepsGroupCutoffAcrossRestart) {
        TEnvironmentSetup env({.NodeCount = 1, .DiskType = NPDisk::DEVICE_TYPE_ROT, .MinHugeBlobInBytes = 16_KB,
            .UseFakeConfigDispatcher = true});
        env.CreateBoxAndPool(1, 1);
        const ui32 group = env.GetGroups().at(0);
        env.PutBlob(group, TLogoBlobID(1000, 1, 1, 0, 1, 0), "x");
        auto& flags = env.Runtime->GetNode(1)->AppData->FeatureFlags;
        flags.SetEnablePerPoolHugeBlobSize(true);
        SetHddThreshold(env, 128_KB);
        env.Sim(TDuration::Seconds(1));
        ui32 step = 2;
        CheckProxyPutPair(env, group, step, 20_KB, NKikimrBlobStorage::AsyncBlob, EPutMode::Single);

        flags.SetEnablePerPoolHugeBlobSize(false);
        SetHddThreshold(env, 16_KB);
        env.Sim(TDuration::Seconds(1));
        const auto info = env.GetGroupInfo(group);
        const auto service = info->GetActorId(0);
        const auto queue = GetProxyQueues(env, group)->DisksByOrderNumber.at(0)->Queues.PutUserData.ActorId;
        std::unique_ptr<IEventHandle> batch;
        env.Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            if (ev->GetRecipientRewrite() == queue && ev->GetTypeRewrite() == TEvBlobStorage::EvVMultiPut) {
                UNIT_ASSERT(!batch);
                UNIT_ASSERT(ev->Get<TEvBlobStorage::TEvVMultiPut>()->Record.GetUsesPerPoolHugeBlobSize());
                batch = std::move(ev);
                return false;
            }
            return true;
        };
        // Only AsyncBlob saw live feedback. UserData sends the batch formed at the same group cutoff.
        const auto edge = SendProxyPutPair(env, group, step, 20_KB, NKikimrBlobStorage::UserData);
        env.Sim(TDuration::Seconds(1));
        UNIT_ASSERT(batch);
        env.Runtime->FilterFunction = {};
        UNIT_ASSERT_LT(RestartVDiskAndReadCutoff(env, service, info->GetVDiskId(0)), 20_KB);
        // Establish a connection to the new VDisk before submitting the already formed batch.
        env.Runtime->Send(IEventHandle::Create(queue, {}, NActors::NewEvent<TEvBSQueueResetConnection>()), queue.NodeId());
        env.Sim(TDuration::Seconds(5));
        env.Runtime->Send(batch.release(), queue.NodeId());
        WaitForPutPair(env, edge);
        CheckProxyPutPair(env, group, step, 20_KB, NKikimrBlobStorage::UserData, EPutMode::Single);
    }

    Y_UNIT_TEST(QueueAndVDiskPriceHeaderBoundaryIdentically) {
        TEnvironmentSetup env({.NodeCount = 1, .DiskType = NPDisk::DEVICE_TYPE_ROT, .MinHugeBlobInBytes = 16_KB});
        env.CreateBoxAndPool(1, 1);
        const auto info = env.GetGroupInfo(env.GetGroups().at(0));
        const auto vdisk = info->GetVDiskId(0);
        env.WithQueueId(vdisk, NKikimrBlobStorage::PutTabletLog, [&](TActorId queue) {
            const ui32 cutoff = ReadinessCutoff(env, info->GetActorId(0));
            ui32 step = 0;
            for (const ui32 bytes : {cutoff - 1, cutoff, cutoff - 1}) {
                const auto model = env.SyncQuery<TEvProxyQueueState, TEvRequestProxyQueueState>(queue)->CostModel;
                const TLogoBlobID id(1000, 1, ++step, 0, bytes, 0, 1);
                ui64 cost = 0;
                const auto result = env.SyncQueryFactory<TEvBlobStorage::TEvVPutResult>(queue, [&] {
                    auto put = std::make_unique<TEvBlobStorage::TEvVPut>(id, TRope(TString(bytes, 'x')), vdisk,
                        false, nullptr, TInstant::Max(), NKikimrBlobStorage::TabletLog, false);
                    cost = model->CalculateCost(TCostModel::TMessageCostEssence(*put));
                    return put;
                });
                UNIT_ASSERT_VALUES_EQUAL(result->Record.GetStatus(), NKikimrProto::OK);
                UNIT_ASSERT_VALUES_EQUAL(cost, result->Record.GetMsgQoS().GetCost());
                UNIT_ASSERT_VALUES_EQUAL(model->GetMinHugeBlobPayloadSize(), cutoff);
            }
        });
    }

    Y_UNIT_TEST(BatchDuringDisabledResetAndRestart) {
        TEnvironmentSetup env({.NodeCount = 1, .FeatureFlags = PoolThresholdFlag(),
            .DiskType = NPDisk::DEVICE_TYPE_ROT, .MinHugeBlobInBytes = 16_KB});
        env.CreateBoxAndPool(1, 1);
        SetPoolThreshold(env, 128_KB);
        env.Sim(TDuration::Seconds(30));
        const ui32 group = env.GetGroups().at(0);
        const auto service = env.GetGroupInfo(group)->GetActorId(0);
        const auto front = env.Runtime->GetNode(1)->ActorSystem->LookupLocalService(service);
        env.Runtime->GetNode(1)->AppData->FeatureFlags.SetEnablePerPoolHugeBlobSize(false);

        // A newly connected proxy can get readiness from the old cost model while the reset reaches the front.
        std::unique_ptr<IEventHandle> update;
        env.Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            if (ev->GetRecipientRewrite() == front && ev->GetTypeRewrite() == TEvBlobStorage::EvMinHugeBlobSizeUpdate) {
                UNIT_ASSERT(!update);
                update = std::move(ev);
                return false;
            }
            return true;
        };
        SetPoolThreshold(env, 0);
        env.Sim(TDuration::Seconds(1));
        UNIT_ASSERT(update);
        env.CreateRealDSProxy(group, 1);
        env.PutBlob(group, TLogoBlobID(1000, 1, 1, 0, 1, 0), "x");
        env.Runtime->FilterFunction = {};
        env.Runtime->Send(update.release(), 1);
        env.Sim(TDuration::Seconds(1));
        ui32 step = 2;
        CheckProxyPutPair(env, group, step, 20_KB, NKikimrBlobStorage::UserData, EPutMode::PerPoolBatch);
        CheckProxyPutPair(env, group, step, 20_KB, NKikimrBlobStorage::UserData, EPutMode::Single);

        const auto vdisk = env.GetGroupInfo(group)->GetVDiskId(0);
        UNIT_ASSERT_LT(RestartVDiskAndReadCutoff(env, service, vdisk), 20_KB);
        env.WithQueueId(vdisk, NKikimrBlobStorage::PutTabletLog, [&](TActorId queue) {
            for (const bool marked : {false, true}) {
                const TLogoBlobID id(1000, 1, step++, 0, 20_KB, 0, 1);
                const TString data(id.BlobSize(), 'r');
                const auto result = env.SyncQueryFactory<TEvBlobStorage::TEvVMultiPutResult>(queue, [&] {
                    auto batch = std::make_unique<TEvBlobStorage::TEvVMultiPut>(vdisk, TInstant::Max(),
                        NKikimrBlobStorage::TabletLog, false);
                    if (marked) {
                        batch->Record.SetUsesPerPoolHugeBlobSize(true);
                    }
                    batch->AddVPut(id, TRcBuf(data), nullptr, false, false, false, nullptr, {}, false);
                    return batch;
                });
                UNIT_ASSERT_VALUES_EQUAL(result->Record.GetItems(0).GetStatus(), marked ? NKikimrProto::OK : NKikimrProto::ERROR);
                if (marked) {
                    env.CheckBlob(service, vdisk, id, data);
                }
            }
        });
    }

    Y_UNIT_TEST(BatchItemLimitIncludesHeader) {
        TEnvironmentSetup env({.NodeCount = 1,
            .VDiskConfigPreprocessor = [](TVDiskConfig& cfg) { cfg.BlobHeaderMode = EBlobHeaderMode::XXH3_64BIT_HEADER; },
            .FeatureFlags = PoolThresholdFlag(), .DiskType = NPDisk::DEVICE_TYPE_ROT, .MinHugeBlobInBytes = 16_KB});
        env.CreateBoxAndPool(1, 1);
        const auto vdisk = env.GetGroupInfo(env.GetGroups().at(0))->GetVDiskId(0);
        env.WithQueueId(vdisk, NKikimrBlobStorage::PutTabletLog, [&](TActorId queue) {
            const auto res = env.SyncQueryFactory<TEvBlobStorage::TEvVMultiPutResult>(queue, [&] {
                auto batch = std::make_unique<TEvBlobStorage::TEvVMultiPut>(vdisk, TInstant::Max(),
                    NKikimrBlobStorage::TabletLog, false, nullptr);
                batch->Record.SetUsesPerPoolHugeBlobSize(true);
                for (ui32 i = 0; i != 2; ++i) {
                    const ui32 bytes = 512_KB - TDiskBlob::GetBlobHeaderSize(EBlobHeaderMode::XXH3_64BIT_HEADER) + i;
                    const TLogoBlobID id(1000, 1, i + 1, 0, bytes, 0, 1);
                    batch->AddVPut(id, TRcBuf(TString(bytes, 'b')), nullptr, false, false, false, nullptr, {}, false);
                }
                return batch;
            });
            UNIT_ASSERT_VALUES_EQUAL(res->Record.GetStatus(), NKikimrProto::OK);
            UNIT_ASSERT_VALUES_EQUAL(res->Record.ItemsSize(), 2);
            UNIT_ASSERT_VALUES_EQUAL(res->Record.GetItems(0).GetStatus(), NKikimrProto::OK);
            UNIT_ASSERT_VALUES_EQUAL(res->Record.GetItems(1).GetStatus(), NKikimrProto::ERROR);
        });
    }

    Y_UNIT_TEST(LegacyBalancerUsesInheritedCutoffWhileDisabled) {
        TEnvironmentSetup env({.NodeCount = 8, .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
            .DiskType = NPDisk::DEVICE_TYPE_ROT, .MinHugeBlobInBytes = 1_MB});
        env.CreateBoxAndPool(1, 1);
        env.Sim(TDuration::Seconds(30));
        const ui32 group = env.GetGroups().at(0);
        auto setFlag = [&](bool enabled) {
            for (ui32 node : env.Runtime->GetNodes()) {
                env.Runtime->GetNode(node)->AppData->FeatureFlags.SetEnablePerPoolHugeBlobSize(enabled);
            }
        };
        using NBackpressure::EQueueClientType;
        ui32 step = 0;
        auto checkBatch = [&](EQueueClientType client, ui32 bytes, NKikimrProto::EReplyStatus expected, bool marked = false) {
            const auto info = env.GetGroupInfo(group);
            const TLogoBlobID id(1000, 1, ++step, 0, bytes * info->Type.DataParts(), 0, 1);
            const auto vdisk = info->GetVDiskInSubgroup(0, id.Hash());
            const auto service = info->GetActorId(vdisk);
            const auto handoff = info->GetVDiskInSubgroup(info->Type.TotalPartCount(), id.Hash());
            const TString data(bytes, 'b');
            const bool balancing = client == EQueueClientType::Balancing;
            const auto res = env.SyncQueryFactory<TEvBlobStorage::TEvVMultiPutResult>(service, [&] {
                auto ev = std::make_unique<TEvBlobStorage::TEvVMultiPut>(vdisk, TInstant::Max(),
                    NKikimrBlobStorage::AsyncBlob, balancing);
                if (marked) {
                    ev->Record.SetUsesPerPoolHugeBlobSize(true);
                }
                auto* qos = ev->Record.MutableMsgQoS();
                NBackpressure::TQueueClientId(client, balancing ? info->GetOrderNumber(handoff) : 1).Serialize(qos);
                NBackpressure::TMessageId(1, 0).Serialize(*qos->MutableMsgId());
                ev->AddVPut(id, TRcBuf(data), nullptr, false, balancing, false, nullptr, {}, false,
                    balancing ? TWriteSource::BlobBalancer : UnknownWriteSource());
                return ev;
            });
            UNIT_ASSERT_VALUES_EQUAL(res->Record.GetStatus(), NKikimrProto::OK);
            UNIT_ASSERT_VALUES_EQUAL(res->Record.ItemsSize(), 1);
            UNIT_ASSERT_VALUES_EQUAL(res->Record.GetItems(0).GetStatus(), expected);
            if (expected == NKikimrProto::OK) {
                env.CheckBlob(service, vdisk, id, data);
            }
        };

        checkBatch(EQueueClientType::Balancing, 640_KB, NKikimrProto::OK);
        checkBatch(EQueueClientType::Balancing, 1_MB, NKikimrProto::ERROR);
        checkBatch(EQueueClientType::DSProxy, 640_KB, NKikimrProto::OK);
        checkBatch(EQueueClientType::DSProxy, 640_KB, NKikimrProto::ERROR, true);
        setFlag(true);
        checkBatch(EQueueClientType::Balancing, 640_KB, NKikimrProto::ERROR);
        SetPoolThreshold(env, 512_KB);
        env.Sim(TDuration::Seconds(1));
        setFlag(false);
        checkBatch(EQueueClientType::Balancing, 640_KB, NKikimrProto::ERROR);
        SetPoolThreshold(env, 0);
        env.Sim(TDuration::Seconds(1));
        checkBatch(EQueueClientType::Balancing, 640_KB, NKikimrProto::OK);
    }

    Y_UNIT_TEST(ChangeDuringRecovery) {
        TEnvironmentSetup env({.NodeCount = 1, .FeatureFlags = PoolThresholdFlag(),
            .DiskType = NPDisk::DEVICE_TYPE_ROT, .MinHugeBlobInBytes = 128_KB});
        env.CreateBoxAndPool(1, 1);
        env.Sim(TDuration::Seconds(30));
        const ui32 group = env.GetGroups().at(0);
        ui32 step = 0;
        for (const auto stage : {TEvBlobStorage::EvLocalRecoveryDone, TEvBlobStorage::EvCommitVDiskMetadataDone,
                TEvBlobStorage::EvSyncGuidRecoveryDone}) {
            const auto info = env.GetGroupInfo(group);
            const auto [node, pdisk, slot] = DecomposeVDiskServiceId(info->GetActorId(0));
            std::unique_ptr<IEventHandle> held;
            env.Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
                if (ev->GetTypeRewrite() == stage) {
                    UNIT_ASSERT(!held);
                    held = std::move(ev);
                    return false;
                }
                return true;
            };
            Y_DEFER { env.Runtime->FilterFunction = {}; };
            env.Runtime->Send(IEventHandle::Create(MakeBlobStorageNodeWardenID(node), {},
                NActors::NewEvent<TEvBlobStorage::TEvAskRestartVDisk>(pdisk, info->GetVDiskId(0))), node);
            env.Sim(TDuration::Seconds(5));
            UNIT_ASSERT(held);
            const bool small = stage != TEvBlobStorage::EvCommitVDiskMetadataDone;
            SetPoolThreshold(env, small ? 16_KB : 128_KB);
            env.Sim(TDuration::Seconds(1));
            env.Runtime->FilterFunction = {};
            env.Runtime->Send(held.release(), node);
            env.Sim(TDuration::Seconds(5));
            UNIT_ASSERT_VALUES_EQUAL(ReadinessCutoff(env, info->GetActorId(0)) < 64_KB, small);
            CheckPlacement(env, group, ++step, 64_KB, small);
        }
    }
}
