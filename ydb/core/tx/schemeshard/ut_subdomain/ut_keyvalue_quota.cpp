#include <ydb/core/keyvalue/keyvalue_const.h>
#include <ydb/core/keyvalue/keyvalue_events.h>
#include <ydb/core/tx/scheme_cache/scheme_cache.h>
#include <ydb/core/tx/schemeshard/schemeshard.h>
#include <ydb/core/tx/schemeshard/ut_helpers/helpers.h>
#include <ydb/library/testlib/helpers.h>
#include <yql/essentials/public/issue/protos/issue_id.pb.h>

using namespace NKikimr;
using namespace NSchemeShardUT_Private;

Y_UNIT_TEST_SUITE(TKeyValueStorageQuota) {

struct TSettings {
    bool SeparatePools = false;
    bool ReportStorageUsage = true;
    bool ExternalSubdomain = false;
    ui64 OverallQuota = 10;
};

struct TEnv {
    TTestBasicRuntime Runtime;
    TTestEnv Env{Runtime};
    TActorId Edge = Runtime.AllocateEdgeActor();
    ui64 TxId = 100;
    ui64 SchemeShard = TTestTxConfig::SchemeShard;
    TVector<ui64> Tablets;

    explicit TEnv(TSettings settings = {}) {
        Runtime.GetAppData().FeatureFlags.SetEnableSeparateDiskSpaceQuotas(settings.SeparatePools);
        SetReporting(settings.ReportStorageUsage);
        const TString tenant = TStringBuilder() << R"(
            Name: "Tenant"
            PlanResolution: 50
            Coordinators: 1
            Mediators: 1
            TimeCastBucketsPerMediator: 2
            StoragePools { Name: "data" Kind: "ssd" }
            StoragePools { Name: "cold" Kind: "hdd" }
            StoragePools { Name: "backup" Kind: "virtual" }
            StoragePools { Name: "offsite" Kind: "archive" }
            StoragePools { Name: "fast" Kind: "nvme-fast" }
            StoragePools { Name: "spinning" Kind: "rot-cold" }
            DatabaseQuotas {
                data_size_hard_quota: )" << settings.OverallQuota << R"(
                storage_quotas { unit_kind: "ssd" data_size_hard_quota: 10 }
                storage_quotas { unit_kind: "hdd" data_size_hard_quota: 20 }
                storage_quotas { unit_kind: "virtual" data_size_hard_quota: 1 }
                storage_quotas { unit_kind: "archive" data_size_hard_quota: 1 }
                storage_quotas { unit_kind: "nvme-fast" data_size_hard_quota: 10 }
                storage_quotas { unit_kind: "rot-cold" data_size_hard_quota: 10 }
            }
        )";
        if (settings.ExternalSubdomain) {
            TestCreateExtSubDomain(Runtime, ++TxId, "/MyRoot", R"(Name: "Tenant")");
            Env.TestWaitNotification(Runtime, TxId);
            TestAlterExtSubDomain(Runtime, ++TxId, "/MyRoot", tenant + "ExternalSchemeShard: true");
            Env.TestWaitNotification(Runtime, TxId);
            TestDescribeResult(DescribePath(Runtime, "/MyRoot/Tenant"), {NLs::ExtractTenantSchemeshard(&SchemeShard)});
        } else {
            TestCreateSubDomain(Runtime, ++TxId, "/MyRoot", tenant);
            Env.TestWaitNotification(Runtime, TxId);
        }

        TestCreateSolomon(Runtime, SchemeShard, ++TxId, "/MyRoot/Tenant", R"(
            Name: "KV"
            PartitionCount: 2
            StorageConfig {
                Channel { PreferredPoolKind: "hdd" }
                Channel { PreferredPoolKind: "ssd" }
                Channel { PreferredPoolKind: "ssd" }
                Channel { PreferredPoolKind: "hdd" }
                Channel { PreferredPoolKind: "virtual" }
                Channel { PreferredPoolKind: "archive" }
                Channel { PreferredPoolKind: "nvme-fast" }
                Channel { PreferredPoolKind: "rot-cold" }
            }
        )");
        Env.TestWaitNotification(Runtime, TxId, SchemeShard);
        const auto desc = DescribePath(Runtime, SchemeShard, "/MyRoot/Tenant/KV");
        for (const auto& part : desc.GetPathDescription().GetSolomonDescription().GetPartitions()) {
            Tablets.push_back(part.GetTabletId());
        }

        UNIT_ASSERT_VALUES_EQUAL(Tablets.size(), 2);
    }

    void SetReporting(bool enabled) {
        Runtime.GetAppData().FeatureFlags.SetEnablePeriodicKeyValueStats(enabled);
        auto request = MakeHolder<NConsole::TEvConsole::TEvConfigNotificationRequest>();
        request->Record.MutableConfig()->MutableFeatureFlags()->SetEnablePeriodicKeyValueStats(enabled);
        SetConfig(Runtime, SchemeShard, std::move(request));
    }

    NKikimrSubDomains::TDomainDescription DescribeDomain() {
        const auto desc = DescribePath(Runtime, SchemeShard, "/MyRoot/Tenant");
        return desc.GetPathDescription().GetDomainDescription();
    }

    void CheckUsage(ui64 bytes, bool exceeded) {
        const auto domain = DescribeDomain();
        UNIT_ASSERT_VALUES_EQUAL_C(domain.GetDiskSpaceUsage().GetKeyValue().GetTotalSize(), bytes, domain.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL(domain.GetDomainState().GetDiskQuotaExceeded(), exceeded);
    }

    template<class TRequest, class TResponse>
    auto Request(ui64 tablet, TRequest* request) {
        ForwardToTablet(Runtime, tablet, Edge, request);
        return Runtime.GrabEdgeEventRethrow<TResponse>(Edge)->Get()->Record;
    }

    NKikimrClient::TResponse LegacyRequest(ui64 tablet, TEvKeyValue::TEvRequest* request) {
        return Request<TEvKeyValue::TEvRequest, TEvKeyValue::TEvResponse>(tablet, request);
    }

    void Refresh(ui64 tablet) {
        ForwardToTablet(Runtime, tablet, Edge, new TEvKeyValue::TEvPeriodicRefresh);
        Runtime.SimulateSleep(TDuration::MilliSeconds(100));
    }

    void SendUsage(ui64 tablet, ui32 generation, ui64 round, const TMap<TString, ui64>& bytesByKind) {
        auto* ev = new TEvKeyValue::TEvPeriodicKeyValueStats;
        ev->Record.set_tablet_id(tablet);
        ev->Record.set_generation(generation);
        ev->Record.set_round(round);
        for (const auto& [kind, bytes] : bytesByKind) {
            auto* pool = ev->Record.mutable_storage_pools()->AddPoolsUsage();
            pool->SetPoolKind(kind);
            pool->SetDataSize(bytes);
        }

        ForwardToTablet(Runtime, SchemeShard, Edge, ev);
    }

    void ReportUsage(ui32 generation, ui64 round, const TMap<TString, ui64>& bytesByKind) {
        SendUsage(Tablets.front(), generation, round, bytesByKind);
        Runtime.SimulateSleep(TDuration::MilliSeconds(100));
    }
};

Y_UNIT_TEST(ToggleStorageUsageReports) {
    TEnv env({.ReportStorageUsage = false});
    const ui64 tablet = env.Tablets.front();
    TVector<ui64> rounds;
    auto observer = env.Runtime.AddObserver<TEvKeyValue::TEvPeriodicKeyValueStats>([&](auto& ev) {
        if (ev->Get()->Record.tablet_id() == tablet) {
            rounds.push_back(ev->Get()->Record.round());
        }
    });

    const auto write = [&] {
        auto* request = new TEvKeyValue::TEvExecuteTransaction;
        auto* cmd = request->Record.add_commands()->mutable_write();
        cmd->set_key("k");
        cmd->set_value("123456");
        cmd->set_storage_channel(NKeyValue::InlineStorageChannelInPublicApi);
        return env.Request<TEvKeyValue::TEvExecuteTransaction, TEvKeyValue::TEvExecuteTransactionResponse>(tablet, request).status();
    };

    RebootTablet(env.Runtime, tablet, env.Edge);
    UNIT_ASSERT(write() == NKikimrKeyValue::Statuses::RSTATUS_OK);
    env.Refresh(tablet);
    UNIT_ASSERT(rounds.empty());

    env.SetReporting(true);
    env.Refresh(tablet);
    env.CheckUsage(31, true);
    UNIT_ASSERT(write() == NKikimrKeyValue::Statuses::RSTATUS_BLOCKED);
    env.Refresh(tablet);
    UNIT_ASSERT_GE(rounds.size(), 2);
    UNIT_ASSERT_VALUES_EQUAL(rounds.back(), rounds[rounds.size() - 2]);

    env.SetReporting(false);
    const auto beforeRefresh = rounds.size();
    auto* del = new TEvKeyValue::TEvRequest;
    del->Record.AddCmdDeleteRange()->MutableRange();
    UNIT_ASSERT_VALUES_EQUAL(env.LegacyRequest(tablet, del).GetStatus(), NMsgBusProxy::MSTATUS_OK);
    env.Refresh(tablet);
    UNIT_ASSERT_VALUES_EQUAL(rounds.size(), beforeRefresh);
    env.CheckUsage(0, false);
    UNIT_ASSERT(write() == NKikimrKeyValue::Statuses::RSTATUS_OK);

    env.SetReporting(true);
    env.Refresh(tablet);
    env.CheckUsage(31, true);
}

Y_UNIT_TEST(EnforceAcrossPartitionsAndReboot) {
    TEnv env({.OverallQuota = 50});
    const ui64 first = env.Tablets[0];
    const ui64 second = env.Tablets[1];
    const auto checkWrite = [&](ui64 tablet, NKikimrKeyValue::Statuses::ReplyStatus expected, bool mixed = false) {
        auto request = new TEvKeyValue::TEvExecuteTransaction;
        if (mixed) {
            request->Record.add_commands()->mutable_delete_range()->mutable_range();
        }

        auto* cmd = request->Record.add_commands()->mutable_write();
        cmd->set_key("k");
        cmd->set_value("123456");
        cmd->set_storage_channel(tablet == first ? NKeyValue::InlineStorageChannelInPublicApi : NKeyValue::MainStorageChannelInPublicApi);
        const auto response = env.Request<TEvKeyValue::TEvExecuteTransaction, TEvKeyValue::TEvExecuteTransactionResponse>(tablet, request);
        UNIT_ASSERT_C(response.status() == expected, response.ShortDebugString());
        if (expected == NKikimrKeyValue::Statuses::RSTATUS_BLOCKED) {
            UNIT_ASSERT_VALUES_EQUAL(response.issues_size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(response.issues(0).issue_code(),
                static_cast<ui32>(NYql::TIssuesIds::KIKIMR_DATABASE_DISK_SPACE_QUOTA_EXCEEDED));
        }
    };

    checkWrite(first, NKikimrKeyValue::Statuses::RSTATUS_OK);
    env.Refresh(first);
    env.CheckUsage(31, false);
    checkWrite(second, NKikimrKeyValue::Statuses::RSTATUS_OK);
    env.Refresh(second);
    env.CheckUsage(74, true);
    checkWrite(first, NKikimrKeyValue::Statuses::RSTATUS_BLOCKED, true);

    auto blockUpdates = env.Runtime.AddObserver<TEvTxProxySchemeCache::TEvWatchNotifyUpdated>([](auto& event) {
        event.Reset();
    });
    RebootTablet(env.Runtime, first, env.Edge);
    checkWrite(first, NKikimrKeyValue::Statuses::RSTATUS_BLOCKED);
    auto* patch = new TEvKeyValue::TEvRequest;
    patch->Record.AddCmdPatch();
    UNIT_ASSERT_VALUES_EQUAL(env.LegacyRequest(first, patch).GetStatus(), NMsgBusProxy::MSTATUS_REJECTED);

    auto* read = new TEvKeyValue::TEvRequest;
    read->Record.AddCmdRead()->SetKey("k");
    UNIT_ASSERT_VALUES_EQUAL(env.LegacyRequest(first, read).GetReadResult(0).GetValue(), "123456");

    blockUpdates.Remove();
    auto* del = new TEvKeyValue::TEvRequest;
    del->Record.AddCmdDeleteRange()->MutableRange();
    UNIT_ASSERT_VALUES_EQUAL(env.LegacyRequest(first, del).GetStatus(), NMsgBusProxy::MSTATUS_OK);
    // The first tablet missed its initial watch notification while rebooting.
    RebootTablet(env.Runtime, first, env.Edge);
    env.Refresh(first);
    env.CheckUsage(43, false);
    checkWrite(second, NKikimrKeyValue::Statuses::RSTATUS_OK);

    auto blockRecoveredUpdates = env.Runtime.AddObserver<TEvTxProxySchemeCache::TEvWatchNotifyUpdated>([](auto& event) {
        event.Reset();
    });

    RebootTablet(env.Runtime, first, env.Edge);
    checkWrite(first, NKikimrKeyValue::Statuses::RSTATUS_OK);
}

Y_UNIT_TEST(EnforceExternalSubdomainQuota) {
    TEnv env({.ExternalSubdomain = true});
    const ui64 tablet = env.Tablets.front();
    const auto write = [&](const TString& value) {
        auto* request = new TEvKeyValue::TEvExecuteTransaction;
        auto* cmd = request->Record.add_commands()->mutable_write();
        cmd->set_key("k");
        cmd->set_value(value);
        cmd->set_storage_channel(NKeyValue::InlineStorageChannelInPublicApi);
        return env.Request<TEvKeyValue::TEvExecuteTransaction, TEvKeyValue::TEvExecuteTransactionResponse>(tablet, request);
    };

    auto response = write("12345678901");
    UNIT_ASSERT_C(response.status() == NKikimrKeyValue::Statuses::RSTATUS_OK, response.ShortDebugString());
    env.Refresh(tablet);
    env.CheckUsage(36, true);

    response = write("x");
    UNIT_ASSERT_C(response.status() == NKikimrKeyValue::Statuses::RSTATUS_BLOCKED, response.ShortDebugString());
    auto* del = new TEvKeyValue::TEvRequest;
    del->Record.AddCmdDeleteRange()->MutableRange();
    UNIT_ASSERT_VALUES_EQUAL(env.LegacyRequest(tablet, del).GetStatus(), NMsgBusProxy::MSTATUS_OK);
    env.Refresh(tablet);
    env.CheckUsage(0, false);

    response = write("x");
    UNIT_ASSERT_C(response.status() == NKikimrKeyValue::Statuses::RSTATUS_OK, response.ShortDebugString());
}

Y_UNIT_TEST(ReportAllPoolKindsAndApplyOverallDiskQuota) {
    TEnv env({.OverallQuota = 260});
    const ui64 tablet = env.Tablets.front();
    NKikimrKeyValue::TEvPeriodicKeyValueStats report;
    auto observer = env.Runtime.AddObserver<TEvKeyValue::TEvPeriodicKeyValueStats>([&](auto& ev) {
        if (ev->Get()->Record.tablet_id() == tablet) {
            report = ev->Get()->Record;
        }
    });

    auto* request = new TEvKeyValue::TEvExecuteTransaction;
    const std::pair<ui32, ui32> writes[] = {
        {1, 2}, {2, 3}, {3, 1}, {4, 17}, {5, 19}, {6, 2}, {7, 1},
    };
    for (const auto& [channel, size] : writes) {
        auto* write = request->Record.add_commands()->mutable_write();
        write->set_key(ToString(channel));
        write->set_value(TString(size, 'v'));
        write->set_storage_channel(channel);
    }

    const auto response = env.Request<TEvKeyValue::TEvExecuteTransaction, TEvKeyValue::TEvExecuteTransactionResponse>(tablet, request);
    UNIT_ASSERT_C(response.status() == NKikimrKeyValue::Statuses::RSTATUS_OK, response.ShortDebugString());
    env.Refresh(tablet);

    // Seven one-byte keys, one inline index record and six blob references on LocalDB channel 1.
    const ui64 metadata = 25 + 6 * 37;
    const TMap<TString, ui64> expected{
        {"ssd", metadata + 5}, {"hdd", 1}, {"virtual", 17}, {"archive", 19}, {"nvme-fast", 2}, {"rot-cold", 1},
    };
    UNIT_ASSERT_VALUES_EQUAL_C(report.storage_pools().PoolsUsageSize(), expected.size(), report.ShortDebugString());
    for (const auto& pool : report.storage_pools().GetPoolsUsage()) {
        UNIT_ASSERT_VALUES_EQUAL_C(pool.GetDataSize(), expected.at(pool.GetPoolKind()), pool.ShortDebugString());
    }

    env.CheckUsage(metadata + 45, false);
    const auto domain = env.DescribeDomain();
    const auto& raw = domain.GetDiskSpaceUsage();
    UNIT_ASSERT_VALUES_EQUAL(raw.StoragePoolsUsageSize(), expected.size());
    for (const auto& pool : raw.GetStoragePoolsUsage()) {
        UNIT_ASSERT_VALUES_EQUAL_C(pool.GetDataSize(), expected.at(pool.GetPoolKind()), pool.ShortDebugString());
    }

    const auto& quota = domain.GetDiskSpaceQuotaUsage();
    UNIT_ASSERT_VALUES_EQUAL(quota.EntriesSize(), 1);
    UNIT_ASSERT_VALUES_EQUAL(quota.GetEntries(0).GetUsage(), metadata + 9);
    RebootTablet(env.Runtime, env.SchemeShard, env.Edge);
    env.CheckUsage(metadata + 45, false);
    env.ReportUsage(100, 1, {{"nvme-fast", 259}, {"rot-cold", 2}, {"virtual", 17}, {"archive", 19}});
    env.CheckUsage(297, true);
}

Y_UNIT_TEST(EnforceQuotaForEachDiskPoolKind) {
    TEnv env({.SeparatePools = true});
    ui64 round = 1;
    env.ReportUsage(100, round++, {{"virtual", 30}, {"archive", 50}, {"", 5}});
    env.CheckUsage(85, false);

    const auto domain = env.DescribeDomain();
    const auto& quota = domain.GetDiskSpaceQuotaUsage();
    for (const auto& entry : quota.GetEntries()) {
        UNIT_ASSERT_VALUES_EQUAL_C(entry.GetUsage(), 0, entry.ShortDebugString());
    }

    for (const char* kind : {"ssd", "hdd", "nvme-fast", "rot-cold"}) {
        env.ReportUsage(100, round++, {{kind, 21}, {"virtual", 30}, {"archive", 50}});
        env.CheckUsage(101, true);
        env.ReportUsage(100, round++, {{"virtual", 30}, {"archive", 50}});
        env.CheckUsage(80, false);
    }
}

Y_UNIT_TEST(KeepNewestReportPerTabletInBurst) {
    TEnv env;
    env.SendUsage(env.Tablets[0], 100, 1, {{"ssd", 1}});
    env.SendUsage(env.Tablets[1], 100, 1, {{"ssd", 4}});
    env.SendUsage(env.Tablets[0], 100, 3, {{"ssd", 7}});
    env.SendUsage(env.Tablets[0], 100, 2, {{"ssd", 2}});
    env.SendUsage(env.Tablets[1], 99, 5, {{"ssd", 1}});
    env.Runtime.SimulateSleep(TDuration::MilliSeconds(100));
    env.CheckUsage(11, true);

    RebootTablet(env.Runtime, env.SchemeShard, env.Edge);
    env.CheckUsage(11, true);
}

Y_UNIT_TEST(RecheckUnchangedUsageWhenQuotaModeChanges) {
    TEnv env;
    env.ReportUsage(100, 1, {{"hdd", 12}});
    env.CheckUsage(12, true);

    auto& flags = env.Runtime.GetAppData().FeatureFlags;
    flags.SetEnableSeparateDiskSpaceQuotas(true);
    env.ReportUsage(100, 1, {{"hdd", 12}});
    env.CheckUsage(12, false);

    flags.SetEnableSeparateDiskSpaceQuotas(false);
    env.ReportUsage(100, 1, {{"hdd", 12}});
    env.CheckUsage(12, true);
}

Y_UNIT_TEST(DisableReportingWhileSchemeShardIsDown) {
    TEnv env;
    env.ReportUsage(100, 2, {{"ssd", 12}});
    env.CheckUsage(12, true);

    auto& flags = env.Runtime.GetAppData().FeatureFlags;
    flags.SetEnablePeriodicKeyValueStats(false);
    RebootTablet(env.Runtime, env.SchemeShard, env.Edge);
    env.CheckUsage(0, false);
    env.ReportUsage(100, 3, {{"ssd", 15}});
    env.CheckUsage(0, false);

    flags.SetEnablePeriodicKeyValueStats(true);
    RebootTablet(env.Runtime, env.SchemeShard, env.Edge);
    env.ReportUsage(100, 1, {{"ssd", 4}});
    env.CheckUsage(0, false);
    env.ReportUsage(100, 2, {{"ssd", 12}});
    env.CheckUsage(12, true);
}

Y_UNIT_TEST(ReserveTopicStorageWithSeparateQuotas) {
    TEnv env({.SeparatePools = true});
    env.Runtime.GetAppData().FeatureFlags.SetEnableTopicDiskSubDomainQuota(true);
    // This exceeds the inactive overall quota (10), but fits the HDD quota (20).
    env.ReportUsage(100, 1, {{"hdd", 12}});
    env.CheckUsage(12, false);

    TestCreatePQGroup(env.Runtime, ++env.TxId, "/MyRoot/Tenant", R"(
        Name: "Topic"
        TotalGroupCount: 1
        PartitionPerTablet: 1
        PQTabletConfig {
            PartitionConfig { LifetimeSeconds: 1 WriteSpeedInBytesPerSecond: 1 }
            MeteringMode: METERING_MODE_RESERVED_CAPACITY
        }
    )");
    env.Env.TestWaitNotification(env.Runtime, env.TxId);
    UNIT_ASSERT_VALUES_EQUAL(env.DescribeDomain().GetDiskSpaceUsage().GetTopics().GetReserveSize(), 1);
}

Y_UNIT_TEST(IgnoreOldReportsAndReleasePoolQuotaOnDrop) {
    TEnv env({.SeparatePools = true});
    env.ReportUsage(100, 2, {{"ssd", 20}, {"virtual", 30}});
    env.CheckUsage(50, true);

    RebootTablet(env.Runtime, env.SchemeShard, env.Edge);
    env.CheckUsage(50, true);
    env.ReportUsage(100, 2, {});
    env.ReportUsage(100, 1, {{"ssd", 4}});
    env.ReportUsage(99, 3, {{"ssd", 1}});
    env.CheckUsage(50, true);

    env.ReportUsage(100, 3, {{"hdd", 12}, {"virtual", 40}});
    env.CheckUsage(52, false);
    env.ReportUsage(100, 4, {});
    env.CheckUsage(0, false);
    env.ReportUsage(101, 1, {{"ssd", 15}, {"archive", 30}});
    env.CheckUsage(45, true);

    TestDropSolomon(env.Runtime, ++env.TxId, "/MyRoot/Tenant", "KV");
    env.Env.TestWaitNotification(env.Runtime, env.TxId);
    env.ReportUsage(101, 2, {{"ssd", 30}});
    env.CheckUsage(0, false);
}

Y_UNIT_TEST(AdoptedPartitionsKeepOneSnapshotPerTablet) {
    TEnv env;
    env.ReportUsage(100, 2, {{"ssd", 6}});
    const auto source = DescribePath(env.Runtime, "/MyRoot/Tenant/KV");
    const auto target = TakeTabletsFromAnotherSolomonVol("Adopted", source.DebugString());
    TestCreateSolomon(env.Runtime, ++env.TxId, "/MyRoot/Tenant", target.DebugString());
    env.Env.TestWaitNotification(env.Runtime, env.TxId);

    env.ReportUsage(100, 1, {{"ssd", 12}});
    env.CheckUsage(6, false);
    env.ReportUsage(100, 3, {{"ssd", 7}});
    env.CheckUsage(7, false);
    RebootTablet(env.Runtime, env.SchemeShard, env.Edge);
    env.CheckUsage(7, false);
    env.ReportUsage(100, 4, {{"ssd", 8}});
    env.CheckUsage(8, false);

    TestDropSolomon(env.Runtime, ++env.TxId, "/MyRoot/Tenant", "KV");
    env.Env.TestWaitNotification(env.Runtime, env.TxId);
    env.ReportUsage(100, 5, {{"ssd", 9}});
    env.CheckUsage(9, false);
}

Y_UNIT_TEST_TWIN(AdoptedTabletFollowsDestinationQuota, missInitialLookup) {
    TEnv env;
    TestCreateSubDomain(env.Runtime, ++env.TxId, "/MyRoot", R"(
        Name: "Other"
        PlanResolution: 50
        Coordinators: 1
        Mediators: 1
        TimeCastBucketsPerMediator: 2
        StoragePools { Name: "data" Kind: "ssd" }
        DatabaseQuotas { data_size_hard_quota: 5 }
    )");
    env.Env.TestWaitNotification(env.Runtime, env.TxId);
    env.ReportUsage(100, 1, {{"ssd", 8}});
    env.CheckUsage(8, false);

    // Drop the adoption hint for one tablet, but let its watcher recheck the owner.
    const ui64 missed = env.Tablets.back();
    bool dropped = false;
    ui32 lookups = 0;
    auto observer = env.Runtime.AddObserver<NSchemeShard::TEvSchemeShard::TEvFindTabletSubDomainPathIdResult>([&](auto& ev) {
        if (ev->Get()->Record.GetTabletId() != missed) {
            return;
        }

        if (!ev->Cookie) {
            dropped = true;
            ev.Reset();
            return;
        }

        env.Runtime.EnableScheduleForActor(ev->Recipient);
        ++lookups;
        if (missInitialLookup && lookups == 1) {
            ev->Get()->Record.SetStatus(NKikimrScheme::TEvFindTabletSubDomainPathIdResult::SHARD_NOT_FOUND);
        }
    });
    RebootTablet(env.Runtime, missed, env.Edge);
    env.Refresh(missed);
    UNIT_ASSERT_VALUES_EQUAL(lookups, 1);

    const auto source = DescribePath(env.Runtime, "/MyRoot/Tenant/KV");
    const auto target = TakeTabletsFromAnotherSolomonVol("Adopted", source.DebugString());
    TestCreateSolomon(env.Runtime, ++env.TxId, "/MyRoot/Other", target.DebugString());
    env.Env.TestWaitNotification(env.Runtime, env.TxId);
    env.CheckUsage(0, false);
    const auto dest = DescribePath(env.Runtime, "/MyRoot/Other");
    const auto& domain = dest.GetPathDescription().GetDomainDescription();
    UNIT_ASSERT_VALUES_EQUAL(domain.GetDiskSpaceUsage().GetKeyValue().GetTotalSize(), 8);
    UNIT_ASSERT(domain.GetDomainState().GetDiskQuotaExceeded());

    const auto write = [&](ui64 tablet) {
        auto* request = new TEvKeyValue::TEvExecuteTransaction;
        auto* cmd = request->Record.add_commands()->mutable_write();
        cmd->set_key("k");
        cmd->set_value("x");
        cmd->set_storage_channel(NKeyValue::InlineStorageChannelInPublicApi);
        return env.Request<TEvKeyValue::TEvExecuteTransaction, TEvKeyValue::TEvExecuteTransactionResponse>(tablet, request).status();
    };

    const ui64 tablet = env.Tablets.front();
    env.Runtime.SimulateSleep(TDuration::MilliSeconds(100));
    UNIT_ASSERT(write(tablet) == NKikimrKeyValue::Statuses::RSTATUS_BLOCKED);
    UNIT_ASSERT(dropped);
    env.Runtime.AdvanceCurrentTime(TDuration::Minutes(10));
    env.Runtime.SimulateSleep(TDuration::MilliSeconds(100));
    UNIT_ASSERT(lookups > 1);
    UNIT_ASSERT(write(missed) == NKikimrKeyValue::Statuses::RSTATUS_BLOCKED);

    RebootTablet(env.Runtime, tablet, env.Edge);
    env.Runtime.SimulateSleep(TDuration::MilliSeconds(100));
    UNIT_ASSERT(write(tablet) == NKikimrKeyValue::Statuses::RSTATUS_BLOCKED);
    env.ReportUsage(100, 2, {});
    UNIT_ASSERT(write(tablet) == NKikimrKeyValue::Statuses::RSTATUS_OK);
}

} // Y_UNIT_TEST_SUITE
