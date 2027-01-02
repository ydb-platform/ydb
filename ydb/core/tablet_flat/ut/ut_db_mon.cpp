#include <ydb/core/tablet_flat/flat_executor_ut_common.h>
#include <ydb/core/base/memory_controller_iface.h>
#include <ydb/core/grpc_services/base/base.h>
#include <ydb/core/mon/mon.h>
#include <ydb/core/tablet/tablet_monitoring_proxy.h>
#include <ydb/core/tablet_flat/shared_sausagecache.h>
#include <ydb/core/testlib/actors/wait_events.h>
#include <ydb/library/actors/http/http_proxy.h>

#include <library/cpp/monlib/service/mon_service_http_request.h>
#include <util/string/cast.h>

namespace NKikimr {
namespace NTabletFlatExecutor {
namespace {

struct TDbMonRowsModel {
    enum : ui32 {
        TableId = 101,
        ColumnKeyId = 1,
        ColumnValueId = 20,
        SecretId = 21,
    };

    struct TTxSchema : public ITransaction {
        explicit TTxSchema(bool separate) : Separate(separate) {}
        const bool Separate;

        bool Execute(TTransactionContext& txc, const TActorContext&) override
        {
            if (txc.DB.GetScheme().GetTableInfo(TableId)) {
                return true;
            }

            TCompactionPolicy policy;
            txc.DB.Alter()
                .AddTable("dbmon_test", TableId)
                .AddColumn(TableId, "key", ColumnKeyId, NScheme::TInt64::TypeId, false, false)
                .AddColumn(TableId, "value", ColumnValueId, NScheme::TString::TypeId, false, false)
                .AddColumn(TableId, "secret", SecretId, NScheme::TString::TypeId, false, true)
                .AddColumnToKey(TableId, ColumnKeyId)
                .SetCompactionPolicy(TableId, policy);
            txc.DB.Alter().AddTable("pair", 107)
                .AddColumn(107, "a", 1, NScheme::TUtf8::TypeId, false, false).AddColumnToKey(107, 1)
                .AddColumn(107, "b", 2, NScheme::TUtf8::TypeId, false, false).AddColumnToKey(107, 2);
            using TText = NScheme::TUtf8::TInstance;
            txc.DB.Update(107, NTable::ERowOp::Upsert, {TText("alpha"), {}}, {});
            txc.DB.Update(107, NTable::ERowOp::Upsert, {TText(""), TText("alpha")}, {});
            txc.DB.Alter().AddTable("private", 103)
                .AddColumn(103, "key", 1, NScheme::TUtf8::TypeId, false, true).AddColumnToKey(103, 1);
            txc.DB.Update(103, NTable::ERowOp::Upsert, {TText("private-key")}, {});
            if (Separate) {
                txc.DB.Alter().AddFamily(TableId, 1, 0).AddColumnToFamily(TableId, ColumnValueId, 1);
            }

            return true;
        }

        void Complete(const TActorContext& ctx) override
        {
            ctx.Send(ctx.SelfID, NActors::NewEvent<NFake::TEvReturn>());
        }
    };

    struct TTxAddRows : public ITransaction {
        explicit TTxAddRows(ui32 rows, ui32 bytes = 512, ui32 erase = 0)
            : Rows(rows)
            , Bytes(bytes)
            , Erase(erase)
        {}

        bool Execute(TTransactionContext& txc, const TActorContext&) override
        {
            const TString value(Bytes, 'x');
            for (ui32 key = 0; key < Rows; ++key) {
                const auto keyCell = NScheme::TInt64::TInstance(key);
                const auto valueCell = NScheme::TString::TInstance(value);
                NTable::TUpdateOp op{ ColumnValueId, NTable::ECellOp::Set, valueCell };

                if (key < Erase) {
                    txc.DB.Update(TableId, NTable::ERowOp::Erase, {keyCell}, {});
                } else {
                    txc.DB.Update(TableId, NTable::ERowOp::Upsert, {keyCell}, {op});
                }
            }

            return true;
        }

        void Complete(const TActorContext& ctx) override
        {
            ctx.Send(ctx.SelfID, NActors::NewEvent<NFake::TEvReturn>());
        }

    private:
        const ui32 Rows;
        const ui32 Bytes;
        const ui32 Erase;
    };

    static NFake::TEvExecute* MakeScheme(bool separate)
    {
        return new NFake::TEvExecute{ new TTxSchema(separate) };
    }

    static NFake::TEvExecute* MakeRows(ui32 rows, ui32 bytes = 512, ui32 erase = 0)
    {
        return new NFake::TEvExecute{ new TTxAddRows(rows, bytes, erase) };
    }
};

class TDbMonTablet : public NKikimr::NTabletFlatExecutor::TTabletActor<TActor<TDbMonTablet>>, public TTabletExecutedFlat {
public:
    TDbMonTablet(const TActorId& sender, const TActorId& tablet, TTabletStorageInfo* info)
        : TTabletActor(&TThis::StateInit)
        , TTabletExecutedFlat(info, tablet, nullptr)
        , Sender(sender)
    {}

private:
    void CompactionComplete(ui32 table, const TActorContext&) override
    {
        Send(Sender, NActors::NewEvent<NFake::TEvCompacted>(table));
    }

    void Handle(NFake::TEvExecute::TPtr& ev, const TActorContext& ctx)
    {
        for (auto& tx : ev->Get()->Txs) {
            Execute(tx.Release(), ctx);
        }
        for (auto& lambda : ev->Get()->Lambdas) {
            std::move(lambda)(Executor(), ctx);
        }
    }

    void Handle(NFake::TEvCompact::TPtr& ev, const TActorContext&)
    {
        if (ev->Get()->MemOnly) {
            Executor()->CompactMemTable(ev->Get()->Table);
        } else {
            Executor()->CompactTable(ev->Get()->Table);
        }
        Send(Sender, NActors::NewEvent<TEvents::TEvWakeup>());
    }

    void Handle(NFake::TEvReturn::TPtr&, const TActorContext&)
    {
        Send(Sender, NActors::NewEvent<TEvents::TEvWakeup>());
    }

    void Handle(TEvents::TEvPoison::TPtr&, const TActorContext& ctx)
    {
        Become(&TThis::StateBroken);
        Executor()->DetachTablet();
        Detach(ctx);
        ctx.Send(Sender, NActors::NewEvent<TEvents::TEvGone>());
    }

    void DefaultSignalTabletActive(const TActorContext&) override
    {}

    void OnActivateExecutor(const TActorContext&) override
    {
        Executor()->RegisterExternalTabletCounters(new TTabletCountersBase);
        Become(&TThis::StateWork);
        SignalTabletActive(SelfId());
        Send(Sender, NActors::NewEvent<TEvents::TEvWakeup>());
    }

    void OnDetach(const TActorContext& ctx) override
    {
        Die(ctx);
    }

    void OnTabletDead(TEvTablet::TEvTabletDead::TPtr&, const TActorContext& ctx) override
    {
        Die(ctx);
    }

    STFUNC(StateInit)
    {
        StateInitImpl(ev, SelfId());
    }

    STFUNC(StateWork)
    {
        switch (ev->GetTypeRewrite()) {
            HFunc(NFake::TEvExecute, Handle);
            HFunc(NFake::TEvCompact, Handle);
            HFunc(NFake::TEvReturn, Handle);
            HFunc(TEvTablet::TEvTabletDead, HandleTabletDead);
            HFunc(TEvents::TEvPoison, Handle);
        default:
            HandleDefaultEvents(ev, SelfId());
            break;
        }
    }

    STFUNC(StateBroken)
    {
        switch (ev->GetTypeRewrite()) {
            HFunc(TEvTablet::TEvTabletDead, HandleTabletDead);
        }
    }

private:
    const TActorId Sender;
};

TStringBuf Attribute(TStringBuf html, TStringBuf marker, bool last = false)
{
    const auto pos = last ? html.rfind(marker) : html.find(marker);
    UNIT_ASSERT_C(pos != TStringBuf::npos, "Missing " << marker);
    return html.SubStr(pos + marker.size()).Before(marker.back());
}

class TDbMonEnv : public TMyEnvBase {
public:
    explicit TDbMonEnv(bool separate = false)
    {
        FireTablet(Edge, Tablet, [edge = Edge](const TActorId& tablet, TTabletStorageInfo* info) {
            return new TDbMonTablet(edge, tablet, info);
        });

        WaitForWakeUp();
        SendSync(TDbMonRowsModel::MakeScheme(separate));
    }

    ~TDbMonEnv()
    {
        SendSync(new TEvents::TEvPoison, false, true);
    }

    void AddRowsAndCompact(ui32 rows, ui32 bytes = 512)
    {
        SendSync(TDbMonRowsModel::MakeRows(rows, bytes));
        SendSync(new NFake::TEvCompact(TDbMonRowsModel::TableId));
        WaitFor<NFake::TEvCompacted>();
    }

    void SetIndex(bool btree)
    {
        auto& flags = Env.GetAppData().FeatureFlags;
        flags.SetEnableLocalDBBtreeIndex(btree);
        flags.SetEnableLocalDBBtreeIndexV2(false);
        flags.SetEnableLocalDBFlatIndex(true);
    }

    void LimitMemory(ui64 bytes = 128 * 1024)
    {
        TIntrusivePtr<TResourceProfiles> profiles = new TResourceProfiles;
        auto profile = profiles->GetProfile(NKikimrTabletBase::TTabletTypes::Unknown, "default");
        profile->SetInitialTxMemory(0);
        profile->SetTxMemoryLimit(bytes);
        // The next request uses a separate pipe and may otherwise reach the tablet first.
        TWaitForFirstEvent<TEvTablet::TEvUpdateConfig> wait(Env);
        SendAsync(new TEvTablet::TEvUpdateConfig(profiles));
        wait.Wait();
    }

    TActorId StartProxy()
    {
        const TActorId proxy = Env.Register(NTabletMonitoringProxy::CreateTabletMonitoringProxy());
        TDispatchOptions bootstrapOptions;
        bootstrapOptions.FinalEvents.emplace_back(TEvents::TSystem::Bootstrap, 1);
        UNIT_ASSERT_C(Env.DispatchEvents(bootstrapOptions, TDuration::Seconds(1)),
            "Expected tablet monitoring proxy actor to bootstrap");
        return proxy;
    }

    TString RequestDbPage(TStringBuf query)
    {
        TStringBuilder request;
        request << "/db?" << query << "&TraceOffsetScan=1";
        SendAsync(new NMon::TEvRemoteHttpInfo(request));

        return GrabEdgeEvent<NMon::TEvRemoteHttpInfoRes>()->Get()->Html;
    }

    TString Request(TStringBuf params = {}, ui32 tableId = TDbMonRowsModel::TableId)
    {
        return RequestDbPage(TStringBuilder() << "TabletID=" << Tablet << "&TableID=" << tableId << "&" << params);
    }

    TString Follow(TStringBuf html, TStringBuf caption)
    {
        const auto end = html.find(TStringBuilder() << "</span> " << caption << "</button>");
        UNIT_ASSERT_C(end != TString::npos, "Missing " << caption);
        return RequestDbPage(Attribute(html.Head(end), "data-query=\"", true));
    }

    void SetSharedCacheLimit(ui64 memoryLimit)
    {
        TWaitForFirstEvent<NMemory::TEvConsumerLimit> wait(Env);
        Env.Send(NSharedCache::MakeSharedPageCacheId(), TActorId{}, new NMemory::TEvConsumerLimit(memoryLimit));
        wait.Wait();
    }

    ui64 GetExecutorCumulativeCounter(TStringBuf name)
    {
        SendAsync(new TEvTablet::TEvGetCounters);
        const auto response = GrabEdgeEvent<TEvTablet::TEvGetCountersResponse>();
        const auto& counters = response->Get()->Record.GetTabletCounters().GetExecutorCounters();
        for (const auto& counter : counters.GetCumulativeCounters()) {
            if (counter.GetName() == name) {
                return counter.GetValue();
            }
        }
        UNIT_FAIL("Missing executor cumulative counter " << name);
        return 0;
    }

    ui64 GetExecutorSimpleCounter(TStringBuf name)
    {
        SendAsync(new TEvTablet::TEvGetCounters);
        const auto response = GrabEdgeEvent<TEvTablet::TEvGetCountersResponse>();
        const auto& counters = response->Get()->Record.GetTabletCounters().GetExecutorCounters();
        for (const auto& counter : counters.GetSimpleCounters()) {
            if (counter.GetName() == name) {
                return counter.GetValue();
            }
        }
        UNIT_FAIL("Missing executor simple counter " << name);
        return 0;
    }
};

class TDbMonHttpRequest : public NMonitoring::IHttpRequest {
public:
    TDbMonHttpRequest(ui64 tabletId, ui32 tableId, ui64 rowsOffset, ui64 maxRows)
        : Uri("/tablets/db")
        , Path("/tablets/db")
    {
        Params.InsertUnescaped("TabletID", ToString(tabletId));
        Params.InsertUnescaped("TableID", ToString(tableId));
        Params.InsertUnescaped("RowsOffset", ToString(rowsOffset));
        Params.InsertUnescaped("MaxRows", ToString(maxRows));
        Params.InsertUnescaped("MaxString", "1");
        Params.InsertUnescaped("DisableOffsetScanPrecharge", "1");
    }

    explicit TDbMonHttpRequest(TCgiParameters post)
        : Uri("/tablets/db")
        , Path("/tablets/db")
        , PostParams(std::move(post))
    {
        Headers.AddHeader("Content-Type", "application/x-www-form-urlencoded;charset=UTF-8");
    }

    const char* GetURI() const override
    {
        return Uri.c_str();
    }

    const char* GetPath() const override
    {
        return Path.c_str();
    }

    const TCgiParameters& GetParams() const override
    {
        return Params;
    }

    const TCgiParameters& GetPostParams() const override
    {
        return PostParams;
    }

    TStringBuf GetPostContent() const override
    {
        return {};
    }

    HTTP_METHOD GetMethod() const override
    {
        return PostParams.empty() ? HTTP_METHOD_GET : HTTP_METHOD_POST;
    }

    const THttpHeaders& GetHeaders() const override
    {
        return Headers;
    }

    TString GetRemoteAddr() const override
    {
        return {};
    }

private:
    TString Uri;
    TString Path;
    TCgiParameters Params;
    TCgiParameters PostParams;
    THttpHeaders Headers;
};

struct TDbPageStats {
    TString Html;
    ui64 TxPostponed = 0;
    ui64 TxPageCacheMisses = 0;
};

TDbPageStats RequestDbPageWithStats(TDbMonEnv& env, TStringBuf query)
{
    const ui64 postponedBefore = env.GetExecutorCumulativeCounter("TxPostponed");
    const ui64 missesBefore = env.GetExecutorCumulativeCounter("TxPageCacheMisses");

    TString html = env.Request(query);

    const ui64 postponedAfter = env.GetExecutorCumulativeCounter("TxPostponed");
    const ui64 missesAfter = env.GetExecutorCumulativeCounter("TxPageCacheMisses");

    return {
        std::move(html),
        postponedAfter - postponedBefore,
        missesAfter - missesBefore,
    };
}

size_t CountSubstrings(const TString& text, const TString& needle)
{
    size_t count = 0;
    size_t pos = 0;
    while ((pos = text.find(needle, pos)) != TString::npos) {
        ++count;
        pos += needle.size();
    }
    return count;
}

void AssertRenderedWindow(const TString& html, i64 firstKey, ui32 rows)
{
    UNIT_ASSERT_VALUES_EQUAL(CountSubstrings(html, "</tr>"), 1 + rows);
    size_t pos = 0;
    for (ui32 i = 0; i < rows; ++i) {
        const auto key = firstKey + i;
        const TString cell = TStringBuilder() << "<td>" << key << "</td>";
        const size_t nextPos = html.find(cell, pos);
        UNIT_ASSERT_C(nextPos != TString::npos, "Missing rendered key " << key);
        UNIT_ASSERT_VALUES_EQUAL_C(CountSubstrings(html, cell), 1, "Duplicated rendered key " << key);
        pos = nextPos + cell.size();
    }
}

ui64 GetOffsetScanDataSteps(const TString& html)
{
    const TString prefix = "<!-- DbMonOffsetScanDataSteps=";
    const size_t begin = html.find(prefix);
    UNIT_ASSERT_C(begin != TString::npos, "Missing offset scan trace in response");
    const size_t valueBegin = begin + prefix.size();
    const size_t valueEnd = html.find(" -->", valueBegin);
    UNIT_ASSERT_C(valueEnd != TString::npos, "Malformed offset scan trace in response");
    return FromString<ui64>(html.substr(valueBegin, valueEnd - valueBegin));
}

} // namespace

Y_UNIT_TEST_SUITE(TabletMon) {
    Y_UNIT_TEST(RejectUnboundedReads)
    {
        TDbMonEnv env;
        env.AddRowsAndCompact(150);
        for (auto query : {"MaxRows=101", "MaxRows=0", "MaxRows=-1", "MaxRows=1000000000", "MaxRows=invalid",
                           "Key=oops&Lookup=Exact", "Key=18446744073709551616",
                           "MaxRows=1&MaxRows=2", "RowsOffset=1", "RowsOffset=-1", "RowsOffset=invalid", "After=bad", "After=x&Before=y"}) {
            auto html = env.Request(query);
            UNIT_ASSERT_STRING_CONTAINS(html, "Restart browsing");
            UNIT_ASSERT(!html.Contains("<tbody>"));
        }
        auto html = env.Request("RowsOffset=00");
        UNIT_ASSERT_VALUES_EQUAL(CountSubstrings(html, "<tr>"), 1 + 100);
        UNIT_ASSERT_STRING_CONTAINS(html, "Live data.");
        UNIT_ASSERT_STRING_CONTAINS(html, "&lt;HIDDEN VALUE&gt;");
        UNIT_ASSERT(!html.Contains(">All</a>"));
    }

    Y_UNIT_TEST(BrowseBothDirections)
    {
        TDbMonEnv env;
        UNIT_ASSERT(!env.Request().Contains("> Next</button>"));
        env.AddRowsAndCompact(6000);
        const auto first = env.Request("Key=5975&MaxRows=10&FollowerID=000");
        UNIT_ASSERT(!first.Contains("href=\"db?"));
        UNIT_ASSERT_STRING_CONTAINS(first, "FollowerID=0");
        UNIT_ASSERT(!first.Contains("FollowerID=00"));
        AssertRenderedWindow(first, 5975, 10);
        AssertRenderedWindow(env.Follow(first, "Prev"), 5965, 10);
        auto second = env.Follow(first, "Next");
        AssertRenderedWindow(second, 5985, 10);
        UNIT_ASSERT_VALUES_EQUAL(GetOffsetScanDataSteps(second), 10);
        auto last = env.Follow(second, "Next");
        AssertRenderedWindow(last, 5995, 5);
        UNIT_ASSERT_VALUES_EQUAL(GetOffsetScanDataSteps(last), 5);
        auto exhausted = env.Follow(last, "Next");
        UNIT_ASSERT_STRING_CONTAINS(exhausted, "No more rows.");
        auto prev = env.Follow(last, "Prev");
        AssertRenderedWindow(prev, 5985, 10);
        AssertRenderedWindow(env.Follow(last, "First"), 0, 10);
        auto empty = env.Follow(env.Request("Key=0"), "Prev");
        UNIT_ASSERT_STRING_CONTAINS(empty, "No earlier rows.");
        AssertRenderedWindow(env.Follow(empty, "First"), 0, 100);
        AssertRenderedWindow(env.Follow(env.Request("Key=7000"), "Prev"), 5900, 100);
        const auto exact = env.Request("Key=5000&Lookup=Exact&MaxRows=1");
        AssertRenderedWindow(exact, 5000, 1);
        AssertRenderedWindow(env.Follow(exact, "First"), 0, 1);
        AssertRenderedWindow(env.Follow(env.Request("Key=7000&Lookup=Exact"), "First"), 0, 100);
        UNIT_ASSERT(!exact.Contains("> Next</button>"));
    }

    Y_UNIT_TEST(CookiePaging)
    {
        using THttp = NHttp::TEvHttpProxy;
        // Capture the tablet HTTP handler registration without opening a listening socket.
        struct TTestMon : NActors::TMon {
            TTestMon(TActorSystem* system, TActorId edge)
                : TMon(TConfig{})
            {
                UpdatePathNormalizer(nullptr);
                ActorSystem = system;
                HttpProxyActorId = edge;
            }
        };
        TDbMonEnv env;
        env.SendSync(TDbMonRowsModel::MakeRows(3, 1));
        TTestMon mon(env.Env.SingleSys(), env.Edge);
        env.Env.GetAppData().Mon = &mon;
        env.StartProxy();
        auto registration = env.GrabEdgeEvent<THttp::TEvRegisterHandler>();
        UNIT_ASSERT_VALUES_EQUAL(registration->Get()->Path, "/tablets");
        env.Env.RegisterService(NGRpcService::CreateGRpcRequestProxyId(), env.Edge);
        auto request = [&](const TString& raw, Ydb::StatusIds::StatusCode status = Ydb::StatusIds::SUCCESS) {
            NHttp::THttpIncomingRequestPtr req = new NHttp::THttpIncomingRequest(
                raw, std::make_shared<NHttp::THttpEndpointInfo>(), std::make_shared<TSockAddrInet>("127.0.0.1", 12345));
            env.Env.Send(registration->Get()->Handler, env.Edge, new THttp::TEvHttpIncomingRequest(req));
            auto auth = env.GrabEdgeEvent<NGRpcService::TEvHttpRequestAuthAndCheck>();
            UNIT_ASSERT_VALUES_EQUAL(auth->Get()->GetYdbToken().GetRef(), "Login session");
            env.Env.Send(auth->Sender, env.Edge, new NGRpcService::TEvRequestAuthAndCheckResult(
                status, {}, {}, NGRpcService::EHttpDatabaseAccessVerdict::Ok));
            auto response = env.GrabEdgeEvent<THttp::TEvHttpOutgoingResponse>()->Get()->Response;
            UNIT_ASSERT_VALUES_EQUAL(response->Status, status == Ydb::StatusIds::SUCCESS ? "200" : "403");
            return response;
        };
        const auto first = request(TStringBuilder() << "GET /tablets/db?TabletID=" << env.Tablet
            << "&TableID=101&MaxRows=1 HTTP/1.1\r\nHost: localhost\r\nCookie: ydb_session_id=session\r\n\r\n");
        AssertRenderedWindow(TString(first->Body), 0, 1);
        const NHttp::THeaders headers(first->Headers);
        const auto cookie = headers["Set-Cookie"].Before(';');
        UNIT_ASSERT(cookie.StartsWith("csrf_token=") && !cookie.After('=').empty());
        const auto body = Attribute(first->Body, "data-query=\"", true);
        const TString post = TStringBuilder() << "POST /tablets/db HTTP/1.1\r\nHost: localhost\r\n"
            << "Cookie: ydb_session_id=session; " << cookie << "\r\nX-CSRF-Token: " << cookie.After('=') << "\r\n"
            << "Content-Type: application/x-www-form-urlencoded;charset=UTF-8\r\nContent-Length: " << body.size() << "\r\n\r\n" << body;
        AssertRenderedWindow(TString(request(post)->Body), 1, 1);
        request(post, Ydb::StatusIds::UNAUTHORIZED);
        UNIT_ASSERT_STRING_CONTAINS(first->Body, "document.cookie.match");
        UNIT_ASSERT_STRING_CONTAINS(first->Body, "'X-CSRF-Token': csrfToken");
        env.Env.GetAppData().Mon = nullptr;
    }

    Y_UNIT_TEST(BrowseThroughProxy)
    {
        TDbMonEnv env;
        env.AddRowsAndCompact(150);
        const auto proxy = env.StartProxy();
        auto post = [&](TCgiParameters params) {
            TDbMonHttpRequest request(std::move(params));
            NMonitoring::TMonService2HttpRequest mon(nullptr, &request, nullptr, nullptr, "/db", nullptr);
            env.Env.Send(IEventHandle::Create(proxy, env.Edge, NActors::NewEvent<NMon::TEvHttpInfo>(mon)));
            TStringStream body;
            env.GrabEdgeEvent<NMon::TEvHttpInfoRes>()->Get()->Output(body);
            return body.Str();
        };
        TCgiParameters params{{"TabletID", ToString(env.Tablet)}, {"TableID", "101"}, {"MaxRows", "1"}};
        const auto first = post(params);
        UNIT_ASSERT_STRING_CONTAINS(first, "<div data-db-page>");
        AssertRenderedWindow(first, 0, 1);
        AssertRenderedWindow(post(TCgiParameters(Attribute(first, "data-query=\"", true))), 1, 1);
        UNIT_ASSERT_STRING_CONTAINS(post({{"TabletID", ToString(env.Tablet)}, {"TableID", "107"}, {"Lookup", "Exact"},
            {"KeyPart", ""}, {"KeyPart", "alpha"}}), "<td></td><td>alpha</td>");
        UNIT_ASSERT_STRING_CONTAINS(env.Request("Key=,alpha&Lookup=Exact", 107), "<td>alpha</td><td><i>&lt;null&gt;</i></td>");
        const auto sensitive = post({{"TabletID", ToString(env.Tablet)}, {"TableID", "103"}, {"Lookup", "Exact"},
            {"KeyPart", "private-key"}});
        UNIT_ASSERT_STRING_CONTAINS(sensitive, "&lt;HIDDEN VALUE&gt;");
        UNIT_ASSERT(!sensitive.Contains("private-key"));
        params.emplace("unused", TString(5 * 1024 * 1024, 'x'));
        UNIT_ASSERT_STRING_CONTAINS(post(params), "POST form too large");
    }

    Y_UNIT_TEST(ResumeAcrossDeletedKeys)
    {
        for (bool compact : {false, true}) {
            TDbMonEnv env;
            if (compact) {
                env.AddRowsAndCompact(6000);
                env.SetSharedCacheLimit(0);
            } else {
                env.SendSync(TDbMonRowsModel::MakeRows(5010, 1));
            }
            env.SendSync(TDbMonRowsModel::MakeRows(5000, 0, 5000));
            const auto seek = env.Request("Key=5000&MaxRows=10");
            AssertRenderedWindow(seek, 5000, 10);
            const auto prev = env.Follow(seek, "Prev");
            UNIT_ASSERT_STRING_CONTAINS(prev, "No earlier rows.");
            const auto first = env.Request("MaxRows=10");
            AssertRenderedWindow(first, 5000, 10);
            UNIT_ASSERT_VALUES_EQUAL(GetOffsetScanDataSteps(first), 10);
        }
    }

    Y_UNIT_TEST(ReleasePinsBetweenScanTurns)
    {
        for (bool cold : {false, true}) {
            TDbMonEnv env;
            env.AddRowsAndCompact(3500);
            if (cold) {
                env.SetSharedCacheLimit(0);
            } else {
                for (ui32 key = 0; key < 3500; key += 100) {
                    AssertRenderedWindow(env.Request(TStringBuilder() << "Key=" << key), key, 100);
                }
            }
            env.SendSync(TDbMonRowsModel::MakeRows(3400, 0, 3400));
            env.LimitMemory(768 * 1024); // One turn of 1,024 rows fits, two do not.
            const auto misses = env.GetExecutorCumulativeCounter("TxPageCacheMisses");
            const auto queued = env.GetExecutorCumulativeCounter("TxQueued");
            AssertRenderedWindow(env.Request("MaxRows=1"), 3400, 1);
            UNIT_ASSERT_VALUES_EQUAL(env.GetExecutorCumulativeCounter("TxQueued") - queued, 1 + 3);
            const auto page = env.Request("Key=3401&MaxRows=2");
            const auto before = env.GetExecutorCumulativeCounter("TxQueued");
            AssertRenderedWindow(env.Follow(page, "Prev"), 3400, 1);
            UNIT_ASSERT_VALUES_EQUAL(env.GetExecutorCumulativeCounter("TxQueued") - before, 1 + 3);
            UNIT_ASSERT_VALUES_EQUAL(env.GetExecutorCumulativeCounter("TxPageCacheMisses") > misses, cold);
        }
    }

    Y_UNIT_TEST(ScanMemoryLimit)
    {
        TDbMonEnv env;
        env.SendSync(TDbMonRowsModel::MakeRows(2, 256 * 1024));
        env.AddRowsAndCompact(1, 64);
        env.SetSharedCacheLimit(0);
        env.LimitMemory();
        UNIT_ASSERT_STRING_CONTAINS(env.Request("Key=1&Lookup=Exact"), "Tablet read exceeded the transaction memory limit.");
        AssertRenderedWindow(env.Request("MaxRows=1"), 0, 1);
        AssertRenderedWindow(env.Request("Key=0&Lookup=Exact"), 0, 1);
    }

    Y_UNIT_TEST(PrevFromMemtableUnderMemoryLimit)
    {
        TDbMonEnv env;
        env.SetIndex(false);
        env.AddRowsAndCompact(8, 400 * 1024);
        env.SendSync(TDbMonRowsModel::MakeRows(11, 1025));
        const auto page = env.Request("Key=10&MaxRows=2");
        env.SetSharedCacheLimit(0);
        env.LimitMemory(768 * 1024);
        AssertRenderedWindow(env.Follow(page, "Prev"), 8, 2);
    }

    Y_UNIT_TEST(OverwrittenValuesUnderMemoryLimit)
    {
        for (bool btree : {false, true}) {
            TDbMonEnv env(true);
            env.SetIndex(btree);
            env.SendSync(TDbMonRowsModel::MakeRows(4, 32 * 1024));
            env.AddRowsAndCompact(1, 256 * 1024);
            env.SendSync(TDbMonRowsModel::MakeRows(1, 64));
            const auto page = env.Request("Key=3&MaxRows=3");
            env.SetSharedCacheLimit(0);
            env.LimitMemory();
            AssertRenderedWindow(env.Follow(page, "Prev"), 0, 3);
        }
    }

    Y_UNIT_TEST(AvoidUnneededLargePages)
    {
        for (auto [btree, separate] : {std::pair{false, false}, {false, true}, {true, false}, {true, true}}) {
            auto check = [&](ui32 rows, bool overwritten) {
                TDbMonEnv env(separate);
                env.SetIndex(btree);
                if (overwritten) {
                    env.AddRowsAndCompact(rows, 256 * 1024);
                    env.SendSync(TDbMonRowsModel::MakeRows(rows, 64));
                } else {
                    env.SendSync(TDbMonRowsModel::MakeRows(rows + 1, 2 * 1024 * 1024));
                    env.AddRowsAndCompact(rows, 64 * 1024);
                }
                env.SetSharedCacheLimit(0);
                const auto before = env.GetExecutorCumulativeCounter("TxReadBytes");
                AssertRenderedWindow(env.Request("MaxRows=" + ToString(rows)), 0, rows);
                const auto bytes = env.GetExecutorCumulativeCounter("TxReadBytes") - before;
                UNIT_ASSERT_C(bytes > 0 && bytes < 256 * 1024, "btree " << btree << ", separate " << separate
                    << ", rows " << rows << ", overwritten " << overwritten << ", read " << bytes);
            };
            check(1, false);
            check(2, false);
            check(3, false);
            if (separate) {
                check(3, true);
            }
        }
    }

    Y_UNIT_TEST(ColdTwoRowWindow)
    {
        for (bool btree : {true, false}) {
            TDbMonEnv env;
            env.SetIndex(btree);
            env.AddRowsAndCompact(5, 400 * 1024);
            env.SetSharedCacheLimit(0);
            const auto middle = env.Request("Key=3&MaxRows=2");
            const auto second = env.Request("Key=1&MaxRows=2");
            env.LimitMemory(1024 * 1024);
            AssertRenderedWindow(env.Follow(middle, "Prev"), 1, 2);
            AssertRenderedWindow(env.Request("MaxRows=2"), 0, 2);
            env.LimitMemory(512 * 1024);
            AssertRenderedWindow(env.Follow(second, "Prev"), 0, 1);
        }
    }

    Y_UNIT_TEST(PageLargeInlineValues)
    {
        for (bool separate : {false, true}) {
            TDbMonEnv env(separate);
            if (separate) {
                // A flat index may cover many large secondary pages with one main page.
                env.SetIndex(false);
            }
            env.AddRowsAndCompact(12, 512 * 1024);
            env.SetSharedCacheLimit(0);
            const auto before = env.GetExecutorCumulativeCounter("TxReadBytes");
            const auto first = env.Request();
            const auto bytes = env.GetExecutorCumulativeCounter("TxReadBytes") - before;
            UNIT_ASSERT_VALUES_EQUAL_C(GetOffsetScanDataSteps(first), 4, "Read " << bytes << " bytes");
            UNIT_ASSERT_C(bytes > 0 && bytes < 12 * 512 * 1024, "Unexpected read size: " << bytes);
            UNIT_ASSERT_VALUES_EQUAL(CountSubstrings(first, "<td>" + TString(1024, 'x') + "</td>"), 4);
            const auto next = env.Follow(first, "Next");
            AssertRenderedWindow(next, 4, 4);
            const auto prev = env.Follow(next, "Prev");
            UNIT_ASSERT_VALUES_EQUAL(GetOffsetScanDataSteps(prev), 4);
            AssertRenderedWindow(prev, 0, 4);
        }
    }

    Y_UNIT_TEST(ExecutorDbMonPrechargeReducesRetries)
    {
        auto runRequest = [](bool separate, bool reverse, bool disableOffsetScanPrecharge) {
            TDbMonEnv env(separate);
            env.AddRowsAndCompact(400, 8192);
            TString query = "Key=100";
            if (reverse) {
                const TCgiParameters next(Attribute(env.Request("Key=200&MaxRows=1"), "data-query=\"", true));
                query = "Before=" + next.Get("After");
            }
            if (disableOffsetScanPrecharge) {
                query += "&DisableOffsetScanPrecharge=1";
            }
            env.SetSharedCacheLimit(0);

            if (!separate && !reverse && disableOffsetScanPrecharge) {
                const auto before = env.GetExecutorCumulativeCounter("TxReadBytes");
                AssertRenderedWindow(env.Request("MaxRows=10"), 0, 10);
                const auto bytes = env.GetExecutorCumulativeCounter("TxReadBytes") - before;
                UNIT_ASSERT_C(bytes > 0 && bytes < 1024 * 1024, "Unexpected read size for ten rows: " << bytes);
            }
            return RequestDbPageWithStats(env, query);
        };

        for (bool separate : {false, true}) {
            for (bool reverse : {false, true}) {
                const TDbPageStats withoutPrecharge = runRequest(separate, reverse, true);
                const TDbPageStats withPrecharge = runRequest(separate, reverse, false);
                for (auto* page : {&withoutPrecharge, &withPrecharge}) {
                    AssertRenderedWindow(page->Html, 100, 100);
                    UNIT_ASSERT_VALUES_EQUAL(GetOffsetScanDataSteps(page->Html), 100);
                    UNIT_ASSERT(page->TxPageCacheMisses > 0);
                }
                // All keys fit on one main page for separate values. Only demand reads should fault there.
                UNIT_ASSERT(withPrecharge.TxPostponed > 0);
                UNIT_ASSERT_C(separate ? withPrecharge.TxPostponed == withoutPrecharge.TxPostponed
                                       : withPrecharge.TxPostponed < withoutPrecharge.TxPostponed,
                    "secondary " << separate << ", reverse " << reverse << ", retries with " << withPrecharge.TxPostponed
                    << ", without " << withoutPrecharge.TxPostponed);
            }
        }
    }

    Y_UNIT_TEST(TabletMonitoringProxyTimeoutStopsDbMonTransaction)
    {
        constexpr ui32 Rows = 6000;
        constexpr ui32 RowsOffset = 0;
        constexpr ui32 MaxRows = 10;

        TDbMonEnv env;
        env.AddRowsAndCompact(Rows);
        env.SetSharedCacheLimit(0);

        auto prevDispatchTimeout = env.Env.SetDispatchTimeout(TDuration::Seconds(5));
        ui32 registeredActors = 0;
        ui32 forwardingActors = 0;
        TActorId forwardingActor;
        auto prevRegistrationObserver = env.Env.SetRegistrationObserverFunc(
            [&](TTestActorRuntimeBase& runtime, const TActorId& parentId, const TActorId& actorId) {
                TTestActorRuntimeBase::DefaultRegistrationObserver(runtime, parentId, actorId);
                ++registeredActors;
                if (runtime.GetActorName(actorId).Contains("TForwardingActor")) {
                    forwardingActor = actorId;
                    runtime.EnableScheduleForActor(actorId);
                    ++forwardingActors;
                }
            });
        auto prevScheduledEventsSelector = env.Env.SetScheduledEventsSelectorFunc(
            [&](TTestActorRuntimeBase&, TScheduledEventsList& scheduledEvents, TEventsList& queue) {
                auto it = scheduledEvents.begin();
                while (it != scheduledEvents.end()) {
                    auto current = it++;
                    auto& item = *current;
                    if (item.Event->GetRecipientRewrite() == forwardingActor) {
                        if (item.Cookie->Get()) {
                            if (item.Cookie->Detach()) {
                                queue.push_back(item.Event);
                            }
                        } else {
                            queue.push_back(item.Event);
                        }
                    }
                    scheduledEvents.erase(current);
                }
            });

        const auto proxy = env.StartProxy();

        bool delayBlobResults = true;
        bool timeoutSeen = false;
        TString timeoutBody;
        TVector<THolder<IEventHandle>> delayedBlobResults;
        ui32 remoteRequests = 0;
        ui32 delayedBlobResultCount = 0;
        ui32 remoteResponses = 0;

        auto observer = [&](TAutoPtr<IEventHandle>& ev) {
            switch (ev->GetTypeRewrite()) {
                case NMon::TEvRemoteHttpInfo::EventType:
                    ++remoteRequests;
                    break;

                case TEvBlobStorage::EvGetResult:
                    if (delayBlobResults) {
                        ++delayedBlobResultCount;
                        delayedBlobResults.emplace_back(ev.Release());
                        return TTestActorRuntime::EEventAction::DROP;
                    }
                    break;

                case NMon::TEvHttpInfoRes::EventType:
                    if (ev->GetRecipientRewrite() == env.Edge) {
                        TStringStream body;
                        ev->Get<NMon::TEvHttpInfoRes>()->Output(body);
                        timeoutBody = body.Str();
                        timeoutSeen = true;
                        return TTestActorRuntime::EEventAction::DROP;
                    }
                    break;

                case NMon::TEvRemoteHttpInfoRes::EventType:
                    ++remoteResponses;
                    return TTestActorRuntime::EEventAction::DROP;
            }

            return TTestActorRuntime::EEventAction::PROCESS;
        };
        auto prevObserver = env.Env.SetObserverFunc(observer);

        TDbMonHttpRequest httpRequest(env.Tablet, TDbMonRowsModel::TableId, RowsOffset, MaxRows);
        NMonitoring::TMonService2HttpRequest monRequest(
            nullptr,
            &httpRequest,
            nullptr,
            nullptr,
            "/db",
            nullptr);

        env.Env.Send(IEventHandle::Create(proxy, env.Edge, NActors::NewEvent<NMon::TEvHttpInfo>(monRequest)));

        auto dispatchUntil = [&](std::function<bool()> condition, TDuration timeout) {
            TDispatchOptions options;
            options.CustomFinalCondition = std::move(condition);
            options.FinalEvents.emplace_back([](IEventHandle&) {
                return false;
            });
            env.Env.DispatchEvents(options, timeout);
        };

        dispatchUntil([&] {
            return delayedBlobResultCount > 0;
        }, TDuration::Seconds(5));

        UNIT_ASSERT_C(delayedBlobResultCount > 0,
            "Expected db monitoring transaction to stop on page miss"
                << ", registered actors: " << registeredActors
                << ", forwarding actors: " << forwardingActors
                << ", remote requests: " << remoteRequests);

        env.Env.AdvanceCurrentTime(TDuration::Seconds(60));
        dispatchUntil([&] {
            return timeoutSeen;
        }, TDuration::Seconds(5));

        UNIT_ASSERT_C(timeoutSeen,
            "Expected tablet monitoring proxy timeout"
                << ", delayed blob results: " << delayedBlobResultCount
                << ", remote responses: " << remoteResponses);
        UNIT_ASSERT_STRING_CONTAINS(timeoutBody, "Timeout");

        delayBlobResults = false;
        for (auto& delayed : delayedBlobResults) {
            env.Env.Send(delayed.Release());
        }
        delayedBlobResults.clear();

        UNIT_ASSERT_VALUES_EQUAL(env.GetExecutorSimpleCounter("ExecutorTxInFly"), 0);
        UNIT_ASSERT_VALUES_EQUAL(remoteResponses, 0);

        env.Env.SetObserverFunc(prevObserver);
        env.Env.SetScheduledEventsSelectorFunc(prevScheduledEventsSelector);
        env.Env.SetRegistrationObserverFunc(prevRegistrationObserver);
        env.Env.SetDispatchTimeout(prevDispatchTimeout);
    }
}

} // namespace NTabletFlatExecutor
} // namespace NKikimr
