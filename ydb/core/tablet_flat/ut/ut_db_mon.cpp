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
        explicit TTxAddRows(ui32 rows, ui32 bytes = 512, ui32 erase = 0, char fill = 'x')
            : Rows(rows)
            , Bytes(bytes)
            , Erase(erase)
            , Fill(fill)
        {}

        bool Execute(TTransactionContext& txc, const TActorContext&) override
        {
            const TString value(Bytes, Fill);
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
        const char Fill;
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

TString RowKey(const TString& html)
{
    return TString(Attribute(html, "data-key='"));
}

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

struct TAddKeys : ITransaction {
    bool Execute(TTransactionContext& txc, const TActorContext&) override {
        namespace N = NScheme::NTypeIds;
        using TText = NScheme::TUtf8::TInstance;
        using TBytes = NScheme::TString::TInstance;
        using TNumber = NScheme::TUint64::TInstance;
        auto& db = txc.DB;
        auto table = [&](ui32 id, std::initializer_list<NScheme::TTypeId> keys, NScheme::TTypeId value = 0, bool sensitive = false) {
            db.Alter().AddTable("keys" + ToString(id), id);
            ui32 tag = 0;
            for (auto type : keys) {
                ++tag;
                db.Alter().AddColumn(id, "key" + ToString(tag), tag, type, false, sensitive).AddColumnToKey(id, tag);
            }
            if (value) {
                db.Alter().AddColumn(id, "value", tag + 1, value, false, false);
            }
        };
        auto put = [&](ui32 id, TConstArrayRef<TRawTypeValue> key, TRawTypeValue value) {
            NTable::TUpdateOp op{ui32(key.size() + 1), NTable::ECellOp::Set, value};
            db.Update(id, NTable::ERowOp::Upsert, key, {op});
        };

        table(102, {N::String, N::Int8}, N::Utf8);
        const TBytes prefix(TString(",\0", 2) + TString(1598, 'a'));
        for (i8 suffix : {1, 2}) {
            const auto text = suffix == 1 ? "\nfirst  line\n<a>&" + TString(1025, 'x') : TString(65535, 'x') + "é";
            put(102, {prefix, NScheme::TInt8::TInstance(suffix)}, TText(text));
        }
        table(103, {N::String}, N::String, true);
        put(103, {TBytes("private-key")}, TBytes(TString(1025, 'x')));
        table(104, {N::Uint64, N::String}, N::String);
        put(104, {TNumber(40), {}}, TBytes(TString(65535, 'x') + '\xff' + "A"));
        put(104, {TNumber(41), {}}, TBytes(TString(65535, 'x') + '\0' + "1"));
        put(104, {TNumber(42), {}}, TBytes("null suffix"));
        put(104, {TNumber(42), TBytes("")}, TBytes("empty suffix"));
        const TBytes wide(TString(800 * 1024, 'x'));
        for (ui64 id = 43; id <= 48; ++id) {
            put(104, {TNumber(id), wide}, TBytes("wide"));
        }
        table(105, {N::String}, N::String);
        put(105, {TRawTypeValue{}}, TBytes("null key"));
        put(105, {TBytes("")}, TBytes("empty key"));
        put(105, {TBytes("\\N")}, TBytes("literal backslash N"));
        put(105, {TBytes("alpha")}, TBytes("alpha"));
        put(105, {TBytes("alpha,")}, TBytes("alpha,"));
        table(106, {N::Utf8, N::Datetime});
        table(107, {N::Utf8, N::Utf8});
        db.Update(107, NTable::ERowOp::Upsert, {TText("alpha"), {}}, {});
        db.Update(107, NTable::ERowOp::Upsert, {TText("alpha"), TText("")}, {});
        db.Update(107, NTable::ERowOp::Upsert, {TText(""), TText("alpha")}, {});
        db.Update(107, NTable::ERowOp::Upsert, {TText("\u0085"), TText("\\u0085")}, {});
        db.Update(107, NTable::ERowOp::Upsert, {TText(TString(1023, 'a') + "\\\\"), TText(TString("a\0b", 3))}, {});
        table(108, {N::Uint64, N::Uint64, N::Utf8});
        db.Update(108, NTable::ERowOp::Upsert, {TNumber(7), {}, {}}, {});
        db.Update(108, NTable::ERowOp::Upsert, {TNumber(7), {}, TText("")}, {});
        table(109, {N::Uint64}, N::Utf8);
        db.Alter().SetFamilyBlobs(109, 0, Max<ui32>(), 256);
        put(109, {TNumber(1)}, TText("C:\\data"));
        put(109, {TNumber(2)}, TText("C:\\data" + TString(1024, 'x')));
        put(109, {TNumber(3)}, TText("\u0085"));
        put(109, {TNumber(4)}, TText("\\u0085"));
        put(109, {TNumber(5)}, TText(TString(512, 'x')));
        return true;
    }

    void Complete(const TActorContext& ctx) override {
        ctx.Send(ctx.SelfID, new NFake::TEvReturn);
    }
};

TString PostDbPage(TDbMonEnv& env, TActorId proxy, TCgiParameters params, ui32 id = 0)
{
    if (id) {
        params.emplace("TabletID", ToString(env.Tablet));
        params.emplace("TableID", ToString(id));
        params.emplace("MaxRows", "1");
    }
    TDbMonHttpRequest request(std::move(params));
    NMonitoring::TMonService2HttpRequest mon(nullptr, &request, nullptr, nullptr, "/db", nullptr);
    env.Env.Send(IEventHandle::Create(proxy, env.Edge, NActors::NewEvent<NMon::TEvHttpInfo>(mon)));
    TStringStream body;
    env.GrabEdgeEvent<NMon::TEvHttpInfoRes>()->Get()->Output(body);
    return body.Str();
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
        env.SendSync(TDbMonRowsModel::MakeRows(3, 1025));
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
        auto post = [&](TStringBuf body) -> TString {
            return TStringBuilder() << "POST /tablets/db HTTP/1.1\r\nHost: localhost\r\n"
                << "Cookie: ydb_session_id=session; " << cookie << "\r\nX-CSRF-Token: " << cookie.After('=') << "\r\n"
                << "Content-Type: application/x-www-form-urlencoded;charset=UTF-8\r\nContent-Length: " << body.size() << "\r\n\r\n" << body;
        };
        const auto next = post(Attribute(first->Body, "data-query=\"", true));
        AssertRenderedWindow(TString(request(next)->Body), 1, 1);
        request(next, Ydb::StatusIds::UNAUTHORIZED);

        TCgiParameters expand(Attribute(first->Body, "data-query='"));
        expand.emplace("At", Attribute(first->Body, "data-key='"));
        expand.emplace("Column", Attribute(first->Body, "data-column='"));
        const auto value = request(post(expand.QuotedPrint()));
        UNIT_ASSERT_STRING_CONTAINS(value->Body, TString(1025, 'x'));
        UNIT_ASSERT_STRING_CONTAINS(first->Body, "document.cookie.match");
        UNIT_ASSERT_STRING_CONTAINS(first->Body, "'X-CSRF-Token': csrfToken");
        env.Env.GetAppData().Mon = nullptr;
    }

    Y_UNIT_TEST(BrowseThroughProxy)
    {
        TDbMonEnv env;
        env.SendSync(new NFake::TEvExecute{new TAddKeys});
        env.AddRowsAndCompact(150);
        const auto proxy = env.StartProxy();
        const auto first = PostDbPage(env, proxy, {}, 101);
        UNIT_ASSERT_STRING_CONTAINS(first, "<div data-db-page-v2>");
        AssertRenderedWindow(first, 0, 1);
        AssertRenderedWindow(PostDbPage(env, proxy, TCgiParameters(Attribute(first, "data-query=\"", true))), 1, 1);
        UNIT_ASSERT_STRING_CONTAINS(PostDbPage(env, proxy, {{"KeyPart", ""}, {"KeyPart", "alpha"}, {"Lookup", "Exact"}}, 107), "<td></td><td>alpha</td>");
        UNIT_ASSERT_STRING_CONTAINS(env.Request("Key=,alpha&Lookup=Exact", 107), "<td>alpha</td><td><i>&lt;null&gt;</i></td>");
        const auto sensitive = PostDbPage(env, proxy, {{"KeyPart", "private-key"}, {"Lookup", "Exact"}}, 103);
        UNIT_ASSERT_STRING_CONTAINS(sensitive, "&lt;HIDDEN VALUE&gt;");
        UNIT_ASSERT(!sensitive.Contains("private-key"));
        UNIT_ASSERT_STRING_CONTAINS(PostDbPage(env, proxy, {{"unused", TString(5 * 1024 * 1024, 'x')}}, 101), "POST form too large");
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

    Y_UNIT_TEST(ExpandThroughProxy)
    {
        TDbMonEnv env;
        env.SendSync(new NFake::TEvExecute{new TAddKeys});
        const auto proxy = env.StartProxy();
        auto post = [&](TCgiParameters params, ui32 id = 102) {
            return PostDbPage(env, proxy, std::move(params), id);
        };
        const auto limited = post({{"MaxString", "3"}});
        UNIT_ASSERT_STRING_CONTAINS(limited, "<td>,\\0a</td>");
        UNIT_ASSERT_STRING_CONTAINS(limited, "data-column='3'>Show value</button>");
        const auto key = RowKey(post({}));
        const auto second = post({{"After", key}});
        AssertRenderedWindow(second, 2, 1);
        UNIT_ASSERT_STRING_CONTAINS(post({{"At", key}, {"Column", "1"}}), TString(1598, 'a'));
        UNIT_ASSERT_STRING_CONTAINS(post({{"At", key}, {"Column", "3"}}), "<span id='db-value' data-utf8>CmZpcnN0ICBsaW5lCjxhPiZ4");
        UNIT_ASSERT_STRING_CONTAINS(post({{"At", key}, {"Column", "3"}}, 101), "Invalid page key");
        const auto utf8 = RowKey(second);
        UNIT_ASSERT_STRING_CONTAINS(post({{"At", utf8}, {"Column", "3"}}), "data-next='65535'");
        UNIT_ASSERT_STRING_CONTAINS(post({{"At", utf8}, {"Column", "3"}, {"ValueOffset", "65535"}}), "data-utf8>w6k=</span>");
        UNIT_ASSERT_STRING_CONTAINS(post({{"At", utf8}, {"Column", "3"}, {"ValueOffset", "65536"}}), "Invalid value offset");
    }

    Y_UNIT_TEST(ExpandEscapedKeysAndBytes)
    {
        TDbMonEnv env;
        env.SendSync(new NFake::TEvExecute{new TAddKeys});
        const auto longKey = env.Request("KeyPart=aaa&MaxRows=1", 107);
        const auto query = "Column=1&At=" + RowKey(longKey);
        UNIT_ASSERT_STRING_CONTAINS(env.Request(query, 107), "data-utf8>");
        UNIT_ASSERT_STRING_CONTAINS(env.Request(query + "&EscapeKey=1", 107), TString(1023, 'a') + "\\\\\\\\</span>");
        const auto literal = env.Request("KeyPart=%C2%85&KeyPart=%5Cu0085&Lookup=Exact", 107);
        UNIT_ASSERT_STRING_CONTAINS(literal, literal.Contains("name='KeyPart'") ? "<td>\\u0085</td>" : "<td>\\\\u0085</td>");
        for (const auto& [id, escaped, next] : {std::tuple{40, "\\377", "A"}, {41, "\\000", "1"}}) {
            const auto boundary = "Column=3&At=" + RowKey(env.Request(TStringBuilder() << "Key=" << id << "&Lookup=Exact", 104));
            const auto start = env.Request(boundary, 104);
            UNIT_ASSERT_STRING_CONTAINS(start, "data-next='65536'");
            UNIT_ASSERT_STRING_CONTAINS(start, TString(escaped) + "</span>");
            UNIT_ASSERT_STRING_CONTAINS(env.Request(boundary + "&ValueOffset=65536", 104), TString(">") + next + "</span>");
        }
        auto page = env.Request("Key=43", 104);
        const auto count = CountSubstrings(page, "<td>wide</td>");
        UNIT_ASSERT_VALUES_EQUAL(count, 2);
        UNIT_ASSERT(page.size() < 8 * 1024 * 1024);
        AssertRenderedWindow(env.Follow(page, "Next"), 43 + count, count);
        const auto html = env.Request("Key=private-key&Lookup=Exact", 103);
        UNIT_ASSERT_STRING_CONTAINS(html, "<form id='go-form' method='post'");
        UNIT_ASSERT(!html.Contains("private-key"));
        UNIT_ASSERT(!html.Contains("data-key="));
        UNIT_ASSERT(!html.Contains(">Show value</button>"));
        UNIT_ASSERT_STRING_CONTAINS(html, "&lt;HIDDEN VALUE&gt;");
        UNIT_ASSERT_STRING_CONTAINS(html, TString(1024, 'x'));
        UNIT_ASSERT(!html.Contains(TString(1025, 'x')));
    }

    Y_UNIT_TEST(InlineAndExpandedUtf8Values)
    {
        TDbMonEnv env;
        env.SendSync(new NFake::TEvExecute{new TAddKeys});
        env.SendSync(new NFake::TEvCompact(109));
        env.WaitFor<NFake::TEvCompacted>();
        const auto html = env.Request({}, 109);
        UNIT_ASSERT_STRING_CONTAINS(html, "<td>C:\\data</td>");
        UNIT_ASSERT_STRING_CONTAINS(html, "<td><span data-utf8>woU=</span></td>");
        UNIT_ASSERT_STRING_CONTAINS(html, "<td>\\u0085</td>");
        UNIT_ASSERT_STRING_CONTAINS(html, "<td>5</td><td><button data-column='2'>Show value</button>");
        const auto external = env.Request("Key=5&Lookup=Exact", 109);
        UNIT_ASSERT_STRING_CONTAINS(env.Request("Column=2&At=" + RowKey(external), 109), "data-utf8>eHh4eHh4eHh4");
        const auto expanded = env.Request("Column=2&At=" + RowKey(html), 109);
        UNIT_ASSERT_STRING_CONTAINS(expanded, "data-utf8>QzpcZGF0YX");
    }

    Y_UNIT_TEST(ExpandOnlyRequestedCell)
    {
        TDbMonEnv env;
        env.SendSync(TDbMonRowsModel::MakeRows(3, 1024));
        UNIT_ASSERT_STRING_CONTAINS(env.Request(), TString(1024, 'x'));
        UNIT_ASSERT_STRING_CONTAINS(env.Request("MaxString=3"), "<td>xxx</td>");
        env.SendSync(TDbMonRowsModel::MakeRows(3, 1025));
        const auto preview = env.Request("MaxRows=1&MaxString=32");
        const TString prefix = "<td>" + TString(32, 'x') + "</td>";
        UNIT_ASSERT_STRING_CONTAINS(preview, prefix);
        UNIT_ASSERT_STRING_CONTAINS(env.Follow(preview, "Next"), prefix);
        UNIT_ASSERT_STRING_CONTAINS(env.Request("MaxString=4096"), "<td>" + TString(1024, 'x') + "</td>");
        auto html = env.Request("MaxRows=1");
        UNIT_ASSERT(!html.Contains(TString(1025, 'x')));
        UNIT_ASSERT_STRING_CONTAINS(html, ">Show value</button>");
        UNIT_ASSERT_STRING_CONTAINS(html, "&lt;HIDDEN VALUE&gt;");
        auto key = RowKey(html);
        UNIT_ASSERT_STRING_CONTAINS(env.Request("Column=20"), "Invalid page parameters.");
        UNIT_ASSERT_STRING_CONTAINS(env.Request("Column=20&Lookup=Exact&At=" + key), "Invalid page parameters.");
        auto read = [&] { return env.Request("Column=20&At=" + key); };
        UNIT_ASSERT_STRING_CONTAINS(read(), TString(1025, 'x'));
        UNIT_ASSERT_STRING_CONTAINS(env.Request("Column=21&At=" + key), "<span id='db-value-status'>Value unavailable.</span>");
        UNIT_ASSERT_STRING_CONTAINS(env.Request("Column=20&At=" + key + "AAAA"), "<span id='db-value-status'>Invalid page key.</span>");
        env.SendSync(TDbMonRowsModel::MakeRows(1, 7));
        UNIT_ASSERT_STRING_CONTAINS(read(), ">xxxxxxx</span>");
        env.SendSync(TDbMonRowsModel::MakeRows(1, 0, 1));
        UNIT_ASSERT_STRING_CONTAINS(read(), "Row no longer exists");
        AssertRenderedWindow(env.Follow(html, "Next"), 1, 1);
    }

    Y_UNIT_TEST(ExpandUnderMemoryLimit)
    {
        TDbMonEnv env;
        env.SendSync(TDbMonRowsModel::MakeRows(2, 2048));
        const auto overwritten = RowKey(env.Request("Key=0&Lookup=Exact"));
        const auto cold = RowKey(env.Request("Key=1&Lookup=Exact"));
        env.AddRowsAndCompact(2, 256 * 1024);
        env.SendSync(new NFake::TEvExecute{new TDbMonRowsModel::TTxAddRows(1, 2048, 0, 'y')});
        env.SetSharedCacheLimit(0);
        env.LimitMemory();
        UNIT_ASSERT_STRING_CONTAINS(env.Request("Column=20&At=" + overwritten), TString(2048, 'y'));
        UNIT_ASSERT_STRING_CONTAINS(env.Request("Column=20&At=" + cold),
            "<span id='db-value-status'>Tablet read exceeded the transaction memory limit.</span>");
    }

    Y_UNIT_TEST(ExpandInChunks)
    {
        TDbMonEnv env;
        constexpr ui32 chunk = 64 * 1024;
        env.SendSync(TDbMonRowsModel::MakeRows(1, chunk + 7));
        const auto query = "Column=20&At=" + RowKey(env.Request());
        const auto first = env.Request(query);
        UNIT_ASSERT_C(first.size() < chunk + 256, first.size());
        UNIT_ASSERT_STRING_CONTAINS(first, TString(chunk, 'x'));
        UNIT_ASSERT_STRING_CONTAINS(first, "data-next='65536'");
        const auto last = env.Request(query + "&ValueOffset=65536");
        UNIT_ASSERT_STRING_CONTAINS(last, ">xxxxxxx</span>");
        UNIT_ASSERT(!last.Contains("data-next"));
        for (auto offset : {"bad", "-1", "65543", "4294967295"}) {
            UNIT_ASSERT_STRING_CONTAINS(env.Request(query + "&ValueOffset=" + offset), "Invalid value offset");
        }

        // C escaping followed by HTML escaping turns each quote into seven bytes.
        env.SendSync(new NFake::TEvExecute{new TDbMonRowsModel::TTxAddRows(1, 12 * 1024 * 1024, 0, '"')});
        const auto quotes = env.Request(query);
        UNIT_ASSERT_C(quotes.size() < 7 * chunk + 256, quotes.size());
        UNIT_ASSERT_VALUES_EQUAL(CountSubstrings(quotes, "&quot;"), chunk);
        UNIT_ASSERT_STRING_CONTAINS(quotes, "data-next='65536'");

        env.SendSync(TDbMonRowsModel::MakeRows(1, 7));
        const auto shorter = env.Request(query + "&ValueOffset=65536");
        UNIT_ASSERT_STRING_CONTAINS(shorter, "id='db-value-status'");
        UNIT_ASSERT(!shorter.Contains("id='db-value'"));
        env.SendSync(TDbMonRowsModel::MakeRows(1, 0, 1));
        const auto deleted = env.Request(query + "&ValueOffset=65536");
        UNIT_ASSERT_STRING_CONTAINS(deleted, "id='db-value-status'");
        UNIT_ASSERT_STRING_CONTAINS(deleted, "Row no longer exists.");
        UNIT_ASSERT(!deleted.Contains("id='db-value'"));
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
            UNIT_ASSERT_VALUES_EQUAL(CountSubstrings(first, ">Show value</button>"), 4);
            const auto next = env.Follow(first, "Next");
            AssertRenderedWindow(next, 4, 4);
            const auto prev = env.Follow(next, "Prev");
            UNIT_ASSERT_VALUES_EQUAL(GetOffsetScanDataSteps(prev), 4);
            AssertRenderedWindow(prev, 0, 4);
        }
    }

    Y_UNIT_TEST(ExecutorDbMonPrechargeReducesRetries)
    {
        constexpr ui32 Rows = 6000;
        constexpr ui32 FirstKey = 5000;
        constexpr ui32 MaxRows = 100;

        auto runRequest = [=](bool disableOffsetScanPrecharge) {
            TDbMonEnv env;
            env.AddRowsAndCompact(Rows);
            env.SetSharedCacheLimit(0);

            if (disableOffsetScanPrecharge) {
                const auto before = env.GetExecutorCumulativeCounter("TxReadBytes");
                AssertRenderedWindow(env.Request("MaxRows=10"), 0, 10);
                const auto bytes = env.GetExecutorCumulativeCounter("TxReadBytes") - before;
                UNIT_ASSERT_C(bytes > 0 && bytes < 1024 * 1024, "Unexpected read size for ten rows: " << bytes);
            }
            TStringBuilder query;
            query << "Key=" << FirstKey << "&MaxRows=" << MaxRows;
            if (disableOffsetScanPrecharge) {
                query << "&DisableOffsetScanPrecharge=1";
            }
            return RequestDbPageWithStats(env, query);
        };

        const TDbPageStats withoutPrecharge = runRequest(true);
        const TDbPageStats withPrecharge = runRequest(false);

        for (auto* page : {&withoutPrecharge, &withPrecharge}) {
            AssertRenderedWindow(page->Html, FirstKey, MaxRows);
            UNIT_ASSERT_VALUES_EQUAL(GetOffsetScanDataSteps(page->Html), MaxRows);
            UNIT_ASSERT(page->TxPageCacheMisses > 0);
        }

        UNIT_ASSERT_C(withoutPrecharge.TxPostponed > 1,
            "Expected multiple retries without precharge, got "
                << withoutPrecharge.TxPostponed);
        UNIT_ASSERT_C(withPrecharge.TxPostponed > 0,
            "Expected precharge request to start from a real page miss");
        UNIT_ASSERT_C(withPrecharge.TxPostponed < withoutPrecharge.TxPostponed,
            "Expected precharge to reduce retries, with precharge: "
                << withPrecharge.TxPostponed
                << ", without precharge: "
                << withoutPrecharge.TxPostponed);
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
