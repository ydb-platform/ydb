#pragma once

#include <ydb/core/fq/libs/row_dispatcher/format_handler/parsers/parser_base.h>

#include <ydb/library/actors/testlib/test_runtime.h>

#include <library/cpp/testing/unittest/registar.h>
#include <yql/essentials/minikql/computation/mkql_computation_node_holders.h>

#include <functional>

using TAllocStateTls = NTls::TValue<NKikimr::NMiniKQL::TAllocState*>;

template <>
inline void Out<TAllocStateTls>(IOutputStream& out, TTypeTraits<TAllocStateTls>::TFuncParam value) {
    out << static_cast<const void*>(value.Get());
}

namespace NFq::NRowDispatcher::NTests {

static constexpr TDuration WAIT_TIMEOUT = TDuration::Seconds(20);

class TFormatHandlerTestRuntime: public NActors::TTestActorRuntimeBase {
public:
    TFormatHandlerTestRuntime();

protected:
    void InitNodeImpl(TNodeDataBase* node, size_t nodeIndex) override;
};

class TBaseFixture: public NUnitTest::TBaseFixture, public TTypeParser {
public:
    // Helper classes for checking serialized rows in multi type format
    class ICell: public TThrRefBase {
    public:
        using TPtr = TIntrusivePtr<ICell>;

    public:
        virtual TString GetType() const = 0;
        virtual void Validate(const NYql::NUdf::TUnboxedValue& parsedValue) const = 0;
    };

    class TRow {
    public:
        TRow() = default;

        TRow& AddCell(ICell::TPtr cell, bool optional);

        TRow& AddString(const TString& value, bool optional = false);
        TRow& AddUint64(ui64 value, bool optional = false);

    public:
        TVector<ICell::TPtr> Cells;
    };

    class TBatch {
    public:
        TBatch() = default;
        TBatch(std::initializer_list<TRow> rows);

        template <typename TIterator>
        TBatch(const TIterator& begin, const TIterator& end)
            : Rows{ begin, end }
        {
        }

        TBatch& AddRow(TRow row);

    public:
        TVector<TRow> Rows;
    };

public:
    TBaseFixture();

public:
    void SetUp(NUnitTest::TTestContext& ctx) override;
    void TearDown(NUnitTest::TTestContext& ctx) override;

public:
    void CheckMessageBatch(TRope serializedBatch, const TBatch& expectedBatch) const;

    static TMessageStreamRecord GetRecord(ui64 offset, const TString& data);

public:
    NKikimr::NMiniKQL::TMemoryUsageHolder MemoryInfo;
    std::unique_ptr<NKikimr::NMiniKQL::THolderFactory> HolderFactory;

protected:
    TFormatHandlerTestRuntime Runtime;

private:
    std::unique_ptr<NActors::TMailbox> Mailbox;
    std::unique_ptr<NActors::TExecutorThread> ExecutorThread;
    std::unique_ptr<NActors::TActorContext> ActorCtx;
    NActors::TActivationContext* PrevActorCtx = nullptr;
};

void WaitFor(TDuration timeout, const TString& description, std::function<bool()> predicate);

NActors::IActor* CreatePurecalcCompileServiceMock(NActors::TActorId owner, const TDuration& responseDelay = {});

void CheckSuccess(const TStatus& status);
void CheckError(const TStatus& status, TStatusCode expectedStatusCode, const TString& expectedMessage);

template <typename TValue>
TValue CheckSuccess(TValueStatus<TValue> valueStatus) {
    UNIT_ASSERT_C(valueStatus.IsSuccess(), "Value status is not success, " << valueStatus.GetErrorMessage());
    return valueStatus.DetachResult();
}

}   // namespace NFq::NRowDispatcher::NTests
