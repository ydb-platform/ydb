#include <ydb/library/yql/dq/actors/compute/dq_compute_actor.h>
#include <ydb/library/yql/dq/runtime/dq_async_output.h>
#include <ydb/library/yql/dq/runtime/dq_columns_resolve.h>
#include <ydb/library/yql/dq/runtime/dq_input_channel.h>
#include <ydb/library/yql/dq/runtime/dq_output_channel.h>
#include <ydb/library/yql/dq/runtime/dq_output_consumer.h>
#include <ydb/library/yql/dq/runtime/dq_transport.h>
#include <ydb/library/yql/dq/runtime/ut/ut_helper.h>

#include <yql/essentials/public/udf/udf_value.h>
#include <yql/essentials/public/udf/arrow/memory_pool.h>
#include <yql/essentials/minikql/computation/mkql_value_builder.h>
#include <yql/essentials/minikql/mkql_string_util.h>

#include <arrow/array/util.h>
#include <arrow/scalar.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/size_literals.h>
#include <arrow/buffer.h>
#include <arrow/type.h>

#include <cstring>

using namespace NActors;
using namespace NKikimr;
using namespace NKikimr::NMiniKQL;
using namespace NYql;
using namespace NYql::NDq;

template<>
void Out<NYql::NDq::EDqFillLevel>(IOutputStream& os, const NYql::NDq::EDqFillLevel l) {
    os << static_cast<ui32>(l);
}

namespace {

// #define DEBUG_LOGS

void Log(TStringBuf msg) {
#ifdef DEBUG_LOGS
    Cerr << msg << Endl;
#else
    Y_UNUSED(msg);
#endif
}

enum EChannelWidth {
    NARROW_CHANNEL,
    WIDE_CHANNEL,
};

struct TTestContext {
    TScopedAlloc Alloc;
    TTypeEnvironment TypeEnv;
    TMemoryUsageHolder MemInfo;
    THolderFactory HolderFactory;
    TDefaultValueBuilder Vb;
    NDqProto::EDataTransportVersion TransportVersion;
    bool IsWide;
    TDqDataSerializer Ds;
    TStructType* OutputType = nullptr;
    TMultiType* WideOutputType = nullptr;

    TTestContext(EChannelWidth width = NARROW_CHANNEL, NDqProto::EDataTransportVersion transportVersion = NDqProto::DATA_TRANSPORT_UV_PICKLE_1_0, bool bigRows = false)
        : Alloc(__LOCATION__)
        , TypeEnv(Alloc)
        , MemInfo("Mem")
        , HolderFactory(Alloc.Ref(), MemInfo)
        , Vb(HolderFactory)
        , TransportVersion(transportVersion)
        , IsWide(width == WIDE_CHANNEL)
        , Ds(TypeEnv, HolderFactory, TransportVersion, EValuePackerVersion::V0, DefaultDatumTestValidationMode)
    {
        //TMultiType::Create(ui32 elementsCount, TType *const *elements, const TTypeEnvironment &env)
        if (bigRows) {
            TStructMember members[3] = {
                {"x", TDataType::Create(NUdf::TDataType<i32>::Id, TypeEnv)},
                {"y", TDataType::Create(NUdf::TDataType<ui64>::Id, TypeEnv)},
                {"z", TDataType::Create(NUdf::TDataType<char*>::Id, TypeEnv)}
            };
            OutputType = TStructType::Create(3, members, TypeEnv);
        } else {
            TStructMember members[2] = {
                {"x", TDataType::Create(NUdf::TDataType<i32>::Id, TypeEnv)},
                {"y", TDataType::Create(NUdf::TDataType<ui64>::Id, TypeEnv)}
            };
            OutputType = TStructType::Create(2, members, TypeEnv);
        }

        TVector<TType*> components;
        for (ui32 i = 0; i < OutputType->GetMembersCount(); ++i) {
            components.push_back(OutputType->GetMemberType(i));
        }
        WideOutputType = TMultiType::Create(components.size(), components.data(), TypeEnv);
    }

    TUnboxedValueBatch CreateRow(ui32 value) {
        if (IsWide) {
            TUnboxedValueBatch result(WideOutputType);
            result.PushRow([&](ui32 idx) {
                if (idx == 0) {
                    return NUdf::TUnboxedValuePod(value);
                } else if (idx == 1) {
                    return NUdf::TUnboxedValuePod((ui64)(value * value));
                }
                return NMiniKQL::MakeString("***");
            });
            return result;
        }
        NUdf::TUnboxedValue* items;
        auto row = Vb.NewArray(OutputType->GetMembersCount(), items);
        items[0] = NUdf::TUnboxedValuePod(value);
        items[1] = NUdf::TUnboxedValuePod((ui64) (value * value));
        if (OutputType->GetMembersCount() == 3) {
            items[2] = NMiniKQL::MakeString("***");
        }
        TUnboxedValueBatch result(OutputType);
        result.emplace_back(std::move(row));
        return result;
    }

    TUnboxedValueBatch CreateVariantRow(ui32 value, ui32 varIndex) {
        UNIT_ASSERT(!IsWide);
        NUdf::TUnboxedValue* items;
        auto row = Vb.NewArray(OutputType->GetMembersCount(), items);
        items[0] = NUdf::TUnboxedValuePod(value);
        items[1] = NUdf::TUnboxedValuePod((ui64) (value * value));
        if (OutputType->GetMembersCount() == 3) {
            items[2] = NMiniKQL::MakeString("***");
        }
        UNIT_ASSERT(row.TryMakeVariant(varIndex));
        TUnboxedValueBatch result(OutputType);
        result.emplace_back(std::move(row));
        return result;
    }

    TUnboxedValueBatch CreateBigRow(ui32 value, ui32 size) {
        if (IsWide) {
            TUnboxedValueBatch result(WideOutputType);
            result.PushRow([&](ui32 idx) {
                if (idx == 0) {
                    return NUdf::TUnboxedValuePod(value);
                } else if (idx == 1) {
                    return NUdf::TUnboxedValuePod((ui64)(value * value));
                }
                return NMiniKQL::MakeString(std::string(size, '*'));
            });
            return result;
        }
        NUdf::TUnboxedValue* items;
        auto row = Vb.NewArray(OutputType->GetMembersCount(), items);
        items[0] = NUdf::TUnboxedValuePod(value);
        items[1] = NUdf::TUnboxedValuePod((ui64) (value * value));
        if (OutputType->GetMembersCount() == 3) {
            items[2] = NMiniKQL::MakeString(std::string(size, '*'));
        }
        TUnboxedValueBatch result(OutputType);
        result.emplace_back(std::move(row));
        return result;
    }

    TUnboxedValueBatch CreateBigVariantRow(ui32 value, ui32 size, ui32 varIndex) {
        UNIT_ASSERT(!IsWide);
        NUdf::TUnboxedValue* items;
        auto row = Vb.NewArray(OutputType->GetMembersCount(), items);
        items[0] = NUdf::TUnboxedValuePod(value);
        items[1] = NUdf::TUnboxedValuePod((ui64) (value * value));
        if (OutputType->GetMembersCount() == 3) {
            items[2] = NMiniKQL::MakeString(std::string(size, '*'));
        }
        UNIT_ASSERT(row.TryMakeVariant(varIndex));
        TUnboxedValueBatch result(OutputType);
        result.emplace_back(std::move(row));
        return result;
    }

    TType* GetOutputType() const {
        if (IsWide) {
            return WideOutputType;
        }
        return OutputType;
    }

    ui32 Width() const {
        if (IsWide) {
            return WideOutputType->GetElementsCount();
        }
        return 1u;
    }
};

void ValidateBatch(const TTestContext& ctx, const TUnboxedValueBatch& batch, ui32 startIndex, size_t expectedBatchSize) {
    UNIT_ASSERT_VALUES_EQUAL(expectedBatchSize, batch.RowCount());
    ui32 i = 0;
    if (ctx.IsWide) {
        batch.ForEachRowWide([&](const NUdf::TUnboxedValue* values, ui32 width) {
            ui32 j = i + startIndex;
            UNIT_ASSERT_VALUES_EQUAL(width, ctx.Width());
            UNIT_ASSERT_VALUES_EQUAL(j, values[0].Get<i32>());
            UNIT_ASSERT_VALUES_EQUAL(j * j, values[1].Get<ui64>());
            ++i;
        });
    } else {
        batch.ForEachRow([&](const NUdf::TUnboxedValue& value) {
            ui32 j = i + startIndex;
            UNIT_ASSERT_VALUES_EQUAL(j, value.GetElement(0).Get<i32>());
            UNIT_ASSERT_VALUES_EQUAL(j * j, value.GetElement(1).Get<ui64>());
            ++i;
        });
    }
    UNIT_ASSERT_VALUES_EQUAL(expectedBatchSize, i);
}

void PushRow(const TTestContext& ctx, TUnboxedValueBatch&& row, const IDqOutputChannel::TPtr& ch) {
    auto* values = row.Head();
    if (ctx.IsWide) {
        ch->WidePush(values, *row.Width());
    } else {
        ch->Push(std::move(*values));
    }
}

void ConsumeRow(const TTestContext& ctx, TUnboxedValueBatch&& row, const IDqOutputConsumer::TPtr& consumer) {
    auto* values = row.Head();
    if (ctx.IsWide) {
        consumer->WideConsume(values, *row.Width());
    } else {
        consumer->Consume(std::move(*values));
    }
}

void TestSingleRead(TTestContext& ctx) {
    auto quota = std::make_shared<TGuaranteeQuotaManager>(1_MB, 1_MB);
    TDqChannelSettings settings = {
        .RowType = ctx.GetOutputType(),
        .HolderFactory = &ctx.HolderFactory,
        .ChannelId = 1,
        .DstStageId = 1000,
        .Level = TCollectStatsLevel::Profile,
        .TransportVersion = ctx.TransportVersion,
        .MaxStoredBytes = 1000,
        .ChannelQuotaManager = quota,
        .EnableArrowQuotedAllocator = true,
        .MaxChunkBytes = 200
    };

    auto ch = CreateDqOutputChannel(settings, Log);

    for (i32 i = 0; i < 10; ++i) {
        auto row = ctx.CreateRow(i);
        UNIT_ASSERT_VALUES_EQUAL(NoLimit, ch->UpdateFillLevel());
        PushRow(ctx, std::move(row), ch);
    }

    UNIT_ASSERT_VALUES_EQUAL(10, ch->GetPushStats().Chunks);
    UNIT_ASSERT_VALUES_EQUAL(10, ch->GetPushStats().Rows);
    UNIT_ASSERT_VALUES_EQUAL(0, ch->GetPopStats().Chunks);
    UNIT_ASSERT_VALUES_EQUAL(0, ch->GetPopStats().Rows);
    // Regular rows still reserve their full packed size with the quoted Arrow allocator.
    UNIT_ASSERT_VALUES_EQUAL(quota->GetCurrentQuota(), ch->GetPopStats().MaxMemoryUsage);

    TDqSerializedBatch data;
    UNIT_ASSERT(ch->Pop(data));
    UNIT_ASSERT_VALUES_EQUAL(quota->GetCurrentQuota(), 0);

    UNIT_ASSERT_VALUES_EQUAL(10, data.RowCount());

    UNIT_ASSERT_VALUES_EQUAL(10, ch->GetPushStats().Chunks);
    UNIT_ASSERT_VALUES_EQUAL(10, ch->GetPushStats().Rows);
    UNIT_ASSERT_VALUES_EQUAL(1, ch->GetPopStats().Chunks);
    UNIT_ASSERT_VALUES_EQUAL(10, ch->GetPopStats().Rows);

    TUnboxedValueBatch buffer(ctx.GetOutputType());
    ctx.Ds.Deserialize(std::move(data), ctx.GetOutputType(), buffer);

    ValidateBatch(ctx, buffer, 0, 10);
    data.Clear();
    UNIT_ASSERT(!ch->Pop(data));
}

void TestPartialRead(TTestContext& ctx) {
    TDqChannelSettings settings = {
        .RowType = ctx.GetOutputType(),
        .HolderFactory = &ctx.HolderFactory,
        .ChannelId = 1,
        .DstStageId = 1000,
        .Level = TCollectStatsLevel::Profile,
        .TransportVersion = ctx.TransportVersion,
        .MaxStoredBytes = 1000,
        .MaxChunkBytes = 17
    };

    auto ch = CreateDqOutputChannel(settings, Log);

    for (i32 i = 0; i < 9; ++i) {
        auto row = ctx.CreateRow(i);
        UNIT_ASSERT_VALUES_EQUAL(NoLimit, ch->UpdateFillLevel());
        PushRow(ctx, std::move(row), ch);
    }

    UNIT_ASSERT_VALUES_EQUAL(9, ch->GetPushStats().Chunks);
    UNIT_ASSERT_VALUES_EQUAL(9, ch->GetPushStats().Rows);
    UNIT_ASSERT_VALUES_EQUAL(0, ch->GetPopStats().Chunks);
    UNIT_ASSERT_VALUES_EQUAL(0, ch->GetPopStats().Rows);

    int req = 0;
    ui32 expected[] = {2, 2, 2, 2, 1};

    ui32 readChunks = 0;
    ui32 readRows = 0;
    while (readRows < 9) {
        TDqSerializedBatch data;
        UNIT_ASSERT(ch->Pop(data));
        const auto rowCount = data.RowCount();

        ui32 v = expected[req];
        ++req;

        UNIT_ASSERT_VALUES_EQUAL(v, rowCount);
        UNIT_ASSERT_VALUES_EQUAL(++readChunks, ch->GetPopStats().Chunks);
        UNIT_ASSERT_VALUES_EQUAL(9, ch->GetPushStats().Rows);
        UNIT_ASSERT_VALUES_EQUAL(readRows + rowCount, ch->GetPopStats().Rows);

        TUnboxedValueBatch buffer(ctx.GetOutputType());
        ctx.Ds.Deserialize(std::move(data), ctx.GetOutputType(), buffer);
        ValidateBatch(ctx, buffer, readRows, rowCount);
        readRows += rowCount;
    }

    TDqSerializedBatch data;
    UNIT_ASSERT(!ch->Pop(data));
}

void TestOverflow(TTestContext& ctx) {
    TDqChannelSettings settings = {
        .RowType = ctx.GetOutputType(),
        .HolderFactory = &ctx.HolderFactory,
        .ChannelId = 1,
        .DstStageId = 1000,
        .Level = TCollectStatsLevel::Profile,
        .TransportVersion = ctx.TransportVersion,
        .MaxStoredBytes = 30,
        .MaxChunkBytes = 10
    };

    auto ch = CreateDqOutputChannel(settings, Log);

    for (i32 i = 0; i < 8; ++i) {
        auto row = ctx.CreateRow(i);
        UNIT_ASSERT_VALUES_EQUAL(NoLimit, ch->UpdateFillLevel());
        PushRow(ctx, std::move(row), ch);
    }

    UNIT_ASSERT_VALUES_EQUAL(8, ch->GetPushStats().Rows);
    UNIT_ASSERT_VALUES_EQUAL(0, ch->GetPopStats().Rows);

    UNIT_ASSERT_VALUES_EQUAL(HardLimit, ch->UpdateFillLevel());
    auto row = ctx.CreateRow(100'500);
    PushRow(ctx, std::move(row), ch);
    UNIT_ASSERT_VALUES_EQUAL(HardLimit, ch->UpdateFillLevel());
}

void TestPopAll(TTestContext& ctx) {
    TDqChannelSettings settings = {
        .RowType = ctx.GetOutputType(),
        .HolderFactory = &ctx.HolderFactory,
        .ChannelId = 1,
        .DstStageId = 1000,
        .Level = TCollectStatsLevel::Profile,
        .TransportVersion = ctx.TransportVersion,
        .MaxStoredBytes = 1000,
        .MaxChunkBytes = 10
    };

    auto ch = CreateDqOutputChannel(settings, Log);

    for (i32 i = 0; i < 50; ++i) {
        auto row = ctx.CreateRow(i);
        UNIT_ASSERT_VALUES_EQUAL(NoLimit, ch->UpdateFillLevel());
        PushRow(ctx, std::move(row), ch);
    }

    UNIT_ASSERT_VALUES_EQUAL(50, ch->GetPushStats().Rows);
    UNIT_ASSERT_VALUES_EQUAL(0, ch->GetPopStats().Rows);

    TDqSerializedBatch data;
    TUnboxedValueBatch buffer(ctx.GetOutputType());

    UNIT_ASSERT(ch->PopAll(data));

    UNIT_ASSERT_VALUES_EQUAL(50, data.RowCount());

    ctx.Ds.Deserialize(std::move(data), ctx.GetOutputType(), buffer);
    ValidateBatch(ctx, buffer, 0, 50);
    data.Clear();
    UNIT_ASSERT(!ch->Pop(data));
}

void TestBigRow(TTestContext& ctx) {
    TDqChannelSettings settings = {
        .RowType = ctx.GetOutputType(),
        .HolderFactory = &ctx.HolderFactory,
        .ChannelId = 1,
        .DstStageId = 1000,
        .Level = TCollectStatsLevel::Profile,
        .TransportVersion = ctx.TransportVersion,
        .MaxStoredBytes = std::numeric_limits<ui32>::max(),
        .MaxChunkBytes = 2_MB
    };

    auto ch = CreateDqOutputChannel(settings, Log);

    {
        auto row = ctx.CreateRow(1);
        UNIT_ASSERT_VALUES_EQUAL(NoLimit, ch->UpdateFillLevel());
        PushRow(ctx, std::move(row), ch);
    }
    {
        for (ui32 i = 2; i < 10; ++i) {
            auto row = ctx.CreateBigRow(i, 10_MB);
            UNIT_ASSERT_VALUES_EQUAL(NoLimit, ch->UpdateFillLevel());
            PushRow(ctx, std::move(row), ch);
        }
    }

    UNIT_ASSERT_VALUES_EQUAL(9, ch->GetPushStats().Chunks);
    UNIT_ASSERT_VALUES_EQUAL(9, ch->GetPushStats().Rows);
    UNIT_ASSERT_VALUES_EQUAL(0, ch->GetPopStats().Chunks);
    UNIT_ASSERT_VALUES_EQUAL(0, ch->GetPopStats().Rows);

    {
        TDqSerializedBatch data;
        UNIT_ASSERT(ch->Pop(data));

        UNIT_ASSERT_VALUES_EQUAL(2, data.RowCount());
        UNIT_ASSERT_VALUES_EQUAL(1, ch->GetPopStats().Chunks);
        UNIT_ASSERT_VALUES_EQUAL(9, ch->GetPushStats().Rows);
        UNIT_ASSERT_VALUES_EQUAL(2, ch->GetPopStats().Rows);

        TUnboxedValueBatch buffer(ctx.GetOutputType());
        ctx.Ds.Deserialize(std::move(data), ctx.GetOutputType(), buffer);

        UNIT_ASSERT_VALUES_EQUAL(2, buffer.RowCount());
        ui32 i = 1;

        if (ctx.IsWide) {
            buffer.ForEachRowWide([&](const NUdf::TUnboxedValue* values, ui32 width) {
                UNIT_ASSERT_VALUES_EQUAL(width, ctx.Width());
                UNIT_ASSERT_VALUES_EQUAL(i, values[0].Get<i32>());
                UNIT_ASSERT_VALUES_EQUAL(i * i, values[1].Get<ui64>());
                ++i;
            });
        } else {
            buffer.ForEachRow([&](const NUdf::TUnboxedValue& value) {
                UNIT_ASSERT_VALUES_EQUAL(i, value.GetElement(0).Get<i32>());
                UNIT_ASSERT_VALUES_EQUAL(i * i, value.GetElement(1).Get<ui64>());
                ++i;
            });
        }
        UNIT_ASSERT_VALUES_EQUAL(3, i);
    }

    for (ui32 i = 3; i < 10; ++i) {
        TDqSerializedBatch data;
        UNIT_ASSERT(ch->Pop(data));

        UNIT_ASSERT_VALUES_EQUAL(1, data.RowCount());
        UNIT_ASSERT_VALUES_EQUAL(i - 1, ch->GetPopStats().Chunks);
        UNIT_ASSERT_VALUES_EQUAL(9, ch->GetPushStats().Rows);
        UNIT_ASSERT_VALUES_EQUAL(i, ch->GetPopStats().Rows);

        TUnboxedValueBatch buffer(ctx.GetOutputType());
        ctx.Ds.Deserialize(std::move(data), ctx.GetOutputType(), buffer);

        UNIT_ASSERT_VALUES_EQUAL(1, buffer.RowCount());

        auto head = buffer.Head();
        if (ctx.IsWide) {
            UNIT_ASSERT_VALUES_EQUAL(i, head[0].Get<i32>());
            UNIT_ASSERT_VALUES_EQUAL(i * i, head[1].Get<ui64>());
        } else {
            UNIT_ASSERT_VALUES_EQUAL(i, head->GetElement(0).Get<i32>());
            UNIT_ASSERT_VALUES_EQUAL(i * i, head->GetElement(1).Get<ui64>());
        }
    }

    TDqSerializedBatch data;
    UNIT_ASSERT(!ch->Pop(data));
}

void TestSpillWithMockStorage(TTestContext& ctx) {
    TDqChannelSettings settings = {
        .RowType = ctx.GetOutputType(),
        .HolderFactory = &ctx.HolderFactory,
        .ChannelId = 1,
        .DstStageId = 1000,
        .Level = TCollectStatsLevel::Profile,
        .TransportVersion = ctx.TransportVersion,
        .MaxStoredBytes = 100,
        .MaxChunkBytes = 20,
        .ChannelStorage = MakeIntrusive<TMockChannelStorage>(100'500ul)
    };

    auto ch = CreateDqOutputChannel(settings, Log);

    for (i32 i = 0; i < 35; ++i) {
        auto row = ctx.CreateRow(i);
        UNIT_ASSERT_VALUES_UNEQUAL(HardLimit, ch->UpdateFillLevel());
        PushRow(ctx, std::move(row), ch);
    }

    UNIT_ASSERT_VALUES_EQUAL(35, ch->GetValuesCount());

    UNIT_ASSERT_VALUES_EQUAL(35, ch->GetPushStats().Rows);
    UNIT_ASSERT_VALUES_EQUAL(0, ch->GetPopStats().Rows);
    UNIT_ASSERT_VALUES_EQUAL(18, ch->GetPopStats().SpilledRows);
    UNIT_ASSERT_VALUES_EQUAL(5, ch->GetPopStats().SpilledBlobs);
    UNIT_ASSERT(ch->GetPopStats().SpilledBytes > 5 * 8);

    ui32 loadedRows = 0;

    TDqSerializedBatch data;
    while (ch->Pop(data)) {
        const auto rowCount = data.RowCount();
        TUnboxedValueBatch buffer(ctx.GetOutputType());
        ctx.Ds.Deserialize(std::move(data), ctx.GetOutputType(), buffer);
        ValidateBatch(ctx, buffer, loadedRows, rowCount);
        loadedRows += rowCount;
    }
    UNIT_ASSERT_VALUES_EQUAL(35, loadedRows);
    UNIT_ASSERT_VALUES_EQUAL(0, ch->GetValuesCount());

    // in memory only
    {
        loadedRows = 0;

        for (i32 i = 100; i < 105; ++i) {
            auto row = ctx.CreateRow(i);
            UNIT_ASSERT_VALUES_EQUAL(NoLimit, ch->UpdateFillLevel());
            PushRow(ctx, std::move(row), ch);
        }

        UNIT_ASSERT_VALUES_EQUAL(5, ch->GetValuesCount());

        TDqSerializedBatch data;
        while (ch->Pop(data)) {
            const auto rowCount = data.RowCount();
            TUnboxedValueBatch buffer(ctx.GetOutputType());
            ctx.Ds.Deserialize(std::move(data), ctx.GetOutputType(), buffer);
            ValidateBatch(ctx, buffer, loadedRows + 100, rowCount);
            loadedRows += rowCount;
        }
        UNIT_ASSERT_VALUES_EQUAL(5, loadedRows);
        UNIT_ASSERT_VALUES_EQUAL(0, ch->GetValuesCount());
    }
}

void TestOverflowWithMockStorage(TTestContext& ctx) {
    TDqChannelSettings settings = {
        .RowType = ctx.GetOutputType(),
        .HolderFactory = &ctx.HolderFactory,
        .ChannelId = 1,
        .DstStageId = 1000,
        .Level = TCollectStatsLevel::Profile,
        .TransportVersion = ctx.TransportVersion,
        .MaxStoredBytes = 500,
        .MaxChunkBytes = 10,
        .ChannelStorage = MakeIntrusive<TMockChannelStorage>(500ul)
    };

    auto ch = CreateDqOutputChannel(settings, Log);

    for (i32 i = 0; i < 42; ++i) {
        auto row = ctx.CreateRow(i);
        UNIT_ASSERT_VALUES_EQUAL(NoLimit, ch->UpdateFillLevel());
        PushRow(ctx, std::move(row), ch);
    }

    UNIT_ASSERT_VALUES_EQUAL(42, ch->GetPushStats().Rows);
    UNIT_ASSERT_VALUES_EQUAL(0, ch->GetPopStats().Rows);

    // UNIT_ASSERT(ch->IsFull()); it can be false-negative with storage enabled
    try {
        PushRow(ctx, ctx.CreateBigRow(0, 100'500), ch);
        UNIT_FAIL("");
    } catch (yexception &e) {
        UNIT_ASSERT(TString(e.what()).Contains("Space limit exceeded"));
    }
}

void TestChunkSizeLimit(TTestContext& ctx) {
    TDqChannelSettings settings = {
        .RowType = ctx.GetOutputType(),
        .HolderFactory = &ctx.HolderFactory,
        .ChannelId = 1,
        .DstStageId = 1000,
        .Level = TCollectStatsLevel::Profile,
        .TransportVersion = ctx.TransportVersion,
        .MaxStoredBytes = 500,
        .MaxChunkBytes = 100,
        .ChunkSizeLimit = 100000
    };

    auto ch = CreateDqOutputChannel(settings, Log);

    for (i32 i = 0; i < 10; ++i) {
        auto row = ctx.CreateRow(i);
        UNIT_ASSERT_VALUES_EQUAL(NoLimit, ch->UpdateFillLevel());
        PushRow(ctx, std::move(row), ch);
    }

    UNIT_ASSERT_VALUES_EQUAL(10, ch->GetPushStats().Rows);
    UNIT_ASSERT_VALUES_EQUAL(0, ch->GetPopStats().Rows);

    try {
        PushRow(ctx, ctx.CreateBigRow(0, 100'500), ch);
        UNIT_FAIL("");
    } catch (const TDqOutputChannelChunkSizeLimitExceeded& e) {
        UNIT_ASSERT(TString(e.what()).Contains("Row data size is too big"));
    }
}


} // anonymous namespace

Y_UNIT_TEST_SUITE(DqAsyncOutputBufferTests) {
    Y_UNIT_TEST(RowAndByteLimitsPreserveBarrierOrder) {
        TTestContext ctx;
        auto buffer = CreateDqAsyncOutputBuffer(0, "test", ctx.GetOutputType(), 1_MB, TCollectStatsLevel::Profile);
        for (ui32 i = 1; i <= 3; ++i) {
            buffer->Push(std::move(*ctx.CreateRow(i).Head()));
        }
        NDqProto::TWatermark watermark;
        watermark.SetTimestampUs(42);
        buffer->Push(std::move(watermark));
        NDqProto::TCheckpoint checkpoint;
        checkpoint.SetId(7);
        buffer->Push(std::move(checkpoint));
        buffer->Push(std::move(*ctx.CreateRow(4).Head()));
        buffer->Push(std::move(*ctx.CreateRow(5).Head()));
        buffer->Finish();

        TUnboxedValueBatch batch(ctx.GetOutputType());
        UNIT_ASSERT_VALUES_EQUAL(buffer->Pop(batch, 1_MB, 0), 0);
        UNIT_ASSERT(batch.empty());
        UNIT_ASSERT(!buffer->Pop(watermark));
        UNIT_ASSERT(!buffer->Pop(checkpoint));
        UNIT_ASSERT(buffer->Pop(batch, 1_MB, 1) > 0);
        ValidateBatch(ctx, batch, 1, 1);
        UNIT_ASSERT(!buffer->Pop(watermark));
        UNIT_ASSERT(!buffer->Pop(checkpoint));
        UNIT_ASSERT(buffer->Pop(batch, 1, 10) > 0);
        ValidateBatch(ctx, batch, 2, 1);
        UNIT_ASSERT(buffer->Pop(batch, 1_MB, 10) > 0);
        ValidateBatch(ctx, batch, 3, 1);
        UNIT_ASSERT_VALUES_EQUAL(buffer->Pop(batch, 1_MB, 0), 0);
        UNIT_ASSERT(batch.empty());
        UNIT_ASSERT(buffer->Pop(watermark));
        UNIT_ASSERT_VALUES_EQUAL(watermark.GetTimestampUs(), 42);
        UNIT_ASSERT_VALUES_EQUAL(buffer->Pop(batch, 1_MB, 0), 0);
        UNIT_ASSERT(buffer->Pop(checkpoint));
        UNIT_ASSERT_VALUES_EQUAL(checkpoint.GetId(), 7);
        UNIT_ASSERT_VALUES_EQUAL(buffer->Pop(batch, 1_MB, 0), 0);
        UNIT_ASSERT(buffer->Pop(batch, 1_MB) > 0);
        ValidateBatch(ctx, batch, 4, 2);
        UNIT_ASSERT(buffer->IsFinished());
    }
}

Y_UNIT_TEST_SUITE(DqOutputChannelTests) {

Y_UNIT_TEST(SingleRead) {
    TTestContext ctx;
    TestSingleRead(ctx);
}

Y_UNIT_TEST(PartialRead) {
    TTestContext ctx;
    TestPartialRead(ctx);
}

Y_UNIT_TEST(Overflow) {
    TTestContext ctx;
    TestOverflow(ctx);
}

Y_UNIT_TEST(PopAll) {
    TTestContext ctx;
    TestPopAll(ctx);
}

Y_UNIT_TEST(BigRow) {
    TTestContext ctx(NARROW_CHANNEL, NDqProto::DATA_TRANSPORT_UV_PICKLE_1_0, true);
    TestBigRow(ctx);
}

Y_UNIT_TEST(ChunkSizeLimit) {
    TTestContext ctx(NARROW_CHANNEL, NDqProto::DATA_TRANSPORT_UV_PICKLE_1_0, true);
    TestChunkSizeLimit(ctx);
}

}

Y_UNIT_TEST_SUITE(DqOutputWideChannelTests) {

void TestBlockChannelQuota(bool quotedArrow, EChannelWidth width = WIDE_CHANNEL) {
    TTestContext ctx(width, NDqProto::DATA_TRANSPORT_OOB_PICKLE_1_0);
    TType* types[] = {
        TBlockType::Create(TDataType::Create(NUdf::TDataType<i32>::Id, ctx.TypeEnv), TBlockType::EShape::Many, ctx.TypeEnv),
        TBlockType::Create(TDataType::Create(NUdf::TDataType<ui64>::Id, ctx.TypeEnv), TBlockType::EShape::Scalar, ctx.TypeEnv)
    };
    TStructMember members[] = {{"_yql_block_length", types[1]}, {"x", types[0]}};
    TType* rowType;
    if (ctx.IsWide) {
        rowType = TMultiType::Create(2, types, ctx.TypeEnv);
    } else {
        rowType = TStructType::Create(2, members, ctx.TypeEnv);
    }
    const ui64 limit = quotedArrow ? 2 * BlockMetadataSize : 1_MB;
    auto quota = std::make_shared<TGuaranteeQuotaManager>(limit, limit);
    TDqChannelSettings settings = {
        .RowType = rowType,
        .HolderFactory = &ctx.HolderFactory,
        .Level = TCollectStatsLevel::Profile,
        .TransportVersion = ctx.TransportVersion,
        .MaxStoredBytes = 1_KB,
        .ChannelQuotaManager = quota,
        .EnableArrowQuotedAllocator = quotedArrow,
        .MaxChunkBytes = 3_KB
    };
    auto output = CreateDqOutputChannel(settings);
    auto input = CreateDqInputChannel(settings, ctx.TypeEnv);

    // One block in the packer, then two blocks in one packed batch.
    constexpr ui64 rows = 512;
    auto array = arrow::MakeArrayFromScalar(arrow::Int32Scalar(1), rows);
    UNIT_ASSERT(array.ok());
    for (ui64 i = 1; i <= 2; ++i) {
        NUdf::TUnboxedValue values[] = {
            ctx.HolderFactory.CreateArrowBlock(arrow::Datum(*array)),
            ctx.HolderFactory.CreateArrowBlock(arrow::Datum(std::make_shared<arrow::UInt64Scalar>(rows)))
        };
        if (ctx.IsWide) {
            output->WidePush(values, 2);
        } else {
            NUdf::TUnboxedValue* items;
            NUdf::TUnboxedValue value = ctx.Vb.NewArray(2, items);
            items[0] = std::move(values[1]);
            items[1] = std::move(values[0]);
            output->Push(std::move(value));
        }
        UNIT_ASSERT_VALUES_EQUAL(output->UpdateFillLevel(), HardLimit);
        UNIT_ASSERT_VALUES_EQUAL(quota->GetCurrentQuota(), quotedArrow ? i * BlockMetadataSize : output->GetPopStats().MaxMemoryUsage);
    }

    TDqSerializedBatch data;
    UNIT_ASSERT(output->Pop(data));
    UNIT_ASSERT_VALUES_EQUAL(data.ChunkCount(), 2);
    UNIT_ASSERT_VALUES_EQUAL(data.RowCount(), 2 * rows);
    UNIT_ASSERT_VALUES_EQUAL(quota->GetCurrentQuota(), 0);
    const auto bytes = data.Size();
    const auto expected = quotedArrow ? 2 * BlockMetadataSize : bytes;
    UNIT_ASSERT_VALUES_EQUAL(output->GetPopStats().Bytes, bytes);
    auto pending = data;
    input->Push(std::move(data));
    UNIT_ASSERT_VALUES_EQUAL(quota->GetCurrentQuota(), expected);
    UNIT_ASSERT(input->GetFreeSpace() < 0);
    input->PauseByCheckpoint(); // deserialize while holding both blocks
    UNIT_ASSERT_VALUES_EQUAL(quota->GetCurrentQuota(), expected);
    UNIT_ASSERT_VALUES_EQUAL(input->GetStoredBytes(), bytes);

    TUnboxedValueBatch batch(settings.RowType);
    TMaybe<TInstant> watermark;
    UNIT_ASSERT(input->Pop(batch, watermark));
    UNIT_ASSERT_VALUES_EQUAL(batch.RowCount(), 2);
    UNIT_ASSERT_VALUES_EQUAL(input->GetPopStats().Bytes, bytes);
    UNIT_ASSERT_VALUES_EQUAL(input->GetPopStats().Rows, 2 * rows);
    UNIT_ASSERT_VALUES_EQUAL(quota->GetCurrentQuota(), 0);

    input->ResumeByCheckpoint();
    input->Push(std::move(pending));
    input->PauseByCheckpoint();
    input.Reset();
    UNIT_ASSERT_VALUES_EQUAL(quota->GetCurrentQuota(), 0);
}

Y_UNIT_TEST(BlockChannelQuota) {
    TestBlockChannelQuota(true);
}

Y_UNIT_TEST(BlockChannelQuotaDisabled) {
    TestBlockChannelQuota(false);
}

Y_UNIT_TEST(LegacyStructBlockChannelQuota) {
    TestBlockChannelQuota(true, NARROW_CHANNEL);
}

Y_UNIT_TEST(SingleRead) {
    TTestContext ctx(WIDE_CHANNEL);
    TestSingleRead(ctx);
}

Y_UNIT_TEST(PartialRead) {
    TTestContext ctx(WIDE_CHANNEL);
    TestPartialRead(ctx);
}

Y_UNIT_TEST(Overflow) {
    TTestContext ctx(WIDE_CHANNEL);
    TestOverflow(ctx);
}

Y_UNIT_TEST(PopAll) {
    TTestContext ctx(WIDE_CHANNEL);
    TestPopAll(ctx);
}

Y_UNIT_TEST(BigRow) {
    TTestContext ctx(WIDE_CHANNEL, NDqProto::DATA_TRANSPORT_UV_PICKLE_1_0, true);
    TestBigRow(ctx);
}

Y_UNIT_TEST(ChunkSizeLimit) {
    TTestContext ctx(WIDE_CHANNEL, NDqProto::DATA_TRANSPORT_UV_PICKLE_1_0, true);
    TestChunkSizeLimit(ctx);
}

}

Y_UNIT_TEST_SUITE(DqOutputChannelWithStorageTests) {

Y_UNIT_TEST(Spill) {
    TTestContext ctx;
    TestSpillWithMockStorage(ctx);
}

Y_UNIT_TEST(Overflow) {
    TTestContext ctx(NARROW_CHANNEL, NDqProto::DATA_TRANSPORT_UV_PICKLE_1_0, true);
    TestOverflowWithMockStorage(ctx);
}

}

Y_UNIT_TEST_SUITE(DqOutputWideChannelWithStorageTests) {

Y_UNIT_TEST(Spill) {
    TTestContext ctx(WIDE_CHANNEL);
    TestSpillWithMockStorage(ctx);
}

Y_UNIT_TEST(Overflow) {
    TTestContext ctx(WIDE_CHANNEL, NDqProto::DATA_TRANSPORT_UV_PICKLE_1_0, true);
    TestOverflowWithMockStorage(ctx);
}

}

void TestBackPressureInMemory(TTestContext& ctx, bool multi) {
    TDqChannelSettings settings = {
        .RowType = ctx.GetOutputType(),
        .HolderFactory = &ctx.HolderFactory,
        .DstStageId = 1000,
        .Level = TCollectStatsLevel::Profile,
        .TransportVersion = ctx.TransportVersion,
        .MaxStoredBytes = 100,
        .MaxChunkBytes = 100
    };

    TVector<IDqOutputChannel::TPtr> channels;
    constexpr ui32 CHANNEL_BITS = 3;
    constexpr ui32 CHANNEL_COUNT = 1 << CHANNEL_BITS;
    constexpr ui32 MSG_PER_CHANNEL = 4;

    for (ui32 i = 0; i < CHANNEL_COUNT; i++) {
        settings.ChannelId = i;
        auto channel = CreateDqOutputChannel(settings, Log);
        channels.emplace_back(channel);
    }

    TMaybe<ui8> minFillPercentage;
    minFillPercentage = 100;
    NDqProto::TTaskOutputHashPartition hashPartition;
    IDqOutputConsumer::TPtr consumer;

    if (multi) {
        TVector<IDqOutputConsumer::TPtr> consumers;
        {
            TVector<IDqOutput::TPtr> outputs;
            for (ui32 i = 0; i < CHANNEL_COUNT / 2; i++) {
                outputs.emplace_back(channels[i]);
            }
            TVector<TColumnInfo> keyColumns;
            keyColumns.emplace_back(GetColumnInfo(ctx.GetOutputType(), "x"));
            consumers.emplace_back(CreateOutputHashPartitionConsumer(std::move(outputs), std::move(keyColumns), ctx.GetOutputType(), ctx.HolderFactory, EValuePackerVersion::V0, minFillPercentage, hashPartition, nullptr));
        }
        {
            TVector<IDqOutput::TPtr> outputs;
            for (ui32 i = CHANNEL_COUNT / 2; i < CHANNEL_COUNT; i++) {
                outputs.emplace_back(channels[i]);
            }
            TVector<TColumnInfo> keyColumns;
            keyColumns.emplace_back(GetColumnInfo(ctx.GetOutputType(), "x"));
            consumers.emplace_back(CreateOutputHashPartitionConsumer(std::move(outputs), std::move(keyColumns), ctx.GetOutputType(), ctx.HolderFactory, EValuePackerVersion::V0, minFillPercentage, hashPartition, nullptr));
        }
        consumer = CreateOutputMultiConsumer(std::move(consumers));
    } else {
        TVector<IDqOutput::TPtr> outputs;
        for (auto c : channels) {
            outputs.emplace_back(c);
        }
        TVector<TColumnInfo> keyColumns;
        keyColumns.emplace_back(GetColumnInfo(ctx.GetOutputType(), "0")); // index !!!
        consumer = CreateOutputHashPartitionConsumer(std::move(outputs), std::move(keyColumns), ctx.GetOutputType(), ctx.HolderFactory, EValuePackerVersion::V0, minFillPercentage, hashPartition, nullptr);
    }


    UNIT_ASSERT_VALUES_EQUAL(NoLimit, consumer->GetFillLevel());

    for (ui32 i = 0; i < CHANNEL_COUNT * MSG_PER_CHANNEL; ++i) {
        auto row = multi ? ctx.CreateVariantRow(i, (i >> (CHANNEL_BITS - 1)) & 1) : ctx.CreateRow(i);
        ConsumeRow(ctx, std::move(row), consumer);
        UNIT_ASSERT_VALUES_EQUAL(NoLimit, consumer->GetFillLevel());
    }

    for (auto c : channels) {
        UNIT_ASSERT_VALUES_EQUAL(MSG_PER_CHANNEL, c->GetValuesCount());
        UNIT_ASSERT_VALUES_EQUAL(NoLimit, c->UpdateFillLevel());
    }

    ui32 channel0 = 0;

    {
        auto row = multi ? ctx.CreateBigVariantRow(0, 10000, 0) : ctx.CreateBigRow(0, 10000);
        ConsumeRow(ctx, std::move(row), consumer);

        UNIT_ASSERT_VALUES_EQUAL(HardLimit, consumer->GetFillLevel());

        for (ui32 i = 0; i < CHANNEL_COUNT; i ++) {
            if (channels[i]->GetValuesCount() == MSG_PER_CHANNEL + 1) {
                channel0 = i;
                break;
            }
        }

        UNIT_ASSERT_VALUES_EQUAL(HardLimit, channels[channel0]->UpdateFillLevel());
    }

    {
        TDqSerializedBatch data;
        UNIT_ASSERT(channels[channel0]->PopAll(data));

        UNIT_ASSERT_VALUES_EQUAL(NoLimit, consumer->GetFillLevel());
        UNIT_ASSERT_VALUES_EQUAL(NoLimit, channels[channel0]->UpdateFillLevel());
        UNIT_ASSERT_VALUES_EQUAL(0, channels[channel0]->GetValuesCount());
    }
}

void TestBackPressureWithSpilling(TTestContext& ctx, bool multi) {
    TDqChannelSettings settings = {
        .RowType = ctx.GetOutputType(),
        .HolderFactory = &ctx.HolderFactory,
        .DstStageId = 1000,
        .Level = TCollectStatsLevel::Profile,
        .TransportVersion = ctx.TransportVersion,
        .MaxStoredBytes = 100,
        .MaxChunkBytes = 100
    };

    TVector<IDqOutputChannel::TPtr> channels;
    constexpr ui32 CHANNEL_BITS = 3;
    constexpr ui32 CHANNEL_COUNT = 1 << CHANNEL_BITS;
    constexpr ui32 MSG_PER_CHANNEL = 4;

    for (ui32 i = 0; i < CHANNEL_COUNT; i++) {
        // separate Storage for each channel is required
        settings.ChannelId = i;
        settings.ChannelStorage = MakeIntrusive<TMockChannelStorage>(100000ul);
        auto channel = CreateDqOutputChannel(settings, Log);
        channels.emplace_back(channel);
    }

    TMaybe<ui8> minFillPercentage;
    minFillPercentage = 100;
    NDqProto::TTaskOutputHashPartition hashPartition;
    IDqOutputConsumer::TPtr consumer;

    if (multi) {
        TVector<IDqOutputConsumer::TPtr> consumers;
        {
            TVector<IDqOutput::TPtr> outputs;
            for (ui32 i = 0; i < CHANNEL_COUNT / 2; i++) {
                outputs.emplace_back(channels[i]);
            }
            TVector<TColumnInfo> keyColumns;
            keyColumns.emplace_back(GetColumnInfo(ctx.GetOutputType(), "x"));
            consumers.emplace_back(CreateOutputHashPartitionConsumer(std::move(outputs), std::move(keyColumns), ctx.GetOutputType(), ctx.HolderFactory, EValuePackerVersion::V0, minFillPercentage, hashPartition, nullptr));
        }
        {
            TVector<IDqOutput::TPtr> outputs;
            for (ui32 i = CHANNEL_COUNT / 2; i < CHANNEL_COUNT; i++) {
                outputs.emplace_back(channels[i]);
            }
            TVector<TColumnInfo> keyColumns;
            keyColumns.emplace_back(GetColumnInfo(ctx.GetOutputType(), "x"));
            consumers.emplace_back(CreateOutputHashPartitionConsumer(std::move(outputs), std::move(keyColumns), ctx.GetOutputType(), ctx.HolderFactory, EValuePackerVersion::V0, minFillPercentage, hashPartition, nullptr));
        }
        consumer = CreateOutputMultiConsumer(std::move(consumers));
    } else {
        TVector<IDqOutput::TPtr> outputs;
        for (auto c : channels) {
            outputs.emplace_back(c);
        }
        TVector<TColumnInfo> keyColumns;
        keyColumns.emplace_back(GetColumnInfo(ctx.GetOutputType(), "0")); // index !!!
        consumer = CreateOutputHashPartitionConsumer(std::move(outputs), std::move(keyColumns), ctx.GetOutputType(), ctx.HolderFactory, EValuePackerVersion::V0, minFillPercentage, hashPartition, nullptr);
    }

    UNIT_ASSERT_VALUES_EQUAL(NoLimit, consumer->GetFillLevel());

    for (ui32 i = 0; i < CHANNEL_COUNT * MSG_PER_CHANNEL; ++i) {
        auto row = multi ? ctx.CreateVariantRow(i, (i >> (CHANNEL_BITS - 1)) & 1) : ctx.CreateRow(i);
        ConsumeRow(ctx, std::move(row), consumer);
        UNIT_ASSERT_VALUES_EQUAL(NoLimit, consumer->GetFillLevel());
    }

    for (auto c : channels) {
        UNIT_ASSERT_VALUES_EQUAL(MSG_PER_CHANNEL, c->GetValuesCount());
        UNIT_ASSERT_VALUES_EQUAL(NoLimit, c->UpdateFillLevel());
    }

    ui32 channel0 = 0;

    {
        auto row = multi ? ctx.CreateBigVariantRow(0, 10000, 0) : ctx.CreateBigRow(0, 10000);
        ConsumeRow(ctx, std::move(row), consumer);

        for (auto i = 0; i < 4; i ++) {
            if (channels[i]->GetValuesCount() == 5) {
                channel0 = i;
                break;
            }
        }

        UNIT_ASSERT_VALUES_EQUAL(SoftLimit, channels[channel0]->UpdateFillLevel());

        for (ui32 i = 1; i < CHANNEL_COUNT; i ++) {
            UNIT_ASSERT_VALUES_EQUAL(NoLimit, consumer->GetFillLevel());
            auto row = multi ? ctx.CreateBigVariantRow(i, 10000, (i >> (CHANNEL_BITS - 1)) & 1) : ctx.CreateBigRow(i, 10000);
            ConsumeRow(ctx, std::move(row), consumer);
        }

        UNIT_ASSERT_VALUES_EQUAL(SoftLimit, consumer->GetFillLevel());
    }

    {
        TDqSerializedBatch data;
        UNIT_ASSERT(channels[channel0]->PopAll(data));

        UNIT_ASSERT_VALUES_EQUAL(NoLimit, consumer->GetFillLevel());
        UNIT_ASSERT_VALUES_EQUAL(NoLimit, channels[channel0]->UpdateFillLevel());
        UNIT_ASSERT_VALUES_EQUAL(0, channels[channel0]->GetValuesCount());
    }
}

void TestBackPressureInMemoryLoad(TTestContext& ctx) {
    TDqChannelSettings settings = {
        .RowType = ctx.GetOutputType(),
        .HolderFactory = &ctx.HolderFactory,
        .DstStageId = 1000,
        .Level = TCollectStatsLevel::Profile,
        .TransportVersion = ctx.TransportVersion,
        .MaxStoredBytes = 500,
        .MaxChunkBytes = 100
    };

    TVector<IDqOutputChannel::TPtr> channels;
    constexpr ui32 CHANNEL_BITS = 3;
    constexpr ui32 CHANNEL_COUNT = 1 << CHANNEL_BITS;
    // constexpr ui32 MSG_PER_CHANNEL = 4;

    for (ui32 i = 0; i < CHANNEL_COUNT; i++) {
        settings.ChannelId = i;
        auto channel = CreateDqOutputChannel(settings, Log);
        channels.emplace_back(channel);
    }

    TMaybe<ui8> minFillPercentage;
    minFillPercentage = 100;
    NDqProto::TTaskOutputHashPartition hashPartition;
    IDqOutputConsumer::TPtr consumer;

    TVector<IDqOutput::TPtr> outputs;
    for (auto c : channels) {
        outputs.emplace_back(c);
    }
    TVector<TColumnInfo> keyColumns;
    keyColumns.emplace_back(GetColumnInfo(ctx.GetOutputType(), "0")); // index !!!
    consumer = CreateOutputHashPartitionConsumer(std::move(outputs), std::move(keyColumns), ctx.GetOutputType(), ctx.HolderFactory, EValuePackerVersion::V0, minFillPercentage, hashPartition, nullptr);

    UNIT_ASSERT_VALUES_EQUAL(NoLimit, consumer->GetFillLevel());

    ui32 lastPopAll = 0;
    ui32 channelIndex = 0;
    ui32 blockCount = 0;
    ui32 emptyPops = 0;

    for (ui32 i = 0; i < 10000000; ++i) {
        auto row = ctx.CreateRow(i);
        ConsumeRow(ctx, std::move(row), consumer);
        if (consumer->GetFillLevel() != NoLimit) {
            blockCount++;
            if (i > lastPopAll + 1000) {
                for (ui32 c = 0; c < CHANNEL_COUNT; c++) {
                    TDqSerializedBatch data;
                    if(!channels[c]->PopAll(data)) {
                        emptyPops++;
                    }
                }
                lastPopAll = i;
                UNIT_ASSERT_VALUES_EQUAL(NoLimit, consumer->GetFillLevel());
            } else {
                while (true) {
                    channelIndex = ((channelIndex * 1103515245) + 12345) % CHANNEL_COUNT;
                    TDqSerializedBatch data;
                    if (channels[channelIndex]->Pop(data)) {
                        if (consumer->GetFillLevel() == NoLimit) {
                            break;
                        }
                    }
                }
            }
        }
    }
    Cerr << "Blocked " << blockCount << " time(s) emptyPops " << emptyPops << Endl;
}

void TestBackPressureWithSpillingLoad(TTestContext& ctx) {
    TDqChannelSettings settings = {
        .RowType = ctx.GetOutputType(),
        .HolderFactory = &ctx.HolderFactory,
        .DstStageId = 1000,
        .Level = TCollectStatsLevel::Profile,
        .TransportVersion = ctx.TransportVersion,
        .MaxStoredBytes = 100,
        .MaxChunkBytes = 100
    };

    TVector<IDqOutputChannel::TPtr> channels;
    constexpr ui32 CHANNEL_BITS = 3;
    constexpr ui32 CHANNEL_COUNT = 1 << CHANNEL_BITS;
    // constexpr ui32 MSG_PER_CHANNEL = 4;

    for (ui32 i = 0; i < CHANNEL_COUNT; i++) {
        // separate Storage for each channel is required
        settings.ChannelId = i;
        settings.ChannelStorage = MakeIntrusive<TMockChannelStorage>(100000ul);
        auto channel = CreateDqOutputChannel(settings, Log);
        channels.emplace_back(channel);
    }

    TMaybe<ui8> minFillPercentage;
    minFillPercentage = 100;
    NDqProto::TTaskOutputHashPartition hashPartition;
    IDqOutputConsumer::TPtr consumer;

    TVector<IDqOutput::TPtr> outputs;
    for (auto c : channels) {
        outputs.emplace_back(c);
    }
    TVector<TColumnInfo> keyColumns;
    keyColumns.emplace_back(GetColumnInfo(ctx.GetOutputType(), "0")); // index !!!
    consumer = CreateOutputHashPartitionConsumer(std::move(outputs), std::move(keyColumns), ctx.GetOutputType(), ctx.HolderFactory, EValuePackerVersion::V0, minFillPercentage, hashPartition, nullptr);

    UNIT_ASSERT_VALUES_EQUAL(NoLimit, consumer->GetFillLevel());

    ui32 lastPopAll = 0;
    ui32 channelIndex = 0;
    ui32 blockCount = 0;
    ui32 emptyPops = 0;

    for (ui32 i = 0; i < 100000; ++i) {
        auto row = ctx.CreateRow(i);
        ConsumeRow(ctx, std::move(row), consumer);
        if (consumer->GetFillLevel() != NoLimit) {
            blockCount++;
            if (i > lastPopAll + 1000) {
                for (ui32 c = 0; c < CHANNEL_COUNT; c++) {
                    TDqSerializedBatch data;
                    if(!channels[c]->PopAll(data)) {
                        emptyPops++;
                    }
                }
                lastPopAll = i;
                UNIT_ASSERT_VALUES_EQUAL(NoLimit, consumer->GetFillLevel());
            } else {
                while (true) {
                    channelIndex = ((channelIndex * 1103515245) + 12345) % CHANNEL_COUNT;
                    TDqSerializedBatch data;
                    if (channels[channelIndex]->Pop(data)) {
                        if (consumer->GetFillLevel() == NoLimit) {
                            break;
                        }
                    }
                }
            }
        }
    }
    UNIT_ASSERT(blockCount > 0);
    Cerr << "Blocked " << blockCount << " time(s) emptyPops " << emptyPops << Endl;
}

void TestFastBlockStringSlicing(EValuePackerVersion packerVersion) {
    TTestContext ctx;

    auto* i64Type = TDataType::Create(NUdf::TDataType<i64>::Id, ctx.TypeEnv);
    auto* stringType = TDataType::Create(NUdf::TDataType<char*>::Id, ctx.TypeEnv);
    TStructMember structMembers[] = {
        {"key", i64Type},
        {"value", stringType},
    };
    auto* structType = TStructType::Create(std::size(structMembers), structMembers, ctx.TypeEnv);

    TType* columnTypes[] = {
        TBlockType::Create(i64Type, TBlockType::EShape::Many, ctx.TypeEnv),
        TBlockType::Create(stringType, TBlockType::EShape::Many, ctx.TypeEnv),
        TBlockType::Create(structType, TBlockType::EShape::Many, ctx.TypeEnv),
        TBlockType::Create(TDataType::Create(NUdf::TDataType<ui64>::Id, ctx.TypeEnv), TBlockType::EShape::Scalar, ctx.TypeEnv),
    };
    auto* outputType = TMultiType::Create(std::size(columnTypes), columnTypes, ctx.TypeEnv);

    constexpr ui64 rowCount = 64;
    constexpr ui64 stringSize = 4096;
    auto* pool = NUdf::GetYqlMemoryPool();

    std::shared_ptr<arrow::Buffer> keyBuffer = ARROW_RESULT(arrow::AllocateBuffer(rowCount * sizeof(i64), pool));
    auto* keys = reinterpret_cast<i64*>(keyBuffer->mutable_data());
    for (ui64 i = 0; i < rowCount; ++i) {
        keys[i] = i;
    }
    auto keyArray = arrow::ArrayData::Make(arrow::int64(), rowCount, {nullptr, keyBuffer}, 0);

    std::shared_ptr<arrow::Buffer> offsetsBuffer = ARROW_RESULT(arrow::AllocateBuffer((rowCount + 1) * sizeof(i32), pool));
    auto* offsets = reinterpret_cast<i32*>(offsetsBuffer->mutable_data());
    for (ui64 i = 0; i <= rowCount; ++i) {
        offsets[i] = i * stringSize;
    }
    std::shared_ptr<arrow::Buffer> valuesBuffer = ARROW_RESULT(arrow::AllocateBuffer(rowCount * stringSize, pool));
    std::memset(valuesBuffer->mutable_data(), 'x', valuesBuffer->size());
    auto stringArray = arrow::ArrayData::Make(arrow::binary(), rowCount, {nullptr, offsetsBuffer, valuesBuffer}, 0);

    auto structArray = arrow::ArrayData::Make(
        arrow::struct_({arrow::field("key", arrow::int64()), arrow::field("value", arrow::binary())}),
        rowCount,
        {nullptr},
        {keyArray, stringArray},
        0);

    constexpr ui32 channelCount = 8;
    TVector<IDqOutputChannel::TPtr> channels;
    TVector<IDqOutput::TPtr> outputs;
    for (ui32 i = 0; i < channelCount; ++i) {
        TDqChannelSettings settings = {
            .RowType = outputType,
            .HolderFactory = &ctx.HolderFactory,
            .ChannelId = i,
            .Level = TCollectStatsLevel::Profile,
            .TransportVersion = NDqProto::DATA_TRANSPORT_OOB_PICKLE_1_0,
            .PackerVersion = packerVersion,
            .MaxStoredBytes = 4_MB,
            .MaxChunkBytes = 4_MB,
        };
        auto channel = CreateDqOutputChannel(settings, Log);
        channels.emplace_back(channel);
        outputs.emplace_back(channel);
    }

    TVector<TColumnInfo> keyColumns;
    keyColumns.emplace_back(GetColumnInfo(outputType, "0"));
    auto consumer = CreateOutputHashPartitionConsumer(
        std::move(outputs), std::move(keyColumns), outputType, ctx.HolderFactory,
        packerVersion, Nothing(), NDqProto::TTaskOutputHashPartition(), nullptr);

    TUnboxedValueVector values;
    values.emplace_back(ctx.HolderFactory.CreateArrowBlock(arrow::Datum(keyArray), NYql::DefaultDatumTestValidationMode));
    values.emplace_back(ctx.HolderFactory.CreateArrowBlock(arrow::Datum(stringArray), NYql::DefaultDatumTestValidationMode));
    values.emplace_back(ctx.HolderFactory.CreateArrowBlock(arrow::Datum(structArray), NYql::DefaultDatumTestValidationMode));
    values.emplace_back(ctx.HolderFactory.CreateArrowBlock(
        arrow::Datum(std::make_shared<arrow::UInt64Scalar>(rowCount)), NYql::DefaultDatumTestValidationMode));
    consumer->WideConsume(values.data(), values.size());

    TDqDataSerializer deserializer(
        ctx.TypeEnv, ctx.HolderFactory, NDqProto::DATA_TRANSPORT_OOB_PICKLE_1_0,
        packerVersion, DefaultDatumTestValidationMode);
    ui64 serializedBytes = 0;
    ui64 deserializedRows = 0;
    ui32 nonEmptyChannels = 0;
    for (const auto& channel : channels) {
        TDqSerializedBatch data;
        if (!channel->PopAll(data)) {
            continue;
        }
        ++nonEmptyChannels;
        serializedBytes += data.Payload.Size();

        TUnboxedValueBatch batch(outputType);
        deserializer.Deserialize(std::move(data), outputType, batch);
        batch.ForEachRowWide([&](const NUdf::TUnboxedValue* row, ui32 width) {
            UNIT_ASSERT_VALUES_EQUAL(width, std::size(columnTypes));
            deserializedRows += TArrowBlock::From(row[width - 1]).GetDatum().scalar_as<arrow::UInt64Scalar>().value;
        });
    }

    UNIT_ASSERT_GT(nonEmptyChannels, 1);
    UNIT_ASSERT_VALUES_EQUAL(deserializedRows, rowCount);
    const ui64 logicalStringBytes = 2 * rowCount * stringSize;
    UNIT_ASSERT_LT(serializedBytes, 2 * logicalStringBytes);
}

Y_UNIT_TEST_SUITE(HashShuffle) {

Y_UNIT_TEST(BlockStringSlicingV0Fallback) {
    TestFastBlockStringSlicing(EValuePackerVersion::V0);
}

Y_UNIT_TEST(FastBlockStringSlicingV1) {
    TestFastBlockStringSlicing(EValuePackerVersion::V1);
}

Y_UNIT_TEST(BackPressureInMemory) {
    TTestContext ctx(WIDE_CHANNEL, NDqProto::DATA_TRANSPORT_UV_PICKLE_1_0, true);
    TestBackPressureInMemory(ctx, false);
}

Y_UNIT_TEST(BackPressureInMemoryMulti) {
    TTestContext ctx(NARROW_CHANNEL, NDqProto::DATA_TRANSPORT_UV_PICKLE_1_0, true);
    TestBackPressureInMemory(ctx, true);
}

Y_UNIT_TEST(BackPressureInMemoryLoad) {
    TTestContext ctx(WIDE_CHANNEL, NDqProto::DATA_TRANSPORT_UV_PICKLE_1_0, true);
    TestBackPressureInMemoryLoad(ctx);
}

Y_UNIT_TEST(BackPressureWithSpilling) {
    TTestContext ctx(WIDE_CHANNEL, NDqProto::DATA_TRANSPORT_UV_PICKLE_1_0, true);
    TestBackPressureWithSpilling(ctx, false);
}

Y_UNIT_TEST(BackPressureWithSpillingMulti) {
    TTestContext ctx(NARROW_CHANNEL, NDqProto::DATA_TRANSPORT_UV_PICKLE_1_0, true);
    TestBackPressureWithSpilling(ctx, true);
}

Y_UNIT_TEST(BackPressureWithSpillingLoad) {
    TTestContext ctx(WIDE_CHANNEL, NDqProto::DATA_TRANSPORT_UV_PICKLE_1_0, true);
    TestBackPressureWithSpillingLoad(ctx);
}

}
