#include "yt_codec_io.h"
#include "yt_codec_io_ut_helpers.h"

#include <yt/cpp/mapreduce/interface/raw_io_interface/io.h>

#include <yt/yql/providers/yt/lib/yt_rpc_helpers/yt_rpc_writer_test_support.h>
#include <yt/yt/client/api/rpc_proxy/row_stream.h>
#include <yt/yt/core/misc/error.h>

#include <yql/essentials/minikql/mkql_string_util.h>

#include <library/cpp/testing/unittest/registar.h>

#include <utility>

using namespace NYql;
using namespace NKikimr;
using namespace NKikimr::NMiniKQL;

namespace {

using NCodecTesting::TEncodingError;
using NCodecTesting::TFailingRow;
using NCodecTesting::TFullBlockSkiffRowFixture;

class TSkiffRpcTestStream: public NYT::NConcurrency::IAsyncZeroCopyOutputStream {
public:
    TVector<NYT::TSharedRef> Blocks;
    size_t CloseCalls = 0;

    NYT::TFuture<void> Write(const NYT::TSharedRef& block) override {
        Blocks.push_back(block);
        return NYT::MakeFuture<void>(NYT::TError());
    }

    NYT::TFuture<void> Close() override {
        ++CloseCalls;
        return NYT::MakeFuture<void>(NYT::TError());
    }
};

NYT::TRawTableWriterPtr MakeSkiffRpcTestWriter(NYT::NConcurrency::IAsyncZeroCopyOutputStreamPtr stream) {
    return NDqs::NTesting::CreateRpcTableWriterWithStreamFactory([stream = std::move(stream)] {
        return stream;
    });
}

} // unnamed

Y_UNIT_TEST_SUITE(TMkqlSkiffRpcCodec) {
    void TestFinishPreservesRowEndingAtFullCodecBlock(TMkqlWriterImpl::ERawWriterMode mode) {
        TFullBlockSkiffRowFixture fixture;
        NUdf::TUnboxedValue* items = nullptr;
        const NUdf::TUnboxedValue row = fixture.HolderFactory.CreateDirectArrayHolder(1, items);
        items[0] = MakeString(fixture.Value);

        for (bool flat : {false, true}) {
            auto stream = NYT::New<TSkiffRpcTestStream>();
            TMkqlWriterImpl writer(MakeSkiffRpcTestWriter(stream), fixture.BlockSize, mode);
            writer.SetSpecs(fixture.Specs);
            if (flat) {
                writer.AddFlatRow(items);
            } else {
                writer.AddRow(row);
            }
            writer.Finish();

            UNIT_ASSERT_VALUES_EQUAL(stream->CloseCalls, 1);
            UNIT_ASSERT_VALUES_EQUAL(stream->Blocks.size(), 1);
            NYT::NApi::NRpcProxy::NProto::TRowsetDescriptor descriptor;
            const auto payload = NYT::NApi::NRpcProxy::DeserializeRowStreamBlockEnvelope(
                stream->Blocks.front(), &descriptor, nullptr);
            // The row contains a two-byte table index and a four-byte string length.
            UNIT_ASSERT_VALUES_EQUAL(payload.Size(), 32);
            const auto expected = TString("\0\0\x1a\0\0\0", 6) + fixture.Value;
            UNIT_ASSERT_VALUES_EQUAL(TStringBuf(payload.Begin(), payload.Size()), TStringBuf(expected));
        }
    }

    Y_UNIT_TEST(RpcFinishPreservesRowEndingAtFullCodecBlock) {
        TestFinishPreservesRowEndingAtFullCodecBlock(TMkqlWriterImpl::ERawWriterMode::RpcSkiff);
    }

    Y_UNIT_TEST(DefaultModeFinishPreservesRowEndingAtFullCodecBlock) {
        TestFinishPreservesRowEndingAtFullCodecBlock(TMkqlWriterImpl::ERawWriterMode::Default);
    }

    Y_UNIT_TEST(RpcFinishRethrowsPartialRowErrorWithoutClosing) {
        TFullBlockSkiffRowFixture fixture;
        auto stream = NYT::New<TSkiffRpcTestStream>();
        const auto rawWriter = MakeSkiffRpcTestWriter(stream);
        const auto emptyBufferMemoryUsage = rawWriter->GetBufferMemoryUsage();
        // With one-byte blocks even the next row's table index reaches raw before GetElement throws.
        TMkqlWriterImpl writer(rawWriter, /*blockSize*/ 1, TMkqlWriterImpl::ERawWriterMode::RpcSkiff);
        writer.SetSpecs(fixture.Specs);
        NUdf::TUnboxedValue* items = nullptr;
        const NUdf::TUnboxedValue row = fixture.HolderFactory.CreateDirectArrayHolder(1, items);
        items[0] = MakeString(fixture.Value);
        writer.AddRow(row);
        UNIT_ASSERT(rawWriter->GetBufferMemoryUsage() > emptyBufferMemoryUsage);

        const NUdf::TUnboxedValue failingRow = NUdf::TUnboxedValuePod(new TFailingRow());
        UNIT_ASSERT_EXCEPTION_CONTAINS(writer.AddRow(failingRow), TEncodingError, "row encoding");
        UNIT_ASSERT_VALUES_EQUAL(rawWriter->GetBufferMemoryUsage(), emptyBufferMemoryUsage);
        UNIT_ASSERT_EXCEPTION_CONTAINS(writer.Finish(), TEncodingError, "row encoding");
        UNIT_ASSERT(stream->Blocks.empty());
        UNIT_ASSERT_VALUES_EQUAL(stream->CloseCalls, 0);
    }

    Y_UNIT_TEST(RpcEmptyCodecWriterCloses) {
        TFullBlockSkiffRowFixture fixture;
        auto stream = NYT::New<TSkiffRpcTestStream>();
        TMkqlWriterImpl writer(MakeSkiffRpcTestWriter(stream), fixture.BlockSize, TMkqlWriterImpl::ERawWriterMode::RpcSkiff);
        writer.SetSpecs(fixture.Specs);
        writer.Finish();

        UNIT_ASSERT(stream->Blocks.empty());
        UNIT_ASSERT_VALUES_EQUAL(stream->CloseCalls, 1);
    }
}
