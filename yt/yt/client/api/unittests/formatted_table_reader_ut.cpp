#include <yt/yt/client/api/rpc_proxy/row_stream.h>
#include <yt/yt/client/api/rpc_proxy/table_reader.h>

#include <yt/yt/client/api/formatted_table_reader.h>

#include <yt/yt/core/concurrency/async_stream_pipe.h>

#include <yt/yt/core/misc/serialize.h>

#include <library/cpp/testing/gtest/gtest.h>

namespace NYT::NApi::NRpcProxy {
namespace {

using namespace NConcurrency;

////////////////////////////////////////////////////////////////////////////////

const auto ObservationDelay = TDuration::MilliSeconds(5);

TSharedRef MakeBlock(char value, std::optional<TDuration> remoteTotalTime = {})
{
    NProto::TRowsetDescriptor descriptor;
    descriptor.set_rowset_format(NProto::RF_FORMAT);
    NProto::TRowsetStatistics statistics;
    statistics.set_total_row_count(1);
    statistics.mutable_data_statistics();
    if (remoteTotalTime) {
        statistics.mutable_timing_statistics()->set_total_time(remoteTotalTime->MicroSeconds());
    }

    auto [block, payload] = SerializeRowStreamBlockEnvelope(/*payloadSize*/ 1, descriptor, &statistics);
    *payload.Begin() = value;
    return block;
}

class TFormattedTableReaderTest
    : public ::testing::Test
{
protected:
    const TAsyncStreamPipePtr Pipe_ = New<TAsyncStreamPipe>();
    const IFormattedTableReaderPtr Reader_ = CreateFormattedTableReader(
        Pipe_,
        NProfiling::TWallTimer(),
        /*isStreamWithStatistics*/ true);

    void ExpectIdle() const
    {
        auto before = Reader_->GetTimingStatistics();
        ASSERT_TRUE(before.DataReadTiming);
        Sleep(ObservationDelay);
        auto after = Reader_->GetTimingStatistics();
        ASSERT_TRUE(after.DataReadTiming);
        EXPECT_EQ(before.DataReadTiming->ReadTime, after.DataReadTiming->ReadTime);
        EXPECT_EQ(before.DataReadTiming->WaitTime, after.DataReadTiming->WaitTime);
        EXPECT_GT(after.DataReadTiming->IdleTime, before.DataReadTiming->IdleTime);
        EXPECT_EQ(after.TotalTime, after.DataReadTiming->GetTotalTime());
    }
};

TEST_F(TFormattedTableReaderTest, OpeningAndReadyBlock)
{
    NProfiling::TWallTimer totalTimer;
    Sleep(ObservationDelay);
    auto openingTime = totalTimer.GetElapsedTime();
    auto reader = CreateFormattedTableReader(Pipe_, totalTimer, /*isStreamWithStatistics*/ true);
    auto opened = reader->GetTimingStatistics();
    ASSERT_TRUE(opened.DataReadTiming);
    EXPECT_GE(opened.DataReadTiming->WaitTime, openingTime);
    EXPECT_EQ(opened.DataReadTiming->ReadTime, TDuration::Zero());
    EXPECT_FALSE(opened.Remote);

    // The pipe acknowledges the queued write synchronously in Read().
    // Sample the formatted reader while that call is still on the stack.
    auto write = Pipe_->Write(MakeBlock('a'));
    write.Subscribe(BIND([reader, opened] (const TError& /*error*/) {
        Sleep(ObservationDelay);
        auto reading = reader->GetTimingStatistics();
        ASSERT_TRUE(reading.DataReadTiming);
        EXPECT_GT(reading.DataReadTiming->ReadTime, opened.DataReadTiming->ReadTime);
        EXPECT_EQ(reading.DataReadTiming->WaitTime, opened.DataReadTiming->WaitTime);
    }));
    auto read = reader->Read();
    ASSERT_TRUE(write.IsSet());
    ASSERT_TRUE(read.IsSet());
    EXPECT_EQ(
        read.GetOrCrash()
            .ValueOrThrow()
            .ToStringBuf(),
        "a");
    auto ready = reader->GetTimingStatistics();
    ASSERT_TRUE(ready.DataReadTiming);
    EXPECT_EQ(ready.DataReadTiming->WaitTime, opened.DataReadTiming->WaitTime);
    EXPECT_GT(ready.DataReadTiming->ReadTime, TDuration::Zero());
    EXPECT_FALSE(ready.Remote);
}

TEST_F(TFormattedTableReaderTest, PendingBlock)
{
    auto read = Reader_->Read();
    ASSERT_FALSE(read.IsSet());
    auto before = Reader_->GetTimingStatistics();
    ASSERT_TRUE(before.DataReadTiming);
    Sleep(ObservationDelay);
    auto pending = Reader_->GetTimingStatistics();
    ASSERT_TRUE(pending.DataReadTiming);
    EXPECT_GT(pending.DataReadTiming->WaitTime, before.DataReadTiming->WaitTime);
    EXPECT_EQ(pending.DataReadTiming->ReadTime, before.DataReadTiming->ReadTime);
    EXPECT_EQ(pending.DataReadTiming->IdleTime, before.DataReadTiming->IdleTime);

    Pipe_->Write(MakeBlock('b')).GetOrCrash()
        .ThrowOnError();
    ASSERT_TRUE(read.IsSet());
    ExpectIdle();
    EXPECT_EQ(
        read.GetOrCrash()
            .ValueOrThrow()
            .ToStringBuf(),
        "b");
}

TEST_F(TFormattedTableReaderTest, RemoteSnapshot)
{
    auto remoteTime = TDuration::Seconds(7);
    auto nextRead = Reader_->Read().Apply(BIND([reader = Reader_] (const TSharedRef& /*block*/) {
        return reader->Read();
    }));
    Pipe_->Write(MakeBlock('a', remoteTime)).GetOrCrash()
        .ThrowOnError();
    auto first = Reader_->GetTimingStatistics();
    ASSERT_TRUE(first.Remote);
    EXPECT_EQ(first.Remote->TotalTime, remoteTime);

    ASSERT_FALSE(nextRead.IsSet());
    Pipe_->Write(MakeBlock('b')).GetOrCrash()
        .ThrowOnError();
    EXPECT_EQ(
        nextRead.GetOrCrash()
            .ValueOrThrow()
            .ToStringBuf(),
        "b");
    auto second = Reader_->GetTimingStatistics();
    ASSERT_TRUE(second.Remote);
    EXPECT_EQ(second.Remote->TotalTime, remoteTime);
}

TEST_F(TFormattedTableReaderTest, EndOfStream)
{
    auto read = Reader_->Read();
    ASSERT_FALSE(read.IsSet());
    Pipe_->Close().GetOrCrash()
        .ThrowOnError();
    EXPECT_FALSE(
        read.GetOrCrash()
            .ValueOrThrow());
    ExpectIdle();
}

TEST_F(TFormattedTableReaderTest, StreamError)
{
    auto read = Reader_->Read();
    ASSERT_FALSE(read.IsSet());
    Pipe_->Abort(TError("Input failed")).GetOrCrash()
        .ThrowOnError();
    EXPECT_EQ(read.GetOrCrash().GetMessage(), "Input failed");
    ExpectIdle();
}

TEST_F(TFormattedTableReaderTest, InvalidEnvelope)
{
    auto read = Reader_->Read();
    ASSERT_FALSE(read.IsSet());
    Pipe_->Write(PackRefs(std::vector<TSharedRef>{})).GetOrCrash()
        .ThrowOnError();
    EXPECT_FALSE(read.GetOrCrash().IsOK());
    ExpectIdle();
}

TEST_F(TFormattedTableReaderTest, CanceledRead)
{
    auto read = Reader_->Read();
    ASSERT_FALSE(read.IsSet());
    EXPECT_TRUE(read.Cancel(TError("Cancel read")));
    ASSERT_TRUE(read.IsSet());
    EXPECT_EQ(read.GetOrCrash().GetCode(), NYT::EErrorCode::Canceled);
    ExpectIdle();
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NApi::NRpcProxy
