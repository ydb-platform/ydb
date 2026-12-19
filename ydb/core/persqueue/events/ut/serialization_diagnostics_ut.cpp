#include <ydb/core/base/tablet_pipe.h>
#include <ydb/core/persqueue/events/global.h>

#include <library/cpp/testing/gtest/gtest.h>

namespace NKikimr {
namespace {

TEST(PersQueueDiagnostics, SummarizesOversizedWritesWithoutContents) {
    TEvPersQueue::TEvRequest request;
    request.Record.SetSecurityToken("secret");
    auto* partition = request.Record.MutablePartitionRequest();
    partition->SetTopic("secret-topic");
    partition->SetPartition(42);
    auto* batch = partition->AddCmdWrite();
    batch->SetData("secret-batch");
    batch->SetIsBatch(true);
    batch->SetSourceId("secret-id");
    batch->SetEnableKafkaDeduplication(true);
    batch->SetLogicalMessageCount(7);
    batch->AddPartitionKeys()->SetKey("secret-key");
    auto* part = partition->AddCmdWrite();
    part->SetData("secret");
    part->SetPartNo(1);
    part->SetPartitionKey("key");

    // Reuse a single chunk to exercise the size gate without allocating 140 MiB.
    TRope rope;
    const TRope chunk(TString(1 << 20, 'x'));
    while (rope.GetSize() <= NActors::EventMaxByteSize) {
        rope.Insert(rope.End(), TRope(chunk));
    }
    auto buffer = MakeIntrusive<TEventSerializedData>(std::move(rope), TEventSerializationInfo{});
    TEvTabletPipe::TEvPush push(123, request.Type(), TActorId(), buffer, 0, {}, true, &request);
    const auto details = push.GetSerializationDiagnostics();
    EXPECT_TRUE(details.Contains("tabletId=123"));
    EXPECT_TRUE(details.Contains("partition=42 CmdWrite=2"));
    EXPECT_TRUE(details.Contains("dataBytes=18 maxDataBytes=12 batches=1 batchBytes=12"));
    EXPECT_TRUE(details.Contains("logicalMessages=8 multipartWrites=1 partitionKeyBytes=13"));
    EXPECT_TRUE(details.Contains("sourceIdBytes=9 kafkaDedupWrites=1 maxBatchBytes=12"));
    EXPECT_FALSE(details.Contains("secret"));

    TEvTabletPipe::TEvPush serialized(123, request.Type(), TActorId(), buffer, 0, {}, true);
    EXPECT_FALSE(serialized.GetSerializationDiagnostics().Contains("CmdWrite"));
}

TEST(PersQueueDiagnostics, SmallRequestsAndNonWrites) {
    TEvPersQueue::TEvRequest request;
    request.Record.MutablePartitionRequest()->MutableCmdRead();
    EXPECT_TRUE(request.GetSerializationDiagnostics().Contains("CmdRead=1"));
    EXPECT_FALSE(request.GetSerializationDiagnostics().Contains("dataBytes"));
    auto buffer = MakeIntrusive<TEventSerializedData>(TString("abc"), TEventSerializationInfo{});
    TEvTabletPipe::TEvPush push(123, request.Type(), TActorId(), buffer, 0, {}, false, &request);
    EXPECT_TRUE(push.GetSerializationDiagnostics().Contains("innerBytes=3"));
    EXPECT_FALSE(push.GetSerializationDiagnostics().Contains("CmdRead"));
}

} // namespace
} // namespace NKikimr
