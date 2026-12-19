#include "ddisk_actor_test_helpers.h"

// Contract tests for sender-supplied 4 KiB checksums on direct DDisk and persistent-buffer writes,
// and for pure-checksum propagation on direct DDisk reads (see RFC 006).
//
// Payload checksums are required whenever EnableChecksums is true. Recomputing them on write
// (CheckChecksumBeforeWrite) and on disk read (CheckChecksumWhenRead) is off by default.
// When CheckChecksumBeforeWrite is set, a mismatch is rejected with TReplyStatus::CORRUPTED
// before any PDisk I/O. For TEvWritePersistentBuffers, the coordinator forwards the sender's
// checksums verbatim; each peer PB validates independently when the flag is on.

#include <library/cpp/testing/unittest/registar.h>

#include <ydb/core/blobstorage/ddisk/ddisk.h>
#include <ydb/core/blobstorage/ddisk/ddisk_actor.h>
#include <ydb/core/blobstorage/ddisk/ddisk_checksums.h>
#include <ydb/core/blobstorage/ddisk/persistent_buffer_header.h>
#include <ydb/core/blobstorage/groupinfo/blobstorage_groupinfo.h>
#include <ydb/core/blobstorage/pdisk/blobstorage_pdisk.h>
#include <ydb/core/blobstorage/pdisk/blobstorage_pdisk_data.h>
#include <ydb/core/blobstorage/vdisk/common/vdisk_config.h>
#include <ydb/core/util/actorsys_test/testactorsys.h>
#include <ydb/core/protos/blobstorage_ddisk_internal.pb.h>
#include <ydb/library/actors/core/interconnect.h>

#include <library/cpp/monlib/dynamic_counters/counters.h>

#include <util/string/printf.h>

#include <algorithm>
#include <array>
#include <cstring>
#include <functional>
#include <map>
#include <optional>
#include <set>
#include <tuple>

namespace NKikimr {
namespace {

using NKikimrBlobStorage::NDDisk::TReplyStatus;

constexpr ui32 NodeId = 1;
constexpr ui32 BlockSize = 4096;
constexpr ui32 MinChunksReserved = 4;
constexpr ui32 PersistentBufferInitChunks = 4;

struct TDiskHandle {
    TActorId ServiceId;
    TActorId PBServiceId;
    TActorId PDiskEdge;
    ui32 PDiskId;
    ui32 SlotId;
    ui32 FirstChunkId;
};

class TFakeDiskStorage {
public:
    void Write(const NPDisk::TEvChunkWriteRaw& request) {
        const TString data = request.Data.ConvertToString();
        UNIT_ASSERT_VALUES_EQUAL(request.Offset % BlockSize, 0u);
        UNIT_ASSERT_VALUES_EQUAL(data.size() % BlockSize, 0u);
        for (ui32 offset = 0; offset < data.size(); offset += BlockSize) {
            Blocks[{request.ChunkIdx, request.Offset + offset}] = data.substr(offset, BlockSize);
        }
    }

    TRope Read(const NPDisk::TEvChunkReadRaw& request) const {
        ++ReadCount;
        UNIT_ASSERT_VALUES_EQUAL(request.Offset % BlockSize, 0u);
        UNIT_ASSERT_VALUES_EQUAL(request.Size % BlockSize, 0u);
        auto data = TRcBuf::UninitializedPageAligned(request.Size);
        memset(data.GetDataMut(), 0, data.size());
        for (ui32 offset = 0; offset < request.Size; offset += BlockSize) {
            const auto it = Blocks.find({request.ChunkIdx, request.Offset + offset});
            if (it != Blocks.end()) {
                memcpy(data.GetDataMut() + offset, it->second.data(), BlockSize);
            }
        }
        return TRope(std::move(data));
    }

    // The number of served Read calls.
    ui32 GetReadCount() const {
        return ReadCount;
    }

    TString GetBlock(ui32 chunkIdx, ui32 offset) const {
        const auto it = Blocks.find({chunkIdx, offset});
        UNIT_ASSERT_C(it != Blocks.end(),
            "missing fake-PDisk block at " << chunkIdx << ':' << offset);
        return it->second;
    }

    void SetBlock(ui32 chunkIdx, ui32 offset, TString data) {
        UNIT_ASSERT_VALUES_EQUAL(data.size(), BlockSize);
        Blocks[{chunkIdx, offset}] = std::move(data);
    }

    template<typename TFunc>
    void ForEachBlock(TFunc&& func) const {
        for (const auto& [key, data] : Blocks) {
            func(key.first, key.second, data);
        }
    }

private:
    std::map<std::pair<ui32, ui32>, TString> Blocks;
    mutable ui32 ReadCount = 0;
};

class TTestContext {
    template<typename TEvent>
    static std::unique_ptr<TEventHandle<TEvent>> RecastEvent(std::unique_ptr<IEventHandle> ev) {
        return std::unique_ptr<TEventHandle<TEvent>>(reinterpret_cast<TEventHandle<TEvent>*>(ev.release()));
    }

    static void SendFromPDisk(TTestActorSystem& runtime, const TActorId& sender, const TActorId& recipient,
            IEventBase* ev, ui64 cookie = 0) {
        runtime.Send(new IEventHandle(recipient, sender, ev, 0, cookie), sender.NodeId());
    }

public:
    static constexpr ui32 ChunkSize = 128u << 20;

    TTestActorSystem Runtime;
    TIntrusivePtr<::NMonitoring::TDynamicCounters> Counters;
    TActorId Edge;
    std::unordered_map<TActorId, std::unordered_map<ui32, TString>> RegistrationImages;
    std::set<TActorId> PDiskEdges;

    explicit TTestContext(ui32 numNodes = 1)
        : Runtime(numNodes)
        , Counters(MakeIntrusive<::NMonitoring::TDynamicCounters>())
    {
        Runtime.Start();
        Edge = Runtime.AllocateEdgeActor(NodeId, __FILE__, __LINE__);
    }

    ~TTestContext() {
        Runtime.Stop();
    }

    TDiskHandle CreateDDisk(ui32 pdiskId, ui32 slotId, NDDisk::TDDiskConfig ddiskConfig = {},
            ui32 chunkSize = ChunkSize,
            std::optional<NDDisk::TPersistentBufferFormat> customFormat = std::nullopt,
            ui32 nodeId = NodeId) {
        const bool enableChecksums = ddiskConfig.EnableChecksums;
        const TActorId pdiskEdge = Runtime.AllocateEdgeActor(nodeId, __FILE__, __LINE__);
        const TActorId pdiskServiceId = MakeBlobStoragePDiskID(nodeId, pdiskId);
        Runtime.RegisterService(pdiskServiceId, pdiskEdge);
        PDiskEdges.insert(pdiskEdge);

        TVector<TActorId> actorIds = {
            MakeBlobStorageDDiskId(nodeId, pdiskId, slotId),
        };
        auto groupInfo = MakeIntrusive<TBlobStorageGroupInfo>(TBlobStorageGroupType::ErasureNone, ui32(1), ui32(1),
            ui32(1), &actorIds);

        TVDiskConfig::TBaseInfo baseInfo(
            TVDiskIdShort(groupInfo->GetVDiskId(0)),
            pdiskServiceId,
            0x100000 + pdiskId,
            pdiskId,
            NPDisk::DEVICE_TYPE_NVME,
            slotId,
            NKikimrBlobStorage::TVDiskKind::Default,
            1,
            "ddisk_pool");
        NDDisk::TPersistentBufferFormat pbFormat = customFormat.value_or(
            NDDisk::TPersistentBufferFormat{256, 4, BlockSize * 128, 8, 5000, 512 * 1024});
        const TActorId ddiskActor = Runtime.Register(NDDisk::CreateDDiskActor(std::move(baseInfo), groupInfo,
            std::move(pbFormat), std::move(ddiskConfig), Counters),
            nodeId);
        const TActorId ddiskServiceId = MakeBlobStorageDDiskId(nodeId, pdiskId, slotId);
        const TActorId pbServiceId = MakeBlobStoragePersistentBufferId(nodeId, pdiskId, slotId);
        Runtime.RegisterService(ddiskServiceId, ddiskActor);

        TDiskHandle disk{ddiskServiceId, pbServiceId, pdiskEdge, pdiskId, slotId, 100000 + pdiskId * 1000};
        BootstrapDDisk(disk, enableChecksums, chunkSize);

        return disk;
    }

    std::unique_ptr<TEventHandle<NDDisk::TEvWriteResult>> CompleteDirectWrite(
            const TDiskHandle& disk, TFakeDiskStorage& storage) {
        for (ui32 guard = 0; ; ++guard) {
            UNIT_ASSERT_C(guard < 500, "timed out completing fake-PDisk direct write");
            std::unique_ptr<IEventHandle> raw =
                Runtime.WaitForEdgeActorEvent({disk.PDiskEdge, Edge});
            const ui32 type = raw->GetTypeRewrite();
            if (raw->Recipient == Edge) {
                UNIT_ASSERT_VALUES_EQUAL(type, NDDisk::TEvWriteResult::EventType);
                return RecastEvent<NDDisk::TEvWriteResult>(std::move(raw));
            }
            if (type == NPDisk::TEvChunkWriteRaw::EventType) {
                auto write = RecastEvent<NPDisk::TEvChunkWriteRaw>(std::move(raw));
                storage.Write(*write->Get());
                SendPDiskResponse(disk, *write,
                    new NPDisk::TEvChunkWriteRawResult(NKikimrProto::OK, ""));
            } else if (type == NPDisk::TEvLog::EventType) {
                auto log = RecastEvent<NPDisk::TEvLog>(std::move(raw));
                auto result = std::make_unique<NPDisk::TEvLogResult>(
                    NKikimrProto::OK, 0, "", 0);
                result->Results.emplace_back(log->Get()->Lsn, log->Get()->Cookie);
                SendPDiskResponse(disk, *log, result.release());
            } else if (type == NPDisk::TEvChunkReserve::EventType) {
                auto reserve = RecastEvent<NPDisk::TEvChunkReserve>(std::move(raw));
                auto result =
                    std::make_unique<NPDisk::TEvChunkReserveResult>(NKikimrProto::OK, 0);
                for (ui32 i = 0; i < reserve->Get()->SizeChunks; ++i) {
                    result->ChunkIds.push_back(NextChunkId++);
                }
                SendPDiskResponse(disk, *reserve, result.release());
            } else if (type == NPDisk::TEvCheckSpace::EventType) {
                auto checkSpace = RecastEvent<NPDisk::TEvCheckSpace>(std::move(raw));
                SendPDiskResponse(disk, *checkSpace,
                    new NPDisk::TEvCheckSpaceResult(
                        NKikimrProto::OK, 0, 0, 0, 0, 0, 0, 0, "", 0));
            } else {
                UNIT_FAIL("unexpected fake-PDisk event while completing write: " << type);
            }
        }
    }

    template<typename TClientEvent>
    std::unique_ptr<TEventHandle<TClientEvent>> CompletePersistentBufferIo(
            const TDiskHandle& disk, TFakeDiskStorage& storage) {
        for (ui32 guard = 0; ; ++guard) {
            UNIT_ASSERT_C(guard < 500, "timed out completing fake-PDisk persistent-buffer I/O");
            std::unique_ptr<IEventHandle> raw =
                Runtime.WaitForEdgeActorEvent({disk.PDiskEdge, Edge});
            const ui32 type = raw->GetTypeRewrite();
            if (raw->Recipient == Edge) {
                UNIT_ASSERT_VALUES_EQUAL(type, TClientEvent::EventType);
                return RecastEvent<TClientEvent>(std::move(raw));
            }
            if (type == NPDisk::TEvChunkWriteRaw::EventType) {
                auto write = RecastEvent<NPDisk::TEvChunkWriteRaw>(std::move(raw));
                storage.Write(*write->Get());
                SendPDiskResponse(disk, *write,
                    new NPDisk::TEvChunkWriteRawResult(NKikimrProto::OK, ""));
            } else if (type == NPDisk::TEvChunkReadRaw::EventType) {
                auto read = RecastEvent<NPDisk::TEvChunkReadRaw>(std::move(raw));
                SendPDiskResponse(disk, *read,
                    new NPDisk::TEvChunkReadRawResult(storage.Read(*read->Get())));
            } else if (type == NPDisk::TEvLog::EventType) {
                auto log = RecastEvent<NPDisk::TEvLog>(std::move(raw));
                auto result = std::make_unique<NPDisk::TEvLogResult>(
                    NKikimrProto::OK, 0, "", 0);
                result->Results.emplace_back(log->Get()->Lsn, log->Get()->Cookie);
                SendPDiskResponse(disk, *log, result.release());
            } else if (type == NPDisk::TEvChunkReserve::EventType) {
                auto reserve = RecastEvent<NPDisk::TEvChunkReserve>(std::move(raw));
                auto result =
                    std::make_unique<NPDisk::TEvChunkReserveResult>(NKikimrProto::OK, 0);
                for (ui32 i = 0; i < reserve->Get()->SizeChunks; ++i) {
                    result->ChunkIds.push_back(NextChunkId++);
                }
                SendPDiskResponse(disk, *reserve, result.release());
            } else if (type == NPDisk::TEvCheckSpace::EventType) {
                auto checkSpace = RecastEvent<NPDisk::TEvCheckSpace>(std::move(raw));
                SendPDiskResponse(disk, *checkSpace,
                    new NPDisk::TEvCheckSpaceResult(
                        NKikimrProto::OK, 0, 0, 0, 0, 0, 0, 0, "", 0));
            } else {
                UNIT_FAIL("unexpected fake-PDisk event while completing persistent-buffer I/O: " << type);
            }
        }
    }

    using TReadOverride =
        std::function<std::optional<TRope>(const NPDisk::TEvChunkReadRaw&)>;

    std::unique_ptr<TEventHandle<NDDisk::TEvReadResult>> CompleteDirectRead(
            const TDiskHandle& disk, const TFakeDiskStorage& storage,
            TReadOverride readOverride = {}) {
        for (ui32 guard = 0; ; ++guard) {
            UNIT_ASSERT_C(guard < 100, "timed out completing fake-PDisk direct read");
            std::unique_ptr<IEventHandle> raw =
                Runtime.WaitForEdgeActorEvent({disk.PDiskEdge, Edge});
            const ui32 type = raw->GetTypeRewrite();
            if (raw->Recipient == Edge) {
                UNIT_ASSERT_VALUES_EQUAL(type, NDDisk::TEvReadResult::EventType);
                return RecastEvent<NDDisk::TEvReadResult>(std::move(raw));
            }
            if (type == NPDisk::TEvChunkReadRaw::EventType) {
                auto read = RecastEvent<NPDisk::TEvChunkReadRaw>(std::move(raw));
                std::optional<TRope> data;
                if (readOverride) {
                    data = readOverride(*read->Get());
                }
                SendPDiskResponse(disk, *read,
                    new NPDisk::TEvChunkReadRawResult(
                        data ? std::move(*data) : storage.Read(*read->Get())));
            } else if (type == NPDisk::TEvCheckSpace::EventType) {
                auto checkSpace = RecastEvent<NPDisk::TEvCheckSpace>(std::move(raw));
                SendPDiskResponse(disk, *checkSpace,
                    new NPDisk::TEvCheckSpaceResult(
                        NKikimrProto::OK, 0, 0, 0, 0, 0, 0, 0, "", 0));
            } else {
                UNIT_FAIL("unexpected fake-PDisk event while completing read: " << type);
            }
        }
    }

    template<typename TEvent>
    std::unique_ptr<TEventHandle<TEvent>> WaitPDiskRequest(const TDiskHandle& disk) {
        std::unique_ptr<IEventHandle> raw = Runtime.WaitForEdgeActorEvent({disk.PDiskEdge});
        UNIT_ASSERT_VALUES_EQUAL(raw->GetTypeRewrite(), TEvent::EventType);
        return RecastEvent<TEvent>(std::move(raw));
    }

    template<typename TEvent>
    std::unique_ptr<TEventHandle<TEvent>> WaitPDiskRequests(const std::set<TActorId>& disks) {
        std::unique_ptr<IEventHandle> raw = Runtime.WaitForEdgeActorEvent(disks);
        UNIT_ASSERT_VALUES_EQUAL(raw->GetTypeRewrite(), TEvent::EventType);
        return RecastEvent<TEvent>(std::move(raw));
    }

    template<typename TRequestEvent>
    void SendPDiskResponse(const TDiskHandle& disk, const TEventHandle<TRequestEvent>& request, IEventBase* response) {
        SendFromPDisk(Runtime, disk.PDiskEdge, request.Sender, response, request.Cookie);
    }

    void BootstrapDDisk(const TDiskHandle& disk, bool enableChecksums, ui32 chunkSize) {
        const NPDisk::TOwner Owner = 1;
        const NPDisk::TOwnerRound OwnerRound = 1;

        auto init = WaitPDiskRequest<NPDisk::TEvYardInit>(disk);
        TVector<ui32> ownedChunks;
        auto initReply = std::make_unique<NPDisk::TEvYardInitResult>(
            NKikimrProto::OK,
            0, 0, 0, // seek/read/write speed
            BlockSize, BlockSize, BlockSize,
            chunkSize,
            BlockSize,
            Owner,
            OwnerRound,
            1, // slot size in units
            0, // status flags
            std::move(ownedChunks),
            NPDisk::DEVICE_TYPE_NVME,
            false,
            BlockSize,
            "");

        NPDisk::TDiskFormat format = {};
        format.Clear(false);
        format.ChunkSize = chunkSize;
        initReply->DiskFormat = NPDisk::TDiskFormatPtr(new NPDisk::TDiskFormat(format), +[](NPDisk::TDiskFormat* ptr) {
            delete ptr;
        });
        SendPDiskResponse(disk, *init, initReply.release());
        auto readLog = WaitPDiskRequest<NPDisk::TEvReadLog>(disk);

        auto readLogReply = std::make_unique<NPDisk::TEvReadLogResult>(
            NKikimrProto::OK,
            readLog->Get()->Position,
            readLog->Get()->Position,
            true, // end of log
            0,    // status flags
            "",
            Owner);
        SendPDiskResponse(disk, *readLog, readLogReply.release());

        auto reserve = WaitPDiskRequest<NPDisk::TEvChunkReserve>(disk);
        UNIT_ASSERT_VALUES_EQUAL(reserve->Get()->SizeChunks, MinChunksReserved);
        auto reserveReply = std::make_unique<NPDisk::TEvChunkReserveResult>(NKikimrProto::OK, 0);
        const ui32 startupReserveChunks = PersistentBufferInitChunks + MinChunksReserved;
        for (ui32 i = 0; i < startupReserveChunks; ++i) {
            reserveReply->ChunkIds.push_back(disk.FirstChunkId + i);
        }
        SendPDiskResponse(disk, *reserve, reserveReply.release());

        bool checkSpaceReplied = false;
        if (enableChecksums) {
            for (ui32 i = 0; i < PersistentBufferInitChunks; ++i) {
                auto log = WaitPDiskRequest<NPDisk::TEvLog>(disk);
                auto logReply = std::make_unique<NPDisk::TEvLogResult>(NKikimrProto::OK, 0, "", 0);
                logReply->Results.emplace_back(log->Get()->Lsn, log->Get()->Cookie);
                SendPDiskResponse(disk, *log, logReply.release());
            }
        } else {
            ui32 pbLogs = 0;
            std::map<ui32, ui32> formattedBytes;
            std::set<ui32> formattedChunks;
            while (pbLogs < PersistentBufferInitChunks
                    || formattedChunks.size() < startupReserveChunks) {
                std::unique_ptr<IEventHandle> raw =
                    Runtime.WaitForEdgeActorEvent({disk.PDiskEdge});
                switch (raw->GetTypeRewrite()) {
                    case NPDisk::TEvChunkWriteRaw::EventType: {
                        auto write = RecastEvent<NPDisk::TEvChunkWriteRaw>(std::move(raw));
                        const auto& request = *write->Get();
                        UNIT_ASSERT_C(
                            request.ChunkIdx >= disk.FirstChunkId
                                && request.ChunkIdx < disk.FirstChunkId + startupReserveChunks,
                            "unexpected chunk formatted at boot: " << request.ChunkIdx);
                        ui32& expectedOffset = formattedBytes[request.ChunkIdx];
                        UNIT_ASSERT_VALUES_EQUAL(request.Offset, expectedOffset);
                        for (auto it = request.Data.Begin(); it.Valid();
                                it.AdvanceToNextContiguousBlock()) {
                            const char* data = it.ContiguousData();
                            UNIT_ASSERT_C(
                                std::all_of(data, data + it.ContiguousSize(),
                                    [](char value) { return value == 0; }),
                                "chunk formatting must write only zeroes");
                        }
                        expectedOffset += request.Data.size();
                        UNIT_ASSERT(expectedOffset <= chunkSize);
                        if (expectedOffset == chunkSize) {
                            UNIT_ASSERT(formattedChunks.insert(request.ChunkIdx).second);
                        }
                        SendPDiskResponse(disk, *write,
                            new NPDisk::TEvChunkWriteRawResult(NKikimrProto::OK, ""));
                        break;
                    }
                    case NPDisk::TEvLog::EventType: {
                        auto log = RecastEvent<NPDisk::TEvLog>(std::move(raw));
                        UNIT_ASSERT(pbLogs < PersistentBufferInitChunks);
                        auto logReply =
                            std::make_unique<NPDisk::TEvLogResult>(NKikimrProto::OK, 0, "", 0);
                        logReply->Results.emplace_back(log->Get()->Lsn, log->Get()->Cookie);
                        SendPDiskResponse(disk, *log, logReply.release());
                        ++pbLogs;
                        break;
                    }
                    case NPDisk::TEvCheckSpace::EventType: {
                        auto checkSpace = RecastEvent<NPDisk::TEvCheckSpace>(std::move(raw));
                        SendPDiskResponse(disk, *checkSpace,
                            new NPDisk::TEvCheckSpaceResult(
                                NKikimrProto::OK, 0, 0, 0, 0, 0, 0, 0, "", 0));
                        checkSpaceReplied = true;
                        break;
                    }
                    default:
                        UNIT_FAIL("unexpected fake-PDisk event during checksums-disabled boot: "
                            << raw->GetTypeRewrite());
                }
            }
            for (const auto& [chunkIdx, bytes] : formattedBytes) {
                Y_UNUSED(chunkIdx);
                UNIT_ASSERT_VALUES_EQUAL(bytes, chunkSize);
            }
        }
        if (!checkSpaceReplied) {
            auto checkSpace = WaitPDiskRequest<NPDisk::TEvCheckSpace>(disk);
            auto res = new NPDisk::TEvCheckSpaceResult(
                NKikimrProto::OK, 0, 0, 0, 0, 0, 0, 0, "", 0);
            SendPDiskResponse(disk, *checkSpace, res);
        }
    }

    // Create a DDisk instance that simulates a restart where the PB chunks from a
    // previous instance are passed via StartingPoints. Mirrors the helper of the same
    // name in ddisk_actor_batch_write_ut.cpp.
    TDiskHandle CreateDDiskWithRestoredChunkData(ui32 pdiskId, ui32 slotId,
            const std::vector<ui32>& preExistingChunkIds, ui64 oldUniqueId,
            const std::unordered_map<ui32, TString>& chunkData) {
        const TActorId pdiskEdge = Runtime.AllocateEdgeActor(NodeId, __FILE__, __LINE__);
        const TActorId pdiskServiceId = MakeBlobStoragePDiskID(NodeId, pdiskId);
        Runtime.RegisterService(pdiskServiceId, pdiskEdge);

        PDiskEdges.insert(pdiskEdge);

        TVector<TActorId> actorIds = {
            MakeBlobStorageDDiskId(NodeId, pdiskId, slotId),
        };
        auto groupInfo = MakeIntrusive<TBlobStorageGroupInfo>(TBlobStorageGroupType::ErasureNone, ui32(1), ui32(1),
            ui32(1), &actorIds);

        TVDiskConfig::TBaseInfo baseInfo(
            TVDiskIdShort(groupInfo->GetVDiskId(0)),
            pdiskServiceId,
            0x100000 + pdiskId,
            pdiskId,
            NPDisk::DEVICE_TYPE_NVME,
            slotId,
            NKikimrBlobStorage::TVDiskKind::Default,
            1,
            "ddisk_pool");
        NDDisk::TPersistentBufferFormat pbFormat{256, 4, BlockSize * 128, 8, 5000, 512 * 1024};
        const TActorId ddiskActor = Runtime.Register(NDDisk::CreateDDiskActor(std::move(baseInfo), groupInfo,
            std::move(pbFormat), NDDisk::TDDiskConfig{}, Counters),
            NodeId);
        const TActorId ddiskServiceId = MakeBlobStorageDDiskId(NodeId, pdiskId, slotId);
        const TActorId pbServiceId = MakeBlobStoragePersistentBufferId(NodeId, pdiskId, slotId);
        Runtime.RegisterService(ddiskServiceId, ddiskActor);

        TDiskHandle disk{ddiskServiceId, pbServiceId, pdiskEdge, pdiskId, slotId, 100000 + pdiskId * 1000};

        const NPDisk::TOwner Owner = 1;
        const NPDisk::TOwnerRound OwnerRound = 1;

        auto init = WaitPDiskRequest<NPDisk::TEvYardInit>(disk);
        TVector<ui32> ownedChunks;
        auto initReply = std::make_unique<NPDisk::TEvYardInitResult>(
            NKikimrProto::OK,
            0, 0, 0,
            BlockSize, BlockSize, BlockSize,
            ChunkSize,
            BlockSize,
            Owner,
            OwnerRound,
            1,
            0,
            std::move(ownedChunks),
            NPDisk::DEVICE_TYPE_NVME,
            false,
            BlockSize,
            "");

        NPDisk::TDiskFormat format = {};
        format.Clear(false);
        initReply->DiskFormat = NPDisk::TDiskFormatPtr(new NPDisk::TDiskFormat(format), +[](NPDisk::TDiskFormat* ptr) {
            delete ptr;
        });

        {
            NKikimrBlobStorage::NDDisk::NInternal::TPersistentBufferChunkMapLogRecord pbChunkMap;
            for (ui32 chunkIdx : preExistingChunkIds) {
                pbChunkMap.AddChunkIdxs(chunkIdx);
            }
            pbChunkMap.SetUniqueId(oldUniqueId + 1);

            TString pbChunkMapData;
            const bool serializeOk = pbChunkMap.SerializeToString(&pbChunkMapData);
            Y_ABORT_UNLESS(serializeOk);
            initReply->StartingPoints[TLogSignature::SignaturePersistentBufferChunkMap] =
                NPDisk::TLogRecord(TLogSignature::SignaturePersistentBufferChunkMap,
                                   TRcBuf(pbChunkMapData), 1 /*lsn*/);
        }

        SendPDiskResponse(disk, *init, initReply.release());

        auto readLog = WaitPDiskRequest<NPDisk::TEvReadLog>(disk);
        auto readLogReply = std::make_unique<NPDisk::TEvReadLogResult>(
            NKikimrProto::OK,
            readLog->Get()->Position,
            readLog->Get()->Position,
            true,
            0,
            "",
            Owner);
        SendPDiskResponse(disk, *readLog, readLogReply.release());

        for (ui32 i = 0; i < preExistingChunkIds.size(); ++i) {
            auto readRaw = WaitPDiskRequest<NPDisk::TEvChunkReadRaw>(disk);
            const ui32 chunkIdx = readRaw->Get()->ChunkIdx;
            auto it = chunkData.find(chunkIdx);
            TString data;
            if (it != chunkData.end()) {
                data = it->second;
            } else {
                data = TString(TTestContext::ChunkSize, '\0');
            }
            SendPDiskResponse(disk, *readRaw, new NPDisk::TEvChunkReadRawResult(TRope(data)));
        }

        return disk;
    }

private:
    ui32 NextChunkId = 900000;
};

void SendToDDisk(TTestContext& ctx, const TActorId& serviceId, IEventBase* event, ui64 cookie = 0) {
    ctx.Runtime.Send(new IEventHandle(serviceId, ctx.Edge, event, 0, cookie), NodeId);
}

template<typename TResponseEvent>
std::unique_ptr<TEventHandle<TResponseEvent>> WaitFromDDisk(TTestContext& ctx) {
    return ctx.Runtime.WaitForEdgeActorEvent<TResponseEvent>(ctx.Edge, false);
}

template<typename TResponseEvent>
std::unique_ptr<TEventHandle<TResponseEvent>> SendToDDiskAndWait(TTestContext& ctx, const TActorId& serviceId,
        IEventBase* event, ui64 cookie = 0) {
    SendToDDisk(ctx, serviceId, event, cookie);
    return WaitFromDDisk<TResponseEvent>(ctx);
}

template<typename TResponseEvent>
void AssertStatus(const std::unique_ptr<TEventHandle<TResponseEvent>>& ev, TReplyStatus::E status) {
    const auto actual = static_cast<TReplyStatus::E>(ev->Get()->Record.GetStatus());
    UNIT_ASSERT_C(actual == status, TStringBuilder()
        << "actual# " << NKikimrBlobStorage::NDDisk::TReplyStatus::E_Name(actual)
        << " expected# " << NKikimrBlobStorage::NDDisk::TReplyStatus::E_Name(status));
}

TString MakeData(char ch, ui32 size) {
    TString data = TString::Uninitialized(size);
    memset(data.Detach(), ch, data.size());
    return data;
}

TRope MakeAlignedRope(const TString& data) {
    auto buf = TRcBuf::UninitializedPageAligned(data.size());
    memcpy(buf.GetDataMut(), data.data(), data.size());
    return TRope(std::move(buf));
}

using NDDisk::NTesting::GetRegistrationToken;

NDDisk::TQueryCredentials Connect(TTestContext& ctx, const TActorId& serviceId, ui64 tabletId, ui32 generation) {
    const bool isPersistentBuffer = serviceId.IsService() && serviceId.ServiceId().StartsWith("NPB_");
    NDDisk::TQueryCredentials creds = isPersistentBuffer
        ? NDDisk::TQueryCredentials::ToPersistentBuffer(tabletId, generation, std::nullopt, 0)
        : NDDisk::TQueryCredentials::ToDDisk(tabletId, generation, 0, std::nullopt, 0);

    auto connectResult = SendToDDiskAndWait<NDDisk::TEvConnectResult>(ctx, serviceId, new NDDisk::TEvConnect(creds));
    AssertStatus(connectResult, TReplyStatus::OK);
    creds.DDiskInstanceGuid = connectResult->Get()->Record.GetDDiskInstanceGuid();
    creds.ConnectionToken.emplace(connectResult->Get()->Record.GetConnectionToken());

    if (isPersistentBuffer) {
        SendToDDisk(ctx, serviceId, new NDDisk::TEvRegisterPersistentBuffer(creds, GetRegistrationToken(ctx, serviceId, creds)));
        auto edges = ctx.PDiskEdges;
        edges.insert(ctx.Edge);
        for (;;) {
            auto event = ctx.Runtime.WaitForEdgeActorEvent(edges);
            if (event->GetTypeRewrite() == NPDisk::TEvChunkWriteRaw::EventType) {
                const auto* raw = event->CastAsLocal<NPDisk::TEvChunkWriteRaw>();
                const auto data = raw->Data.ConvertToString();
                const auto* header = reinterpret_cast<const NDDisk::TPersistentBufferHeader*>(data.data());
                UNIT_ASSERT(header->Flags & NDDisk::TPersistentBufferHeader::IS_BARRIER);
                auto& chunk = ctx.RegistrationImages[serviceId].try_emplace(
                    raw->ChunkIdx, TTestContext::ChunkSize, '\0').first->second;
                UNIT_ASSERT(raw->Offset + data.size() <= chunk.size());
                memcpy(chunk.Detach() + raw->Offset, data.data(), data.size());
                ctx.Runtime.Send(new IEventHandle(event->Sender, event->Recipient,
                    new NPDisk::TEvChunkWriteRawResult(NKikimrProto::OK, ""), 0, event->Cookie), NodeId);
            } else if (event->GetTypeRewrite() == NPDisk::TEvCheckSpace::EventType) {
                ctx.Runtime.Send(new IEventHandle(event->Sender, event->Recipient,
                    new NPDisk::TEvCheckSpaceResult(NKikimrProto::OK, 0, 0, 0, 0, 0, 0, 0, "", 0), 0, event->Cookie), NodeId);
            } else {
                UNIT_ASSERT_VALUES_EQUAL(event->GetTypeRewrite(), NDDisk::TEvRegisterPersistentBufferResult::EventType);
                const auto& result = event->CastAsLocal<NDDisk::TEvRegisterPersistentBufferResult>()->Record;
                UNIT_ASSERT_C(result.GetStatus() == TReplyStatus::OK || result.GetStatus() == TReplyStatus::INCORRECT_REQUEST,
                    result.DebugString());
                break;
            }
        }
    }

    return creds;
}

// Asserts that no disk write was issued to any of the given PDisk edges: a fresh sentinel edge is
// sent a self-message, and the first of {edges..., sentinel} to actually arrive must be the
// sentinel (i.e. nothing beat it from any PDisk edge).
void AssertNoDiskWrite(TTestContext& ctx, const std::set<TActorId>& pdiskEdges) {
    TActorId sentinelEdge = ctx.Runtime.AllocateEdgeActor(NodeId, __FILE__, __LINE__);
    ctx.Runtime.Send(new IEventHandle(sentinelEdge, ctx.Edge, new TEvents::TEvWakeup()), NodeId);
    std::set<TActorId> waitFor = pdiskEdges;
    waitFor.insert(sentinelEdge);
    auto ev = ctx.Runtime.WaitForEdgeActorEvent(waitFor);
    UNIT_ASSERT_VALUES_EQUAL_C(ev->Recipient, sentinelEdge,
        "malformed-checksum write must not issue any disk write");
}

// Walks the same counters subgroup chain TDDiskActor builds (see TDDiskActor::TDDiskActor and
// TDDiskActor::RegisterCounters -- the "counters"/"ddisks" layer comes from
// GetServiceCounters(CountersParent, "ddisks") -- in ddisk_actor.cpp) down to the "checksums"
// subsystem for the given disk, and returns the named counter. Every disk in this file is created
// via CreateDDisk() with a single-VDisk-per-group TBlobStorageGroupInfo and the default groupId, so
// "group" and "orderNumber" are always 0; only "pdisk" differs between disks sharing the same
// TTestContext::Counters root.
NMonitoring::TDynamicCounters::TCounterPtr GetChecksumCounter(TTestContext& ctx, const TDiskHandle& disk,
        const TString& name) {
    return ctx.Counters
        ->GetSubgroup("counters", "ddisks")
        ->GetSubgroup("ddiskPool", "ddisk_pool")
        ->GetSubgroup("group", Sprintf("%09u", 0u))
        ->GetSubgroup("orderNumber", Sprintf("%02u", 0u))
        ->GetSubgroup("pdisk", Sprintf("%09u", disk.PDiskId))
        ->GetSubgroup("media", "nvme")
        ->GetSubgroup("subsystem", "checksums")
        ->GetCounter(name, true);
}

NDDisk::TDDiskConfig CheckChecksumBeforeWriteConfig() {
    NDDisk::TDDiskConfig config;
    config.CheckChecksumBeforeWrite = true;
    return config;
}

NDDisk::TDDiskConfig CheckChecksumWhenReadConfig() {
    NDDisk::TDDiskConfig config;
    config.CheckChecksumWhenRead = true;
    return config;
}

bool IsPersistentBufferHeaderBlock(const TString& block) {
    return block.size() >= sizeof(NDDisk::TPersistentBufferHeader::PersistentBufferHeaderSignature)
        && memcmp(block.data(), NDDisk::TPersistentBufferHeader::PersistentBufferHeaderSignature,
            sizeof(NDDisk::TPersistentBufferHeader::PersistentBufferHeaderSignature)) == 0;
}

std::unique_ptr<TEventHandle<NDDisk::TEvWriteResult>> WriteDirect(
        TTestContext& ctx, const TDiskHandle& disk, TFakeDiskStorage& storage,
        const NDDisk::TQueryCredentials& creds, ui64 vChunkIndex, ui32 offset,
        const TString& payload) {
    auto write = std::make_unique<NDDisk::TEvWrite>(
        creds, NDDisk::TBlockSelector{vChunkIndex, offset, static_cast<ui32>(payload.size())},
        NDDisk::TWriteInstruction(0));
    write->AddPayloadThenChecksum(MakeAlignedRope(payload));
    SendToDDisk(ctx, disk.ServiceId, write.release());
    return ctx.CompleteDirectWrite(disk, storage);
}

std::unique_ptr<TEventHandle<NDDisk::TEvReadResult>> ReadDirect(
        TTestContext& ctx, const TDiskHandle& disk, const TFakeDiskStorage& storage,
        const NDDisk::TQueryCredentials& creds, ui64 vChunkIndex, ui32 offset, ui32 size,
        TTestContext::TReadOverride readOverride = {}) {
    SendToDDisk(ctx, disk.ServiceId,
        new NDDisk::TEvRead(
            creds, NDDisk::TBlockSelector{vChunkIndex, offset, size}, {true}));
    return ctx.CompleteDirectRead(disk, storage, std::move(readOverride));
}

std::vector<ui64> CalculateChecksums(const TString& payload) {
    return NDDisk::CalculatePayloadChecksums(MakeAlignedRope(payload));
}

void AssertDirectRead(const std::unique_ptr<TEventHandle<NDDisk::TEvReadResult>>& result,
        const TString& expectedPayload, const std::vector<ui64>& expectedChecksums) {
    AssertStatus(result, TReplyStatus::OK);
    UNIT_ASSERT_VALUES_EQUAL(result->Get()->GetPayload(0).ConvertToString(), expectedPayload);
    UNIT_ASSERT_VALUES_EQUAL(
        static_cast<ui32>(result->Get()->Record.ChecksumsSize()), expectedChecksums.size());
    for (ui32 i = 0; i < expectedChecksums.size(); ++i) {
        UNIT_ASSERT_VALUES_EQUAL_C(result->Get()->Record.GetChecksums(i), expectedChecksums[i],
            "checksum " << i << " must be the pure XXH3 value for its 4 KiB block");
    }
}

Y_UNIT_TEST_SUITE(TDDiskChecksumTests) {

    Y_UNIT_TEST(PersistentBufferSectorMatchIncludesSignatureCorrection) {
        for (bool corrected : {false, true}) {
            NDDisk::TPersistentBufferSectorInfo sector{};
            sector.Checksum = 42;
            sector.HasSignatureCorrection = corrected;
            UNIT_ASSERT(sector.MatchesPayload(42, corrected));
            UNIT_ASSERT(!sector.MatchesPayload(43, corrected));
            UNIT_ASSERT(!sector.MatchesPayload(42, !corrected));
        }
    }

    Y_UNIT_TEST(SyncRejectsPayloadSizeMismatch) {
        for (const bool enableChecksums : {false, true}) {
            for (const bool checkChecksumBeforeWrite : {false, true}) {
                for (const bool fromPersistentBuffer : {false, true}) {
                    TTestContext ctx;
                    NDDisk::TDDiskConfig config;
                    config.EnableChecksums = enableChecksums;
                    config.CheckChecksumBeforeWrite = checkChecksumBeforeWrite;
                    const TDiskHandle disk = ctx.CreateDDisk(50, 1, config);
                    const auto creds = Connect(ctx, disk.ServiceId, 100, 1);
                    const auto sourceEdge = ctx.Runtime.AllocateEdgeActor(NodeId, __FILE__, __LINE__);
                    const auto sourceId = fromPersistentBuffer
                        ? MakeBlobStoragePersistentBufferId(NodeId, 999, 1)
                        : MakeBlobStorageDDiskId(NodeId, 999, 1);
                    ctx.Runtime.RegisterService(sourceId, sourceEdge);

                    const NDDisk::TBlockSelector selector{0, BlockSize, 2 * BlockSize};
                    const auto checksums = CalculateChecksums(MakeData('S', selector.Size));
                    for (const ui32 payloadSize : {BlockSize, 3 * BlockSize}) {
                        auto sync = std::make_unique<NDDisk::TEvSync>(creds);
                        if (fromPersistentBuffer) {
                            sync->AddSegmentFromPB({NodeId, 999, 1}, 42, selector, 1, creds.Generation);
                        } else {
                            sync->AddSegmentFromDDisk({NodeId, 999, 1}, 42, selector);
                        }
                        SendToDDisk(ctx, disk.ServiceId, sync.release());
                        auto read = ctx.Runtime.WaitForEdgeActorEvent({sourceEdge});
                        UNIT_ASSERT_VALUES_EQUAL(read->GetTypeRewrite(), fromPersistentBuffer
                            ? NDDisk::TEvReadPersistentBuffer::EventType : NDDisk::TEvRead::EventType);

                        // Keep the expected checksum count even though the payload has the wrong size.
                        const auto payload = MakeAlignedRope(MakeData('S', payloadSize));
                        std::unique_ptr<IEventBase> response;
                        if (fromPersistentBuffer) {
                            response = std::make_unique<NDDisk::TEvReadPersistentBufferResult>(
                                TReplyStatus::OK, std::nullopt, selector.VChunkIndex,
                                selector.OffsetInBytes, selector.Size, payload, checksums);
                        } else {
                            response = std::make_unique<NDDisk::TEvReadResult>(
                                TReplyStatus::OK, std::nullopt, payload, checksums);
                        }
                        ctx.Runtime.Send(new IEventHandle(
                            read->Sender, sourceEdge, response.release(), 0, read->Cookie), NodeId);

                        auto result = WaitFromDDisk<NDDisk::TEvSyncResult>(ctx);
                        AssertStatus(result, TReplyStatus::ERROR);
                        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Record.SegmentResultsSize(), 1);
                        const auto& segment = result->Get()->Record.GetSegmentResults(0);
                        UNIT_ASSERT(segment.GetStatus() == TReplyStatus::INCORRECT_REQUEST);
                        UNIT_ASSERT_STRING_CONTAINS(segment.GetErrorReason(), "source payload size");
                        AssertNoDiskWrite(ctx, {disk.PDiskEdge});
                    }
                }
            }
        }
    }

    // 1. Single PB write with a single 4 KiB block: a mismatched checksum must be rejected with
    // CORRUPTED and must not reach PDisk at all.
    Y_UNIT_TEST(SinglePBWriteChecksumMismatchOneBlock) {
        TTestContext ctx;
        const TDiskHandle disk = ctx.CreateDDisk(50, 1, CheckChecksumBeforeWriteConfig());
        NDDisk::TQueryCredentials creds = Connect(ctx, disk.PBServiceId, 90, 1);

        const ui64 lsn = 1;
        const TString payload = MakeData('P', BlockSize);
        const NDDisk::TBlockSelector selector{3, 0, BlockSize};

        auto write = std::make_unique<NDDisk::TEvWritePersistentBuffer>(creds, selector, lsn, NDDisk::TWriteInstruction(0));
        write->AddPayloadThenChecksum(TRope(payload));
        write->Record.SetChecksums(0, write->Record.GetChecksums(0) + 1);

        SendToDDisk(ctx, disk.PBServiceId, write.release());

        auto writeResult = WaitFromDDisk<NDDisk::TEvWritePersistentBufferResult>(ctx);
        AssertStatus(writeResult, TReplyStatus::CORRUPTED);

        AssertNoDiskWrite(ctx, {disk.PDiskEdge});
        UNIT_ASSERT_VALUES_EQUAL(GetChecksumCounter(ctx, disk, "ChecksumMismatch")->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(GetChecksumCounter(ctx, disk, "WritesWithoutChecksums")->Val(), 0);
    }

    // 2. Single PB write with 4 4 KiB blocks: for each subcase exactly one block's checksum is
    // wrong (first/second/third/last), the whole write must still be rejected with CORRUPTED.
    Y_UNIT_TEST(SinglePBWriteChecksumMismatchFourBlocksSubcases) {
        for (ui32 corruptedBlock = 0; corruptedBlock < 4; ++corruptedBlock) {
            TTestContext ctx;
            const TDiskHandle disk = ctx.CreateDDisk(50, 1, CheckChecksumBeforeWriteConfig());
            NDDisk::TQueryCredentials creds = Connect(ctx, disk.PBServiceId, 90, 1);

            const ui64 lsn = 1;
            const TString payload = MakeData('Q', 4 * BlockSize);
            const NDDisk::TBlockSelector selector{3, 0, 4 * BlockSize};

            auto write = std::make_unique<NDDisk::TEvWritePersistentBuffer>(creds, selector, lsn, NDDisk::TWriteInstruction(0));
            write->AddPayloadThenChecksum(TRope(payload));
            write->Record.SetChecksums(corruptedBlock, write->Record.GetChecksums(corruptedBlock) + 1);

            SendToDDisk(ctx, disk.PBServiceId, write.release());

            auto writeResult = WaitFromDDisk<NDDisk::TEvWritePersistentBufferResult>(ctx);
            AssertStatus(writeResult, TReplyStatus::CORRUPTED);

            AssertNoDiskWrite(ctx, {disk.PDiskEdge});
            UNIT_ASSERT_VALUES_EQUAL(GetChecksumCounter(ctx, disk, "ChecksumMismatch")->Val(), 1);
            UNIT_ASSERT_VALUES_EQUAL(GetChecksumCounter(ctx, disk, "WritesWithoutChecksums")->Val(), 0);
        }
    }

    // 3. Write to multiple persistent buffers (TEvWritePersistentBuffers), single 4 KiB block:
    // a checksum mismatch on the record received by the coordinator is forwarded verbatim to every
    // fanned-out peer, so every peer independently detects it and reports CORRUPTED; nothing is
    // ever written to any of the three PDisks.
    Y_UNIT_TEST(MultiPBWriteChecksumMismatchOneBlock) {
        TTestContext ctx;
        const TDiskHandle disk1 = ctx.CreateDDisk(6, 1, CheckChecksumBeforeWriteConfig());
        const TDiskHandle disk2 = ctx.CreateDDisk(7, 1, CheckChecksumBeforeWriteConfig());
        const TDiskHandle disk3 = ctx.CreateDDisk(8, 1, CheckChecksumBeforeWriteConfig());
        NDDisk::TQueryCredentials creds = Connect(ctx, disk1.PBServiceId, 40, 1);
        Connect(ctx, disk2.PBServiceId, 40, 1);
        Connect(ctx, disk3.PBServiceId, 40, 1);

        const ui64 lsn = 10;
        const TString payload = MakeData('P', BlockSize);
        const NDDisk::TBlockSelector selector{3, 0, BlockSize};

        auto pbs = std::vector<std::tuple<ui32, ui32, ui32>>{
            {NodeId, disk1.PDiskId, disk1.SlotId},
            {NodeId, disk2.PDiskId, disk2.SlotId},
            {NodeId, disk3.PDiskId, disk3.SlotId}};
        auto write = std::make_unique<NDDisk::TEvWritePersistentBuffers>(creds, selector, lsn,
            NDDisk::TWriteInstruction(0), pbs, 1000);
        write->AddPayloadThenChecksum(TRope(payload));
        write->Record.SetChecksums(0, write->Record.GetChecksums(0) + 1);

        SendToDDisk(ctx, disk1.PBServiceId, write.release());

        auto writeResult = ctx.Runtime.WaitForEdgeActorEvent<NDDisk::TEvWritePersistentBuffersResult>(ctx.Edge, false);
        UNIT_ASSERT_VALUES_EQUAL(writeResult->Get()->Record.ResultSize(), 3u);
        for (ui32 i = 0; i < writeResult->Get()->Record.ResultSize(); ++i) {
            const auto& wr = writeResult->Get()->Record.GetResult(i);
            const auto status = static_cast<TReplyStatus::E>(wr.GetResult().GetStatus());
            UNIT_ASSERT_C(status == TReplyStatus::CORRUPTED, TStringBuilder()
                << "PB reply " << i << " expected CORRUPTED, got " << TReplyStatus::E_Name(status));
        }

        AssertNoDiskWrite(ctx, {disk1.PDiskEdge, disk2.PDiskEdge, disk3.PDiskEdge});
        for (const TDiskHandle& disk : {disk1, disk2, disk3}) {
            UNIT_ASSERT_VALUES_EQUAL(GetChecksumCounter(ctx, disk, "ChecksumMismatch")->Val(), 1);
            UNIT_ASSERT_VALUES_EQUAL(GetChecksumCounter(ctx, disk, "WritesWithoutChecksums")->Val(), 0);
        }
    }

    // 3b/2 combined for multi-PB: 4 blocks, one bad block per subcase; every peer must reject.
    Y_UNIT_TEST(MultiPBWriteChecksumMismatchFourBlocksSubcases) {
        for (ui32 corruptedBlock = 0; corruptedBlock < 4; ++corruptedBlock) {
            TTestContext ctx;
            const TDiskHandle disk1 = ctx.CreateDDisk(6, 1, CheckChecksumBeforeWriteConfig());
            const TDiskHandle disk2 = ctx.CreateDDisk(7, 1, CheckChecksumBeforeWriteConfig());
            const TDiskHandle disk3 = ctx.CreateDDisk(8, 1, CheckChecksumBeforeWriteConfig());
            NDDisk::TQueryCredentials creds = Connect(ctx, disk1.PBServiceId, 40, 1);
            Connect(ctx, disk2.PBServiceId, 40, 1);
            Connect(ctx, disk3.PBServiceId, 40, 1);

            const ui64 lsn = 10;
            const TString payload = MakeData('P', 4 * BlockSize);
            const NDDisk::TBlockSelector selector{3, 0, 4 * BlockSize};

            auto pbs = std::vector<std::tuple<ui32, ui32, ui32>>{
                {NodeId, disk1.PDiskId, disk1.SlotId},
                {NodeId, disk2.PDiskId, disk2.SlotId},
                {NodeId, disk3.PDiskId, disk3.SlotId}};
            auto write = std::make_unique<NDDisk::TEvWritePersistentBuffers>(creds, selector, lsn,
                NDDisk::TWriteInstruction(0), pbs, 1000);
            write->AddPayloadThenChecksum(TRope(payload));
            write->Record.SetChecksums(corruptedBlock, write->Record.GetChecksums(corruptedBlock) + 1);

            SendToDDisk(ctx, disk1.PBServiceId, write.release());

            auto writeResult = ctx.Runtime.WaitForEdgeActorEvent<NDDisk::TEvWritePersistentBuffersResult>(ctx.Edge, false);
            UNIT_ASSERT_VALUES_EQUAL(writeResult->Get()->Record.ResultSize(), 3u);
            for (ui32 i = 0; i < writeResult->Get()->Record.ResultSize(); ++i) {
                const auto& wr = writeResult->Get()->Record.GetResult(i);
                const auto status = static_cast<TReplyStatus::E>(wr.GetResult().GetStatus());
                UNIT_ASSERT_C(status == TReplyStatus::CORRUPTED, TStringBuilder()
                    << "corruptedBlock=" << corruptedBlock << " PB reply " << i
                    << " expected CORRUPTED, got " << TReplyStatus::E_Name(status));
            }

            AssertNoDiskWrite(ctx, {disk1.PDiskEdge, disk2.PDiskEdge, disk3.PDiskEdge});
            for (const TDiskHandle& disk : {disk1, disk2, disk3}) {
                UNIT_ASSERT_VALUES_EQUAL(GetChecksumCounter(ctx, disk, "ChecksumMismatch")->Val(), 1);
                UNIT_ASSERT_VALUES_EQUAL(GetChecksumCounter(ctx, disk, "WritesWithoutChecksums")->Val(), 0);
            }
        }
    }

    Y_UNIT_TEST(MultiPBWriteChecksumCountMismatchTooFewAndTooMany) {
        for (const bool tooMany : {false, true}) {
            TTestContext ctx;
            const TDiskHandle disk1 = ctx.CreateDDisk(70, 1);
            const TDiskHandle disk2 = ctx.CreateDDisk(71, 1);
            const TDiskHandle disk3 = ctx.CreateDDisk(72, 1);
            NDDisk::TQueryCredentials creds = Connect(ctx, disk1.PBServiceId, 140, 1);
            const TString payload = MakeData('C', 2 * BlockSize);
            const NDDisk::TBlockSelector selector{3, 0, 2 * BlockSize};
            const std::vector<std::tuple<ui32, ui32, ui32>> pbs{
                {NodeId, disk1.PDiskId, disk1.SlotId},
                {NodeId, disk2.PDiskId, disk2.SlotId},
                {NodeId, disk3.PDiskId, disk3.SlotId},
            };

            auto write = std::make_unique<NDDisk::TEvWritePersistentBuffers>(
                creds, selector, 1, NDDisk::TWriteInstruction(0), pbs, 1000);
            write->AddPayloadThenChecksum(MakeAlignedRope(payload));
            if (tooMany) {
                write->Record.AddChecksums(0);
            } else {
                write->Record.MutableChecksums()->RemoveLast();
            }

            auto result = SendToDDiskAndWait<NDDisk::TEvWritePersistentBuffersResult>(
                ctx, disk1.PBServiceId, write.release());
            UNIT_ASSERT_VALUES_EQUAL(result->Get()->Record.ResultSize(), 3);
            for (const auto& item : result->Get()->Record.GetResult()) {
                UNIT_ASSERT_EQUAL(
                    static_cast<TReplyStatus::E>(item.GetResult().GetStatus()),
                    TReplyStatus::INCORRECT_REQUEST);
            }
            AssertNoDiskWrite(
                ctx, {disk1.PDiskEdge, disk2.PDiskEdge, disk3.PDiskEdge});
            for (const TDiskHandle& disk : {disk1, disk2, disk3}) {
                UNIT_ASSERT_VALUES_EQUAL(
                    GetChecksumCounter(ctx, disk, "ChecksumMismatch")->Val(), 0);
                UNIT_ASSERT_VALUES_EQUAL(
                    GetChecksumCounter(ctx, disk, "WritesWithoutChecksums")->Val(), 0);
            }
        }
    }

    // 4. Write to multiple PBs where everything the sender submitted is correct, but the payload
    // gets corrupted specifically on the hop between the coordinator (the PB acting as
    // TWritePersistentBuffersRequestActor) and one of the fanned-out peer PBs. The PB has no special
    // handling for this: it just detects the mismatch itself and reports CORRUPTED like any other
    // write failure, while the other (uncorrupted) peers succeed normally.
    Y_UNIT_TEST(MultiPBWriteCorruptedBetweenCoordinatorAndPeer) {
        TTestContext ctx;
        const TDiskHandle disk1 = ctx.CreateDDisk(6, 1, CheckChecksumBeforeWriteConfig());
        const TDiskHandle disk2 = ctx.CreateDDisk(7, 1, CheckChecksumBeforeWriteConfig());
        const TDiskHandle disk3 = ctx.CreateDDisk(8, 1, CheckChecksumBeforeWriteConfig());
        NDDisk::TQueryCredentials creds = Connect(ctx, disk1.PBServiceId, 40, 1);
        Connect(ctx, disk2.PBServiceId, 40, 1);
        Connect(ctx, disk3.PBServiceId, 40, 1);

        const ui64 lsn = 10;
        const TString payload = MakeData('P', BlockSize);
        const NDDisk::TBlockSelector selector{3, 0, BlockSize};

        auto pbs = std::vector<std::tuple<ui32, ui32, ui32>>{
            {NodeId, disk1.PDiskId, disk1.SlotId},
            {NodeId, disk2.PDiskId, disk2.SlotId},
            {NodeId, disk3.PDiskId, disk3.SlotId}};
        auto write = std::make_unique<NDDisk::TEvWritePersistentBuffers>(creds, selector, lsn,
            NDDisk::TWriteInstruction(0), pbs, 1000);
        write->AddPayloadThenChecksum(TRope(payload)); // correct: the coordinator forwards these checksums verbatim to every peer

        // The coordinator assigns fan-out cookies 1, 2, 3 to disk1, disk2, disk3 respectively (in
        // TEvWritePersistentBuffers order); cookie 2 is the message routed to disk2. Flip one of its
        // checksums in place to emulate corruption in transit between the coordinator and that peer.
        bool intercepted = false;
        ctx.Runtime.FilterFunction = [&](ui32 /*nodeId*/, std::unique_ptr<IEventHandle>& ev) -> bool {
            if (!intercepted && ev->GetTypeRewrite() == NDDisk::TEvWritePersistentBuffer::EventType && ev->Cookie == 2) {
                intercepted = true;
                auto* orig = reinterpret_cast<TEventHandle<NDDisk::TEvWritePersistentBuffer>*>(ev.get());
                orig->Get()->Record.SetChecksums(0, orig->Get()->Record.GetChecksums(0) + 1);
            }
            return true;
        };

        SendToDDisk(ctx, disk1.PBServiceId, write.release());

        // disk1 and disk3 receive the payload intact and proceed to a normal disk write; disk2
        // rejects immediately with CORRUPTED and never touches PDisk.
        for (int i = 0; i < 2; ++i) {
            auto pbWriteRaw = ctx.WaitPDiskRequests<NPDisk::TEvChunkWriteRaw>({disk1.PDiskEdge, disk3.PDiskEdge});
            // Reply from whichever of disk1/disk3 actually received this request: the response's
            // "Sender" field should reflect the real PDisk edge, not always disk1's.
            const TDiskHandle& respondingDisk = (pbWriteRaw->Recipient == disk1.PDiskEdge) ? disk1 : disk3;
            ctx.SendPDiskResponse(respondingDisk, *pbWriteRaw, new NPDisk::TEvChunkWriteRawResult(NKikimrProto::OK, ""));
        }

        auto writeResult = ctx.Runtime.WaitForEdgeActorEvent<NDDisk::TEvWritePersistentBuffersResult>(ctx.Edge, false);
        ctx.Runtime.FilterFunction = {};
        UNIT_ASSERT_C(intercepted, "Filter must have fired for the disk2 peer write");

        std::map<std::tuple<ui32, ui32, ui32>, TReplyStatus::E> expectedStatuses{
            {{NodeId, disk1.PDiskId, disk1.SlotId}, TReplyStatus::OK},
            {{NodeId, disk2.PDiskId, disk2.SlotId}, TReplyStatus::CORRUPTED},
            {{NodeId, disk3.PDiskId, disk3.SlotId}, TReplyStatus::OK},
        };
        for (const auto& wr : writeResult->Get()->Record.GetResult()) {
            const auto& pbId = wr.GetPersistentBufferId();
            const auto expected = expectedStatuses.find({pbId.GetNodeId(), pbId.GetPDiskId(), pbId.GetDDiskSlotId()});
            UNIT_ASSERT_C(expected != expectedStatuses.end(), "Unexpected or repeated PB response: " << pbId.ShortDebugString());
            const auto status = wr.GetResult().GetStatus();
            UNIT_ASSERT_C(status == expected->second,
                "PB " << pbId.ShortDebugString() << " returned " << TReplyStatus::E_Name(status)
                << ", expected " << TReplyStatus::E_Name(expected->second));
            expectedStatuses.erase(expected);
        }
        UNIT_ASSERT_C(expectedStatuses.empty(), "Missing PB responses: " << expectedStatuses.size());
    }

    // 5. PB write where the sender's Checksums count does not match the payload size (in MinSectorSize
    // blocks): rejected with INCORRECT_REQUEST before touching PDisk, distinct from a CORRUPTED value
    // mismatch.
    Y_UNIT_TEST(SinglePBWriteChecksumCountMismatch) {
        TTestContext ctx;
        const TDiskHandle disk = ctx.CreateDDisk(50, 1);
        NDDisk::TQueryCredentials creds = Connect(ctx, disk.PBServiceId, 90, 1);

        const ui64 lsn = 1;
        const TString payload = MakeData('P', 2 * BlockSize);
        const NDDisk::TBlockSelector selector{3, 0, 2 * BlockSize};

        auto write = std::make_unique<NDDisk::TEvWritePersistentBuffer>(creds, selector, lsn, NDDisk::TWriteInstruction(0));
        write->AddPayloadThenChecksum(TRope(payload));
        UNIT_ASSERT_VALUES_EQUAL(write->Record.ChecksumsSize(), 2u);
        write->Record.MutableChecksums()->RemoveLast(); // now only 1 checksum for a 2-block payload

        SendToDDisk(ctx, disk.PBServiceId, write.release());

        auto writeResult = WaitFromDDisk<NDDisk::TEvWritePersistentBufferResult>(ctx);
        AssertStatus(writeResult, TReplyStatus::INCORRECT_REQUEST);

        AssertNoDiskWrite(ctx, {disk.PDiskEdge});
        UNIT_ASSERT_VALUES_EQUAL(GetChecksumCounter(ctx, disk, "ChecksumMismatch")->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(GetChecksumCounter(ctx, disk, "WritesWithoutChecksums")->Val(), 0);
    }

    Y_UNIT_TEST(SinglePBWriteTooManyChecksums) {
        TTestContext ctx;
        const TDiskHandle disk = ctx.CreateDDisk(73, 1);
        NDDisk::TQueryCredentials creds = Connect(ctx, disk.PBServiceId, 141, 1);
        const TString payload = MakeData('P', BlockSize);
        const NDDisk::TBlockSelector selector{3, 0, BlockSize};

        auto write = std::make_unique<NDDisk::TEvWritePersistentBuffer>(
            creds, selector, 1, NDDisk::TWriteInstruction(0));
        write->AddPayloadThenChecksum(MakeAlignedRope(payload));
        write->Record.AddChecksums(0);
        auto result = SendToDDiskAndWait<NDDisk::TEvWritePersistentBufferResult>(
            ctx, disk.PBServiceId, write.release());

        AssertStatus(result, TReplyStatus::INCORRECT_REQUEST);
        AssertNoDiskWrite(ctx, {disk.PDiskEdge});
        UNIT_ASSERT_VALUES_EQUAL(GetChecksumCounter(ctx, disk, "ChecksumMismatch")->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(GetChecksumCounter(ctx, disk, "WritesWithoutChecksums")->Val(), 0);
    }

    // A write instruction whose PayloadId points past the attached payloads is a malformed request:
    // it must be rejected with INCORRECT_REQUEST instead of throwing from TEventPB::GetPayload().
    Y_UNIT_TEST(PBWriteOutOfRangePayloadId) {
        TTestContext ctx;
        const TDiskHandle disk = ctx.CreateDDisk(74, 1);
        NDDisk::TQueryCredentials creds = Connect(ctx, disk.PBServiceId, 142, 1);
        const TString payload = MakeData('P', BlockSize);
        const NDDisk::TBlockSelector selector{3, 0, BlockSize};

        auto write = std::make_unique<NDDisk::TEvWritePersistentBuffer>(
            creds, selector, 1, NDDisk::TWriteInstruction(0));
        write->AddPayloadThenChecksum(MakeAlignedRope(payload));
        write->Record.MutableInstruction()->SetPayloadId(1); // only payload 0 is attached
        auto result = SendToDDiskAndWait<NDDisk::TEvWritePersistentBufferResult>(
            ctx, disk.PBServiceId, write.release());

        AssertStatus(result, TReplyStatus::INCORRECT_REQUEST);
        AssertNoDiskWrite(ctx, {disk.PDiskEdge});
    }

    Y_UNIT_TEST(PBWriteOutOfRangePayloadIdWithoutPayloads) {
        TTestContext ctx;
        const TDiskHandle disk = ctx.CreateDDisk(75, 1);
        NDDisk::TQueryCredentials creds = Connect(ctx, disk.PBServiceId, 143, 1);
        const NDDisk::TBlockSelector selector{3, 0, BlockSize};

        auto write = std::make_unique<NDDisk::TEvWritePersistentBuffer>(
            creds, selector, 1, NDDisk::TWriteInstruction(0)); // no payload attached at all
        auto result = SendToDDiskAndWait<NDDisk::TEvWritePersistentBufferResult>(
            ctx, disk.PBServiceId, write.release());

        AssertStatus(result, TReplyStatus::INCORRECT_REQUEST);
        AssertNoDiskWrite(ctx, {disk.PDiskEdge});
    }

    Y_UNIT_TEST(PlainWriteOutOfRangePayloadId) {
        TTestContext ctx;
        const TDiskHandle disk = ctx.CreateDDisk(76, 1);
        NDDisk::TQueryCredentials creds = Connect(ctx, disk.ServiceId, 144, 1);
        const TString payload = MakeData('W', BlockSize);
        const NDDisk::TBlockSelector selector{3, 0, BlockSize};

        auto write = std::make_unique<NDDisk::TEvWrite>(creds, selector, NDDisk::TWriteInstruction(0));
        write->AddPayloadThenChecksum(MakeAlignedRope(payload));
        write->Record.MutableInstruction()->SetPayloadId(1); // only payload 0 is attached
        auto result = SendToDDiskAndWait<NDDisk::TEvWriteResult>(
            ctx, disk.ServiceId, write.release());

        AssertStatus(result, TReplyStatus::INCORRECT_REQUEST);
        AssertNoDiskWrite(ctx, {disk.PDiskEdge});
    }

    // The TEvWritePersistentBuffers coordinator reads the payload before fanning out, so an
    // out-of-range PayloadId must be rejected for every target PB before reaching the fan-out actor.
    Y_UNIT_TEST(MultiPBWriteOutOfRangePayloadId) {
        TTestContext ctx;
        const TDiskHandle disk1 = ctx.CreateDDisk(77, 1);
        const TDiskHandle disk2 = ctx.CreateDDisk(78, 1);
        const TDiskHandle disk3 = ctx.CreateDDisk(79, 1);
        NDDisk::TQueryCredentials creds = Connect(ctx, disk1.PBServiceId, 145, 1);
        Connect(ctx, disk2.PBServiceId, 145, 1);
        Connect(ctx, disk3.PBServiceId, 145, 1);
        const TString payload = MakeData('M', BlockSize);
        const NDDisk::TBlockSelector selector{3, 0, BlockSize};
        const std::vector<std::tuple<ui32, ui32, ui32>> pbs{
            {NodeId, disk1.PDiskId, disk1.SlotId},
            {NodeId, disk2.PDiskId, disk2.SlotId},
            {NodeId, disk3.PDiskId, disk3.SlotId},
        };

        auto write = std::make_unique<NDDisk::TEvWritePersistentBuffers>(
            creds, selector, 1, NDDisk::TWriteInstruction(0), pbs, 1000);
        write->AddPayloadThenChecksum(MakeAlignedRope(payload));
        write->Record.MutableInstruction()->SetPayloadId(1); // only payload 0 is attached
        auto result = SendToDDiskAndWait<NDDisk::TEvWritePersistentBuffersResult>(
            ctx, disk1.PBServiceId, write.release());

        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Record.ResultSize(), 3);
        std::set<std::tuple<ui32, ui32, ui32>> rejected;
        for (const auto& item : result->Get()->Record.GetResult()) {
            const auto status = static_cast<TReplyStatus::E>(item.GetResult().GetStatus());
            UNIT_ASSERT_C(status == TReplyStatus::INCORRECT_REQUEST, TStringBuilder()
                << "expected INCORRECT_REQUEST, got " << TReplyStatus::E_Name(status));
            const auto& pbId = item.GetPersistentBufferId();
            rejected.emplace(pbId.GetNodeId(), pbId.GetPDiskId(), pbId.GetDDiskSlotId());
        }
        // every requested target must be answered exactly once (the client tracks replies by PB id)
        UNIT_ASSERT_C(rejected == (std::set<std::tuple<ui32, ui32, ui32>>(pbs.begin(), pbs.end())),
            "rejected PB ids do not match the requested targets");
        AssertNoDiskWrite(ctx, {disk1.PDiskEdge, disk2.PDiskEdge, disk3.PDiskEdge});
    }

    // 6. Plain TEvWrite with a mismatched checksum: rejected with CORRUPTED and never reaches PDisk,
    // mirroring the TEvWritePersistentBuffer behavior (see Handle(TEvWrite) in ddisk_actor_read_write.cpp).
    Y_UNIT_TEST(PlainWriteChecksumMismatch) {
        TTestContext ctx;
        const TDiskHandle disk = ctx.CreateDDisk(51, 1, CheckChecksumBeforeWriteConfig());
        NDDisk::TQueryCredentials creds = Connect(ctx, disk.ServiceId, 91, 1);

        const TString payload = MakeData('W', BlockSize);
        const NDDisk::TBlockSelector selector{3, 0, BlockSize};

        auto write = std::make_unique<NDDisk::TEvWrite>(creds, selector, NDDisk::TWriteInstruction(0));
        write->AddPayloadThenChecksum(MakeAlignedRope(payload));
        write->Record.SetChecksums(0, write->Record.GetChecksums(0) + 1);

        SendToDDisk(ctx, disk.ServiceId, write.release());

        auto writeResult = WaitFromDDisk<NDDisk::TEvWriteResult>(ctx);
        AssertStatus(writeResult, TReplyStatus::CORRUPTED);

        AssertNoDiskWrite(ctx, {disk.PDiskEdge});
        UNIT_ASSERT_VALUES_EQUAL(GetChecksumCounter(ctx, disk, "ChecksumMismatch")->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(GetChecksumCounter(ctx, disk, "WritesWithoutChecksums")->Val(), 0);
    }

    // Default CheckChecksumBeforeWrite=false: a mismatched checksum is stored as-is and the write
    // is accepted. Presence of the checksum list is still required.
    Y_UNIT_TEST(DefaultConfigAcceptsPlainWriteChecksumMismatch) {
        TTestContext ctx;
        const TDiskHandle disk = ctx.CreateDDisk(51, 3);
        NDDisk::TQueryCredentials creds = Connect(ctx, disk.ServiceId, 93, 1);
        TFakeDiskStorage storage;
        const TString payload = MakeData('W', BlockSize);

        auto write = std::make_unique<NDDisk::TEvWrite>(
            creds, NDDisk::TBlockSelector{3, 0, BlockSize}, NDDisk::TWriteInstruction(0));
        write->AddPayloadThenChecksum(MakeAlignedRope(payload));
        const ui64 storedChecksum = write->Record.GetChecksums(0) + 1;
        write->Record.SetChecksums(0, storedChecksum);
        SendToDDisk(ctx, disk.ServiceId, write.release());

        AssertStatus(ctx.CompleteDirectWrite(disk, storage), TReplyStatus::OK);
        UNIT_ASSERT_VALUES_EQUAL(GetChecksumCounter(ctx, disk, "ChecksumMismatch")->Val(), 0);

        AssertDirectRead(
            ReadDirect(ctx, disk, storage, creds, 3, 0, BlockSize),
            payload, {storedChecksum});
    }

    Y_UNIT_TEST(DefaultConfigAcceptsPBWriteChecksumMismatch) {
        TTestContext ctx;
        const TDiskHandle disk = ctx.CreateDDisk(50, 4);
        NDDisk::TQueryCredentials creds = Connect(ctx, disk.PBServiceId, 95, 1);
        TFakeDiskStorage storage;
        const TString payload = MakeData('P', BlockSize);
        const NDDisk::TBlockSelector selector{3, 0, BlockSize};

        auto write = std::make_unique<NDDisk::TEvWritePersistentBuffer>(
            creds, selector, 1, NDDisk::TWriteInstruction(0));
        write->AddPayloadThenChecksum(MakeAlignedRope(payload));
        const ui64 storedChecksum = write->Record.GetChecksums(0) + 1;
        write->Record.SetChecksums(0, storedChecksum);
        SendToDDisk(ctx, disk.PBServiceId, write.release());

        AssertStatus(
            ctx.CompletePersistentBufferIo<NDDisk::TEvWritePersistentBufferResult>(disk, storage),
            TReplyStatus::OK);
        UNIT_ASSERT_VALUES_EQUAL(GetChecksumCounter(ctx, disk, "ChecksumMismatch")->Val(), 0);

        SendToDDisk(ctx, disk.PBServiceId,
            new NDDisk::TEvReadPersistentBuffer(creds, selector, 1, 1, {true}));
        auto readResult =
            ctx.CompletePersistentBufferIo<NDDisk::TEvReadPersistentBufferResult>(disk, storage);
        AssertStatus(readResult, TReplyStatus::OK);
        UNIT_ASSERT_VALUES_EQUAL(readResult->Get()->GetPayload(0).ConvertToString(), payload);
        UNIT_ASSERT_VALUES_EQUAL(readResult->Get()->Record.ChecksumsSize(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(readResult->Get()->Record.GetChecksums(0), storedChecksum);
    }

    // 7. Plain TEvWrite where the sender's Checksums count does not match the payload size: rejected
    // with INCORRECT_REQUEST and never reaches PDisk.
    Y_UNIT_TEST(PlainWriteChecksumCountMismatch) {
        TTestContext ctx;
        const TDiskHandle disk = ctx.CreateDDisk(51, 1);
        NDDisk::TQueryCredentials creds = Connect(ctx, disk.ServiceId, 92, 1);

        const TString payload = MakeData('X', 2 * BlockSize);
        const NDDisk::TBlockSelector selector{3, 0, 2 * BlockSize};

        auto write = std::make_unique<NDDisk::TEvWrite>(creds, selector, NDDisk::TWriteInstruction(0));
        write->AddPayloadThenChecksum(MakeAlignedRope(payload));
        UNIT_ASSERT_VALUES_EQUAL(write->Record.ChecksumsSize(), 2u);
        write->Record.MutableChecksums()->RemoveLast(); // now only 1 checksum for a 2-block payload

        SendToDDisk(ctx, disk.ServiceId, write.release());

        auto writeResult = WaitFromDDisk<NDDisk::TEvWriteResult>(ctx);
        AssertStatus(writeResult, TReplyStatus::INCORRECT_REQUEST);

        AssertNoDiskWrite(ctx, {disk.PDiskEdge});
        UNIT_ASSERT_VALUES_EQUAL(GetChecksumCounter(ctx, disk, "ChecksumMismatch")->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(GetChecksumCounter(ctx, disk, "WritesWithoutChecksums")->Val(), 0);
    }

    Y_UNIT_TEST(PlainWriteTooManyChecksums) {
        TTestContext ctx;
        const TDiskHandle disk = ctx.CreateDDisk(74, 1);
        NDDisk::TQueryCredentials creds = Connect(ctx, disk.ServiceId, 142, 1);
        const TString payload = MakeData('X', BlockSize);
        const NDDisk::TBlockSelector selector{3, 0, BlockSize};

        auto write = std::make_unique<NDDisk::TEvWrite>(
            creds, selector, NDDisk::TWriteInstruction(0));
        write->AddPayloadThenChecksum(MakeAlignedRope(payload));
        write->Record.AddChecksums(0);
        auto result = SendToDDiskAndWait<NDDisk::TEvWriteResult>(
            ctx, disk.ServiceId, write.release());

        AssertStatus(result, TReplyStatus::INCORRECT_REQUEST);
        AssertNoDiskWrite(ctx, {disk.PDiskEdge});
        UNIT_ASSERT_VALUES_EQUAL(GetChecksumCounter(ctx, disk, "ChecksumMismatch")->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(GetChecksumCounter(ctx, disk, "WritesWithoutChecksums")->Val(), 0);
    }

    // 8. Missing checksums are rejected unconditionally by the default configuration.
    Y_UNIT_TEST(DefaultConfigDeclinesPBWriteWithoutChecksums) {
        TTestContext ctx;
        const TDiskHandle disk = ctx.CreateDDisk(52, 1);
        NDDisk::TQueryCredentials creds = Connect(ctx, disk.PBServiceId, 93, 1);

        const ui64 lsn = 1;
        const TString payload = MakeData('N', BlockSize);
        const NDDisk::TBlockSelector selector{3, 0, BlockSize};

        auto write = std::make_unique<NDDisk::TEvWritePersistentBuffer>(creds, selector, lsn, NDDisk::TWriteInstruction(0));
        write->AddPayload(TRope(payload));
        // Deliberately not calling AddPayloadThenChecksum().
        UNIT_ASSERT_VALUES_EQUAL(write->Record.ChecksumsSize(), 0u);

        auto result = SendToDDiskAndWait<NDDisk::TEvWritePersistentBufferResult>(
            ctx, disk.PBServiceId, write.release());
        AssertStatus(result, TReplyStatus::INCORRECT_REQUEST);
        AssertNoDiskWrite(ctx, {disk.PDiskEdge});
        UNIT_ASSERT_VALUES_EQUAL(GetChecksumCounter(ctx, disk, "WritesWithoutChecksums")->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(GetChecksumCounter(ctx, disk, "ChecksumMismatch")->Val(), 0);
    }

    Y_UNIT_TEST(RequiredChecksumsDeclinePBWriteWithoutChecksums) {
        TTestContext ctx;
        const TDiskHandle disk = ctx.CreateDDisk(52, 2);
        NDDisk::TQueryCredentials creds = Connect(ctx, disk.PBServiceId, 94, 1);
        const NDDisk::TBlockSelector selector{3, 0, BlockSize};

        auto write = std::make_unique<NDDisk::TEvWritePersistentBuffer>(
            creds, selector, 1, NDDisk::TWriteInstruction(0));
        write->AddPayload(MakeAlignedRope(MakeData('R', BlockSize)));
        auto result = SendToDDiskAndWait<NDDisk::TEvWritePersistentBufferResult>(
            ctx, disk.PBServiceId, write.release());
        AssertStatus(result, TReplyStatus::INCORRECT_REQUEST);
        AssertNoDiskWrite(ctx, {disk.PDiskEdge});
        UNIT_ASSERT_VALUES_EQUAL(GetChecksumCounter(ctx, disk, "WritesWithoutChecksums")->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(GetChecksumCounter(ctx, disk, "ChecksumMismatch")->Val(), 0);
    }

    Y_UNIT_TEST(DefaultConfigDeclinesMultiPBWriteWithoutChecksums) {
        TTestContext ctx;
        const TDiskHandle disk1 = ctx.CreateDDisk(52, 3);
        const TDiskHandle disk2 = ctx.CreateDDisk(54, 4);
        NDDisk::TQueryCredentials creds = Connect(ctx, disk1.PBServiceId, 94, 1);
        const NDDisk::TBlockSelector selector{3, 0, BlockSize};
        const std::vector<std::tuple<ui32, ui32, ui32>> pbs{
            {NodeId, disk1.PDiskId, disk1.SlotId},
            {NodeId, disk2.PDiskId, disk2.SlotId},
        };

        auto write = std::make_unique<NDDisk::TEvWritePersistentBuffers>(
            creds, selector, 1, NDDisk::TWriteInstruction(0), pbs, 1000);
        write->AddPayload(MakeAlignedRope(MakeData('M', BlockSize)));
        auto result = SendToDDiskAndWait<NDDisk::TEvWritePersistentBuffersResult>(
            ctx, disk1.PBServiceId, write.release());
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Record.ResultSize(), 2);
        for (const auto& item : result->Get()->Record.GetResult()) {
            UNIT_ASSERT_EQUAL(
                static_cast<TReplyStatus::E>(item.GetResult().GetStatus()),
                TReplyStatus::INCORRECT_REQUEST);
        }
        AssertNoDiskWrite(ctx, {disk1.PDiskEdge, disk2.PDiskEdge});
        UNIT_ASSERT_VALUES_EQUAL(GetChecksumCounter(ctx, disk1, "WritesWithoutChecksums")->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(GetChecksumCounter(ctx, disk1, "ChecksumMismatch")->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(GetChecksumCounter(ctx, disk2, "WritesWithoutChecksums")->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(GetChecksumCounter(ctx, disk2, "ChecksumMismatch")->Val(), 0);
    }

    Y_UNIT_TEST(RequiredChecksumsDeclinePlainWriteWithoutChecksums) {
        TTestContext ctx;
        const TDiskHandle disk = ctx.CreateDDisk(53, 1);
        NDDisk::TQueryCredentials creds = Connect(ctx, disk.ServiceId, 95, 1);
        const NDDisk::TBlockSelector selector{3, 0, BlockSize};

        auto write = std::make_unique<NDDisk::TEvWrite>(
            creds, selector, NDDisk::TWriteInstruction(0));
        write->AddPayload(MakeAlignedRope(MakeData('S', BlockSize)));
        auto result = SendToDDiskAndWait<NDDisk::TEvWriteResult>(
            ctx, disk.ServiceId, write.release());
        AssertStatus(result, TReplyStatus::INCORRECT_REQUEST);
        AssertNoDiskWrite(ctx, {disk.PDiskEdge});
        UNIT_ASSERT_VALUES_EQUAL(GetChecksumCounter(ctx, disk, "WritesWithoutChecksums")->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(GetChecksumCounter(ctx, disk, "ChecksumMismatch")->Val(), 0);
    }

    Y_UNIT_TEST(ChecksumsDisabledAcceptsDirectWritesAndReturnsNoChecksums) {
        TTestContext ctx;
        NDDisk::TDDiskConfig config;
        config.EnableChecksums = false;
        const TDiskHandle disk = ctx.CreateDDisk(53, 2, config, 20u << 20);
        NDDisk::TQueryCredentials creds = Connect(ctx, disk.ServiceId, 96, 1);
        TFakeDiskStorage storage;

        auto unallocatedRead =
            SendToDDiskAndWait<NDDisk::TEvReadResult>(
                ctx,
                disk.ServiceId,
                new NDDisk::TEvRead(
                    creds,
                    {99, 0, BlockSize},
                    NDDisk::TReadInstruction(true)));
        AssertDirectRead(
            unallocatedRead,
            TString(BlockSize, '\0'),
            {});

        const TString firstPayload = MakeData('D', BlockSize);
        auto firstWrite = std::make_unique<NDDisk::TEvWrite>(
            creds, NDDisk::TBlockSelector(3, 0, BlockSize),
            NDDisk::TWriteInstruction(0));
        firstWrite->AddPayload(MakeAlignedRope(firstPayload));
        UNIT_ASSERT_VALUES_EQUAL(firstWrite->Record.ChecksumsSize(), 0u);
        SendToDDisk(ctx, disk.ServiceId, firstWrite.release());
        AssertStatus(ctx.CompleteDirectWrite(disk, storage), TReplyStatus::OK);

        const TString secondPayload = MakeData('E', BlockSize);
        auto secondWrite = std::make_unique<NDDisk::TEvWrite>(
            creds, NDDisk::TBlockSelector(3, BlockSize, BlockSize),
            NDDisk::TWriteInstruction(0));
        secondWrite->AddPayloadThenChecksum(MakeAlignedRope(secondPayload));
        secondWrite->Record.SetChecksums(
            0, secondWrite->Record.GetChecksums(0) + 1);
        SendToDDisk(ctx, disk.ServiceId, secondWrite.release());
        AssertStatus(ctx.CompleteDirectWrite(disk, storage), TReplyStatus::OK);

        auto firstRead = ReadDirect(
            ctx, disk, storage, creds, 3, 0, BlockSize);
        AssertDirectRead(firstRead, firstPayload, {});
        auto secondRead = ReadDirect(
            ctx, disk, storage, creds, 3, BlockSize, BlockSize);
        AssertDirectRead(secondRead, secondPayload, {});
        auto unwrittenRead = ReadDirect(
            ctx, disk, storage, creds, 3, 2 * BlockSize, BlockSize);
        AssertDirectRead(unwrittenRead, TString(BlockSize, '\0'), {});

        UNIT_ASSERT_VALUES_EQUAL(
            GetChecksumCounter(ctx, disk, "WritesWithoutChecksums")->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(
            GetChecksumCounter(ctx, disk, "ChecksumMismatch")->Val(), 0);
    }

    Y_UNIT_TEST(ChecksumsDisabledFirstWriteReplyWaitsForChunkCommit) {
        using TChunkMapLogRecord =
            NKikimrBlobStorage::NDDisk::NInternal::TChunkMapLogRecord;

        TTestContext ctx;
        NDDisk::TDDiskConfig config;
        config.EnableChecksums = false;
        const TDiskHandle disk = ctx.CreateDDisk(53, 4, config, 4u << 20);
        NDDisk::TQueryCredentials creds = Connect(ctx, disk.ServiceId, 98, 1);

        auto write = std::make_unique<NDDisk::TEvWrite>(
            creds,
            NDDisk::TBlockSelector(5, 0, BlockSize),
            NDDisk::TWriteInstruction(0));
        write->AddPayload(MakeAlignedRope(MakeData('C', BlockSize)));
        SendToDDisk(ctx, disk.ServiceId, write.release());

        auto firstLog = ctx.WaitPDiskRequest<NPDisk::TEvLog>(disk);
        auto secondLog = ctx.WaitPDiskRequest<NPDisk::TEvLog>(disk);
        auto parse = [](TEventHandle<NPDisk::TEvLog>& log) {
            TChunkMapLogRecord record;
            UNIT_ASSERT(record.ParseFromArray(
                log.Get()->Data.data(), log.Get()->Data.size()));
            return record;
        };
        const auto firstRecord = parse(*firstLog);
        const auto secondRecord = parse(*secondLog);
        auto* increment = firstRecord.HasIncrement()
            ? firstLog.get()
            : secondLog.get();
        auto* snapshot = firstRecord.HasSnapshot()
            ? firstLog.get()
            : secondLog.get();
        UNIT_ASSERT(firstRecord.HasIncrement() || secondRecord.HasIncrement());
        UNIT_ASSERT(firstRecord.HasSnapshot() || secondRecord.HasSnapshot());
        UNIT_ASSERT(parse(*increment).GetChecksumsDisabled());
        UNIT_ASSERT(parse(*snapshot).GetChecksumsDisabled());

        // Allocation drains the reserve below its target and requests a refill.
        // Holding that request is safe: it is unrelated to committing this chunk.
        auto refill = ctx.WaitPDiskRequest<NPDisk::TEvChunkReserve>(disk);
        Y_UNUSED(refill);

        auto dataWrite = ctx.WaitPDiskRequest<NPDisk::TEvChunkWriteRaw>(disk);
        ctx.SendPDiskResponse(
            disk,
            *dataWrite,
            new NPDisk::TEvChunkWriteRawResult(NKikimrProto::OK, ""));
        ctx.SendPDiskResponse(
            disk,
            *snapshot,
            [&] {
                auto result = std::make_unique<NPDisk::TEvLogResult>(
                    NKikimrProto::OK, 0, "", 0);
                result->Results.emplace_back(
                    snapshot->Get()->Lsn, snapshot->Get()->Cookie);
                return result.release();
            }());

        TActorId sentinel =
            ctx.Runtime.AllocateEdgeActor(NodeId, __FILE__, __LINE__);
        ctx.Runtime.Send(
            new IEventHandle(sentinel, ctx.Edge, new TEvents::TEvWakeup()),
            NodeId);
        auto beforeCommit =
            ctx.Runtime.WaitForEdgeActorEvent({ctx.Edge, sentinel});
        UNIT_ASSERT_VALUES_EQUAL_C(
            beforeCommit->Recipient,
            sentinel,
            "write reply must wait for the data-chunk commit record");

        ctx.SendPDiskResponse(
            disk,
            *increment,
            [&] {
                auto result = std::make_unique<NPDisk::TEvLogResult>(
                    NKikimrProto::OK, 0, "", 0);
                result->Results.emplace_back(
                    increment->Get()->Lsn, increment->Get()->Cookie);
                return result.release();
            }());
        AssertStatus(
            WaitFromDDisk<NDDisk::TEvWriteResult>(ctx),
            TReplyStatus::OK);
    }

    Y_UNIT_TEST(ChecksumsDisabledPersistentBufferRejectsUnalignedSelectors) {
        TTestContext ctx;
        NDDisk::TDDiskConfig config;
        config.EnableChecksums = false;
        const TDiskHandle disk = ctx.CreateDDisk(53, 3, config, 4u << 20);
        NDDisk::TQueryCredentials creds =
            Connect(ctx, disk.PBServiceId, 97, 1);

        const std::array<NDDisk::TBlockSelector, 2> selectors{{
            {4, 1, BlockSize},
            {4, 0, BlockSize - 1},
        }};
        ui64 lsn = 1;
        for (const auto& selector : selectors) {
            auto write = std::make_unique<NDDisk::TEvWritePersistentBuffer>(
                creds, selector, lsn++, NDDisk::TWriteInstruction(0));
            write->AddPayload(MakeAlignedRope(MakeData('U', selector.Size)));

            auto result = SendToDDiskAndWait<NDDisk::TEvWritePersistentBufferResult>(
                ctx, disk.PBServiceId, write.release());
            AssertStatus(result, TReplyStatus::INCORRECT_REQUEST);
        }

        AssertNoDiskWrite(ctx, {disk.PDiskEdge});
    }

    Y_UNIT_TEST(ChecksumsDisabledPersistentBufferDropsAttachedChecksums) {
        TTestContext ctx;
        NDDisk::TDDiskConfig config;
        config.EnableChecksums = false;
        const TDiskHandle disk = ctx.CreateDDisk(53, 3, config, 4u << 20);
        NDDisk::TQueryCredentials creds =
            Connect(ctx, disk.PBServiceId, 97, 1);

        const ui64 lsn = 1;
        const TString payload = MakeData('P', BlockSize);
        const NDDisk::TBlockSelector selector{4, 0, BlockSize};
        auto makeWrite = [&] {
            auto write = std::make_unique<NDDisk::TEvWritePersistentBuffer>(
                creds, selector, lsn, NDDisk::TWriteInstruction(0));
            write->AddPayloadThenChecksum(TRope(payload));
            write->Record.SetChecksums(0, write->Record.GetChecksums(0) + 1);
            return write;
        };
        SendToDDisk(ctx, disk.PBServiceId, makeWrite().release());

        auto raw = ctx.WaitPDiskRequest<NPDisk::TEvChunkWriteRaw>(disk);
        ctx.SendPDiskResponse(
            disk, *raw,
            new NPDisk::TEvChunkWriteRawResult(NKikimrProto::OK, ""));
        AssertStatus(
            WaitFromDDisk<NDDisk::TEvWritePersistentBufferResult>(ctx),
            TReplyStatus::OK);

        auto readResult =
            SendToDDiskAndWait<NDDisk::TEvReadPersistentBufferResult>(
                ctx,
                disk.PBServiceId,
                new NDDisk::TEvReadPersistentBuffer(
                    creds, selector, lsn, 1, {true}));
        AssertStatus(readResult, TReplyStatus::OK);
        UNIT_ASSERT_VALUES_EQUAL(
            readResult->Get()->GetPayload(0).ConvertToString(), payload);
        UNIT_ASSERT_VALUES_EQUAL(readResult->Get()->Record.ChecksumsSize(), 0u);

        AssertStatus(SendToDDiskAndWait<NDDisk::TEvWritePersistentBufferResult>(
            ctx, disk.PBServiceId, makeWrite().release()), TReplyStatus::OK);
    }

    Y_UNIT_TEST(ChecksumsDisabledMultiPersistentBufferDropsChecksums) {
        TTestContext ctx;
        NDDisk::TDDiskConfig config;
        config.EnableChecksums = false;
        const TDiskHandle disk1 =
            ctx.CreateDDisk(53, 5, config, 4u << 20);
        const TDiskHandle disk2 =
            ctx.CreateDDisk(54, 6, config, 4u << 20);
        NDDisk::TQueryCredentials creds =
            Connect(ctx, disk1.PBServiceId, 99, 1);
        Connect(ctx, disk2.PBServiceId, 99, 1);

        const ui64 lsn = 1;
        const TString payload = MakeData('B', BlockSize);
        const NDDisk::TBlockSelector selector{6, 0, BlockSize};
        const std::vector<std::tuple<ui32, ui32, ui32>> pbs{
            {NodeId, disk1.PDiskId, disk1.SlotId},
            {NodeId, disk2.PDiskId, disk2.SlotId},
        };
        auto write = std::make_unique<NDDisk::TEvWritePersistentBuffers>(
            creds,
            selector,
            lsn,
            NDDisk::TWriteInstruction(0),
            pbs,
            1000);
        write->AddPayloadThenChecksum(TRope(payload));
        write->Record.SetChecksums(0, write->Record.GetChecksums(0) + 1);
        SendToDDisk(ctx, disk1.PBServiceId, write.release());

        for (const auto& disk : {disk1, disk2}) {
            auto raw =
                ctx.WaitPDiskRequest<NPDisk::TEvChunkWriteRaw>(disk);
            ctx.SendPDiskResponse(
                disk,
                *raw,
                new NPDisk::TEvChunkWriteRawResult(
                    NKikimrProto::OK, ""));
        }

        auto result =
            WaitFromDDisk<NDDisk::TEvWritePersistentBuffersResult>(ctx);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Record.ResultSize(), 2);
        for (const auto& item : result->Get()->Record.GetResult()) {
            UNIT_ASSERT_EQUAL(
                static_cast<TReplyStatus::E>(
                    item.GetResult().GetStatus()),
                TReplyStatus::OK);
        }

        for (const auto& disk : {disk1, disk2}) {
            auto diskCreds =
                Connect(ctx, disk.PBServiceId, creds.TabletId, 1);
            auto readResult =
                SendToDDiskAndWait<NDDisk::TEvReadPersistentBufferResult>(
                    ctx,
                    disk.PBServiceId,
                    new NDDisk::TEvReadPersistentBuffer(
                        diskCreds, selector, lsn, 1, {true}));
            AssertStatus(readResult, TReplyStatus::OK);
            UNIT_ASSERT_VALUES_EQUAL(
                readResult->Get()->GetPayload(0).ConvertToString(),
                payload);
            UNIT_ASSERT_VALUES_EQUAL(
                readResult->Get()->Record.ChecksumsSize(),
                0u);
        }
    }

    // 9. Persistence: a PB write carrying sender checksums stores them, and an in-memory read
    // (record still cached, no restart) returns exactly those checksums, in order, alongside the
    // original payload.
    Y_UNIT_TEST(SinglePBWriteWithChecksumsReadBackInMemory) {
        TTestContext ctx;
        const TDiskHandle disk = ctx.CreateDDisk(60, 1);
        NDDisk::TQueryCredentials creds = Connect(ctx, disk.PBServiceId, 110, 1);

        const ui64 lsn = 1;
        const TString payload = MakeData('Z', 2 * BlockSize);
        const NDDisk::TBlockSelector selector{5, 0, 2 * BlockSize};

        auto write = std::make_unique<NDDisk::TEvWritePersistentBuffer>(creds, selector, lsn, NDDisk::TWriteInstruction(0));
        write->AddPayloadThenChecksum(TRope(payload));
        const std::vector<ui64> expectedChecksums(write->Record.GetChecksums().begin(), write->Record.GetChecksums().end());
        UNIT_ASSERT_VALUES_EQUAL(expectedChecksums.size(), 2u);

        SendToDDisk(ctx, disk.PBServiceId, write.release());

        auto pbWriteRaw = ctx.WaitPDiskRequest<NPDisk::TEvChunkWriteRaw>(disk);
        ctx.SendPDiskResponse(disk, *pbWriteRaw, new NPDisk::TEvChunkWriteRawResult(NKikimrProto::OK, ""));

        auto writeResult = WaitFromDDisk<NDDisk::TEvWritePersistentBufferResult>(ctx);
        AssertStatus(writeResult, TReplyStatus::OK);

        auto readResult = SendToDDiskAndWait<NDDisk::TEvReadPersistentBufferResult>(
            ctx, disk.PBServiceId, new NDDisk::TEvReadPersistentBuffer(creds, selector, lsn, 1, {true}));
        AssertStatus(readResult, TReplyStatus::OK);
        UNIT_ASSERT_VALUES_EQUAL(readResult->Get()->GetPayload(0).ConvertToString(), payload);
        UNIT_ASSERT_VALUES_EQUAL(static_cast<ui32>(readResult->Get()->Record.ChecksumsSize()), expectedChecksums.size());
        for (ui32 i = 0; i < expectedChecksums.size(); ++i) {
            UNIT_ASSERT_VALUES_EQUAL(readResult->Get()->Record.GetChecksums(i), expectedChecksums[i]);
        }
    }

    // 10. Persistence across restart, both the direct (non-batch) write path and the batched write
    // path: record A is written directly, B and C are accumulated into a single batch header
    // sector while A's disk write is in-flight. All three carry sender checksums. After a
    // simulated restart (StartingPoints replay from a fresh DDisk instance), all three records
    // must be listed and readable with the same checksums that were originally sent.
    Y_UNIT_TEST(WritesWithChecksumsAndBatchSurviveRestart) {
        TTestContext ctx;

        const TDiskHandle disk1 = ctx.CreateDDisk(61, 1);
        NDDisk::TQueryCredentials creds1 = Connect(ctx, disk1.PBServiceId, 111, 1);

        const ui64 lsnA = 1;
        const ui64 lsnB = 77;
        const ui64 lsnC = 88;
        const TString payloadA = MakeData('A', BlockSize);
        const TString payloadB = MakeData('B', BlockSize);
        const TString payloadC = MakeData('C', BlockSize);
        const NDDisk::TBlockSelector selectorA{1, 0, BlockSize};
        const NDDisk::TBlockSelector selectorB{2, 0, BlockSize};
        const NDDisk::TBlockSelector selectorC{3, 0, BlockSize};

        // Accumulate all raw PDisk writes into per-chunk buffers so we can feed them back to
        // disk2 during restore.
        auto chunkBufs = ctx.RegistrationImages.at(disk1.PBServiceId);
        auto captureWrite = [&](const std::unique_ptr<TEventHandle<NPDisk::TEvChunkWriteRaw>>& raw) {
            const ui32 chunkIdx = raw->Get()->ChunkIdx;
            const ui32 offset   = raw->Get()->Offset;
            TString written = raw->Get()->Data.ConvertToString();
            if (chunkBufs.find(chunkIdx) == chunkBufs.end()) {
                chunkBufs[chunkIdx] = TString(TTestContext::ChunkSize, '\0');
            }
            UNIT_ASSERT_C(offset + written.size() <= TTestContext::ChunkSize, "Write exceeds chunk size");
            memcpy(chunkBufs[chunkIdx].Detach() + offset, written.data(), written.size());
        };

        std::vector<ui64> checksumsA, checksumsB, checksumsC;

        // Step 1: send A, keep its PDisk write pending so B and C enter the batch path.
        {
            auto write = std::make_unique<NDDisk::TEvWritePersistentBuffer>(
                creds1, selectorA, lsnA, NDDisk::TWriteInstruction(0));
            write->AddPayloadThenChecksum(TRope(payloadA));
            checksumsA.assign(write->Record.GetChecksums().begin(), write->Record.GetChecksums().end());
            SendToDDisk(ctx, disk1.PBServiceId, write.release());
        }
        auto rawA = ctx.WaitPDiskRequest<NPDisk::TEvChunkWriteRaw>(disk1);
        const TActorId disk1ActorId = rawA->Sender;
        captureWrite(rawA);

        // Step 2/3: B and C accumulate into the same batch while A is in-flight.
        {
            auto write = std::make_unique<NDDisk::TEvWritePersistentBuffer>(
                creds1, selectorB, lsnB, NDDisk::TWriteInstruction(0));
            write->AddPayloadThenChecksum(TRope(payloadB));
            checksumsB.assign(write->Record.GetChecksums().begin(), write->Record.GetChecksums().end());
            SendToDDisk(ctx, disk1.PBServiceId, write.release());
        }
        {
            auto write = std::make_unique<NDDisk::TEvWritePersistentBuffer>(
                creds1, selectorC, lsnC, NDDisk::TWriteInstruction(0));
            write->AddPayloadThenChecksum(TRope(payloadC));
            checksumsC.assign(write->Record.GetChecksums().begin(), write->Record.GetChecksums().end());
            SendToDDisk(ctx, disk1.PBServiceId, write.release());
        }

        // Step 4: complete A.
        ctx.SendPDiskResponse(disk1, *rawA, new NPDisk::TEvChunkWriteRawResult(NKikimrProto::OK, ""));
        auto wrA = WaitFromDDisk<NDDisk::TEvWritePersistentBufferResult>(ctx);
        AssertStatus(wrA, TReplyStatus::OK);

        // Step 5: wakeup fires -> combined write for B and C (header + B data + C data).
        auto rawBC = ctx.WaitPDiskRequest<NPDisk::TEvChunkWriteRaw>(disk1);
        UNIT_ASSERT_VALUES_EQUAL_C(rawBC->Get()->Data.size(), 3 * BlockSize,
            "Combined write must contain header + B data + C data (3 sectors)");
        captureWrite(rawBC);

        const ui64 actualUniqueId = [&]() -> ui64 {
            const TString& buf = chunkBufs[rawBC->Get()->ChunkIdx];
            const auto* hdr = reinterpret_cast<const NDDisk::TPersistentBufferHeader*>(buf.data() + rawBC->Get()->Offset);
            UNIT_ASSERT_VALUES_EQUAL_C(hdr->BatchSize, 2u, "Header must record BatchSize=2 for B and C");
            UNIT_ASSERT_VALUES_EQUAL_C(hdr->Version, 1u,
                "Header Version must be 1 when any record in the batch carries payload checksums");
            return hdr->PersistentBufferUniqueId;
        }();
        UNIT_ASSERT_C(actualUniqueId != 0, "PersistentBufferUniqueId must not be zero");

        // Rewrite the independently stored record A as a valid version-0 record (no
        // HAS_PAYLOAD_CHECKSUMS flag, i.e. sender supplied no payload checksums for it). Its
        // payload remains readable after restore. The header checksum below is recomputed with
        // the current on-disk formula (CalculateRawChecksum(sector, HeaderDataSize) ^ uniqueId);
        // this fixture does not model the pre-this-PR on-disk format, since backward
        // compatibility with data written by older binaries is not maintained.
        {
            TString& chunk = chunkBufs[rawA->Get()->ChunkIdx];
            char* sector = chunk.Detach() + rawA->Get()->Offset;
            auto* header =
                reinterpret_cast<NDDisk::TPersistentBufferHeader*>(sector);
            auto* record = reinterpret_cast<
                NDDisk::TPersistentBufferLsnRecordHeader*>(
                    sector + sizeof(NDDisk::TPersistentBufferHeader));
            UNIT_ASSERT(
                record->Flags
                & NDDisk::TPersistentBufferLsnRecordHeader::
                    HAS_PAYLOAD_CHECKSUMS);
            record->Flags =
                NDDisk::TPersistentBufferLsnRecordHeader::NONE;
            header->Version = 0;
            header->Checksum = 0;
            // Dropping HAS_PAYLOAD_CHECKSUMS also drops the trailing per-sector payload checksum
            // (one ui64) that used to be part of the checksummed prefix.
            header->HeaderDataSize -= sizeof(ui64);

            header->Checksum = NDDisk::CalculateRawChecksum(sector, header->HeaderDataSize)
                ^ header->PersistentBufferUniqueId;
        }
        checksumsA.clear();

        // Step 6: complete the combined write -> B and C both reply.
        ctx.SendPDiskResponse(disk1, *rawBC, new NPDisk::TEvChunkWriteRawResult(NKikimrProto::OK, ""));
        auto wrB = WaitFromDDisk<NDDisk::TEvWritePersistentBufferResult>(ctx);
        AssertStatus(wrB, TReplyStatus::OK);
        auto wrC = WaitFromDDisk<NDDisk::TEvWritePersistentBufferResult>(ctx);
        AssertStatus(wrC, TReplyStatus::OK);

        std::vector<ui32> pbChunkIds;
        for (ui32 i = 0; i < PersistentBufferInitChunks; ++i) {
            pbChunkIds.push_back(disk1.FirstChunkId + i);
        }

        // Phase 2: restart with instance 2 (same PDiskId, same UniqueId).
        std::optional<TActorId> disk2PdiskEdge;
        std::optional<TActorId> destinationPdiskEdge;
        bool sawDestinationPersistence = false;
        ctx.Runtime.FilterFunction = [&](ui32 /*nodeId*/, std::unique_ptr<IEventHandle>& ev) -> bool {
            // Both the old and restored buffer periodically refresh free space.
            if (ev->GetTypeRewrite() == NPDisk::TEvCheckSpace::EventType
                    && (ev->Sender == disk1ActorId
                        || (disk2PdiskEdge && ev->GetRecipientRewrite() == *disk2PdiskEdge))) {
                ctx.Runtime.Send(new IEventHandle(ev->Sender, ev->GetRecipientRewrite(),
                    new NPDisk::TEvCheckSpaceResult(NKikimrProto::OK, 0, 0, 0, 0, 0, 0, 0, "", 0),
                    0, ev->Cookie), NodeId);
                return false;
            }
            if (ev->Sender == disk1ActorId) {
                return false;
            }
            if (destinationPdiskEdge
                    && ev->GetRecipientRewrite() == *destinationPdiskEdge
                    && (ev->GetTypeRewrite()
                            == NPDisk::TEvChunkWriteRaw::EventType
                        || ev->GetTypeRewrite()
                            == NPDisk::TEvLog::EventType)) {
                sawDestinationPersistence = true;
            }
            if (disk2PdiskEdge &&
                    ev->GetTypeRewrite() == NPDisk::TEvChunkReadRaw::EventType &&
                    ev->GetRecipientRewrite() == *disk2PdiskEdge) {
                auto* req = ev->Get<NPDisk::TEvChunkReadRaw>();
                const ui32 chunkIdx = req->ChunkIdx;
                const ui32 offset   = req->Offset;
                const ui32 size     = req->Size;
                auto it = chunkBufs.find(chunkIdx);
                TString slice(size, '\0');
                if (it != chunkBufs.end()) {
                    const TString& buf = it->second;
                    UNIT_ASSERT_C(offset + size <= buf.size(), "Read request out of chunk bounds");
                    memcpy(slice.Detach(), buf.data() + offset, size);
                }
                ctx.Runtime.Send(new IEventHandle(ev->Sender, *disk2PdiskEdge,
                    new NPDisk::TEvChunkReadRawResult(TRope(slice)),
                    0, ev->Cookie), NodeId);
                return false;
            }
            return true;
        };

        const TDiskHandle disk2 = ctx.CreateDDiskWithRestoredChunkData(
            61, 1,
            pbChunkIds,
            /*oldUniqueId=*/actualUniqueId - 1,
            chunkBufs);
        disk2PdiskEdge = disk2.PDiskEdge;

        NDDisk::TQueryCredentials creds2 = Connect(ctx, disk2.PBServiceId, 111, 1);

        auto listResult = SendToDDiskAndWait<NDDisk::TEvListPersistentBufferResult>(
            ctx, disk2.PBServiceId, new NDDisk::TEvListPersistentBuffer(creds2));
        AssertStatus(listResult, TReplyStatus::OK);
        UNIT_ASSERT_VALUES_EQUAL_C(listResult->Get()->Record.RecordsSize(), 3,
            "Records A, B and C must all be restored after restart");

        auto checkRead = [&](const NDDisk::TBlockSelector& selector, ui64 lsn, const TString& payload,
                const std::vector<ui64>& expectedChecksums, const TString& label) {
            auto read = SendToDDiskAndWait<NDDisk::TEvReadPersistentBufferResult>(
                ctx, disk2.PBServiceId, new NDDisk::TEvReadPersistentBuffer(creds2, selector, lsn, 1, {true}));
            AssertStatus(read, TReplyStatus::OK);
            UNIT_ASSERT_VALUES_EQUAL_C(read->Get()->GetPayload(0).ConvertToString(), payload,
                TStringBuilder() << label << ": restored payload must match");
            UNIT_ASSERT_VALUES_EQUAL_C(static_cast<ui32>(read->Get()->Record.ChecksumsSize()), expectedChecksums.size(),
                TStringBuilder() << label << ": checksum count mismatch after restore");
            for (ui32 i = 0; i < expectedChecksums.size(); ++i) {
                UNIT_ASSERT_VALUES_EQUAL_C(read->Get()->Record.GetChecksums(i), expectedChecksums[i],
                    TStringBuilder() << label << ": checksum " << i << " mismatch after restore");
            }
        };

        checkRead(selectorA, lsnA, payloadA, checksumsA, "record A (non-batch)");
        checkRead(selectorB, lsnB, payloadB, checksumsB, "record B (batched)");
        checkRead(selectorC, lsnC, payloadC, checksumsC, "record C (batched)");

        // Legacy data may still be read, but it cannot be used as a source for a new
        // checksum-mandatory DDisk write.
        const TDiskHandle destination = ctx.CreateDDisk(75, 1);
        destinationPdiskEdge = destination.PDiskEdge;
        const NDDisk::TQueryCredentials destinationCreds =
            Connect(ctx, destination.ServiceId, 111, 1);
        auto sync = std::make_unique<NDDisk::TEvSync>(destinationCreds);
        sync->AddSegmentFromPB(
            {NodeId, disk2.PDiskId, disk2.SlotId},
            *creds2.DDiskInstanceGuid,
            selectorA,
            lsnA,
            creds2.Generation);
        auto syncResult = SendToDDiskAndWait<NDDisk::TEvSyncResult>(
            ctx, destination.ServiceId, sync.release());
        AssertStatus(syncResult, TReplyStatus::ERROR);
        UNIT_ASSERT_VALUES_EQUAL(
            syncResult->Get()->Record.SegmentResultsSize(), 1);
        UNIT_ASSERT(
            static_cast<TReplyStatus::E>(
                syncResult->Get()->Record.GetSegmentResults(0).GetStatus())
            == TReplyStatus::INCORRECT_REQUEST);
        UNIT_ASSERT(!sawDestinationPersistence);
    }

    // 11. Signature-correction sector: the sender's checksum is validated over, and must be
    // persisted as, the ORIGINAL payload bytes -- even though PB zeroes the colliding byte on disk
    // and restores it on read. If the checksum were ever recomputed from the on-disk (corrected)
    // bytes it would not match what the sender sent.
    Y_UNIT_TEST(SignatureCorrectionChecksumPersistedAsOriginal) {
        TTestContext ctx;
        const TDiskHandle disk = ctx.CreateDDisk(62, 1);
        NDDisk::TQueryCredentials creds = Connect(ctx, disk.PBServiceId, 112, 1);

        const ui64 lsn = 1;
        // The second data sector's first byte deliberately equals the PB header signature byte,
        // forcing TDDiskActor to zero it on disk (HasSignatureCorrection) and restore it on read.
        TString payload = MakeData('S', 2 * BlockSize);
        payload.Detach()[BlockSize] = static_cast<char>(NDDisk::TPersistentBufferHeader::PersistentBufferHeaderSignature[0]);
        const NDDisk::TBlockSelector selector{7, 0, 2 * BlockSize};

        auto write = std::make_unique<NDDisk::TEvWritePersistentBuffer>(creds, selector, lsn, NDDisk::TWriteInstruction(0));
        write->AddPayloadThenChecksum(TRope(payload));
        const std::vector<ui64> expectedChecksums(write->Record.GetChecksums().begin(), write->Record.GetChecksums().end());

        SendToDDisk(ctx, disk.PBServiceId, write.release());

        auto pbWriteRaw = ctx.WaitPDiskRequest<NPDisk::TEvChunkWriteRaw>(disk);
        // Sanity: the on-disk sector's colliding byte was actually zeroed (header sector + 2 data
        // sectors are written contiguously, so the second data sector starts at offset 2*BlockSize).
        const TString writtenData = pbWriteRaw->Get()->Data.ConvertToString();
        UNIT_ASSERT_VALUES_EQUAL(writtenData.size(), 3 * BlockSize);
        UNIT_ASSERT_VALUES_EQUAL_C(writtenData[2 * BlockSize], '\0',
            "Signature-correction must zero the colliding byte on disk");

        // The read below can use cached checksums, so also check the sender checksums in the raw write.
        const auto* header = reinterpret_cast<const NDDisk::TPersistentBufferHeader*>(writtenData.data());
        UNIT_ASSERT_VALUES_EQUAL(header->BatchSize, 1u);
        const auto* record = reinterpret_cast<const NDDisk::TPersistentBufferLsnRecordHeader*>(
            writtenData.data() + sizeof(*header));
        UNIT_ASSERT_VALUES_EQUAL(record->Size, 2 * BlockSize);
        UNIT_ASSERT(record->Flags & NDDisk::TPersistentBufferLsnRecordHeader::HAS_PAYLOAD_CHECKSUMS);
        UNIT_ASSERT_VALUES_EQUAL(expectedChecksums.size(), 2u);
        constexpr size_t checksumsOffset = sizeof(NDDisk::TPersistentBufferHeader)
            + sizeof(NDDisk::TPersistentBufferLsnRecordHeader) + 2 * sizeof(NDDisk::TPersistentBufferSectorInfo);
        UNIT_ASSERT_VALUES_EQUAL(header->HeaderDataSize, checksumsOffset + 2 * sizeof(ui64));
        for (size_t i = 0; i < expectedChecksums.size(); ++i) {
            ui64 storedChecksum;
            memcpy(&storedChecksum, writtenData.data() + checksumsOffset + i * sizeof(storedChecksum), sizeof(storedChecksum));
            UNIT_ASSERT_VALUES_EQUAL_C(storedChecksum, expectedChecksums[i], "On-disk sender checksum for sector " << i);
        }

        ctx.SendPDiskResponse(disk, *pbWriteRaw, new NPDisk::TEvChunkWriteRawResult(NKikimrProto::OK, ""));

        auto writeResult = WaitFromDDisk<NDDisk::TEvWritePersistentBufferResult>(ctx);
        AssertStatus(writeResult, TReplyStatus::OK);

        auto readResult = SendToDDiskAndWait<NDDisk::TEvReadPersistentBufferResult>(
            ctx, disk.PBServiceId, new NDDisk::TEvReadPersistentBuffer(creds, selector, lsn, 1, {true}));
        AssertStatus(readResult, TReplyStatus::OK);
        UNIT_ASSERT_VALUES_EQUAL_C(readResult->Get()->GetPayload(0).ConvertToString(), payload,
            "Original signature byte must be restored on read");
        UNIT_ASSERT_VALUES_EQUAL(static_cast<ui32>(readResult->Get()->Record.ChecksumsSize()), expectedChecksums.size());
        for (ui32 i = 0; i < expectedChecksums.size(); ++i) {
            UNIT_ASSERT_VALUES_EQUAL_C(readResult->Get()->Record.GetChecksums(i), expectedChecksums[i],
                "Read must return the sender's original checksum");
        }
    }

    Y_UNIT_TEST(PersistentBufferSectorChecksumsReuseOnlyUnmodifiedPayload) {
        struct TChecksumMode {
            bool Enabled;
            bool Attached;
            bool Wrong;
        };
        const TChecksumMode checksumModes[] = {
            {.Enabled = false, .Attached = false, .Wrong = false},
            {.Enabled = true, .Attached = true, .Wrong = false},
            {.Enabled = true, .Attached = true, .Wrong = true},
            {.Enabled = false, .Attached = true, .Wrong = true},
        };
        for (bool batching : {false, true}) {
            // With verification disabled, deliberately different supplied checksums make
            // recomputation observable. The corrected sector must still hash its disk bytes.
            for (const auto& mode : checksumModes) {
                const bool retryBatchedWrite = !mode.Enabled && mode.Attached;
                if (retryBatchedWrite && !batching) {
                    continue;
                }
                TTestContext ctx;
                NDDisk::TDDiskConfig config;
                config.EnableChecksums = mode.Enabled;
                NDDisk::TPersistentBufferFormat format;
                format.EnableWritesBatching = batching;
                const auto disk = ctx.CreateDDisk(92, 1, config, TTestContext::ChunkSize, format);
                const auto creds = Connect(ctx, disk.PBServiceId, 192, 1);
                auto sendWrite = [&](ui64 lsn, const TString& data) {
                    auto event = std::make_unique<NDDisk::TEvWritePersistentBuffer>(
                        creds, NDDisk::TBlockSelector{1, 0, static_cast<ui32>(data.size())}, lsn,
                        NDDisk::TWriteInstruction(0));
                    TRope rope(data.substr(0, 17));
                    rope.Insert(rope.End(), TRope(data.substr(17)));
                    if (mode.Attached) {
                        event->AddPayloadThenChecksum(std::move(rope));
                        if (mode.Wrong && lsn == 2) {
                            for (ui32 i = 0; i < static_cast<ui32>(event->Record.ChecksumsSize()); ++i) {
                                event->Record.SetChecksums(i, event->Record.GetChecksums(i) ^ 0x123456789abcdef0ull);
                            }
                        }
                    } else {
                        event->AddPayload(std::move(rope));
                    }
                    SendToDDisk(ctx, disk.PBServiceId, event.release());
                };
                std::unique_ptr<TEventHandle<NPDisk::TEvChunkWriteRaw>> held;
                if (batching) {
                    sendWrite(1, MakeData('A', BlockSize));
                    held = ctx.WaitPDiskRequest<NPDisk::TEvChunkWriteRaw>(disk);
                }
                TString payload = MakeData('B', BlockSize) + MakeData('C', BlockSize) + MakeData('D', BlockSize);
                payload.Detach()[BlockSize] = static_cast<char>(NDDisk::TPersistentBufferHeader::PersistentBufferHeaderSignature[0]);
                sendWrite(2, payload);
                if (held) {
                    // Process the target request before releasing the write that forces batching.
                    const auto actorId = ctx.Runtime.GetNode(NodeId)->ActorSystem->LookupLocalService(disk.PBServiceId);
                    bool queued = false;
                    ui32 events = 0;
                    ctx.Runtime.Sim([&] {
                        ctx.Runtime.WrapInActorContext(actorId, [&](IActor* actor) {
                            queued = static_cast<NDDisk::TDDiskActor*>(actor)->PersistentBufferBatchWriteCookie != 0;
                        });
                        return !queued && ++events < 1000;
                    });
                    UNIT_ASSERT_C(queued, "Target write did not enter the batch queue");
                    ctx.SendPDiskResponse(disk, *held, new NPDisk::TEvChunkWriteRawResult(NKikimrProto::OK, ""));
                    AssertStatus(WaitFromDDisk<NDDisk::TEvWritePersistentBufferResult>(ctx), TReplyStatus::OK);
                }
                auto raw = ctx.WaitPDiskRequest<NPDisk::TEvChunkWriteRaw>(disk);
                TString bytes = raw->Get()->Data.ConvertToString();
                UNIT_ASSERT_VALUES_EQUAL(bytes.size(), 4 * BlockSize);
                const auto* header = reinterpret_cast<const NDDisk::TPersistentBufferHeader*>(bytes.data());
                const auto* locations = reinterpret_cast<const NDDisk::TPersistentBufferSectorInfo*>(
                    bytes.data() + sizeof(*header) + sizeof(NDDisk::TPersistentBufferLsnRecordHeader));
                const auto supplied = CalculateChecksums(payload);
                for (ui32 i = 0; i < 3; ++i) {
                    UNIT_ASSERT_VALUES_EQUAL(locations[i].HasSignatureCorrection, i == 1);
                    ui64 expected = NDDisk::CalculateRawChecksum(bytes.data() + (i + 1) * BlockSize, BlockSize);
                    if (mode.Enabled && i != 1) {
                        expected = supplied[i] ^ (mode.Wrong ? 0x123456789abcdef0ull : 0);
                    }
                    UNIT_ASSERT_VALUES_EQUAL(locations[i].Checksum, expected ^ header->PersistentBufferUniqueId);
                }
                UNIT_ASSERT_VALUES_EQUAL(bytes[2 * BlockSize], '\0');
                const ui64 storedHeaderChecksum = header->Checksum;
                const ui64 uniqueId = header->PersistentBufferUniqueId;
                const ui32 headerSize = header->HeaderDataSize;
                reinterpret_cast<NDDisk::TPersistentBufferHeader*>(bytes.Detach())->Checksum = 0;
                UNIT_ASSERT_VALUES_EQUAL(storedHeaderChecksum,
                    NDDisk::CalculateRawChecksum(bytes.data(), headerSize) ^ uniqueId);
                ctx.SendPDiskResponse(disk, *raw, new NPDisk::TEvChunkWriteRawResult(NKikimrProto::OK, ""));
                AssertStatus(WaitFromDDisk<NDDisk::TEvWritePersistentBufferResult>(ctx), TReplyStatus::OK);
                if (retryBatchedWrite) {
                    // Keep a write in flight so a retry of the batched record also takes the batch path.
                    sendWrite(3, MakeData('A', BlockSize));
                    held = ctx.WaitPDiskRequest<NPDisk::TEvChunkWriteRaw>(disk);
                    sendWrite(2, payload);
                    AssertStatus(WaitFromDDisk<NDDisk::TEvWritePersistentBufferResult>(ctx), TReplyStatus::OK);
                    ctx.SendPDiskResponse(disk, *held, new NPDisk::TEvChunkWriteRawResult(NKikimrProto::OK, ""));
                    AssertStatus(WaitFromDDisk<NDDisk::TEvWritePersistentBufferResult>(ctx), TReplyStatus::OK);
                }
            }
        }
    }

    // Same-LSN duplicates that differ only in a signature-corrected byte (issue #62444). A data sector
    // whose first byte equals the PB header signature byte (0xF9) is stored with that byte zeroed and
    // HasSignatureCorrection set, and its sector checksum is computed over the zeroed bytes. A sector
    // that starts with 0x00 and has the same remaining bytes is stored with the same bytes and the same
    // sector checksum, so only the correction flag tells the two payloads apart. A retry that changes
    // only that byte, with correct sender checksums for its own payload, must be rejected with
    // INCORRECT_REQUEST, while identical retries are still accepted and the record keeps its payload.
    TString MakeSignatureConflictPayload(bool signatureByte) {
        TString payload = MakeData('B', BlockSize) + MakeData('C', BlockSize) + MakeData('D', BlockSize);
        // The varied byte opens the second data sector, so the duplicate check has to map payload
        // sector i to the record's Sectors[i + 1] (Sectors[0] is the header sector).
        payload.Detach()[BlockSize] = signatureByte
            ? static_cast<char>(NDDisk::TPersistentBufferHeader::PersistentBufferHeaderSignature[0])
            : '\0';
        return payload;
    }

    NDDisk::TPersistentBufferFormat MakeSignatureConflictFormat(bool batching) {
        // The fixture's default PB format, with batching selected explicitly (it is enabled by default).
        NDDisk::TPersistentBufferFormat format{256, 4, BlockSize * 128, 8, 5000, 512 * 1024};
        format.EnableWritesBatching = batching;
        return format;
    }

    class TSignatureConflictScenario {
    public:
        static constexpr ui64 Lsn = 2;
        static constexpr ui64 HolderLsn = 1;
        static constexpr ui32 Sectors = 3;
        static constexpr ui32 VariedSector = 1;

        static constexpr ui64 RecordCookie = 1;
        static constexpr ui64 IdenticalCookie = 2;
        static constexpr ui64 ConflictCookie = 3;
        static constexpr ui64 InfoCookie = 4;
        static constexpr ui64 HolderCookie = 5;
        static constexpr ui64 ReadCookie = 6;

        TTestContext Ctx;
        const TString Label;
        const bool Batching;
        const TString RecordPayload;
        const TString ConflictPayload;
        const std::vector<ui64> RecordChecksums;
        const NDDisk::TBlockSelector Selector{1, 0, Sectors * BlockSize};
        const TDiskHandle Disk;
        const NDDisk::TQueryCredentials Creds;

        TSignatureConflictScenario(ui32 pdiskId, ui64 tabletId, bool batching, bool recordHasSignatureByte,
                const TString& path)
            : Label(TStringBuilder() << path
                << ", record byte# " << (recordHasSignatureByte ? "0xF9" : "0x00")
                << ", conflicting retry byte# " << (recordHasSignatureByte ? "0x00" : "0xF9"))
            , Batching(batching)
            , RecordPayload(MakeSignatureConflictPayload(recordHasSignatureByte))
            , ConflictPayload(MakeSignatureConflictPayload(!recordHasSignatureByte))
            , RecordChecksums(CalculateChecksums(RecordPayload))
            , Disk(Ctx.CreateDDisk(pdiskId, 1, NDDisk::TDDiskConfig{}, TTestContext::ChunkSize,
                MakeSignatureConflictFormat(batching)))
            , Creds(Connect(Ctx, Disk.PBServiceId, tabletId, 1))
        {
            const auto conflictChecksums = CalculateChecksums(ConflictPayload);
            UNIT_ASSERT_C(RecordChecksums[VariedSector] != conflictChecksums[VariedSector],
                Label << ": the payloads must have different sender checksums");
        }

        void SendWrite(const NDDisk::TBlockSelector& selector, ui64 lsn, const TString& payload, ui64 cookie) {
            auto write = std::make_unique<NDDisk::TEvWritePersistentBuffer>(
                Creds, selector, lsn, NDDisk::TWriteInstruction(0));
            // Use a private copy: the PB may zero a signature byte of the request payload in place.
            write->AddPayloadThenChecksum(MakeAlignedRope(payload));
            SendToDDisk(Ctx, Disk.PBServiceId, write.release(), cookie);
        }

        void SendWrite(const TString& payload, ui64 cookie) {
            SendWrite(Selector, Lsn, payload, cookie);
        }

        void CheckWriteReply(
                IEventHandle& ev,
                std::optional<ui64> cookie,
                TReplyStatus::E status,
                const TString& what)
        {
            const ui32 type = ev.GetTypeRewrite();
            UNIT_ASSERT_C(type == NDDisk::TEvWritePersistentBufferResult::EventType,
                Label << ": expected the reply to the " << what << ", got event type# " << type);
            if (cookie) {
                UNIT_ASSERT_VALUES_EQUAL_C(ev.Cookie, *cookie, Label << ": expected the reply to the " << what);
            }
            const auto& record = ev.Get<NDDisk::TEvWritePersistentBufferResult>()->Record;
            const auto actual = static_cast<TReplyStatus::E>(record.GetStatus());
            UNIT_ASSERT_C(actual == status, Label << ": " << what
                << " actual# " << NKikimrBlobStorage::NDDisk::TReplyStatus::E_Name(actual)
                << " expected# " << NKikimrBlobStorage::NDDisk::TReplyStatus::E_Name(status)
                << " reason# " << record.GetErrorReason());
        }

        void ExpectWriteReply(ui64 cookie, TReplyStatus::E status, const TString& what) {
            std::unique_ptr<IEventHandle> ev = Ctx.Runtime.WaitForEdgeActorEvent({Ctx.Edge});
            CheckWriteReply(*ev, cookie, status, what);
        }

        // Checks the test premise on the record's disk write: it holds one header sector and only this
        // record's data sectors, and those data sectors equal the zero-first payload whichever payload the
        // record was written with. Both payloads thus have the same bytes on disk, so only the correction
        // flag tells them apart. The stored flags and sector checksums themselves are checked by
        // PersistentBufferSectorChecksumsReuseOnlyUnmodifiedPayload.
        void CheckRecordWrite(const NPDisk::TEvChunkWriteRaw& write) {
            const TString bytes = write.Data.ConvertToString();
            UNIT_ASSERT_VALUES_EQUAL_C(bytes.size(), (Sectors + 1) * BlockSize,
                Label << ": the record must be written as its header sector and data sectors");
            UNIT_ASSERT_VALUES_EQUAL_C(bytes[(VariedSector + 1) * BlockSize], '\0',
                Label << ": the varied byte must be zero on disk");
            UNIT_ASSERT_C(bytes.substr(BlockSize) == MakeSignatureConflictPayload(false),
                Label << ": the on-disk data sectors must equal the zero-first payload");
        }

        // Sends a conflicting retry and then an identical retry while the record is in flight. The PB
        // handles its mailbox in order and rejects a write synchronously, so the rejection must arrive
        // before the reply to the TEvGetPersistentBufferInfo sent last. The identical retry waits for the
        // original write. If the conflicting retry is accepted as a duplicate, it waits too, and the info
        // reply arrives first. The test then fails without waiting for a reply that cannot come. Both the
        // client and the PDisk edges are watched, so a disk request issued before these replies fails an
        // assertion; in the batched scenario it means that the record was written without batching.
        void CheckInflightRetries(const TString& stage) {
            SendWrite(ConflictPayload, ConflictCookie);
            SendWrite(RecordPayload, IdenticalCookie);
            SendToDDisk(Ctx, Disk.PBServiceId, new NDDisk::TEvGetPersistentBufferInfo(false, false), InfoCookie);

            std::unique_ptr<IEventHandle> first = Ctx.Runtime.WaitForEdgeActorEvent({Ctx.Edge, Disk.PDiskEdge});
            const ui32 firstType = first->GetTypeRewrite();
            if (first->Recipient != Ctx.Edge) {
                UNIT_ASSERT_C(!Batching || firstType != NPDisk::TEvChunkWriteRaw::EventType,
                    Label << ": the record was written without batching: its disk write was issued before the"
                        << " retries sent after it were handled, so the test premise does not hold");
                UNIT_FAIL(Label << ": unexpected PDisk request type# " << firstType
                    << " before the reply to the conflicting retry of the record " << stage);
            }
            UNIT_ASSERT_C(firstType == NDDisk::TEvWritePersistentBufferResult::EventType,
                Label << ": the conflicting retry of the record " << stage
                    << " got no immediate INCORRECT_REQUEST; it was accepted as a duplicate of the in-flight"
                    << " write, first reply type# " << firstType);
            CheckWriteReply(*first, ConflictCookie, TReplyStatus::INCORRECT_REQUEST,
                TStringBuilder() << "conflicting retry of the record " << stage);

            std::unique_ptr<IEventHandle> second = Ctx.Runtime.WaitForEdgeActorEvent({Ctx.Edge, Disk.PDiskEdge});
            const ui32 secondType = second->GetTypeRewrite();
            UNIT_ASSERT_C(second->Recipient == Ctx.Edge,
                Label << ": unexpected PDisk request type# " << secondType
                    << " before the reply to the TEvGetPersistentBufferInfo sent with the retries of the record "
                    << stage);
            UNIT_ASSERT_C(secondType == NDDisk::TEvPersistentBufferInfo::EventType,
                Label << ": the identical retry of the record " << stage
                    << " must wait for the original write, reply type# " << secondType
                    << " cookie# " << second->Cookie);
            UNIT_ASSERT_VALUES_EQUAL(second->Cookie, InfoCookie);
        }

        void ExpectRecordAndIdenticalRetryCompleted() {
            std::set<ui64> cookies;
            for (ui32 i = 0; i < 2; ++i) {
                std::unique_ptr<IEventHandle> ev = Ctx.Runtime.WaitForEdgeActorEvent({Ctx.Edge});
                CheckWriteReply(*ev, std::nullopt, TReplyStatus::OK,
                    "original write or its identical in-flight retry");
                cookies.insert(ev->Cookie);
            }
            const std::set<ui64> expected{RecordCookie, IdenticalCookie};
            UNIT_ASSERT_C(cookies == expected,
                Label << ": the original write and its identical in-flight retry must each get one reply");
        }

        void CheckCommittedRetries() {
            SendWrite(RecordPayload, IdenticalCookie);
            ExpectWriteReply(IdenticalCookie, TReplyStatus::OK, "identical retry of the committed record");
            SendWrite(ConflictPayload, ConflictCookie);
            ExpectWriteReply(ConflictCookie, TReplyStatus::INCORRECT_REQUEST,
                "conflicting retry of the committed record");
            SendWrite(RecordPayload, IdenticalCookie);
            ExpectWriteReply(IdenticalCookie, TReplyStatus::OK,
                "identical retry after the conflicting retry of the committed record");
        }

        void CheckRead() {
            SendToDDisk(Ctx, Disk.PBServiceId,
                new NDDisk::TEvReadPersistentBuffer(Creds, Selector, Lsn, 1, {true}), ReadCookie);
            auto read = WaitFromDDisk<NDDisk::TEvReadPersistentBufferResult>(Ctx);
            AssertStatus(read, TReplyStatus::OK);
            UNIT_ASSERT_C(read->Get()->GetPayload(0).ConvertToString() == RecordPayload,
                Label << ": the read must return the originally written payload");
            UNIT_ASSERT_VALUES_EQUAL_C(static_cast<ui32>(read->Get()->Record.ChecksumsSize()), RecordChecksums.size(),
                Label << ": checksum count of the read");
            for (ui32 i = 0; i < RecordChecksums.size(); ++i) {
                UNIT_ASSERT_VALUES_EQUAL_C(read->Get()->Record.GetChecksums(i), RecordChecksums[i],
                    Label << ": the read must return the original sender checksum of block " << i);
            }
        }
    };

    void RunSignatureConflictCommitted(ui32 pdiskId, ui64 tabletId, bool recordHasSignatureByte) {
        TSignatureConflictScenario scenario(pdiskId, tabletId, false, recordHasSignatureByte, "committed record");
        scenario.SendWrite(scenario.RecordPayload, TSignatureConflictScenario::RecordCookie);
        auto raw = scenario.Ctx.WaitPDiskRequest<NPDisk::TEvChunkWriteRaw>(scenario.Disk);
        scenario.CheckRecordWrite(*raw->Get());
        scenario.Ctx.SendPDiskResponse(scenario.Disk, *raw, new NPDisk::TEvChunkWriteRawResult(NKikimrProto::OK, ""));
        scenario.ExpectWriteReply(TSignatureConflictScenario::RecordCookie, TReplyStatus::OK, "original write");
        scenario.CheckCommittedRetries();
        scenario.CheckRead();
    }

    void RunSignatureConflictInflight(ui32 pdiskId, ui64 tabletId, bool recordHasSignatureByte) {
        TSignatureConflictScenario scenario(pdiskId, tabletId, false, recordHasSignatureByte, "in-flight record");
        scenario.SendWrite(scenario.RecordPayload, TSignatureConflictScenario::RecordCookie);
        // Hold the record's disk write so that the retries find it in flight.
        auto raw = scenario.Ctx.WaitPDiskRequest<NPDisk::TEvChunkWriteRaw>(scenario.Disk);
        scenario.CheckRecordWrite(*raw->Get());
        scenario.CheckInflightRetries("while its disk write is in flight");
        scenario.Ctx.SendPDiskResponse(scenario.Disk, *raw, new NPDisk::TEvChunkWriteRawResult(NKikimrProto::OK, ""));
        scenario.ExpectRecordAndIdenticalRetryCompleted();
        scenario.CheckRead();
    }

    void RunSignatureConflictBatched(ui32 pdiskId, ui64 tabletId, bool recordHasSignatureByte) {
        TSignatureConflictScenario scenario(pdiskId, tabletId, true, recordHasSignatureByte, "batched record");
        // A held unrelated write keeps a disk operation in flight, so the record enters the write batch.
        scenario.SendWrite(NDDisk::TBlockSelector{2, 0, BlockSize}, TSignatureConflictScenario::HolderLsn,
            MakeData('A', BlockSize), TSignatureConflictScenario::HolderCookie);
        auto held = scenario.Ctx.WaitPDiskRequest<NPDisk::TEvChunkWriteRaw>(scenario.Disk);
        // The record and the retries are sent back to back. A batched record has no disk write until the
        // batch flush, which the PB schedules one batching period after it queues the record, while the
        // retries are already queued at the current simulated time; so they are handled and answered
        // before the flush. A record written without batching would issue its disk write before the
        // retries are handled, and CheckInflightRetries would observe that write first.
        scenario.SendWrite(scenario.RecordPayload, TSignatureConflictScenario::RecordCookie);
        scenario.CheckInflightRetries("in the open write batch");
        scenario.Ctx.SendPDiskResponse(scenario.Disk, *held, new NPDisk::TEvChunkWriteRawResult(NKikimrProto::OK, ""));
        scenario.ExpectWriteReply(TSignatureConflictScenario::HolderCookie, TReplyStatus::OK,
            "unrelated write that kept the batch open");
        auto raw = scenario.Ctx.WaitPDiskRequest<NPDisk::TEvChunkWriteRaw>(scenario.Disk);
        scenario.CheckRecordWrite(*raw->Get());
        scenario.Ctx.SendPDiskResponse(scenario.Disk, *raw, new NPDisk::TEvChunkWriteRawResult(NKikimrProto::OK, ""));
        scenario.ExpectRecordAndIdenticalRetryCompleted();
        scenario.CheckCommittedRetries();
        scenario.CheckRead();
    }

    Y_UNIT_TEST(SignatureCorrectionDuplicateConflictCommittedSignatureFirst) {
        RunSignatureConflictCommitted(93, 193, true);
    }

    Y_UNIT_TEST(SignatureCorrectionDuplicateConflictCommittedZeroFirst) {
        RunSignatureConflictCommitted(94, 194, false);
    }

    Y_UNIT_TEST(SignatureCorrectionDuplicateConflictInflightSignatureFirst) {
        RunSignatureConflictInflight(95, 195, true);
    }

    Y_UNIT_TEST(SignatureCorrectionDuplicateConflictInflightZeroFirst) {
        RunSignatureConflictInflight(96, 196, false);
    }

    Y_UNIT_TEST(SignatureCorrectionDuplicateConflictBatchedSignatureFirst) {
        RunSignatureConflictBatched(97, 197, true);
    }

    Y_UNIT_TEST(SignatureCorrectionDuplicateConflictBatchedZeroFirst) {
        RunSignatureConflictBatched(98, 198, false);
    }

    // 12. A checksum-less PB record cannot be created, so it cannot become acknowledged legacy
    // state that later restores without checksums.
    Y_UNIT_TEST(ChecksumlessPBWriteIsNotPersisted) {
        TTestContext ctx;
        const TDiskHandle disk = ctx.CreateDDisk(63, 1);
        NDDisk::TQueryCredentials creds = Connect(ctx, disk.PBServiceId, 113, 1);
        const NDDisk::TBlockSelector selector{4, 0, BlockSize};
        auto write = std::make_unique<NDDisk::TEvWritePersistentBuffer>(
            creds, selector, 1, NDDisk::TWriteInstruction(0));
        write->AddPayload(MakeAlignedRope(MakeData('L', BlockSize)));

        auto result = SendToDDiskAndWait<NDDisk::TEvWritePersistentBufferResult>(
            ctx, disk.PBServiceId, write.release());
        AssertStatus(result, TReplyStatus::INCORRECT_REQUEST);
        AssertNoDiskWrite(ctx, {disk.PDiskEdge});
    }

    // 13. Re-replication (TEvReadThenWritePersistentBuffers) must forward the checksums that were
    // persisted on the source record, not silently drop them: the coordinator PB reads its own
    // record (which carries sender-supplied checksums) and re-writes it to the target PBs via
    // TEvWritePersistentBuffers -- the checksums must reach and be validated/persisted on every
    // target, exactly as if the original sender had written them directly. Modeled on
    // PersistentBufferReadThenWriteTunnel (ddisk_actor_ut.cpp).
    Y_UNIT_TEST(ReadThenWriteForwardsPersistedChecksums) {
        TTestContext ctx;
        const TDiskHandle disk1 = ctx.CreateDDisk(64, 1);
        const TDiskHandle disk2 = ctx.CreateDDisk(65, 1);
        const TDiskHandle disk3 = ctx.CreateDDisk(66, 1);
        NDDisk::TQueryCredentials creds = Connect(ctx, disk1.PBServiceId, 120, 1);
        Connect(ctx, disk2.PBServiceId, 120, 1);
        Connect(ctx, disk3.PBServiceId, 120, 1);

        const ui64 lsn = 10;
        const TString payload = MakeData('P', 2 * BlockSize);
        const NDDisk::TBlockSelector selector{3, 0, 2 * BlockSize};

        auto pbs = std::vector<std::tuple<ui32, ui32, ui32>>{
            {NodeId, disk2.PDiskId, disk2.SlotId},
            {NodeId, disk3.PDiskId, disk3.SlotId}};

        auto write = std::make_unique<NDDisk::TEvWritePersistentBuffer>(creds, selector, lsn, NDDisk::TWriteInstruction(0));
        write->AddPayloadThenChecksum(TRope(payload));
        const std::vector<ui64> expectedChecksums(write->Record.GetChecksums().begin(), write->Record.GetChecksums().end());
        UNIT_ASSERT_VALUES_EQUAL(expectedChecksums.size(), 2u);

        SendToDDisk(ctx, disk1.PBServiceId, write.release());
        auto pbWriteRaw = ctx.WaitPDiskRequest<NPDisk::TEvChunkWriteRaw>(disk1);
        ctx.SendPDiskResponse(disk1, *pbWriteRaw, new NPDisk::TEvChunkWriteRawResult(NKikimrProto::OK, ""));
        auto writeResult = WaitFromDDisk<NDDisk::TEvWritePersistentBufferResult>(ctx);
        AssertStatus(writeResult, TReplyStatus::OK);

        auto readThenWrite = std::make_unique<NDDisk::TEvReadThenWritePersistentBuffers>(creds, lsn, 1, pbs, 1000);
        SendToDDisk(ctx, disk1.PBServiceId, readThenWrite.release());
        for (int i = 0; i < 2; ++i) {
            auto peerWriteRaw = ctx.WaitPDiskRequests<NPDisk::TEvChunkWriteRaw>({disk2.PDiskEdge, disk3.PDiskEdge});
            const TDiskHandle& respondingDisk = (peerWriteRaw->Recipient == disk2.PDiskEdge) ? disk2 : disk3;
            ctx.SendPDiskResponse(respondingDisk, *peerWriteRaw, new NPDisk::TEvChunkWriteRawResult(NKikimrProto::OK, ""));
        }

        auto tunnelResult = ctx.Runtime.WaitForEdgeActorEvent<NDDisk::TEvWritePersistentBuffersResult>(ctx.Edge, false);
        UNIT_ASSERT_VALUES_EQUAL(tunnelResult->Get()->Record.ResultSize(), 2u);
        for (ui32 i = 0; i < tunnelResult->Get()->Record.ResultSize(); ++i) {
            const auto& wr = tunnelResult->Get()->Record.GetResult(i);
            UNIT_ASSERT_C(wr.GetResult().GetStatus() == TReplyStatus::OK, TStringBuilder()
                << "Re-replicated write " << i << " expected OK, got "
                << TReplyStatus::E_Name(static_cast<TReplyStatus::E>(wr.GetResult().GetStatus())));
        }

        for (auto disk : {disk2, disk3}) {
            NDDisk::TQueryCredentials peerCreds = Connect(ctx, disk.PBServiceId, 120, 1);
            auto readResult = SendToDDiskAndWait<NDDisk::TEvReadPersistentBufferResult>(
                ctx, disk.PBServiceId, new NDDisk::TEvReadPersistentBuffer(peerCreds, selector, lsn, 1, {true}));
            AssertStatus(readResult, TReplyStatus::OK);
            UNIT_ASSERT_VALUES_EQUAL_C(readResult->Get()->GetPayload(0).ConvertToString(), payload,
                "Re-replicated payload must match the original");
            UNIT_ASSERT_VALUES_EQUAL_C(static_cast<ui32>(readResult->Get()->Record.ChecksumsSize()), expectedChecksums.size(),
                "Re-replicated record must carry the same checksums as the original write, not an empty list");
            for (ui32 i = 0; i < expectedChecksums.size(); ++i) {
                UNIT_ASSERT_VALUES_EQUAL_C(readResult->Get()->Record.GetChecksums(i), expectedChecksums[i],
                    "Checksum " << i << " must survive TEvReadThenWritePersistentBuffers re-replication");
            }
        }
    }

    // 14. Batch header overflow: checksummed 8-sector records (the largest size still eligible for
    // batching) accumulate in an open batch until one more record's metadata (TPersistentBufferLsnRecordHeader
    // + its sector-location array + one checksum per data sector, see LsnRecordMetadataSize) no longer
    // fits the shared 4 KiB header sector -- even though the batch's outer record-count limit
    // (MaxLsnsPerPack, sized for checksum-less records) is not yet reached. That overflowing record
    // must fall back to a direct (own-header) write instead of corrupting the header sector, and every
    // record -- batched and direct alike -- must restore with correct payload and checksums after a
    // restart.
    Y_UNIT_TEST(BatchHeaderOverflowFallsBackToDirectWrite) {
        TTestContext ctx;
        const TDiskHandle disk1 = ctx.CreateDDisk(67, 1);
        NDDisk::TQueryCredentials creds1 = Connect(ctx, disk1.PBServiceId, 121, 1);

        auto chunkBufs = ctx.RegistrationImages.at(disk1.PBServiceId);
        auto captureWrite = [&](const std::unique_ptr<TEventHandle<NPDisk::TEvChunkWriteRaw>>& raw) {
            const ui32 chunkIdx = raw->Get()->ChunkIdx;
            const ui32 offset   = raw->Get()->Offset;
            TString written = raw->Get()->Data.ConvertToString();
            if (chunkBufs.find(chunkIdx) == chunkBufs.end()) {
                chunkBufs[chunkIdx] = TString(TTestContext::ChunkSize, '\0');
            }
            UNIT_ASSERT_C(offset + written.size() <= TTestContext::ChunkSize, "Write exceeds chunk size");
            memcpy(chunkBufs[chunkIdx].Detach() + offset, written.data(), written.size());
        };

        // Write A: keep-alive PDisk write; keeps PersistentBufferDiskOperationInflight non-empty so
        // subsequent small writes take the batch path instead of a direct write.
        const TString payloadA = MakeData('A', BlockSize);
        const NDDisk::TBlockSelector selectorA{1, 0, BlockSize};
        {
            auto write = std::make_unique<NDDisk::TEvWritePersistentBuffer>(creds1, selectorA, 1, NDDisk::TWriteInstruction(0));
            write->AddPayloadThenChecksum(TRope(payloadA));
            SendToDDisk(ctx, disk1.PBServiceId, write.release());
        }
        auto rawA = ctx.WaitPDiskRequest<NPDisk::TEvChunkWriteRaw>(disk1);
        captureWrite(rawA);

        // Compute, the same way LsnRecordMetadataSize does, exactly how many checksummed 8-sector
        // records fit in the shared 4 KiB header sector alongside TPersistentBufferHeader: that many
        // are sent first (all must batch, i.e. produce no PDisk write of their own), then one more is
        // sent (must overflow and fall back to a direct write). This is deterministic -- no need to
        // race for "did a write appear immediately", since A's own raw write was already dequeued above
        // and batched records never produce a raw write, so the next TEvChunkWriteRaw on disk1 can only
        // be the overflowing record's direct write.
        constexpr ui32 kSectorsPerRecord = 8;
        const ui32 recordMetadataSize = sizeof(NDDisk::TPersistentBufferLsnRecordHeader)
            + kSectorsPerRecord * sizeof(NDDisk::TPersistentBufferSectorInfo)
            + kSectorsPerRecord * sizeof(ui64);
        const ui32 headerBudget = BlockSize - sizeof(NDDisk::TPersistentBufferHeader);
        const ui32 batchedCount = headerBudget / recordMetadataSize;
        UNIT_ASSERT_C(batchedCount >= 1, "Sanity: at least one checksummed 8-sector record must fit the header sector");

        struct TRecordInfo {
            TString Payload;
            std::vector<ui64> Checksums;
            NDDisk::TBlockSelector Selector;
            ui64 Lsn;
        };
        auto makeRecord = [&](ui32 i) {
            TString payload = MakeData(static_cast<char>('a' + (i % 26)), kSectorsPerRecord * BlockSize);
            const NDDisk::TBlockSelector selector{ui64(10 + i), 0, kSectorsPerRecord * BlockSize};
            const ui64 lsn = 100 + i;
            auto write = std::make_unique<NDDisk::TEvWritePersistentBuffer>(creds1, selector, lsn, NDDisk::TWriteInstruction(0));
            write->AddPayloadThenChecksum(TRope(payload));
            TRecordInfo info{payload,
                std::vector<ui64>(write->Record.GetChecksums().begin(), write->Record.GetChecksums().end()),
                selector, lsn};
            SendToDDisk(ctx, disk1.PBServiceId, write.release());
            return info;
        };

        std::vector<TRecordInfo> batched;
        for (ui32 i = 0; i < batchedCount; ++i) {
            batched.push_back(makeRecord(i));
        }
        const TRecordInfo overflow = makeRecord(batchedCount);

        auto rawOverflow = ctx.WaitPDiskRequest<NPDisk::TEvChunkWriteRaw>(disk1);
        UNIT_ASSERT_VALUES_EQUAL_C(rawOverflow->Get()->Data.size(), (kSectorsPerRecord + 1) * BlockSize,
            "Overflowing record must fall back to its own direct (header + data) write");
        captureWrite(rawOverflow);
        ctx.SendPDiskResponse(disk1, *rawOverflow, new NPDisk::TEvChunkWriteRawResult(NKikimrProto::OK, ""));
        auto overflowResult = WaitFromDDisk<NDDisk::TEvWritePersistentBufferResult>(ctx);
        AssertStatus(overflowResult, TReplyStatus::OK);

        // Complete A's write, then the batch's combined write (header + all batched records' data).
        ctx.SendPDiskResponse(disk1, *rawA, new NPDisk::TEvChunkWriteRawResult(NKikimrProto::OK, ""));
        auto wrA = WaitFromDDisk<NDDisk::TEvWritePersistentBufferResult>(ctx);
        AssertStatus(wrA, TReplyStatus::OK);

        auto rawBatch = ctx.WaitPDiskRequest<NPDisk::TEvChunkWriteRaw>(disk1);
        UNIT_ASSERT_VALUES_EQUAL_C(rawBatch->Get()->Data.size(), (1 + batched.size() * kSectorsPerRecord) * BlockSize,
            "Batch combined write must contain the header sector plus every batched record's data sectors");
        const ui64 actualUniqueId = [&]() -> ui64 {
            captureWrite(rawBatch);
            const TString& buf = chunkBufs[rawBatch->Get()->ChunkIdx];
            const auto* hdr = reinterpret_cast<const NDDisk::TPersistentBufferHeader*>(buf.data() + rawBatch->Get()->Offset);
            UNIT_ASSERT_VALUES_EQUAL_C(hdr->BatchSize, static_cast<ui32>(batched.size()),
                "BatchSize must equal the number of successfully batched records");
            return hdr->PersistentBufferUniqueId;
        }();
        ctx.SendPDiskResponse(disk1, *rawBatch, new NPDisk::TEvChunkWriteRawResult(NKikimrProto::OK, ""));
        for (ui32 i = 0; i < batched.size(); ++i) {
            auto wr = WaitFromDDisk<NDDisk::TEvWritePersistentBufferResult>(ctx);
            AssertStatus(wr, TReplyStatus::OK);
        }

        // Restart: restore from the captured chunk data and verify every record -- the overflowing
        // direct write and every batched record -- comes back with the correct payload and checksums.
        // Reading a restored record fetches its data sectors from PDisk on demand (restore only
        // reconstructs in-memory metadata, not payload bytes), so intercept TEvChunkReadRaw to disk2
        // and serve it from the captured chunkBufs; also auto-answer TEvCheckSpace, which the actor
        // may still emit periodically.
        std::vector<ui32> pbChunkIds;
        for (ui32 i = 0; i < PersistentBufferInitChunks; ++i) {
            pbChunkIds.push_back(disk1.FirstChunkId + i);
        }
        std::optional<TActorId> disk2PdiskEdge;
        ctx.Runtime.FilterFunction = [&](ui32 /*nodeId*/, std::unique_ptr<IEventHandle>& ev) -> bool {
            if (ev->GetTypeRewrite() == NPDisk::TEvCheckSpace::EventType) {
                ctx.Runtime.Send(new IEventHandle(ev->Sender, ev->GetRecipientRewrite(),
                    new NPDisk::TEvCheckSpaceResult(NKikimrProto::OK, 0, 0, 0, 0, 0, 0, 0, "", 0),
                    0, ev->Cookie), NodeId);
                return false;
            }
            if (disk2PdiskEdge &&
                    ev->GetTypeRewrite() == NPDisk::TEvChunkReadRaw::EventType &&
                    ev->GetRecipientRewrite() == *disk2PdiskEdge) {
                auto* req = ev->Get<NPDisk::TEvChunkReadRaw>();
                const ui32 chunkIdx = req->ChunkIdx;
                const ui32 offset   = req->Offset;
                const ui32 size     = req->Size;
                auto it = chunkBufs.find(chunkIdx);
                TString slice(size, '\0');
                if (it != chunkBufs.end()) {
                    const TString& buf = it->second;
                    UNIT_ASSERT_C(offset + size <= buf.size(), "Read request out of chunk bounds");
                    memcpy(slice.Detach(), buf.data() + offset, size);
                }
                ctx.Runtime.Send(new IEventHandle(ev->Sender, *disk2PdiskEdge,
                    new NPDisk::TEvChunkReadRawResult(TRope(slice)),
                    0, ev->Cookie), NodeId);
                return false;
            }
            return true;
        };

        const TDiskHandle disk2 = ctx.CreateDDiskWithRestoredChunkData(
            67, 1, pbChunkIds, /*oldUniqueId=*/actualUniqueId - 1, chunkBufs);
        disk2PdiskEdge = disk2.PDiskEdge;
        NDDisk::TQueryCredentials creds2 = Connect(ctx, disk2.PBServiceId, 121, 1);

        auto checkRecord = [&](const TRecordInfo& info, const TString& label) {
            auto readResult = SendToDDiskAndWait<NDDisk::TEvReadPersistentBufferResult>(
                ctx, disk2.PBServiceId, new NDDisk::TEvReadPersistentBuffer(creds2, info.Selector, info.Lsn, 1, {true}));
            AssertStatus(readResult, TReplyStatus::OK);
            UNIT_ASSERT_VALUES_EQUAL_C(readResult->Get()->GetPayload(0).ConvertToString(), info.Payload,
                label << " payload mismatch");
            UNIT_ASSERT_VALUES_EQUAL_C(static_cast<ui32>(readResult->Get()->Record.ChecksumsSize()), info.Checksums.size(),
                label << " checksum count mismatch");
            for (ui32 i = 0; i < info.Checksums.size(); ++i) {
                UNIT_ASSERT_VALUES_EQUAL_C(readResult->Get()->Record.GetChecksums(i), info.Checksums[i],
                    label << " checksum " << i << " mismatch");
            }
        };

        checkRecord(overflow, "overflow (direct) record");
        for (ui32 i = 0; i < batched.size(); ++i) {
            checkRecord(batched[i], TStringBuilder() << "batched record " << i);
        }
    }

    // 15. Partial-range read: a read selector narrower than the written record (and starting at a
    // nonzero offset within it) must return both the correct payload sub-range and the matching
    // checksum sub-range -- exercising the firstBlock/blockCount slicing in ReplyReadPersistentBuffer.
    Y_UNIT_TEST(PartialRangeReadSlicesChecksums) {
        TTestContext ctx;
        const TDiskHandle disk = ctx.CreateDDisk(68, 1);
        NDDisk::TQueryCredentials creds = Connect(ctx, disk.PBServiceId, 122, 1);

        const ui64 lsn = 1;
        // Distinct blocks make an incorrect data or checksum offset observable.
        const TString payload = MakeData('A', BlockSize) + MakeData('B', BlockSize) +
            MakeData('C', BlockSize) + MakeData('D', BlockSize);
        const NDDisk::TBlockSelector selector{5, 0, 4 * BlockSize};

        auto write = std::make_unique<NDDisk::TEvWritePersistentBuffer>(creds, selector, lsn, NDDisk::TWriteInstruction(0));
        write->AddPayloadThenChecksum(TRope(payload));
        const std::vector<ui64> allChecksums(write->Record.GetChecksums().begin(), write->Record.GetChecksums().end());
        UNIT_ASSERT_VALUES_EQUAL(allChecksums.size(), 4u);
        const std::set<ui64> distinctChecksums(allChecksums.begin(), allChecksums.end());
        UNIT_ASSERT_VALUES_EQUAL(distinctChecksums.size(), allChecksums.size());

        SendToDDisk(ctx, disk.PBServiceId, write.release());
        auto pbWriteRaw = ctx.WaitPDiskRequest<NPDisk::TEvChunkWriteRaw>(disk);
        ctx.SendPDiskResponse(disk, *pbWriteRaw, new NPDisk::TEvChunkWriteRawResult(NKikimrProto::OK, ""));
        auto writeResult = WaitFromDDisk<NDDisk::TEvWritePersistentBufferResult>(ctx);
        AssertStatus(writeResult, TReplyStatus::OK);

        // Read blocks [1, 3) out of the 4-block record, i.e. a 2-block selector starting one block in.
        const NDDisk::TBlockSelector partialSelector{5, BlockSize, 2 * BlockSize};
        auto readResult = SendToDDiskAndWait<NDDisk::TEvReadPersistentBufferResult>(
            ctx, disk.PBServiceId, new NDDisk::TEvReadPersistentBuffer(creds, partialSelector, lsn, 1, {true}));
        AssertStatus(readResult, TReplyStatus::OK);
        UNIT_ASSERT_VALUES_EQUAL_C(readResult->Get()->GetPayload(0).ConvertToString(), payload.substr(BlockSize, 2 * BlockSize),
            "Partial read must return only the requested payload sub-range");
        UNIT_ASSERT_VALUES_EQUAL_C(static_cast<ui32>(readResult->Get()->Record.ChecksumsSize()), 2u,
            "Partial read must return only the checksums for the requested sub-range, not all 4");
        UNIT_ASSERT_VALUES_EQUAL_C(readResult->Get()->Record.GetChecksums(0), allChecksums[1],
            "First returned checksum must be the record's block 1 (not block 0)");
        UNIT_ASSERT_VALUES_EQUAL_C(readResult->Get()->Record.GetChecksums(1), allChecksums[2],
            "Second returned checksum must be the record's block 2");
    }

    // 16. Every record in a batch carries and restores its own checksum list.
    Y_UNIT_TEST(ChecksummedBatchRestoresCorrectly) {
        TTestContext ctx;
        const TDiskHandle disk1 = ctx.CreateDDisk(69, 1);
        NDDisk::TQueryCredentials creds1 = Connect(ctx, disk1.PBServiceId, 123, 1);

        auto chunkBufs = ctx.RegistrationImages.at(disk1.PBServiceId);
        auto captureWrite = [&](const std::unique_ptr<TEventHandle<NPDisk::TEvChunkWriteRaw>>& raw) {
            const ui32 chunkIdx = raw->Get()->ChunkIdx;
            const ui32 offset   = raw->Get()->Offset;
            TString written = raw->Get()->Data.ConvertToString();
            if (chunkBufs.find(chunkIdx) == chunkBufs.end()) {
                chunkBufs[chunkIdx] = TString(TTestContext::ChunkSize, '\0');
            }
            UNIT_ASSERT_C(offset + written.size() <= TTestContext::ChunkSize, "Write exceeds chunk size");
            memcpy(chunkBufs[chunkIdx].Detach() + offset, written.data(), written.size());
        };

        // Write A: keep-alive PDisk write; keeps PersistentBufferDiskOperationInflight non-empty so
        // subsequent small writes take the batch path.
        const TString payloadA = MakeData('A', BlockSize);
        const NDDisk::TBlockSelector selectorA{1, 0, BlockSize};
        {
            auto write = std::make_unique<NDDisk::TEvWritePersistentBuffer>(creds1, selectorA, 1, NDDisk::TWriteInstruction(0));
            write->AddPayloadThenChecksum(TRope(payloadA));
            SendToDDisk(ctx, disk1.PBServiceId, write.release());
        }
        auto rawA = ctx.WaitPDiskRequest<NPDisk::TEvChunkWriteRaw>(disk1);
        captureWrite(rawA);

        // Write B: checksummed and batched.
        const TString payloadB = MakeData('B', BlockSize);
        const NDDisk::TBlockSelector selectorB{2, 0, BlockSize};
        std::vector<ui64> checksumsB;
        {
            auto write = std::make_unique<NDDisk::TEvWritePersistentBuffer>(creds1, selectorB, 2, NDDisk::TWriteInstruction(0));
            write->AddPayloadThenChecksum(TRope(payloadB));
            checksumsB.assign(write->Record.GetChecksums().begin(), write->Record.GetChecksums().end());
            SendToDDisk(ctx, disk1.PBServiceId, write.release());
        }

        // Write C: batched, WITH checksums -- lands in the same batch header as B.
        const TString payloadC = MakeData('C', BlockSize);
        const NDDisk::TBlockSelector selectorC{3, 0, BlockSize};
        std::vector<ui64> checksumsC;
        {
            auto write = std::make_unique<NDDisk::TEvWritePersistentBuffer>(creds1, selectorC, 3, NDDisk::TWriteInstruction(0));
            write->AddPayloadThenChecksum(TRope(payloadC));
            checksumsC.assign(write->Record.GetChecksums().begin(), write->Record.GetChecksums().end());
            SendToDDisk(ctx, disk1.PBServiceId, write.release());
        }
        UNIT_ASSERT_VALUES_EQUAL(checksumsC.size(), 1u);

        // Complete A's write, then the batch's combined write (header + B's + C's data sectors).
        ctx.SendPDiskResponse(disk1, *rawA, new NPDisk::TEvChunkWriteRawResult(NKikimrProto::OK, ""));
        auto wrA = WaitFromDDisk<NDDisk::TEvWritePersistentBufferResult>(ctx);
        AssertStatus(wrA, TReplyStatus::OK);

        auto rawBatch = ctx.WaitPDiskRequest<NPDisk::TEvChunkWriteRaw>(disk1);
        UNIT_ASSERT_VALUES_EQUAL_C(rawBatch->Get()->Data.size(), 3 * BlockSize,
            "Batch combined write must contain the header sector plus B's and C's data sectors");
        const ui64 actualUniqueId = [&]() -> ui64 {
            captureWrite(rawBatch);
            const TString& buf = chunkBufs[rawBatch->Get()->ChunkIdx];
            const auto* hdr = reinterpret_cast<const NDDisk::TPersistentBufferHeader*>(buf.data() + rawBatch->Get()->Offset);
            UNIT_ASSERT_VALUES_EQUAL_C(hdr->BatchSize, 2u, "Both B and C must land in the same batch");
            return hdr->PersistentBufferUniqueId;
        }();
        ctx.SendPDiskResponse(disk1, *rawBatch, new NPDisk::TEvChunkWriteRawResult(NKikimrProto::OK, ""));
        auto wrB = WaitFromDDisk<NDDisk::TEvWritePersistentBufferResult>(ctx);
        AssertStatus(wrB, TReplyStatus::OK);
        auto wrC = WaitFromDDisk<NDDisk::TEvWritePersistentBufferResult>(ctx);
        AssertStatus(wrC, TReplyStatus::OK);

        // Restart. Reading a restored record fetches its data sectors from PDisk on demand, so
        // intercept TEvChunkReadRaw to disk2 and serve it from the captured chunkBufs; also
        // auto-answer TEvCheckSpace, which the actor may still emit periodically.
        std::vector<ui32> pbChunkIds;
        for (ui32 i = 0; i < PersistentBufferInitChunks; ++i) {
            pbChunkIds.push_back(disk1.FirstChunkId + i);
        }
        std::optional<TActorId> disk2PdiskEdge;
        ctx.Runtime.FilterFunction = [&](ui32 /*nodeId*/, std::unique_ptr<IEventHandle>& ev) -> bool {
            if (ev->GetTypeRewrite() == NPDisk::TEvCheckSpace::EventType) {
                ctx.Runtime.Send(new IEventHandle(ev->Sender, ev->GetRecipientRewrite(),
                    new NPDisk::TEvCheckSpaceResult(NKikimrProto::OK, 0, 0, 0, 0, 0, 0, 0, "", 0),
                    0, ev->Cookie), NodeId);
                return false;
            }
            if (disk2PdiskEdge &&
                    ev->GetTypeRewrite() == NPDisk::TEvChunkReadRaw::EventType &&
                    ev->GetRecipientRewrite() == *disk2PdiskEdge) {
                auto* req = ev->Get<NPDisk::TEvChunkReadRaw>();
                const ui32 chunkIdx = req->ChunkIdx;
                const ui32 offset   = req->Offset;
                const ui32 size     = req->Size;
                auto it = chunkBufs.find(chunkIdx);
                TString slice(size, '\0');
                if (it != chunkBufs.end()) {
                    const TString& buf = it->second;
                    UNIT_ASSERT_C(offset + size <= buf.size(), "Read request out of chunk bounds");
                    memcpy(slice.Detach(), buf.data() + offset, size);
                }
                ctx.Runtime.Send(new IEventHandle(ev->Sender, *disk2PdiskEdge,
                    new NPDisk::TEvChunkReadRawResult(TRope(slice)),
                    0, ev->Cookie), NodeId);
                return false;
            }
            return true;
        };

        const TDiskHandle disk2 = ctx.CreateDDiskWithRestoredChunkData(
            69, 1, pbChunkIds, /*oldUniqueId=*/actualUniqueId - 1, chunkBufs);
        disk2PdiskEdge = disk2.PDiskEdge;
        NDDisk::TQueryCredentials creds2 = Connect(ctx, disk2.PBServiceId, 123, 1);

        auto readB = SendToDDiskAndWait<NDDisk::TEvReadPersistentBufferResult>(
            ctx, disk2.PBServiceId, new NDDisk::TEvReadPersistentBuffer(creds2, selectorB, 2, 1, {true}));
        AssertStatus(readB, TReplyStatus::OK);
        UNIT_ASSERT_VALUES_EQUAL_C(readB->Get()->GetPayload(0).ConvertToString(), payloadB,
            "Checksummed batched record's payload must survive restart");
        UNIT_ASSERT_VALUES_EQUAL_C(
            static_cast<ui32>(readB->Get()->Record.ChecksumsSize()), checksumsB.size(),
            "Checksummed batched record must restore with its checksums");
        UNIT_ASSERT_VALUES_EQUAL(readB->Get()->Record.GetChecksums(0), checksumsB[0]);

        auto readC = SendToDDiskAndWait<NDDisk::TEvReadPersistentBufferResult>(
            ctx, disk2.PBServiceId, new NDDisk::TEvReadPersistentBuffer(creds2, selectorC, 3, 1, {true}));
        AssertStatus(readC, TReplyStatus::OK);
        UNIT_ASSERT_VALUES_EQUAL_C(readC->Get()->GetPayload(0).ConvertToString(), payloadC,
            "Checksummed batched record's payload must survive restart");
        UNIT_ASSERT_VALUES_EQUAL_C(static_cast<ui32>(readC->Get()->Record.ChecksumsSize()), checksumsC.size(),
            "Checksummed batched record must restore with its checksums, not an empty list");
        for (ui32 i = 0; i < checksumsC.size(); ++i) {
            UNIT_ASSERT_VALUES_EQUAL_C(readC->Get()->Record.GetChecksums(i), checksumsC[i],
                "Checksum " << i << " must survive restart for the checksummed batched record");
        }
    }

    Y_UNIT_TEST(DirectReadUnallocatedReturnsZeroChecksums) {
        TTestContext ctx;
        const TDiskHandle disk = ctx.CreateDDisk(80, 1);
        const NDDisk::TQueryCredentials creds = Connect(ctx, disk.ServiceId, 200, 1);
        TFakeDiskStorage storage;

        auto result = ReadDirect(
            ctx, disk, storage, creds, 7, 0, 3 * BlockSize);
        AssertDirectRead(result, TString(3 * BlockSize, '\0'),
            std::vector<ui64>(3, NDDisk::GetZeroBlockChecksum()));
        UNIT_ASSERT_VALUES_EQUAL(
            GetChecksumCounter(ctx, disk, "IntegrityPairReads")->Val(), 0);
    }

    Y_UNIT_TEST(DirectReadAllocatedUnwrittenReturnsZeroChecksums) {
        TTestContext ctx;
        const TDiskHandle disk = ctx.CreateDDisk(81, 1);
        const NDDisk::TQueryCredentials creds = Connect(ctx, disk.ServiceId, 201, 1);
        TFakeDiskStorage storage;

        AssertStatus(WriteDirect(
            ctx, disk, storage, creds, 7, 0, MakeData('A', BlockSize)),
            TReplyStatus::OK);
        storage.SetBlock(
            disk.FirstChunkId + PersistentBufferInitChunks, BlockSize,
            MakeData('G', BlockSize));
        storage.SetBlock(
            disk.FirstChunkId + PersistentBufferInitChunks, 2 * BlockSize,
            MakeData('G', BlockSize));
        ui32 diskReads = 0;
        auto result = ReadDirect(
            ctx, disk, storage, creds, 7, BlockSize, 2 * BlockSize,
            [&](const NPDisk::TEvChunkReadRaw&) -> std::optional<TRope> {
                ++diskReads;
                return std::nullopt;
            });
        AssertDirectRead(result, TString(2 * BlockSize, '\0'),
            std::vector<ui64>(2, NDDisk::GetZeroBlockChecksum()));
        UNIT_ASSERT_VALUES_EQUAL(diskReads, 0);
        UNIT_ASSERT_VALUES_EQUAL(
            GetChecksumCounter(ctx, disk, "IntegrityPairReads")->Val(), 0);
    }

    Y_UNIT_TEST(DirectReadFullRangeReturnsPureChecksums) {
        TTestContext ctx;
        const TDiskHandle disk = ctx.CreateDDisk(82, 1);
        const NDDisk::TQueryCredentials creds = Connect(ctx, disk.ServiceId, 202, 1);
        TFakeDiskStorage storage;
        const TString payload =
            MakeData('A', BlockSize) + MakeData('B', BlockSize) + MakeData('C', BlockSize);

        AssertStatus(
            WriteDirect(ctx, disk, storage, creds, 8, 0, payload), TReplyStatus::OK);
        AssertDirectRead(
            ReadDirect(ctx, disk, storage, creds, 8, 0, payload.size()),
            payload, CalculateChecksums(payload));
    }

    Y_UNIT_TEST(DirectReadMixedHolesReturnsZeroDataAndChecksums) {
        TTestContext ctx;
        const TDiskHandle disk = ctx.CreateDDisk(83, 1);
        const NDDisk::TQueryCredentials creds = Connect(ctx, disk.ServiceId, 203, 1);
        TFakeDiskStorage storage;
        const ui32 firstOffset =
            (NDDisk::ChecksumsPerIntegrityBlock - 1) * BlockSize;
        const TString first = MakeData('L', BlockSize);
        const TString last = MakeData('R', BlockSize);

        AssertStatus(
            WriteDirect(ctx, disk, storage, creds, 9, firstOffset, first),
            TReplyStatus::OK);
        AssertStatus(WriteDirect(
            ctx, disk, storage, creds, 9, firstOffset + 2 * BlockSize, last),
            TReplyStatus::OK);

        // Stale physical bytes in the logical hole must be masked by the used-block bitmap.
        storage.SetBlock(
            disk.FirstChunkId + PersistentBufferInitChunks,
            firstOffset + BlockSize,
            MakeData('G', BlockSize));
        const TString expected = first + TString(BlockSize, '\0') + last;
        const std::vector<ui64> expectedChecksums{
            CalculateChecksums(first)[0],
            NDDisk::GetZeroBlockChecksum(),
            CalculateChecksums(last)[0],
        };
        AssertDirectRead(
            ReadDirect(
                ctx, disk, storage, creds, 9, firstOffset, 3 * BlockSize),
            expected, expectedChecksums);
    }

    Y_UNIT_TEST(DirectReadOverwritePreservesNeighborChecksums) {
        TTestContext ctx;
        const TDiskHandle disk = ctx.CreateDDisk(84, 1);
        const NDDisk::TQueryCredentials creds = Connect(ctx, disk.ServiceId, 204, 1);
        TFakeDiskStorage storage;
        const TString first = MakeData('A', BlockSize);
        const TString middle = MakeData('B', BlockSize);
        const TString last = MakeData('C', BlockSize);
        const TString replacement = MakeData('D', BlockSize);

        AssertStatus(WriteDirect(
            ctx, disk, storage, creds, 10, 0, first + middle + last), TReplyStatus::OK);
        AssertStatus(WriteDirect(
            ctx, disk, storage, creds, 10, BlockSize, replacement), TReplyStatus::OK);

        const TString expected = first + replacement + last;
        AssertDirectRead(
            ReadDirect(ctx, disk, storage, creds, 10, 0, 3 * BlockSize),
            expected, CalculateChecksums(expected));
    }

    Y_UNIT_TEST(DirectReadDoesNotValidatePayloadAgainstStoredChecksum) {
        TTestContext ctx;
        const TDiskHandle disk = ctx.CreateDDisk(85, 1);
        const NDDisk::TQueryCredentials creds = Connect(ctx, disk.ServiceId, 205, 1);
        TFakeDiskStorage storage;
        const TString original = MakeData('O', BlockSize);
        TString mutated = original;
        mutated.Detach()[17] ^= 1;

        AssertStatus(
            WriteDirect(ctx, disk, storage, creds, 11, 0, original), TReplyStatus::OK);
        const ui32 dataChunk = disk.FirstChunkId + PersistentBufferInitChunks;
        storage.SetBlock(dataChunk, 0, mutated);

        const std::vector<ui64> storedChecksum = CalculateChecksums(original);
        UNIT_ASSERT_VALUES_UNEQUAL(storedChecksum[0], CalculateChecksums(mutated)[0]);
        AssertDirectRead(
            ReadDirect(ctx, disk, storage, creds, 11, 0, BlockSize),
            mutated, storedChecksum);
        UNIT_ASSERT_VALUES_EQUAL(
            GetChecksumCounter(ctx, disk, "IntegrityCorruption")->Val(), 0);
    }

    Y_UNIT_TEST(DirectReadValidatesPayloadWhenCheckChecksumWhenRead) {
        TTestContext ctx;
        const TDiskHandle disk = ctx.CreateDDisk(85, 2, CheckChecksumWhenReadConfig());
        const NDDisk::TQueryCredentials creds = Connect(ctx, disk.ServiceId, 209, 1);
        TFakeDiskStorage storage;
        const TString original = MakeData('O', BlockSize);
        TString mutated = original;
        mutated.Detach()[17] ^= 1;

        AssertStatus(
            WriteDirect(ctx, disk, storage, creds, 11, 0, original), TReplyStatus::OK);
        const ui32 dataChunk = disk.FirstChunkId + PersistentBufferInitChunks;
        storage.SetBlock(dataChunk, 0, mutated);

        auto result = ReadDirect(ctx, disk, storage, creds, 11, 0, BlockSize);
        AssertStatus(result, TReplyStatus::CORRUPTED);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Record.ChecksumsSize(), 0);
        UNIT_ASSERT_VALUES_EQUAL(
            GetChecksumCounter(ctx, disk, "ChecksumMismatch")->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(
            GetChecksumCounter(ctx, disk, "IntegrityCorruption")->Val(), 0);
    }

    Y_UNIT_TEST(PersistentBufferReadValidatesDiskNotInMemoryCache) {
        TTestContext ctx;
        NDDisk::TPersistentBufferFormat pbFormat{256, 4, BlockSize, 8, 5000, 512 * 1024};
        const TDiskHandle disk = ctx.CreateDDisk(
            90, 1, CheckChecksumWhenReadConfig(), TTestContext::ChunkSize, pbFormat);
        const NDDisk::TQueryCredentials creds = Connect(ctx, disk.PBServiceId, 210, 1);
        TFakeDiskStorage storage;
        const TString payloadA = MakeData('A', BlockSize);
        const TString payloadB = MakeData('B', BlockSize);
        const NDDisk::TBlockSelector selectorA{4, 0, BlockSize};
        const NDDisk::TBlockSelector selectorB{5, 0, BlockSize};

        auto writeA = std::make_unique<NDDisk::TEvWritePersistentBuffer>(
            creds, selectorA, 1, NDDisk::TWriteInstruction(0));
        writeA->AddPayloadThenChecksum(MakeAlignedRope(payloadA));
        SendToDDisk(ctx, disk.PBServiceId, writeA.release());
        AssertStatus(
            ctx.CompletePersistentBufferIo<NDDisk::TEvWritePersistentBufferResult>(disk, storage),
            TReplyStatus::OK);

        const ui32 readsBeforeCacheHit = storage.GetReadCount();
        SendToDDisk(ctx, disk.PBServiceId,
            new NDDisk::TEvReadPersistentBuffer(creds, selectorA, 1, 1, {true}));
        auto cacheHit =
            ctx.CompletePersistentBufferIo<NDDisk::TEvReadPersistentBufferResult>(disk, storage);
        AssertStatus(cacheHit, TReplyStatus::OK);
        UNIT_ASSERT_VALUES_EQUAL_C(storage.GetReadCount(), readsBeforeCacheHit, "Cache hit must not read from PDisk");
        UNIT_ASSERT_VALUES_EQUAL(cacheHit->Get()->GetPayload(0).ConvertToString(), payloadA);
        UNIT_ASSERT_VALUES_EQUAL(GetChecksumCounter(ctx, disk, "ChecksumMismatch")->Val(), 0);

        std::vector<std::pair<ui32, ui32>> recordADataBlocks;
        storage.ForEachBlock([&](ui32 chunkIdx, ui32 offset, const TString& block) {
            if (!IsPersistentBufferHeaderBlock(block)) {
                recordADataBlocks.emplace_back(chunkIdx, offset);
            }
        });
        UNIT_ASSERT(!recordADataBlocks.empty());

        auto writeB = std::make_unique<NDDisk::TEvWritePersistentBuffer>(
            creds, selectorB, 2, NDDisk::TWriteInstruction(0));
        writeB->AddPayloadThenChecksum(MakeAlignedRope(payloadB));
        SendToDDisk(ctx, disk.PBServiceId, writeB.release());
        AssertStatus(
            ctx.CompletePersistentBufferIo<NDDisk::TEvWritePersistentBufferResult>(disk, storage),
            TReplyStatus::OK);

        for (const auto& [chunkIdx, offset] : recordADataBlocks) {
            TString mutated = storage.GetBlock(chunkIdx, offset);
            mutated.Detach()[17] ^= 1;
            storage.SetBlock(chunkIdx, offset, std::move(mutated));
        }

        const ui32 readsBeforeDiskRead = storage.GetReadCount();
        SendToDDisk(ctx, disk.PBServiceId,
            new NDDisk::TEvReadPersistentBuffer(creds, selectorA, 1, 1, {true}));
        auto diskRead =
            ctx.CompletePersistentBufferIo<NDDisk::TEvReadPersistentBufferResult>(disk, storage);
        AssertStatus(diskRead, TReplyStatus::CORRUPTED);
        UNIT_ASSERT_C(storage.GetReadCount() > readsBeforeDiskRead, "Read after eviction must fetch data from PDisk");
        UNIT_ASSERT_VALUES_EQUAL(GetChecksumCounter(ctx, disk, "ChecksumMismatch")->Val(), 1);

        const ui32 readsBeforeSecondDiskRead = storage.GetReadCount();
        SendToDDisk(ctx, disk.PBServiceId,
            new NDDisk::TEvReadPersistentBuffer(creds, selectorA, 1, 1, {true}));
        auto secondDiskRead =
            ctx.CompletePersistentBufferIo<NDDisk::TEvReadPersistentBufferResult>(disk, storage);
        AssertStatus(secondDiskRead, TReplyStatus::CORRUPTED);
        UNIT_ASSERT_C(storage.GetReadCount() > readsBeforeSecondDiskRead, "Corrupted data must be read from PDisk again");
        UNIT_ASSERT_VALUES_EQUAL(GetChecksumCounter(ctx, disk, "ChecksumMismatch")->Val(), 2);
    }

    // https://github.com/ydb-platform/ydb/issues/59564
    // A record whose data sectors are not contiguous is read from disk as several ranges.
    // The ranges must be joined in sector order rather than in reverse order.
    Y_UNIT_TEST(PersistentBufferReadJoinsNoncontiguousRangesInOrder) {
        constexpr ui32 PersistentBufferChunks = 4;
        constexpr ui32 SectorsPerChunk = 256;
        constexpr ui32 FillerDataSectors = 8;
        constexpr ui32 RecordsPerChunk = SectorsPerChunk / (FillerDataSectors + 1);
        constexpr ui32 FillerCount = PersistentBufferChunks * RecordsPerChunk;
        // More data sectors than any free range can hold.
        constexpr ui32 TargetDataSectors = 20;

        TTestContext ctx;
        NDDisk::TPersistentBufferFormat pbFormat{256, PersistentBufferChunks, BlockSize, 8, 5000, 16 * 1024 * 1024};
        // Erase records one by one through the slow path, and keep the allocator from reserving
        // sectors or adding chunks: the test needs the small persistent buffer to become full.
        pbFormat.EnableFastErases = false;
        pbFormat.MinFreeSectorsReserve = 0;
        pbFormat.PreallocateFreeSpaceThresholdPercent = 0;
        const TDiskHandle disk = ctx.CreateDDisk(
            92, 1, CheckChecksumWhenReadConfig(), SectorsPerChunk * BlockSize, pbFormat);
        const NDDisk::TQueryCredentials creds = Connect(ctx, disk.PBServiceId, 212, 1);
        TFakeDiskStorage storage;

        auto writeRecord = [&](ui64 lsn, ui64 vChunkIndex, const TString& payload) {
            auto write = std::make_unique<NDDisk::TEvWritePersistentBuffer>(
                creds, NDDisk::TBlockSelector{vChunkIndex, 0, static_cast<ui32>(payload.size())},
                lsn, NDDisk::TWriteInstruction(0));
            write->AddPayloadThenChecksum(MakeAlignedRope(payload));
            SendToDDisk(ctx, disk.PBServiceId, write.release());
            AssertStatus(
                ctx.CompletePersistentBufferIo<NDDisk::TEvWritePersistentBufferResult>(disk, storage),
                TReplyStatus::OK);
        };

        // Fill the persistent buffer with equally sized records. The allocator spreads them over
        // the chunks, so every chunk receives RecordsPerChunk of them in lsn order: lsn,
        // lsn + 4, lsn + 8 and so on.
        for (ui64 lsn = 1; lsn <= FillerCount; ++lsn) {
            writeRecord(lsn, 100 + lsn,
                MakeData('F', FillerDataSectors * BlockSize));
        }

        // Erase every other record of each chunk. This leaves separated free ranges that are
        // smaller than the record written below. A batch erase removes only the listed records,
        // unlike a plain erase, which moves a barrier and drops every record up to the lsn.
        std::vector<std::tuple<ui64, ui32>> erases;
        for (ui64 lsn = 1; lsn <= FillerCount; ++lsn) {
            if (((lsn - 1) / PersistentBufferChunks) % 2 == 0) {
                erases.emplace_back(lsn, creds.Generation);
            }
        }
        SendToDDisk(ctx, disk.PBServiceId, new NDDisk::TEvBatchErasePersistentBuffer(creds, erases));
        AssertStatus(
            ctx.CompletePersistentBufferIo<NDDisk::TEvErasePersistentBufferResult>(disk, storage),
            TReplyStatus::OK);

        // Every data block of the payload is different so that any reordering is detectable.
        TString payload;
        for (ui32 i = 0; i < TargetDataSectors; ++i) {
            payload += MakeData(static_cast<char>('A' + i), BlockSize);
        }
        const ui64 lsn = FillerCount + 1;
        const NDDisk::TBlockSelector selector{1, 0, static_cast<ui32>(payload.size())};
        writeRecord(lsn, selector.VChunkIndex, payload);

        // The record is larger than the in-memory cache limit, so it is already evicted and the read goes to disk.
        const ui32 readsBefore = storage.GetReadCount();
        SendToDDisk(ctx, disk.PBServiceId,
            new NDDisk::TEvReadPersistentBuffer(creds, selector, lsn, 1, {true}));
        auto readResult =
            ctx.CompletePersistentBufferIo<NDDisk::TEvReadPersistentBufferResult>(disk, storage);
        AssertStatus(readResult, TReplyStatus::OK);
        // The test is meaningful only if the record was read from several ranges.
        UNIT_ASSERT_GE(storage.GetReadCount() - readsBefore, 2u);
        UNIT_ASSERT_VALUES_EQUAL(readResult->Get()->GetPayload(0).ConvertToString(), payload);
        UNIT_ASSERT_VALUES_EQUAL(GetChecksumCounter(ctx, disk, "ChecksumMismatch")->Val(), 0);
    }

    Y_UNIT_TEST(DirectColdReadsRunDataAndSharedMetadataInParallel) {
        for (const bool metadataFirst : {false, true}) {
            TTestContext ctx;
            auto config = CheckChecksumWhenReadConfig();
            config.IntegrityChecksumCacheBytes = 1;
            const TDiskHandle disk = ctx.CreateDDisk(91, 1, config);
            const auto creds = Connect(ctx, disk.ServiceId, 211, 1);
            TFakeDiskStorage storage;
            const TString payload = MakeData('P', BlockSize);
            AssertStatus(WriteDirect(ctx, disk, storage, creds, 0, 0, payload), TReplyStatus::OK);
            // Evict the first pair, and leave garbage in a logical hole in that pair.
            AssertStatus(WriteDirect(ctx, disk, storage, creds, 0,
                NDDisk::ChecksumsPerIntegrityBlock * BlockSize, MakeData('E', BlockSize)), TReplyStatus::OK);
            const ui32 dataChunk = disk.FirstChunkId + PersistentBufferInitChunks;
            const ui32 integrityChunk = dataChunk + 1;
            storage.SetBlock(dataChunk, BlockSize, MakeData('G', BlockSize));

            std::vector<std::unique_ptr<IEventHandle>> reads;
            ctx.Runtime.FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
                if (ev->GetRecipientRewrite() == disk.PDiskEdge
                        && ev->GetTypeRewrite() == NPDisk::TEvChunkReadRaw::EventType) {
                    reads.push_back(std::move(ev));
                    return false;
                }
                return true;
            };
            for (ui32 i = 1; i <= 2; ++i) {
                SendToDDisk(ctx, disk.ServiceId,
                    new NDDisk::TEvRead(creds, {0, 0, i * BlockSize}, {true}), i);
            }
            ui32 events = 0;
            ctx.Runtime.Sim([&] { return reads.size() < 3 && ++events < 200; });
            ctx.Runtime.FilterFunction = {};
            UNIT_ASSERT_VALUES_EQUAL_C(reads.size(), 3, "both data reads must start before metadata completes");

            ui32 metadataReads = 0;
            for (const auto& read : reads) {
                const auto& request = *read->Get<NPDisk::TEvChunkReadRaw>();
                if (request.ChunkIdx == integrityChunk) {
                    ++metadataReads;
                    UNIT_ASSERT_VALUES_EQUAL(request.Size, 2 * BlockSize);
                } else {
                    UNIT_ASSERT_VALUES_EQUAL(request.ChunkIdx, dataChunk);
                }
            }
            UNIT_ASSERT_VALUES_EQUAL(metadataReads, 1);

            ui32 physicalCompletions = 0;
            ui32 batchResumes = 0;
            ctx.Runtime.FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
                if (ev->GetTypeRewrite() == NPDisk::TEvChunkReadRawResult::EventType) {
                    ++physicalCompletions;
                } else if (ev->GetTypeRewrite() == TEvents::TEvResumeRunnable::EventType) {
                    ++batchResumes;
                }
                return true;
            };
            auto complete = [&](bool metadata) {
                const ui32 expected = physicalCompletions + (metadata ? 1 : 2);
                for (const auto& read : reads) {
                    const auto& request = *read->Get<NPDisk::TEvChunkReadRaw>();
                    if ((request.ChunkIdx == integrityChunk) == metadata) {
                        ctx.Runtime.Send(new IEventHandle(read->Sender, disk.PDiskEdge,
                            new NPDisk::TEvChunkReadRawResult(storage.Read(request)), 0, read->Cookie), NodeId);
                    }
                }
                events = 0;
                ctx.Runtime.Sim([&] {
                    return physicalCompletions < expected && ++events < 200;
                });
                UNIT_ASSERT_VALUES_EQUAL(physicalCompletions, expected);
            };

            complete(metadataFirst);
            // This mailbox barrier also checks that neither read replied early and that
            // outstanding metadata or data still prevents deleting the physical chunks.
            AssertStatus(SendToDDiskAndWait<NDDisk::TEvDeleteTabletChunksResult>(
                ctx, disk.ServiceId, new NDDisk::TEvDeleteTabletChunks(creds)), TReplyStatus::BUSY);
            // PDisk completion runs on the actor, so the library bridge schedules the
            // resume in that activation instead of posting a mailbox event.
            UNIT_ASSERT_VALUES_EQUAL(batchResumes, 0u);
            complete(!metadataFirst);
            std::set<ui64> cookies;
            for (ui32 i = 0; i < 2; ++i) {
                auto result = WaitFromDDisk<NDDisk::TEvReadResult>(ctx);
                UNIT_ASSERT(cookies.insert(result->Cookie).second);
                UNIT_ASSERT(result->Cookie == 1 || result->Cookie == 2);
                const TString expected = result->Cookie == 1 ? payload : payload + TString(BlockSize, '\0');
                AssertDirectRead(result, expected, CalculateChecksums(expected));
            }
            ctx.Runtime.FilterFunction = {};
            UNIT_ASSERT_VALUES_EQUAL(batchResumes, 0u);
            UNIT_ASSERT_VALUES_EQUAL(GetChecksumCounter(ctx, disk, "IntegrityPairReads")->Val(), 1);
        }
    }

    Y_UNIT_TEST(DirectColdReadStoppingRetiresBothCompletions) {
        for (const bool metadataFirst : {false, true}) {
            TTestContext ctx;
            NDDisk::TDDiskConfig config;
            config.IntegrityChecksumCacheBytes = 1;
            const TDiskHandle disk = ctx.CreateDDisk(92, 1, config);
            ctx.Runtime.RegisterService(MakeBlobStorageNodeWardenID(NodeId), ctx.Edge);
            const auto creds = Connect(ctx, disk.ServiceId, 212, 1);
            TFakeDiskStorage storage;
            AssertStatus(WriteDirect(ctx, disk, storage, creds, 0, 0, MakeData('P', BlockSize)), TReplyStatus::OK);
            AssertStatus(WriteDirect(ctx, disk, storage, creds, 0,
                NDDisk::ChecksumsPerIntegrityBlock * BlockSize, MakeData('E', BlockSize)), TReplyStatus::OK);
            const ui32 integrityChunk = disk.FirstChunkId + PersistentBufferInitChunks + 1;
            SendToDDisk(ctx, disk.ServiceId, new NDDisk::TEvRead(creds, {0, 0, BlockSize}, {true}), 123);
            auto first = ctx.WaitPDiskRequest<NPDisk::TEvChunkReadRaw>(disk);
            auto second = ctx.WaitPDiskRequest<NPDisk::TEvChunkReadRaw>(disk);
            if ((first->Get()->ChunkIdx == integrityChunk) != metadataFirst) {
                std::swap(first, second);
            }

            // One raw reply cannot resume a batch of two. Shutdown cancels the other
            // operation, which resumes the read once; its raw reply arrives later.
            bool physicalCompleted = false;
            ui32 batchResumes = 0;
            ctx.Runtime.FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
                if (ev->GetTypeRewrite() == NPDisk::TEvChunkReadRawResult::EventType) {
                    physicalCompleted = true;
                } else if (ev->GetTypeRewrite() == TEvents::TEvResumeRunnable::EventType) {
                    ++batchResumes;
                }
                return true;
            };
            ctx.SendPDiskResponse(disk, *first, new NPDisk::TEvChunkReadRawResult(storage.Read(*first->Get())));
            ctx.Runtime.Sim([&] {
                return !physicalCompleted;
            });
            AssertStatus(SendToDDiskAndWait<NDDisk::TEvDeleteTabletChunksResult>(
                ctx, disk.ServiceId, new NDDisk::TEvDeleteTabletChunks(creds)), TReplyStatus::BUSY);
            UNIT_ASSERT_VALUES_EQUAL(batchResumes, 0u);
            NDDisk::NTesting::IgnoreShutdownChunkForget(ctx.Runtime);
            SendToDDisk(ctx, disk.ServiceId, new TEvents::TEvPoison());
            auto result = WaitFromDDisk<NDDisk::TEvReadResult>(ctx);
            UNIT_ASSERT_VALUES_EQUAL(result->Cookie, 123);
            AssertStatus(result, TReplyStatus::SESSION_MISMATCH);
            ctx.SendPDiskResponse(disk, *second, new NPDisk::TEvChunkReadRawResult(storage.Read(*second->Get())));
            // Gone is delivered only after canceled fallback completions have retired.
            // A duplicate read reply would be observed instead and fail this wait.
            WaitFromDDisk<TEvents::TEvGone>(ctx);
            ctx.Runtime.FilterFunction = {};
            UNIT_ASSERT_VALUES_EQUAL(batchResumes, 0u);
        }
    }

    Y_UNIT_TEST(DirectReadFallsBackToOlderValidIntegritySlot) {
        TTestContext ctx;
        NDDisk::TDDiskConfig config;
        config.IntegrityChecksumCacheBytes = 1;
        const TDiskHandle disk = ctx.CreateDDisk(86, 1, config);
        const NDDisk::TQueryCredentials creds = Connect(ctx, disk.ServiceId, 206, 1);
        TFakeDiskStorage storage;
        const TString payload = MakeData('F', BlockSize);

        // Two identical writes leave both ping-pong slots valid with the same digest. A write to
        // the next pair evicts pair 0's checksum array while its pinned digest remains.
        AssertStatus(
            WriteDirect(ctx, disk, storage, creds, 12, 0, payload), TReplyStatus::OK);
        AssertStatus(
            WriteDirect(ctx, disk, storage, creds, 12, 0, payload), TReplyStatus::OK);
        AssertStatus(WriteDirect(ctx, disk, storage, creds, 12,
            NDDisk::ChecksumsPerIntegrityBlock * BlockSize, MakeData('E', BlockSize)),
            TReplyStatus::OK);

        const ui32 integrityChunk =
            disk.FirstChunkId + PersistentBufferInitChunks + 1;
        const ui32 pairOffset = NDDisk::IntegrityChunkHeaderRegionSize;
        TString badCurrent = storage.GetBlock(integrityChunk, pairOffset + BlockSize);
        badCurrent.Detach()[0] ^= 1;
        storage.SetBlock(integrityChunk, pairOffset + BlockSize, std::move(badCurrent));

        ui32 integrityReads = 0;
        ui32 dataReads = 0;
        auto result = ReadDirect(ctx, disk, storage, creds, 12, 0, BlockSize,
            [&](const NPDisk::TEvChunkReadRaw& read) -> std::optional<TRope> {
                if (read.ChunkIdx == integrityChunk) {
                    ++integrityReads;
                } else {
                    ++dataReads;
                }
                return std::nullopt;
            });
        AssertDirectRead(result, payload, CalculateChecksums(payload));
        UNIT_ASSERT_VALUES_EQUAL(integrityReads, 1);
        UNIT_ASSERT_VALUES_EQUAL(dataReads, 1);
        UNIT_ASSERT_VALUES_EQUAL(
            GetChecksumCounter(ctx, disk, "IntegrityPairReads")->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(
            GetChecksumCounter(ctx, disk, "IntegrityCorruption")->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(
            GetChecksumCounter(ctx, disk, "IntegrityLostWriteDetected")->Val(), 0);
    }

    Y_UNIT_TEST(DirectReadRejectsBothCorruptedIntegritySlots) {
        TTestContext ctx;
        NDDisk::TDDiskConfig config;
        config.IntegrityChecksumCacheBytes = 1;
        const TDiskHandle disk = ctx.CreateDDisk(87, 1, config);
        const NDDisk::TQueryCredentials creds = Connect(ctx, disk.ServiceId, 207, 1);
        TFakeDiskStorage storage;

        AssertStatus(WriteDirect(
            ctx, disk, storage, creds, 13, 0, MakeData('C', BlockSize)),
            TReplyStatus::OK);
        AssertStatus(WriteDirect(ctx, disk, storage, creds, 13,
            NDDisk::ChecksumsPerIntegrityBlock * BlockSize, MakeData('E', BlockSize)),
            TReplyStatus::OK);

        const ui32 integrityChunk =
            disk.FirstChunkId + PersistentBufferInitChunks + 1;
        const ui32 pairOffset = NDDisk::IntegrityChunkHeaderRegionSize;
        for (ui32 slot = 0; slot < NDDisk::IntegrityPairSlots; ++slot) {
            TString corrupted =
                storage.GetBlock(integrityChunk, pairOffset + slot * BlockSize);
            corrupted.Detach()[0] ^= 1;
            storage.SetBlock(
                integrityChunk, pairOffset + slot * BlockSize, std::move(corrupted));
        }

        ui32 dataReads = 0;
        auto result = ReadDirect(ctx, disk, storage, creds, 13, 0, BlockSize,
            [&](const NPDisk::TEvChunkReadRaw& read) -> std::optional<TRope> {
                if (read.ChunkIdx != integrityChunk) {
                    ++dataReads;
                }
                return std::nullopt;
            });
        AssertStatus(result, TReplyStatus::CORRUPTED);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Record.ChecksumsSize(), 0);
        UNIT_ASSERT_C(result->Get()->Record.GetErrorReason().Contains(
            "both integrity slots are invalid"), result->Get()->Record.GetErrorReason());
        UNIT_ASSERT_VALUES_EQUAL(dataReads, 1);
        UNIT_ASSERT_VALUES_EQUAL(
            GetChecksumCounter(ctx, disk, "IntegrityPairReads")->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(
            GetChecksumCounter(ctx, disk, "IntegrityCorruption")->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(
            GetChecksumCounter(ctx, disk, "IntegrityLostWriteDetected")->Val(), 0);
    }

    Y_UNIT_TEST(DirectReadDetectsEvictedDigestLostWrite) {
        TTestContext ctx;
        NDDisk::TDDiskConfig config;
        config.IntegrityChecksumCacheBytes = 1;
        const TDiskHandle disk = ctx.CreateDDisk(88, 1, config);
        const NDDisk::TQueryCredentials creds = Connect(ctx, disk.ServiceId, 208, 1);
        TFakeDiskStorage storage;

        AssertStatus(WriteDirect(
            ctx, disk, storage, creds, 14, 0, MakeData('L', BlockSize)),
            TReplyStatus::OK);

        const ui32 integrityChunk =
            disk.FirstChunkId + PersistentBufferInitChunks + 1;
        const ui32 pairOffset = NDDisk::IntegrityChunkHeaderRegionSize;
        // Slot B is the valid, formatted pre-write image. Replacing both slots with it simulates
        // the acknowledged pair-0 write being lost while retaining valid metadata identities.
        const TString stale =
            storage.GetBlock(integrityChunk, pairOffset + BlockSize);

        AssertStatus(WriteDirect(ctx, disk, storage, creds, 14,
            NDDisk::ChecksumsPerIntegrityBlock * BlockSize, MakeData('E', BlockSize)),
            TReplyStatus::OK);
        storage.SetBlock(integrityChunk, pairOffset, stale);
        storage.SetBlock(integrityChunk, pairOffset + BlockSize, stale);

        ui32 dataReads = 0;
        auto result = ReadDirect(ctx, disk, storage, creds, 14, 0, BlockSize,
            [&](const NPDisk::TEvChunkReadRaw& read) -> std::optional<TRope> {
                if (read.ChunkIdx != integrityChunk) {
                    ++dataReads;
                }
                return std::nullopt;
            });
        AssertStatus(result, TReplyStatus::CORRUPTED);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Record.ChecksumsSize(), 0);
        UNIT_ASSERT_C(result->Get()->Record.GetErrorReason().Contains(
            "integrity digest mismatch"), result->Get()->Record.GetErrorReason());
        UNIT_ASSERT_VALUES_EQUAL(dataReads, 1);
        UNIT_ASSERT_VALUES_EQUAL(
            GetChecksumCounter(ctx, disk, "IntegrityPairReads")->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(
            GetChecksumCounter(ctx, disk, "IntegrityCorruption")->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(
            GetChecksumCounter(ctx, disk, "IntegrityLostWriteDetected")->Val(), 1);
    }
}

Y_UNIT_TEST_SUITE(TDDiskSyncSessionLoss) {

    // The source DDisk accepts a Sync source read and starts reading its disk. While the disk is
    // slow, the link between the nodes breaks. The source replies through the interconnect session
    // of the request, so the reply is lost for sure. The destination must still answer the Sync.
    Y_UNIT_TEST(SyncAnswersWhenSourceReplyIsLostWithSession) {
        constexpr ui32 DestinationNodeId = NodeId;
        constexpr ui32 SourceNodeId = NodeId + 1;
        TTestContext ctx(2);
        const TDiskHandle destination = ctx.CreateDDisk(50, 1);
        const TDiskHandle source = ctx.CreateDDisk(60, 1, {}, TTestContext::ChunkSize, std::nullopt, SourceNodeId);

        TFakeDiskStorage sourceStorage;
        const NDDisk::TBlockSelector selector{0, 0, 2 * BlockSize};
        const auto sourceCreds = Connect(ctx, source.ServiceId, 100, 1);
        AssertStatus(WriteDirect(ctx, source, sourceStorage, sourceCreds, selector.VChunkIndex,
            selector.OffsetInBytes, MakeData('S', selector.Size)), TReplyStatus::OK);
        const auto destinationCreds = Connect(ctx, destination.ServiceId, 100, 1);

        // a reply to a dead session is dropped on send, so count the replies of the source by its counter
        const auto sourceReadReplies = ctx.Counters
            ->GetSubgroup("counters", "ddisks")
            ->GetSubgroup("ddiskPool", "ddisk_pool")
            ->GetSubgroup("group", Sprintf("%09u", 0u))
            ->GetSubgroup("orderNumber", Sprintf("%02u", 0u))
            ->GetSubgroup("pdisk", Sprintf("%09u", source.PDiskId))
            ->GetSubgroup("media", "nvme")
            ->GetSubgroup("subsystem", "interface")
            ->GetSubgroup("operation", "Read")
            ->GetCounter("ReplyOk", true);
        UNIT_ASSERT_VALUES_EQUAL(sourceReadReplies->Val(), 0);
        ui32 sourceRepliesDelivered = 0;
        ctx.Runtime.FilterFunction = [&](ui32 nodeId, std::unique_ptr<IEventHandle>& ev) {
            if (nodeId == DestinationNodeId && ev->GetTypeRewrite() == NDDisk::TEvReadResult::EventType) {
                ++sourceRepliesDelivered;
            }
            return true;
        };

        auto sync = std::make_unique<NDDisk::TEvSync>(destinationCreds);
        sync->AddSegmentFromDDisk({SourceNodeId, source.PDiskId, source.SlotId},
            *sourceCreds.DDiskInstanceGuid, selector);
        SendToDDisk(ctx, destination.ServiceId, sync.release());

        const TActorId timeoutEdge = ctx.Runtime.AllocateEdgeActor(DestinationNodeId, __FILE__, __LINE__);
        ctx.Runtime.Schedule(TDuration::Minutes(10),
            new IEventHandle(timeoutEdge, timeoutEdge, new TEvents::TEvWakeup), nullptr, DestinationNodeId);
        const TActorId releaseEdge = ctx.Runtime.AllocateEdgeActor(SourceNodeId, __FILE__, __LINE__);

        auto replyFromPDisk = [&](const IEventHandle& request, IEventBase* response) {
            ctx.Runtime.Send(new IEventHandle(request.Sender, request.Recipient, response, 0, request.Cookie),
                request.Recipient.NodeId());
        };
        auto completeSourceRead = [&](IEventHandle& read) {
            replyFromPDisk(read, new NPDisk::TEvChunkReadRawResult(
                sourceStorage.Read(*read.Get<NPDisk::TEvChunkReadRaw>())));
        };

        std::vector<std::unique_ptr<IEventHandle>> heldSourceReads;
        bool disconnected = false;
        bool released = false;
        std::unique_ptr<IEventHandle> result;
        bool timedOut = false;
        // run until the Sync is answered and the slow source has replied too, or until the timeout
        while (!timedOut && !(result && sourceReadReplies->Val())) {
            auto ev = ctx.Runtime.WaitForEdgeActorEvent(
                {ctx.Edge, timeoutEdge, releaseEdge, source.PDiskEdge, destination.PDiskEdge});
            const ui32 type = ev->GetTypeRewrite();
            if (ev->Recipient == ctx.Edge) {
                UNIT_ASSERT_VALUES_EQUAL(type, NDDisk::TEvSyncResult::EventType);
                result = std::move(ev);
            } else if (ev->Recipient == timeoutEdge) {
                timedOut = true;
            } else if (ev->Recipient == releaseEdge) {
                // the slow disk completes; the source replies through the session that is gone
                released = true;
                for (const auto& read : std::exchange(heldSourceReads, {})) {
                    completeSourceRead(*read);
                }
            } else if (type == NPDisk::TEvChunkReadRaw::EventType && ev->GetRecipientRewrite() == source.PDiskEdge) {
                if (released) {
                    completeSourceRead(*ev);
                    continue;
                }
                heldSourceReads.push_back(std::move(ev));
                if (!disconnected) {
                    // the source has accepted the read and waits for its disk; now the link breaks
                    UNIT_ASSERT_VALUES_EQUAL(sourceReadReplies->Val(), 0);
                    disconnected = true;
                    const TActorId proxy = ctx.Runtime.GetNode(DestinationNodeId)->ActorSystem->InterconnectProxy(SourceNodeId);
                    ctx.Runtime.Send(new IEventHandle(TEvInterconnect::EvDisconnect, 0, proxy, {}, nullptr, 0),
                        DestinationNodeId);
                    ctx.Runtime.Schedule(TDuration::Seconds(1),
                        new IEventHandle(releaseEdge, releaseEdge, new TEvents::TEvWakeup), nullptr, SourceNodeId);
                }
            } else if (type == NPDisk::TEvCheckSpace::EventType) {
                replyFromPDisk(*ev, new NPDisk::TEvCheckSpaceResult(NKikimrProto::OK, 0, 0, 0, 0, 0, 0, 0, "", 0));
            } else {
                UNIT_FAIL("unexpected event " << type << " at " << ev->Recipient);
            }
        }

        UNIT_ASSERT(disconnected);
        UNIT_ASSERT(released);
        UNIT_ASSERT_VALUES_EQUAL_C(sourceReadReplies->Val(), 1, "the source must have replied after the link broke");
        UNIT_ASSERT_VALUES_EQUAL_C(sourceRepliesDelivered, 0, "the reply of the source must be lost with the session");
        UNIT_ASSERT_C(result, "Sync got no reply after the reply of its source was lost with the session");

        const auto& record = result->Get<NDDisk::TEvSyncResult>()->Record;
        UNIT_ASSERT_C(record.GetStatus() == TReplyStatus::ERROR, record.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL(record.SegmentResultsSize(), 1);
        UNIT_ASSERT_C(record.GetSegmentResults(0).GetStatus() == TReplyStatus::ERROR, record.ShortDebugString());
    }

    // The destination subscribes to the session of a remote source read. When no read waits for the source node
    // any more, the destination unsubscribes, so recreated DDisk actors leave no subscriptions behind.
    Y_UNIT_TEST(SyncUnsubscribesFromSourceNode) {
        constexpr ui32 DestinationNodeId = NodeId;
        constexpr ui32 SourceNodeId = NodeId + 1;
        TTestContext ctx(2);
        const TDiskHandle destination = ctx.CreateDDisk(50, 1);
        const TDiskHandle source = ctx.CreateDDisk(60, 1, {}, TTestContext::ChunkSize, std::nullopt, SourceNodeId);

        TFakeDiskStorage destinationStorage;
        TFakeDiskStorage sourceStorage;
        const NDDisk::TBlockSelector selector{0, 0, 2 * BlockSize};
        const TString payload = MakeData('S', selector.Size);
        const auto sourceCreds = Connect(ctx, source.ServiceId, 100, 1);
        AssertStatus(WriteDirect(ctx, source, sourceStorage, sourceCreds, selector.VChunkIndex,
            selector.OffsetInBytes, payload), TReplyStatus::OK);
        const auto destinationCreds = Connect(ctx, destination.ServiceId, 100, 1);

        const TActorId proxy = ctx.Runtime.GetNode(DestinationNodeId)->ActorSystem->InterconnectProxy(SourceNodeId);
        ui32 connected = 0;
        ui32 unsubscribes = 0;
        ctx.Runtime.FilterFunction = [&](ui32 nodeId, std::unique_ptr<IEventHandle>& ev) {
            if (nodeId == DestinationNodeId && ev->GetTypeRewrite() == TEvInterconnect::TEvNodeConnected::EventType) {
                ++connected;
            }
            if (nodeId == DestinationNodeId && ev->GetTypeRewrite() == TEvents::TSystem::Unsubscribe
                    && ev->GetRecipientRewrite() == proxy) {
                ++unsubscribes;
            }
            return true;
        };

        auto sync = std::make_unique<NDDisk::TEvSync>(destinationCreds);
        sync->AddSegmentFromDDisk({SourceNodeId, source.PDiskId, source.SlotId},
            *sourceCreds.DDiskInstanceGuid, selector);
        SendToDDisk(ctx, destination.ServiceId, sync.release());

        ui32 nextChunkId = 800000;
        std::unique_ptr<IEventHandle> result;
        while (!result) {
            auto ev = ctx.Runtime.WaitForEdgeActorEvent({ctx.Edge, source.PDiskEdge, destination.PDiskEdge});
            if (ev->Recipient == ctx.Edge) {
                UNIT_ASSERT_VALUES_EQUAL(ev->GetTypeRewrite(), NDDisk::TEvSyncResult::EventType);
                result = std::move(ev);
                continue;
            }
            TFakeDiskStorage& storage = ev->GetRecipientRewrite() == source.PDiskEdge
                ? sourceStorage : destinationStorage;
            std::unique_ptr<IEventBase> response;
            switch (ev->GetTypeRewrite()) {
                case NPDisk::TEvChunkReadRaw::EventType:
                    response = std::make_unique<NPDisk::TEvChunkReadRawResult>(
                        storage.Read(*ev->Get<NPDisk::TEvChunkReadRaw>()));
                    break;
                case NPDisk::TEvChunkWriteRaw::EventType:
                    storage.Write(*ev->Get<NPDisk::TEvChunkWriteRaw>());
                    response = std::make_unique<NPDisk::TEvChunkWriteRawResult>(NKikimrProto::OK, "");
                    break;
                case NPDisk::TEvLog::EventType: {
                    const auto& log = *ev->Get<NPDisk::TEvLog>();
                    auto logResult = std::make_unique<NPDisk::TEvLogResult>(NKikimrProto::OK, 0, "", 0);
                    logResult->Results.emplace_back(log.Lsn, log.Cookie);
                    response = std::move(logResult);
                    break;
                }
                case NPDisk::TEvChunkReserve::EventType: {
                    auto reserveResult = std::make_unique<NPDisk::TEvChunkReserveResult>(NKikimrProto::OK, 0);
                    for (ui32 i = 0; i < ev->Get<NPDisk::TEvChunkReserve>()->SizeChunks; ++i) {
                        reserveResult->ChunkIds.push_back(nextChunkId++);
                    }
                    response = std::move(reserveResult);
                    break;
                }
                case NPDisk::TEvCheckSpace::EventType:
                    response = std::make_unique<NPDisk::TEvCheckSpaceResult>(NKikimrProto::OK, 0, 0, 0, 0, 0, 0, 0, "", 0);
                    break;
                default:
                    UNIT_FAIL("unexpected PDisk event " << ev->GetTypeRewrite());
            }
            ctx.Runtime.Send(new IEventHandle(ev->Sender, ev->Recipient, response.release(), 0, ev->Cookie),
                ev->Recipient.NodeId());
        }

        const auto& record = result->Get<NDDisk::TEvSyncResult>()->Record;
        UNIT_ASSERT_C(record.GetStatus() == TReplyStatus::OK, record.ShortDebugString());
        UNIT_ASSERT_C(connected > 0, "the source read must subscribe to its session");
        UNIT_ASSERT_VALUES_EQUAL_C(unsubscribes, 1, "the destination must unsubscribe once no read waits for the source node");
    }
}

} // anonymous namespace
} // namespace NKikimr
