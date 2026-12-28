#pragma once

#include "chaos_injector_control.h"

#include <library/cpp/threading/hot_swap/hot_swap.h>

#include <util/generic/hash.h>
#include <util/generic/hash_set.h>
#include <util/generic/vector.h>
#include <util/system/mutex.h>

#include <memory>
#include <optional>

namespace NYdb::NBS::NBlockStore::NStorage::NTransport {

////////////////////////////////////////////////////////////////////////////////

// Decorates IStorageTransport and simulates undelivery for disabled nodes.
class TTransportChaosInjector final: public ITransportWithChaosInjectorControl
{
public:
    explicit TTransportChaosInjector(TStorageTransportPtr underlyingTransport);

    ~TTransportChaosInjector() override = default;

    // Disables nodeId for subsequent requests.
    void DisableNode(ui32 nodeId) override;

    // Enables nodeId for subsequent requests.
    void EnableNode(ui32 nodeId) override;

    // Returns true when nodeId is disabled.
    [[nodiscard]] bool IsNodeDisabled(ui32 nodeId) const override;

    // Delivers subsequent direct writes to nodeId and loses their replies.
    void LoseWriteRepliesFromNode(ui32 nodeId) override;

    // Returns true when the replies to direct writes to nodeId are lost.
    [[nodiscard]] bool AreWriteRepliesLost(ui32 nodeId) const override;

    // Arms a fault rule; armed rules are listed by GetFaultRules.
    void ArmFaultRule(TFaultRule rule) override;

    // Drops every armed fault rule.
    void ClearFaultRules() override;

    // Snapshot of armed rules, including exhausted ones.
    [[nodiscard]] TVector<TFaultRule> GetFaultRules() const override;

    // Connects through the underlying transport if the node is enabled.
    TConnectResultFutures Connect(const THostConnection& connection) override;

    // Reads from a persistent buffer or returns an undelivery error.
    NThreading::TFuture<TEvReadPersistentBufferResult> ReadFromPBuffer(
        const THostConnection& connection,
        const NKikimr::NDDisk::TBlockSelector& selector,
        TPBufferKey pBufferKey,
        NKikimr::NDDisk::TReadInstruction instruction,
        const TGuardedSgList& data,
        NWilson::TSpan* span) override;

    // Reads from a DDisk or returns an undelivery error.
    NThreading::TFuture<TEvReadResult> ReadFromDDisk(
        const THostConnection& connection,
        const NKikimr::NDDisk::TBlockSelector& selector,
        NKikimr::NDDisk::TReadInstruction instruction,
        const TGuardedSgList& data,
        NWilson::TSpan* span) override;

    // Writes to a persistent buffer or returns an undelivery error.
    NThreading::TFuture<TEvWritePersistentBufferResult> WriteToPBuffer(
        const THostConnection& connection,
        const NKikimr::NDDisk::TBlockSelector& selector,
        ui64 lsn,
        NKikimr::NDDisk::TWriteInstruction instruction,
        const TGuardedSgList& data,
        const TBlockChecksums& checksums,
        NWilson::TSpan* span) override;

    // Sends the request unless the coordinator is disabled. Replies from
    // target nodes disabled at dispatch time are reported as undelivered.
    void WriteToManyPBuffers(
        const THostConnection& connection,
        const NKikimr::NDDisk::TBlockSelector& selector,
        ui64 lsn,
        NKikimr::NDDisk::TWriteInstruction instruction,
        TVector<NKikimrBlobStorage::NDDisk::TDDiskId> persistentBufferIds,
        TDuration replyTimeout,
        const TGuardedSgList& data,
        const TBlockChecksums& checksums,
        std::shared_ptr<NWilson::TSpan> span,
        TWriteToManyPBuffersCallback callback) override;

    // Writes to a DDisk or returns an undelivery error.
    NThreading::TFuture<TEvWriteResult> WriteToDDisk(
        const THostConnection& connection,
        const NKikimr::NDDisk::TBlockSelector& selector,
        NKikimr::NDDisk::TWriteInstruction instruction,
        const TGuardedSgList& data,
        const TBlockChecksums& checksums,
        NWilson::TSpan* span) override;

    // Synchronizes a PBuffer with a DDisk or returns undelivery when either
    // node is disabled.
    NThreading::TFuture<TEvSyncResult> SyncWithPBuffer(
        const THostConnection& pbufferConnection,
        const THostConnection& ddiskConnection,
        TVector<NKikimr::NDDisk::TBlockSelector> selectors,
        TVector<TPBufferKey> pBufferKeys,
        NWilson::TSpan* span) override;

    // Erases persistent-buffer entries or returns an undelivery error.
    NThreading::TFuture<TEvErasePersistentBufferResult> BatchEraseFromPBuffer(
        const THostConnection& connection,
        TVector<TPBufferKey> pBufferKeys,
        NWilson::TSpan* span) override;

    // Erases a persistent-buffer range or returns an undelivery error.
    NThreading::TFuture<TEvErasePersistentBufferResult> BarrierEraseFromPBuffer(
        const THostConnection& connection,
        ui64 lsn,
        NWilson::TSpan* span) override;

    // Lists persistent-buffer entries or returns an undelivery error.
    NThreading::TFuture<TEvListPersistentBufferResult> ListPBufferEntries(
        const THostConnection& connection) override;

    // Deletes tablet chunks or returns an undelivery error.
    NThreading::TFuture<TEvDeleteTabletChunksResult> DeleteTabletChunks(
        const THostConnection& connection) override;

private:
    // A node is in at most one of these modes; the default is enabled.
    enum class ENodeMode
    {
        Disabled,           // Requests to the node fail with undelivery.
        WriteRepliesLost,   // Direct writes land, their replies are lost.
    };

    struct TNodeModes: public TAtomicRefCount<TNodeModes>
    {
        THashMap<ui32, ENodeMode> Modes;
    };

    struct TFaultRules: public TAtomicRefCount<TFaultRules>
    {
        TVector<TFaultRule> Items;
    };

    // Returns the node mode, or nothing when the node is enabled.
    [[nodiscard]] std::optional<ENodeMode> GetNodeMode(ui32 nodeId) const;
    // Sets the node mode, or clears it (enabled), in one atomic store.
    void SetNodeMode(ui32 nodeId, std::optional<ENodeMode> mode);

    const TStorageTransportPtr UnderlyingTransport;

    THotSwap<TNodeModes> NodeModes{MakeIntrusive<TNodeModes>()};

    // Serializes writers of FaultRules. THotSwap replaces the pointer
    // without compare-and-swap, so concurrent stores lose updates.
    TMutex FaultRulesLock;
    THotSwap<TFaultRules> FaultRules{MakeIntrusive<TFaultRules>()};
};

////////////////////////////////////////////////////////////////////////////////

}   // namespace NYdb::NBS::NBlockStore::NStorage::NTransport
