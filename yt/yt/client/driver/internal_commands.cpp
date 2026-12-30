#include "internal_commands.h"

#include "config.h"

#include <yt/yt/client/chunk_client/config.h>

#include <yt/yt/client/tablet_client/table_mount_cache.h>

#include <yt/yt/core/ytree/fluent.h>

namespace NYT::NDriver {

using namespace NConcurrency;
using namespace NApi;
using namespace NYTree;

////////////////////////////////////////////////////////////////////////////////

void TReadHunksCommand::Register(TRegistrar registrar)
{
    registrar.Parameter("descriptors", &TThis::Descriptors);

    registrar.Parameter("parse_header", &TThis::ParseHeader)
        .Default(true);
}

void TReadHunksCommand::DoExecute(ICommandContextPtr context)
{
    Options.Config = UpdateYsonStruct(
        context->GetConfig()->ChunkFragmentReader,
        ChunkFragmentReader);
    Options.ParseHeader = ParseHeader;

    std::vector<THunkDescriptor> descriptors;
    descriptors.reserve(Descriptors.size());
    for (const auto& descriptor : Descriptors) {
        descriptors.push_back(*descriptor);
    }

    auto internalClient = context->GetInternalClientOrThrow();
    auto responses = WaitFor(internalClient->ReadHunks(descriptors, Options))
        .ValueOrThrow();

    context->ProduceOutputValue(BuildYsonStringFluently()
        .BeginMap()
            .Item("hunks").DoListFor(responses, [&] (auto fluent, const TSharedRef& response) {
                fluent
                    .Item().BeginMap()
                        .Item(HunkPayloadKey).Value(TStringBuf(response.Begin(), response.End()))
                    .EndMap();
            })
        .EndMap());
}

////////////////////////////////////////////////////////////////////////////////

void TWriteHunksCommand::Register(TRegistrar registrar)
{
    registrar.Parameter("path", &TThis::Path);
    registrar.Parameter("tablet_index", &TThis::TabletIndex);
    registrar.Parameter("payloads", &TThis::Payloads);
}

void TWriteHunksCommand::DoExecute(ICommandContextPtr context)
{
    auto internalClient = context->GetInternalClientOrThrow();

    std::vector<TSharedRef> payloads;
    payloads.reserve(Payloads.size());
    for (const auto& payload : Payloads) {
        payloads.push_back(TSharedRef::FromString(payload));
    }

    auto descriptors = WaitFor(internalClient->WriteHunks(Path, TabletIndex, payloads))
        .ValueOrThrow();

    std::vector<NApi::TSerializableHunkDescriptorPtr> serializableDescriptors;
    serializableDescriptors.reserve(descriptors.size());
    for (const auto& descriptor : descriptors) {
        serializableDescriptors.push_back(CreateSerializableHunkDescriptor(descriptor));
    }

    context->ProduceOutputValue(BuildYsonStringFluently()
        .Value(serializableDescriptors));
}

////////////////////////////////////////////////////////////////////////////////

void TLockHunkStoreCommand::Register(TRegistrar registrar)
{
    registrar.Parameter("path", &TThis::Path);
    registrar.Parameter("tablet_index", &TThis::TabletIndex);
    registrar.Parameter("store_id", &TThis::StoreId);
    registrar.Parameter("locker_tablet_id", &TThis::LockerTabletId);
}

void TLockHunkStoreCommand::DoExecute(ICommandContextPtr context)
{
    auto internalClient = context->GetInternalClientOrThrow();

    WaitFor(internalClient->LockHunkStore(
        Path,
        TabletIndex,
        StoreId,
        LockerTabletId))
        .ThrowOnError();

    ProduceEmptyOutput(context);
}

////////////////////////////////////////////////////////////////////////////////

void TUnlockHunkStoreCommand::Register(TRegistrar registrar)
{
    registrar.Parameter("path", &TThis::Path);
    registrar.Parameter("tablet_index", &TThis::TabletIndex);
    registrar.Parameter("store_id", &TThis::StoreId);
    registrar.Parameter("locker_tablet_id", &TThis::LockerTabletId);
}

void TUnlockHunkStoreCommand::DoExecute(ICommandContextPtr context)
{
    auto internalClient = context->GetInternalClientOrThrow();

    WaitFor(internalClient->UnlockHunkStore(
        Path,
        TabletIndex,
        StoreId,
        LockerTabletId))
        .ThrowOnError();

    ProduceEmptyOutput(context);
}

////////////////////////////////////////////////////////////////////////////////

void TGetConnectionConfigCommand::DoExecute(ICommandContextPtr context)
{
    auto client = context->GetRootClient();

    context->ProduceOutputValue(client->GetConnection()->GetConfigYson());
}

////////////////////////////////////////////////////////////////////////////////

void TIssueLeaseCommand::Register(TRegistrar registrar)
{
    registrar.Parameter("cell_id", &TThis::CellId);
    registrar.Parameter("lease_id", &TThis::LeaseId);
}

void TIssueLeaseCommand::DoExecute(ICommandContextPtr context)
{
    auto internalClient = context->GetInternalClientOrThrow();

    WaitFor(internalClient->IssueLease(CellId, LeaseId))
        .ThrowOnError();

    ProduceEmptyOutput(context);
}

////////////////////////////////////////////////////////////////////////////////

void TRevokeLeaseCommand::Register(TRegistrar registrar)
{
    registrar.Parameter("cell_id", &TThis::CellId);
    registrar.Parameter("lease_id", &TThis::LeaseId);
    registrar.Parameter("force", &TThis::Force)
        .Default(false);
}

void TRevokeLeaseCommand::DoExecute(ICommandContextPtr context)
{
    auto internalClient = context->GetInternalClientOrThrow();

    WaitFor(internalClient->RevokeLease(CellId, LeaseId, Force))
        .ThrowOnError();

    ProduceEmptyOutput(context);
}

////////////////////////////////////////////////////////////////////////////////

void TReferenceLeaseCommand::Register(TRegistrar registrar)
{
    registrar.Parameter("cell_id", &TThis::CellId);
    registrar.Parameter("lease_id", &TThis::LeaseId);
    registrar.Parameter("persistent", &TThis::Persistent);
    registrar.Parameter("force", &TThis::Force);
}

void TReferenceLeaseCommand::DoExecute(ICommandContextPtr context)
{
    auto internalClient = context->GetInternalClientOrThrow();

    WaitFor(internalClient->ReferenceLease(
        CellId,
        LeaseId,
        Persistent,
        Force))
        .ThrowOnError();

    ProduceEmptyOutput(context);
}

////////////////////////////////////////////////////////////////////////////////

void TUnreferenceLeaseCommand::Register(TRegistrar registrar)
{
    registrar.Parameter("cell_id", &TThis::CellId);
    registrar.Parameter("lease_id", &TThis::LeaseId);
    registrar.Parameter("persistent", &TThis::Persistent);
}

void TUnreferenceLeaseCommand::DoExecute(ICommandContextPtr context)
{
    auto internalClient = context->GetInternalClientOrThrow();

    WaitFor(internalClient->UnreferenceLease(CellId, LeaseId, Persistent))
        .ThrowOnError();

    ProduceEmptyOutput(context);
}

////////////////////////////////////////////////////////////////////////////////

void TForsakeChaosCoordinator::Register(TRegistrar registrar)
{
    registrar.Parameter("chaos_cell_id", &TThis::ChaosCellId_);
    registrar.Parameter("coordinator_cell_id", &TThis::CoordinatorCellId_);
}

void TForsakeChaosCoordinator::DoExecute(ICommandContextPtr context)
{
    WaitFor(context->GetInternalClientOrThrow()->ForsakeChaosCoordinator(ChaosCellId_, CoordinatorCellId_))
        .ThrowOnError();
}

////////////////////////////////////////////////////////////////////////////////

void TForsakeChaosShortcut::Register(TRegistrar registrar)
{
    registrar.Parameter("coordinator_cell_id", &TThis::CoordinatorCellId_);
    registrar.Parameter("chaos_object_id", &TThis::ChaosObjectId_);
}

void TForsakeChaosShortcut::DoExecute(ICommandContextPtr context)
{
    WaitFor(context->GetInternalClientOrThrow()->ForsakeChaosShortcut(CoordinatorCellId_, ChaosObjectId_))
        .ThrowOnError();
}

////////////////////////////////////////////////////////////////////////////////

void TRemoveChaosCellMailbox::Register(TRegistrar registrar)
{
    registrar.Parameter("chaos_cell_id", &TThis::ChaosCellId_);
    registrar.Parameter("destination_cell_id", &TThis::DestinationCellId_);
}

void TRemoveChaosCellMailbox::DoExecute(ICommandContextPtr context)
{
    WaitFor(context->GetInternalClientOrThrow()->RemoveChaosCellMailbox(ChaosCellId_, DestinationCellId_))
        .ThrowOnError();
}

////////////////////////////////////////////////////////////////////////////////

void TGetOrderedTabletSafeTrimRowCount::Register(TRegistrar registrar)
{
    registrar.Parameter("requests", &TThis::Requests_);
}

void TGetOrderedTabletSafeTrimRowCount::DoExecute(ICommandContextPtr context)
{
    auto internalClient = context->GetInternalClientOrThrow();

    std::vector<TGetOrderedTabletSafeTrimRowCountRequest> requests;
    requests.reserve(Requests_.size());
    for (const auto& request : Requests_) {
        requests.push_back(*request);
    }

    auto responses = WaitFor(internalClient->GetOrderedTabletSafeTrimRowCount(requests, Options))
        .ValueOrThrow();

    context->ProduceOutputValue(BuildYsonStringFluently()
        .Value(responses));
}

////////////////////////////////////////////////////////////////////////////////

void TGetConnectionOrchidValue::Register(TRegistrar registrar)
{
    registrar.ParameterWithUniversalAccessor<TYPath>("path", [] (TGetConnectionOrchidValue* command) -> auto& {
        return command->Options.Path;
    })
        .Optional(/*init*/ false);
}

void TGetConnectionOrchidValue::DoExecute(ICommandContextPtr context)
{
    auto internalClient = context->GetInternalClientOrThrow();

    auto response = WaitFor(internalClient->GetConnectionOrchidValue(Options))
        .ValueOrThrow();

    context->ProduceOutputValue(response);
}

////////////////////////////////////////////////////////////////////////////////

void TExecutePluginCommand::Register(TRegistrar registrar)
{
    registrar.Parameter("path", &TThis::Path_);
    registrar.Parameter("transaction_id", &TThis::TransactionId_)
        .Default();
    registrar.Parameter("prerequisite_transaction_ids", &TThis::PrerequisiteTransactionIds_)
        .Default();
    registrar.Parameter("prerequisite_revisions", &TThis::PrerequisiteRevisions_)
        .Default();
}

void TExecutePluginCommand::DoExecute(ICommandContextPtr context)
{
    if (Options.Timeout && *Options.Timeout <= TDuration::Zero()) {
        THROW_ERROR_EXCEPTION("ExecutePlugin timeout must be positive");
    }

    if (TransactionId_) {
        THROW_ERROR_EXCEPTION("ExecutePlugin does not support transactions");
    }

    if (!PrerequisiteTransactionIds_.empty() || !PrerequisiteRevisions_.empty()) {
        THROW_ERROR_EXCEPTION("ExecutePlugin does not support prerequisites");
    }

    auto internalClient = context->GetInternalClientOrThrow();
    auto response = WaitFor(internalClient->ExecutePlugin(Path_, context->Request().InputStream, Options))
        .ValueOrThrow();

    ProduceResponseParameters(context, /*producer*/ {});
    WaitFor(context->Request().OutputStream->Write(response))
        .ThrowOnError();
}

bool TExecutePluginCommand::HasResponseParameters() const
{
    return true;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NDriver
