#pragma once

#include "command.h"

#include <yt/yt/client/api/internal_client.h>

#include <yt/yt/core/ytree/public.h>

namespace NYT::NDriver {

////////////////////////////////////////////////////////////////////////////////

class TReadHunksCommand
    : public TTypedCommand<NApi::TReadHunksOptions>
{
public:
    REGISTER_YSON_STRUCT_LITE(TReadHunksCommand);

    static void Register(TRegistrar registrar);

private:
    std::vector<NApi::TSerializableHunkDescriptorPtr> Descriptors;
    NYTree::INodePtr ChunkFragmentReader;

    bool ParseHeader;

    void DoExecute(ICommandContextPtr context) override;
};

////////////////////////////////////////////////////////////////////////////////

class TWriteHunksCommand
    : public TTypedCommand<NApi::TWriteHunksOptions>
{
public:
    REGISTER_YSON_STRUCT_LITE(TWriteHunksCommand);

    static void Register(TRegistrar registrar);

private:
    NYTree::TYPath Path;
    int TabletIndex;
    std::vector<std::string> Payloads;

    void DoExecute(ICommandContextPtr context) override;
};

////////////////////////////////////////////////////////////////////////////////

class TLockHunkStoreCommand
    : public TTypedCommand<NApi::TLockHunkStoreOptions>
{
public:
    REGISTER_YSON_STRUCT_LITE(TLockHunkStoreCommand);

    static void Register(TRegistrar registrar);

private:
    NYTree::TYPath Path;
    int TabletIndex;
    NTabletClient::TStoreId StoreId;
    NTabletClient::TTabletId LockerTabletId;

    void DoExecute(ICommandContextPtr context) override;
};

////////////////////////////////////////////////////////////////////////////////

class TUnlockHunkStoreCommand
    : public TTypedCommand<NApi::TUnlockHunkStoreOptions>
{
public:
    REGISTER_YSON_STRUCT_LITE(TUnlockHunkStoreCommand);

    static void Register(TRegistrar registrar);

private:
    NYTree::TYPath Path;
    int TabletIndex;
    NTabletClient::TStoreId StoreId;
    NTabletClient::TTabletId LockerTabletId;

    void DoExecute(ICommandContextPtr context) override;
};

////////////////////////////////////////////////////////////////////////////////

struct TGetConnectionConfigCommandOptions
{ };

class TGetConnectionConfigCommand
    : public TTypedCommand<TGetConnectionConfigCommandOptions>
{
public:
    REGISTER_YSON_STRUCT_LITE(TGetConnectionConfigCommand);

    static void Register(TRegistrar /*registrar*/)
    { }

private:
    void DoExecute(ICommandContextPtr context) override;
};

////////////////////////////////////////////////////////////////////////////////

class TIssueLeaseCommand
    : public TTypedCommand<NApi::TIssueLeaseOptions>
{
public:
    REGISTER_YSON_STRUCT_LITE(TIssueLeaseCommand);

    static void Register(TRegistrar registrar);

private:
    NHydra::TCellId CellId;
    NObjectClient::TObjectId LeaseId;

    void DoExecute(ICommandContextPtr context) override;
};

////////////////////////////////////////////////////////////////////////////////

class TRevokeLeaseCommand
    : public TTypedCommand<NApi::TRevokeLeaseOptions>
{
public:
    REGISTER_YSON_STRUCT_LITE(TRevokeLeaseCommand);

    static void Register(TRegistrar registrar);

private:
    NHydra::TCellId CellId;
    NObjectClient::TObjectId LeaseId;
    bool Force;

    void DoExecute(ICommandContextPtr context) override;
};

////////////////////////////////////////////////////////////////////////////////

class TReferenceLeaseCommand
    : public TTypedCommand<NApi::TReferenceLeaseOptions>
{
public:
    REGISTER_YSON_STRUCT_LITE(TReferenceLeaseCommand);

    static void Register(TRegistrar registrar);

private:
    NHydra::TCellId CellId;
    NObjectClient::TObjectId LeaseId;
    bool Persistent;
    bool Force;

    void DoExecute(ICommandContextPtr context) override;
};

////////////////////////////////////////////////////////////////////////////////

class TUnreferenceLeaseCommand
    : public TTypedCommand<NApi::TUnreferenceLeaseOptions>
{
public:
    REGISTER_YSON_STRUCT_LITE(TUnreferenceLeaseCommand);

    static void Register(TRegistrar registrar);

private:
    NHydra::TCellId CellId;
    NObjectClient::TObjectId LeaseId;
    bool Persistent;

    void DoExecute(ICommandContextPtr context) override;
};

////////////////////////////////////////////////////////////////////////////////

class TForsakeChaosCoordinator
    : public TTypedCommand<NApi::TForsakeChaosCoordinatorOptions>
{
public:
    REGISTER_YSON_STRUCT_LITE(TForsakeChaosCoordinator);

    static void Register(TRegistrar registrar);

private:
    NHydra::TCellId ChaosCellId_;
    NHydra::TCellId CoordinatorCellId_;

    void DoExecute(ICommandContextPtr context) override;
};

////////////////////////////////////////////////////////////////////////////////

class TForsakeChaosShortcut
    : public TTypedCommand<NApi::TForsakeChaosShortcutOptions>
{
public:
    REGISTER_YSON_STRUCT_LITE(TForsakeChaosShortcut);

    static void Register(TRegistrar registrar);

private:
    NHydra::TCellId CoordinatorCellId_;
    NChaosClient::TChaosObjectId ChaosObjectId_;

    void DoExecute(ICommandContextPtr context) override;
};

////////////////////////////////////////////////////////////////////////////////

class TRemoveChaosCellMailbox
    : public TTypedCommand<NApi::TRemoveChaosCellMailboxOptions>
{
public:
    REGISTER_YSON_STRUCT_LITE(TRemoveChaosCellMailbox);

    static void Register(TRegistrar registrar);

private:
    NHydra::TCellId ChaosCellId_;
    NHydra::TCellId DestinationCellId_;

    void DoExecute(ICommandContextPtr context) override;
};

////////////////////////////////////////////////////////////////////////////////

class TGetOrderedTabletSafeTrimRowCount
    : public TTypedCommand<NApi::TGetOrderedTabletSafeTrimRowCountOptions>
{
public:
    REGISTER_YSON_STRUCT_LITE(TGetOrderedTabletSafeTrimRowCount);

    static void Register(TRegistrar registrar);

private:
    std::vector<NApi::TSerializableGetOrderedTabletSafeTrimRowCountRequestPtr> Requests_;

    void DoExecute(ICommandContextPtr context) override;
};

////////////////////////////////////////////////////////////////////////////////

class TGetConnectionOrchidValue
    : public TTypedCommand<NApi::TGetConnectionOrchidValueOptions>
{
public:
    REGISTER_YSON_STRUCT_LITE(TGetConnectionOrchidValue);

    static void Register(TRegistrar registrar);

private:
    void DoExecute(ICommandContextPtr context) override;
};

////////////////////////////////////////////////////////////////////////////////

class TExecutePluginCommand
    : public TTypedCommand<NApi::TExecutePluginOptions>
{
public:
    REGISTER_YSON_STRUCT_LITE(TExecutePluginCommand);

    static void Register(TRegistrar registrar);

private:
    NYPath::TYPath Path_;
    NTransactionClient::TTransactionId TransactionId_;
    std::vector<NTransactionClient::TTransactionId> PrerequisiteTransactionIds_;
    std::vector<NApi::TPrerequisiteRevisionConfigPtr> PrerequisiteRevisions_;

    void DoExecute(ICommandContextPtr context) override;
    bool HasResponseParameters() const override;
};

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NDriver
