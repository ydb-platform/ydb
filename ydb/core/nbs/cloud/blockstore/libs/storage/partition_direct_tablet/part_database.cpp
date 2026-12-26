#include "part_database.h"

#include "part_schema.h"

namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect {

namespace {

////////////////////////////////////////////////////////////////////////////////

using TVChunkConfigProto = PartitionDirect::NProto::TVChunkConfig;

TVChunkConfigProto ToProto(const TVChunkConfig& cfg)
{
    TVChunkConfigProto proto;
    proto.SetVChunkIndex(cfg.GetVChunkIndex());
    const auto disabled = cfg.GetDisabledHosts();
    for (THostIndex i = 0; i < cfg.GetHostCount(); ++i) {
        proto.AddPBufferHostRoles(static_cast<ui32>(cfg.GetPBufferRole(i)));
        proto.AddDDiskHostRoles(static_cast<ui32>(cfg.GetDDiskRole(i)));
        if (!disabled.Get(i)) {
            proto.AddEnabledHosts(i);
        }
    }

    return proto;
}

TVChunkConfig FromProto(const TVChunkConfigProto& proto)
{
    THostRoles pbufferHosts(proto.PBufferHostRolesSize());
    THostRoles ddiskHosts(proto.DDiskHostRolesSize());
    THostMask enabledHosts;

    for (THostIndex i = 0; i < proto.PBufferHostRolesSize(); ++i) {
        pbufferHosts.SetRole(
            i,
            static_cast<EHostRole>(proto.GetPBufferHostRoles(i)));
    }

    for (THostIndex i = 0; i < proto.DDiskHostRolesSize(); ++i) {
        ddiskHosts.SetRole(
            i,
            static_cast<EHostRole>(proto.GetDDiskHostRoles(i)));
    }

    for (THostIndex i = 0; i < proto.EnabledHostsSize(); ++i) {
        enabledHosts.Set(static_cast<THostIndex>(proto.GetEnabledHosts(i)));
    }

    return TVChunkConfig::Make(
        proto.GetVChunkIndex(),
        pbufferHosts,
        ddiskHosts,
        enabledHosts);
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

void TPartitionDatabase::InitSchema()
{
    Materialize<TPartitionSchema>();

    TSchemaInitializer<TPartitionSchema::TTables>::InitStorage(
        Database.Alter());
}

////////////////////////////////////////////////////////////////////////////////

bool TPartitionDatabase::ReadVolumeConfig(
    TMaybe<NKikimrBlockStore::TVolumeConfig>& volumeConfig)
{
    using TTable = TPartitionSchema::TabletInfo;

    auto it = Table<TTable>().Key(1).Select<TTable::VolumeConfig>();

    if (!it.IsReady()) {
        return false;
    }

    if (it.IsValid() && it.HaveValue<TTable::VolumeConfig>()) {
        volumeConfig = it.GetValue<TTable::VolumeConfig>();
    }

    return true;
}

////////////////////////////////////////////////////////////////////////////////

bool TPartitionDatabase::ReadDirectBlockGroupsConnections(
    TMaybe<TDirectBlockGroupsConnections>& directBlockGroupsConnections)
{
    using TTable = TPartitionSchema::TabletInfo;

    auto it =
        Table<TTable>().Key(1).Select<TTable::DirectBlockGroupsConnections>();

    if (!it.IsReady()) {
        return false;
    }

    if (it.IsValid() && it.HaveValue<TTable::DirectBlockGroupsConnections>()) {
        directBlockGroupsConnections =
            it.GetValue<TTable::DirectBlockGroupsConnections>();
    }

    return true;
}

////////////////////////////////////////////////////////////////////////////////

bool TPartitionDatabase::ReadAllVChunkConfigs(TVChunkConfigs& out)
{
    using TTable = TPartitionSchema::VChunkConfigs;

    auto it = Table<TTable>().Range().Select<TTable::Config>();

    if (!it.IsReady()) {
        return false;
    }

    while (it.IsValid()) {
        if (it.HaveValue<TTable::Config>()) {
            auto parsedConfig = FromProto(it.GetValue<TTable::Config>());
            const ui32 vChunkIndex = parsedConfig.GetVChunkIndex();
            out[vChunkIndex] = std::move(parsedConfig);
        }
        if (!it.Next()) {
            return false;   // not ready
        }
    }

    return true;
}

////////////////////////////////////////////////////////////////////////////////

void TPartitionDatabase::StoreVolumeConfig(
    const NKikimrBlockStore::TVolumeConfig& volumeConfig)
{
    using TTable = TPartitionSchema::TabletInfo;

    Table<TTable>().Key(1).Update(
        NKikimr::NIceDb::TUpdate<TTable::VolumeConfig>(volumeConfig));
}

////////////////////////////////////////////////////////////////////////////////

void TPartitionDatabase::StoreDirectBlockGroupsConnections(
    const TDirectBlockGroupsConnections& directBlockGroupsConnections)
{
    using TTable = TPartitionSchema::TabletInfo;

    Table<TTable>().Key(1).Update(
        NKikimr::NIceDb::TUpdate<TTable::DirectBlockGroupsConnections>(
            directBlockGroupsConnections));
}

////////////////////////////////////////////////////////////////////////////////

void TPartitionDatabase::StoreVChunkConfig(const TVChunkConfig& cfg)
{
    using TTable = TPartitionSchema::VChunkConfigs;

    Table<TTable>()
        .Key(cfg.GetVChunkIndex())
        .Update(NKikimr::NIceDb::TUpdate<TTable::Config>(ToProto(cfg)));
}

////////////////////////////////////////////////////////////////////////////////

bool TPartitionDatabase::ReadAllDirtyMapStates(TDirtyMapStateProtos& out)
{
    using TTable = TPartitionSchema::DirtyMapStates;

    auto it =
        Table<TTable>().Range().Select<TTable::VChunkIndex, TTable::State>();

    if (!it.IsReady()) {
        return false;
    }

    while (it.IsValid()) {
        if (it.HaveValue<TTable::State>()) {
            out[it.GetValue<TTable::VChunkIndex>()] =
                it.GetValue<TTable::State>();
        }
        if (!it.Next()) {
            return false;   // not ready
        }
    }

    return true;
}

void TPartitionDatabase::StoreDirtyMapState(
    ui32 vChunkIndex,
    const TDirtyMapStateProto& state)
{
    using TTable = TPartitionSchema::DirtyMapStates;

    Table<TTable>()
        .Key(vChunkIndex)
        .Update(NKikimr::NIceDb::TUpdate<TTable::State>(state));
}

////////////////////////////////////////////////////////////////////////////////

bool TPartitionDatabase::ReadAllTouchedVChunks(TTouchedVChunks& out)
{
    using TTable = TPartitionSchema::TouchedVChunks;

    auto it = Table<TTable>()
                  .Range()
                  .Select<TTable::VChunkStartIndex, TTable::Mask>();

    if (!it.IsReady()) {
        return false;
    }

    while (it.IsValid()) {
        if (it.HaveValue<TTable::Mask>()) {
            out.Load({
                .VChunkStartIndex = it.GetValue<TTable::VChunkStartIndex>(),
                .Mask = it.GetValue<TTable::Mask>(),
            });
        }
        if (!it.Next()) {
            return false;   // not ready
        }
    }

    return true;
}

void TPartitionDatabase::StoreTouchedVChunkMask(
    const TTouchedVChunks::TChunk& chunk)
{
    using TTable = TPartitionSchema::TouchedVChunks;

    Table<TTable>()
        .Key(chunk.VChunkStartIndex)
        .Update(NKikimr::NIceDb::TUpdate<TTable::Mask>(chunk.Mask));
}

////////////////////////////////////////////////////////////////////////////////

bool TPartitionDatabase::ReadAddHostInProgress(
    TMaybe<TAddHostInProgress>& addHostInProgress)
{
    using TTable = TPartitionSchema::TabletInfo;

    auto it = Table<TTable>().Key(1).Select<TTable::AddHostInProgress>();

    if (!it.IsReady()) {
        return false;
    }

    if (it.IsValid() && it.HaveValue<TTable::AddHostInProgress>()) {
        addHostInProgress = it.GetValue<TTable::AddHostInProgress>();
    }

    return true;
}

////////////////////////////////////////////////////////////////////////////////

void TPartitionDatabase::StoreAddHostInProgress(
    const TAddHostInProgress& addHostInProgress)
{
    using TTable = TPartitionSchema::TabletInfo;

    Table<TTable>().Key(1).Update(
        NKikimr::NIceDb::TUpdate<TTable::AddHostInProgress>(addHostInProgress));
}

////////////////////////////////////////////////////////////////////////////////

void TPartitionDatabase::ClearAddHostInProgress()
{
    using TTable = TPartitionSchema::TabletInfo;

    Table<TTable>().Key(1).UpdateToNull<TTable::AddHostInProgress>();
}

////////////////////////////////////////////////////////////////////////////////

bool TPartitionDatabase::ReadRemoveHostInProgress(
    TMaybe<TRemoveHostInProgress>& removeHostInProgress)
{
    using TTable = TPartitionSchema::TabletInfo;

    auto it = Table<TTable>().Key(1).Select<TTable::RemoveHostInProgress>();

    if (!it.IsReady()) {
        return false;
    }

    if (it.IsValid() && it.HaveValue<TTable::RemoveHostInProgress>()) {
        removeHostInProgress = it.GetValue<TTable::RemoveHostInProgress>();
    }

    return true;
}

////////////////////////////////////////////////////////////////////////////////

void TPartitionDatabase::StoreRemoveHostInProgress(
    const TRemoveHostInProgress& removeHostInProgress)
{
    using TTable = TPartitionSchema::TabletInfo;

    Table<TTable>().Key(1).Update(
        NKikimr::NIceDb::TUpdate<TTable::RemoveHostInProgress>(
            removeHostInProgress));
}

////////////////////////////////////////////////////////////////////////////////

void TPartitionDatabase::ClearRemoveHostInProgress()
{
    using TTable = TPartitionSchema::TabletInfo;

    Table<TTable>().Key(1).UpdateToNull<TTable::RemoveHostInProgress>();
}

////////////////////////////////////////////////////////////////////////////////

bool TPartitionDatabase::ReadPBufferRetirements(
    TVector<std::pair<ui32, TString>>& out)
{
    using TTable = TPartitionSchema::PBufferRetirements;
    auto rows = Table<TTable>().Range().Select();
    while (rows.IsReady() && rows.IsValid()) {
        out.emplace_back(
            rows.GetValue<TTable::DBGIndex>(),
            rows.GetValue<TTable::PBufferId>());
        if (!rows.Next()) {
            return false;
        }
    }
    return rows.IsReady();
}

void TPartitionDatabase::StorePBufferRetirement(
    ui32 dbgId,
    const TString& pbufferId)
{
    using TTable = TPartitionSchema::PBufferRetirements;
    Table<TTable>().Key(dbgId, pbufferId).Update();
}

void TPartitionDatabase::DeletePBufferRetirement(
    ui32 dbgId,
    const TString& pbufferId)
{
    using TTable = TPartitionSchema::PBufferRetirements;
    Table<TTable>().Key(dbgId, pbufferId).Delete();
}

}   // namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect
