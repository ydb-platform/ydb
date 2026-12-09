#include "blobstorage_groupinfo.h"
#include "blobstorage_groupinfo_blobmap.h"
#include "blobstorage_groupinfo_iter.h"
#include "blobstorage_groupinfo_quorum.h"
#include "blobstorage_groupinfo_sets.h"
#include "blobstorage_groupinfo_partlayout.h"
#include "blobstorage_groupinfo_data_check.h"
#include <ydb/core/base/bridge.h>
#include <ydb/core/base/services/blobstorage_service_id.h>
#include <ydb/core/blobstorage/vdisk/ingress/blobstorage_ingress.h>
#include <ydb/core/protos/blobstorage.pb.h>
#include <ydb/core/protos/blobstorage_disk.pb.h>
#include <ydb/core/protos/bridge.pb.h>

#include <ydb/library/actors/core/interconnect.h>

#include <library/cpp/digest/crc32c/crc32c.h>

#include <util/string/printf.h>
#include <util/string/escape.h>
#include <util/stream/input.h>
#include <util/random/fast.h>
#include <util/system/unaligned_mem.h>
#include <util/string/vector.h>
#include <util/string/type.h>
#include <util/string/cast.h>

namespace NKikimr {

////////////////////////////////////////////////////////////////////////////
// TBlobStorageGroupInfo::TTopology
////////////////////////////////////////////////////////////////////////////
TBlobStorageGroupInfo::TTopology::TTopology(TBlobStorageGroupType gtype)
    : GType(gtype)
{}

TBlobStorageGroupInfo::TTopology::TTopology(TBlobStorageGroupType gtype, ui32 numFailRealms,
        ui32 numFailDomainsPerFailRealm, ui32 numVDisksPerFailDomain, bool finalize)
    : GType(gtype)
{
    FailRealms = {numFailRealms, {
        {numFailDomainsPerFailRealm, {
            {numVDisksPerFailDomain, TVDiskInfo{}}
        }}
    }};
    if (finalize) {
        FinalizeConstruction();
    }
}

TBlobStorageGroupInfo::TTopology::~TTopology() = default;

bool TBlobStorageGroupInfo::TTopology::EqualityCheck(const TTopology &t) {
    return GType.GetErasure() == t.GType.GetErasure() &&
        TotalFailDomains == t.TotalFailDomains &&
        TotalVDisks == t.TotalVDisks;
}

void TBlobStorageGroupInfo::TTopology::FinalizeConstruction() {
    // finish construction of topology structure
    ui32 failDomainOrderNumber = 0;
    ui32 vdiskOrderNumber = 0;
    VDiskIdForOrderNumber.clear();

    for (auto realm = FailRealms.begin(); realm != FailRealms.end(); ++realm) {
        for (auto domain = realm->FailDomains.begin(); domain != realm->FailDomains.end(); ++domain) {
            domain->FailDomainOrderNumber = failDomainOrderNumber++;
            for (auto vdisk = domain->VDisks.begin(); vdisk != domain->VDisks.end(); ++vdisk) {
                // calculate positions
                ui8 realmPos = realm - FailRealms.begin();            // it.GetFailRealmIdx()
                ui8 domainPos = domain - realm->FailDomains.begin();  // it.GetFailDomainIdx()
                ui8 vdiskPos = vdisk - domain->VDisks.begin();        // it.GetVDiskIdx());
                // fill in VDisk parameters
                vdisk->VDiskIdShort = TVDiskIdShort(realmPos, domainPos, vdiskPos);
                vdisk->OrderNumber = vdiskOrderNumber++;
                vdisk->FailDomainOrderNumber = domain->FailDomainOrderNumber;
                // fill in VDiskIdForOrderNumber
                VDiskIdForOrderNumber.push_back(vdisk->VDiskIdShort);
            }
        }
    }

    TotalFailDomains = failDomainOrderNumber;
    TotalVDisks = vdiskOrderNumber;
    // create blob mapper
    BlobMapper.reset(CreateMapper(GType, this));
    // create data integrity checker
    DataIntegrityChecker.reset(CreateDataIntegrityChecker(this));
}

bool TBlobStorageGroupInfo::TTopology::IsValidId(const TVDiskID& vdisk) const {
    if (vdisk.FailRealm >= FailRealms.size()) {
        return false;
    }
    if (vdisk.FailDomain >= GetNumFailDomainsPerFailRealm()) {
        return false;
    }
    if (vdisk.VDisk >= GetNumVDisksPerFailDomain()) {
        return false;
    }
    return true;
}

bool TBlobStorageGroupInfo::TTopology::IsValidId(const TVDiskIdShort& vdisk) const {
    if (vdisk.FailRealm >= FailRealms.size()) {
        return false;
    }
    if (vdisk.FailDomain >= GetNumFailDomainsPerFailRealm()) {
        return false;
    }
    if (vdisk.VDisk >= GetNumVDisksPerFailDomain()) {
        return false;
    }
    return true;
}

ui32 TBlobStorageGroupInfo::TTopology::GetFailDomainOrderNumber(const TVDiskIdShort& vdisk) const {
    return FailRealms[vdisk.FailRealm].FailDomains[vdisk.FailDomain].VDisks[vdisk.VDisk].FailDomainOrderNumber;
}

TVDiskIdShort TBlobStorageGroupInfo::TTopology::GetVDiskId(ui32 orderNumber) const {
    return VDiskIdForOrderNumber[orderNumber];
}

const TBlobStorageGroupInfo::TFailDomain& TBlobStorageGroupInfo::TTopology::GetFailDomain(const TVDiskIdShort& vdisk) const {
    return FailRealms[vdisk.FailRealm].FailDomains[vdisk.FailDomain];
}

const TBlobStorageGroupInfo::TFailDomain& TBlobStorageGroupInfo::TTopology::GetFailDomain(ui32 failDomainOrderNumber) const {
    ui32 realm = 0;
    while (failDomainOrderNumber >= FailRealms[realm].FailDomains.size()) {
        failDomainOrderNumber -= FailRealms[realm].FailDomains.size();
        ++realm;
    }
    return FailRealms[realm].FailDomains[failDomainOrderNumber];
}

ui32 TBlobStorageGroupInfo::TTopology::GetOrderNumber(const TVDiskIdShort &vdisk) const {
    return FailRealms[vdisk.FailRealm].FailDomains[vdisk.FailDomain].VDisks[vdisk.VDisk].OrderNumber;
}

void TBlobStorageGroupInfo::TTopology::PickSubgroup(ui32 hash, TBlobStorageGroupInfo::TOrderNums &orderNums) const {
    return BlobMapper->PickSubgroup(hash, orderNums);
}

bool TBlobStorageGroupInfo::TTopology::BelongsToSubgroup(const TVDiskIdShort& vdisk, ui32 hash) const {
    return BlobMapper->BelongsToSubgroup(vdisk, hash);
}

ui32 TBlobStorageGroupInfo::TTopology::GetIdxInSubgroup(const TVDiskIdShort& vdisk, ui32 hash) const {
    return BlobMapper->GetIdxInSubgroup(vdisk, hash);
}

bool TBlobStorageGroupInfo::TTopology::IsHandoff(const TVDiskIdShort& vdisk, ui32 hash) const {
    return BlobMapper->GetIdxInSubgroup(vdisk, hash) >= GType.TotalPartCount();
}

TVDiskIdShort TBlobStorageGroupInfo::TTopology::GetVDiskInSubgroup(ui32 idxInSubgroup, ui32 hash) const {
    return BlobMapper->GetVDiskInSubgroup(idxInSubgroup, hash);
}

IBlobToDiskMapper *TBlobStorageGroupInfo::TTopology::CreateMapper(TBlobStorageGroupType gtype,
                                                                  const TTopology *topology)
{
    switch (gtype.GetErasure()) {
        case TBlobStorageGroupType::ErasureNone:
        case TBlobStorageGroupType::Erasure4Plus2Block:
        case TBlobStorageGroupType::Erasure8Plus2Block:
        case TBlobStorageGroupType::Erasure4Plus3Block:
        case TBlobStorageGroupType::Erasure3Plus3Block:
        case TBlobStorageGroupType::ErasureMirror3of4:
            return IBlobToDiskMapper::CreateBasicMapper(topology);

        case TBlobStorageGroupType::ErasureMirror3dc:
            return IBlobToDiskMapper::CreateMirror3dcMapper(topology);

        default:
            Y_ABORT("unexpected erasure type 0x%08" PRIx32, static_cast<ui32>(gtype.GetErasure()));
    }

    Y_ABORT();
}

TBlobStorageGroupInfo::IDataIntegrityChecker*
TBlobStorageGroupInfo::TTopology::CreateDataIntegrityChecker(const TTopology* topology) {
    switch (topology->GType.GetErasure()) {
        case TBlobStorageGroupType::Erasure4Plus2Block:
        case TBlobStorageGroupType::Erasure8Plus2Block:
            return new TDataIntegrityCheckerParityBlock(topology);
        case TBlobStorageGroupType::ErasureNone:
        case TBlobStorageGroupType::Erasure4Plus3Block:
        case TBlobStorageGroupType::Erasure3Plus3Block:
            return new TDataIntegrityCheckerTrivial(topology);

        case TBlobStorageGroupType::ErasureMirror3dc:
            return new TDataIntegrityCheckerMirror3dc(topology);

        case TBlobStorageGroupType::ErasureMirror3of4:
            return new TDataIntegrityCheckerMirror3of4(topology);

        default:
            Y_ABORT("unexpected erasure type 0x%08" PRIx32,
                   static_cast<ui32>(topology->GType.GetErasure()));
    }
}

TString TBlobStorageGroupInfo::TTopology::ToString() const {
    TStringStream str;
    str << "{GType# " << GType.ToString();
    str << " FailRealms# {";
    for (ui32 realmIdx = 0; realmIdx < FailRealms.size(); ++realmIdx) {
        const TFailRealm& realm = FailRealms[realmIdx];
        str << (realmIdx ? " " : "") << "[" << realmIdx << "]# TFailRealm{ FailDomains# {";
        for (ui32 domainIdx = 0; domainIdx < realm.FailDomains.size(); ++domainIdx) {
            const TFailDomain& domain = realm.FailDomains[domainIdx];
            str << (domainIdx ? " " : "") << "[" << domainIdx << "]# TFailDomain{";
            str << "FailDomainOrderNumber# " << domain.FailDomainOrderNumber
                << " VDisks# {";
            for (ui32 vdiskIdx = 0; vdiskIdx < domain.VDisks.size(); ++vdiskIdx) {
                const TVDiskInfo& info = domain.VDisks[vdiskIdx];
                str << (vdiskIdx ? " " : "") << "[" << vdiskIdx << "]# TVDiskInfo{"
                << "OrderNumber# " << info.OrderNumber
                << " FailDomainOrderNumber# " << info.FailDomainOrderNumber
                << "}";
            }
            str << "}";
        }
        str << "}}";
    }
    str << "}}";
    return str.Str();
}



////////////////////////////////////////////////////////////////////////////
// TBlobStorageGroupInfo::TDynamicInfo
////////////////////////////////////////////////////////////////////////////
TBlobStorageGroupInfo::TDynamicInfo::TDynamicInfo(TGroupId groupId, ui32 groupGen)
    : GroupId(groupId)
    , GroupGeneration(groupGen)
{}

////////////////////////////////////////////////////////////////////////////
// TBlobStorageGroupInfo
////////////////////////////////////////////////////////////////////////////
TBlobStorageGroupInfo::TBlobStorageGroupInfo(TBlobStorageGroupType gtype, ui32 numVDisksPerFailDomain,
        ui32 numFailDomains, ui32 numFailRealms, const TVector<TActorId> *vdiskIds, EEncryptionMode encryptionMode,
        ELifeCyclePhase lifeCyclePhase, TCypherKey key, TGroupId groupId, ui32 groupSizeInUnits)
    : GroupID(groupId)
    , GroupGeneration(1)
    , Type(gtype)
    , GroupSizeInUnits(groupSizeInUnits)
    , Dynamic(GroupID, GroupGeneration)
    , EncryptionMode(encryptionMode)
    , LifeCyclePhase(lifeCyclePhase)
    , Key(key)
{
    if (!numFailDomains) {
        numFailDomains = gtype.BlobSubgroupSize();
    }

    TTopology topology(gtype);
    topology.FailRealms.resize(numFailRealms);
    for (TFailRealm& realm : topology.FailRealms) {
        realm.FailDomains.resize(numFailDomains);
        for (TFailDomain& domain : realm.FailDomains) {
            domain.VDisks.resize(numVDisksPerFailDomain);
        }
    }
    Topology = std::make_shared<TTopology>(std::move(topology));
    Topology->FinalizeConstruction();
    Mirror3dcQuorum = PrepareMirror3dcGroupQuorum();

    for (ui32 i = 0, num = Topology->GetTotalVDisksNum(); i < num; ++i) {
        Dynamic.PushBackActorId(vdiskIds ? vdiskIds->at(i) : MakeBlobStorageVDiskID(1, i + 1, 0));
    }
}

TBlobStorageGroupInfo::TBlobStorageGroupInfo(std::shared_ptr<TTopology> topology, TDynamicInfo&& dyn, TString storagePoolName,
        TMaybe<TKikimrScopeId> acceptedScope, NPDisk::EDeviceType deviceType, ui32 groupSizeInUnits)
    : GroupID(dyn.GroupId)
    , GroupGeneration(dyn.GroupGeneration)
    , Type(topology->GType)
    , GroupSizeInUnits(groupSizeInUnits)
    , Topology(std::move(topology))
    , Dynamic(std::move(dyn))
    , Mirror3dcQuorum(PrepareMirror3dcGroupQuorum())
    , AcceptedScope(acceptedScope)
    , StoragePoolName(std::move(storagePoolName))
    , DeviceType(deviceType)
{
}

TBlobStorageGroupInfo::TBlobStorageGroupInfo(TTopology&& topology, TDynamicInfo&& dyn, TString storagePoolName,
        TMaybe<TKikimrScopeId> acceptedScope, NPDisk::EDeviceType deviceType, ui32 groupSizeInUnits)
    : TBlobStorageGroupInfo(std::make_shared<TTopology>(std::move(topology)), std::move(dyn), std::move(storagePoolName),
            std::move(acceptedScope), deviceType, groupSizeInUnits)
{
    Topology->FinalizeConstruction();
}

TBlobStorageGroupInfo::TBlobStorageGroupInfo(const TIntrusivePtr<TBlobStorageGroupInfo>& info, const TVDiskID& vdiskId,
        const TActorId& actorId)
    : GroupID(vdiskId.GroupID)
    , GroupGeneration(vdiskId.GroupGeneration)
    , Type(info->Type)
    , GroupSizeInUnits(info->GroupSizeInUnits)
    , Topology(info->Topology)
    , Dynamic(GroupID, GroupGeneration)
    , Mirror3dcQuorum(info->Mirror3dcQuorum)
    , EncryptionMode(info->EncryptionMode)
    , LifeCyclePhase(info->LifeCyclePhase)
    , Key(info->Key)
    , AcceptedScope(info->AcceptedScope)
    , StoragePoolName(info->StoragePoolName)
    , DeviceType(info->DeviceType)
{
    Dynamic.ServiceIdForOrderNumber.resize(Topology->GetTotalVDisksNum(), TActorId());
    Dynamic.ServiceIdForOrderNumber[GetOrderNumber(vdiskId)] = actorId;
    Dynamic.Mirror3dcState = info->Dynamic.Mirror3dcState;
}

TBlobStorageGroupInfo::TBlobStorageGroupInfo(const TBlobStorageGroupInfo& other, TInlinePileViewTag)
    : GroupID(other.GroupID)
    , GroupGeneration(other.GroupGeneration)
    , Type(other.Type)
    , GroupSizeInUnits(other.GroupSizeInUnits)
    , BlobDepotId(other.BlobDepotId)
    , DecommitStatus(other.DecommitStatus)
    , Group(other.Group)
    , Topology(other.Topology)
    , Dynamic(other.Dynamic)
    , Mirror3dcQuorum(other.Mirror3dcQuorum)
    , EncryptionMode(other.EncryptionMode)
    , LifeCyclePhase(other.LifeCyclePhase)
    , GroupKeyNonce(other.GroupKeyNonce)
    , Key(other.Key)
    , AcceptedScope(other.AcceptedScope)
    , StoragePoolName(other.StoragePoolName)
    , DeviceType(other.DeviceType)
    , BridgeProxyGroupId(other.BridgeProxyGroupId)
    , BridgePileId(other.BridgePileId)
{
    // keep BridgeProxyGroupId, so the DS proxy treats this group as an ordinary pile one accessible only through the
    // bridge proxy. Keep BridgeGroupState in the protobuf as well: queues retain this protobuf and may send it back
    // through a VDisk to NodeWarden, which needs it to recognize the inline pile.
}

TIntrusivePtr<TBlobStorageGroupInfo> TBlobStorageGroupInfo::MakeInlinePileView() const {
    Y_ABORT_UNLESS(IsInlinePile());
    return TIntrusivePtr<TBlobStorageGroupInfo>(new TBlobStorageGroupInfo(*this, TInlinePileViewTag()));
}

bool TBlobStorageGroupInfo::DecommitBlocksWrites() const {
    switch (DecommitStatus) {
        case NKikimrBlobStorage::TGroupDecommitStatus::NONE:
        case NKikimrBlobStorage::TGroupDecommitStatus::PENDING:
            return false;

        case NKikimrBlobStorage::TGroupDecommitStatus::IN_PROGRESS:
        case NKikimrBlobStorage::TGroupDecommitStatus::DONE:
            return true;

        case NKikimrBlobStorage::TGroupDecommitStatus::RECOMMISSIONING:
            return true; // TODO(alexvru): accept writes only from BlobDepot agent-processed requests

        case NKikimrBlobStorage::TGroupDecommitStatus_E_TGroupDecommitStatus_E_INT_MIN_SENTINEL_DO_NOT_USE_:
        case NKikimrBlobStorage::TGroupDecommitStatus_E_TGroupDecommitStatus_E_INT_MAX_SENTINEL_DO_NOT_USE_:
            Y_ABORT();
            return true;
    }
}

TBlobStorageGroupInfo::~TBlobStorageGroupInfo()
{}

TIntrusivePtr<TBlobStorageGroupInfo> TBlobStorageGroupInfo::Parse(const NKikimrBlobStorage::TGroupInfo& group,
        const TEncryptionKey *key, IOutputStream *err) {
    auto erasure = (TBlobStorageGroupType::EErasureSpecies)group.GetErasureSpecies();
    TBlobStorageGroupType type(erasure);
    TBlobStorageGroupInfo::TTopology topology(type);
    TBlobStorageGroupInfo::TDynamicInfo dyn(TGroupId::FromProto(&group, &NKikimrBlobStorage::TGroupInfo::GetGroupID),
        group.GetGroupGeneration());
    if (group.HasMirror3dcState()) {
        dyn.Mirror3dcState.State = group.GetMirror3dcState();
    }
    topology.FailRealms.resize(group.RingsSize());
    for (ui32 ringIdx = 0; ringIdx < group.RingsSize(); ++ringIdx) {
        const auto& realm = group.GetRings(ringIdx);
        if (type.GetErasure() == TBlobStorageGroupType::ErasureMirror3dc && ringIdx < dyn.Mirror3dcState.FailRealmStates.size()) {
            dyn.Mirror3dcState.FailRealmStates[ringIdx] = realm.GetState();
        }
        TBlobStorageGroupInfo::TFailRealm& bsFailRealm = topology.FailRealms[ringIdx];
        bsFailRealm.FailDomains.resize(realm.FailDomainsSize());
        for (ui32 domainIdx = 0; domainIdx < realm.FailDomainsSize(); ++domainIdx) {
            const auto& domain = realm.GetFailDomains(domainIdx);
            TBlobStorageGroupInfo::TFailDomain& bsDomain = bsFailRealm.FailDomains[domainIdx];
            bsDomain.VDisks.resize(domain.VDiskLocationsSize());
            for (ui32 vdiskIdx = 0; vdiskIdx < domain.VDiskLocationsSize(); ++vdiskIdx) {
                const auto& id = domain.GetVDiskLocations(vdiskIdx);
                TActorId vdiskActorId = group.GetDDisk()
                    ? MakeBlobStorageDDiskId(id.GetNodeID(), id.GetPDiskID(), id.GetVDiskSlotID())
                    : MakeBlobStorageVDiskID(id.GetNodeID(), id.GetPDiskID(), id.GetVDiskSlotID());
                dyn.PushBackActorId(vdiskActorId);
            }
        }
    }
    TMaybe<TKikimrScopeId> acceptedScope;
    if (group.HasAcceptedScope()) {
        const auto& scope = group.GetAcceptedScope();
        acceptedScope.ConstructInPlace(scope.GetX1(), scope.GetX2());
    }
    NPDisk::EDeviceType commonDeviceType = NPDisk::DEVICE_TYPE_UNKNOWN;
    if (group.HasDeviceType()) {
        commonDeviceType = PDiskTypeToPDiskType(group.GetDeviceType());
    }
    auto res = MakeIntrusive<TBlobStorageGroupInfo>(std::move(topology), std::move(dyn), group.GetStoragePoolName(),
        acceptedScope, commonDeviceType);
    if (group.HasBlobDepotId()) {
        res->BlobDepotId = group.GetBlobDepotId();
    }
    if (group.HasDecommitStatus()) {
        res->DecommitStatus = group.GetDecommitStatus();
    }
    res->GroupSizeInUnits = group.GetGroupSizeInUnits();

    // process encryption parameters
    res->EncryptionMode = static_cast<EEncryptionMode>(group.GetEncryptionMode());
    if (res->EncryptionMode != EEM_NONE) {
        auto& lcp = res->LifeCyclePhase;
        lcp = static_cast<ELifeCyclePhase>(group.GetLifeCyclePhase());
        switch (lcp) {
            case ELCP_INITIAL:
            case ELCP_IN_TRANSITION:
                break;

            case ELCP_IN_USE: {
                const TString mainKeyId = group.GetMainKeyId();
                const ui64 mainKeyVersion = group.GetMainKeyVersion();
                const TString encryptedGroupKey = group.GetEncryptedGroupKey();
                const ui64 groupKeyNonce = group.GetGroupKeyNonce();

                if (!key || !*key) {
                    lcp = ELCP_KEY_NOT_LOADED;
                } else if (mainKeyId != key->Id) {
                    lcp = ELCP_KEY_ID_ERROR;
                } else if (mainKeyVersion != key->Version) {
                    lcp = ELCP_KEY_VERSION_ERROR;
                } else if (!DecryptGroupKey(res->EncryptionMode, mainKeyId, encryptedGroupKey, groupKeyNonce, key->Key,
                        &res->Key, group.GetGroupID())) {
                    lcp = ELCP_KEY_CRC_ERROR;
                    res->Key.Wipe();
                } else {
                    break;
                }
                if (err) {
                    *err << "LifeCyclePhase# " << lcp << " Key.Id# \"" << EscapeC(key->Id)
                        << "\" Key.Version# " << key->Version << " MainKey.Id# \"" << EscapeC(mainKeyId)
                        << "\" MainKey.Version# " << mainKeyVersion << " GroupKeyNonce# " << groupKeyNonce;
                }
                break;
            }

            default:
                Y_VERIFY_DEBUG_S(false, "unexpected LifeCyclePhase# " << lcp);
                if (err) {
                    *err << "unexpected LifeCyclePhase# " << lcp;
                }
                break;
        }
    }

    // parse bridge mode fields
    if (group.HasBridgeGroupState()) {
        NBridge::ForEachGroupPile(group.GetBridgeGroupState(), [&](TBridgePileId,
                const NKikimrBridge::TGroupState::TPile& pile) {
            res->BridgeGroupIds.push_back(TGroupId::FromProto(&pile, &NKikimrBridge::TGroupState::TPile::GetGroupId));
        });
    }
    if (group.HasBridgeProxyGroupId()) {
        res->BridgeProxyGroupId.emplace(TGroupId::FromProto(&group, &NKikimrBlobStorage::TGroupInfo::GetBridgeProxyGroupId));
    }
    res->BridgePileId = TBridgePileId::FromProto(&group, &NKikimrBlobStorage::TGroupInfo::GetBridgePileId);

    // store original group protobuf it was parsed from
    res->Group.emplace(group);
    return res;
}

bool TBlobStorageGroupInfo::DecryptGroupKey(TBlobStorageGroupInfo::EEncryptionMode encryptionMode,
        const TString& /*mainKeyId*/, const TString& encryptedGroupKey, ui64 groupKeyNonce, const TCypherKey& tenantKey,
        TCypherKey *outGroupKey, ui32 groupId) {
    switch (encryptionMode) {
        case TBlobStorageGroupInfo::EEM_NONE:
            return true;
        case TBlobStorageGroupInfo::EEM_ENC_V1:
            {
                // Decrypt the 'Group key' with the 'Tenant key'
                ui8* keyBytes = nullptr;
                ui32 keySize = 0;
                outGroupKey->MutableKeyBytes(&keyBytes, &keySize);

                TStreamCypher cypher;
                bool isKeySet = cypher.SetKey(tenantKey);
                Y_ABORT_UNLESS(isKeySet);
                cypher.StartMessage(groupKeyNonce, 0);

                ui32 h = 0;
                Y_ABORT_UNLESS(encryptedGroupKey.size() == keySize + sizeof(h),
                        "Unexpected encryptedGroupKeySize# %" PRIu32 " keySize# %" PRIu32 " sizeof(h)# %" PRIu32
                        " groupId# %" PRIu32 " encryptedGroupKey# \"%s\"",
                        (ui32)encryptedGroupKey.size(), (ui32)keySize, (ui32)sizeof(h), (ui32)groupId,
                        EscapeC(encryptedGroupKey).c_str());
                cypher.Encrypt(keyBytes, encryptedGroupKey.data(), keySize);
                cypher.Encrypt(&h, encryptedGroupKey.data() + keySize, sizeof(h));

                bool isHashGood = (h == Crc32c(keyBytes, keySize));
                return isHashGood;
            }
    }
    Y_ABORT("Unexpected Encryption Mode# %" PRIu64, (ui64)encryptionMode);
}

TVDiskID TBlobStorageGroupInfo::CreateVDiskID(const TVDiskIdShort &id) const {
    return TVDiskID(GroupID, GroupGeneration, id.FailRealm, id.FailDomain, id.VDisk);
}

namespace {

ui32 GetFailureTolerance(TBlobStorageGroupType type) {
    // Mirror-3-of-4 has five handoff disks and tolerates two failures.
    return type.GetErasure() == TBlobStorageGroupType::ErasureMirror3of4 ? 2 : type.Handoff();
}

} // anonymous namespace

bool TBlobStorageGroupInfo::CheckGeometryFailModelForSubgroup(const TSubgroupVDisks& failedDisks) {
    const auto& type = failedDisks.GetTopology()->GType;
    if (type.GetErasure() == TBlobStorageGroupType::ErasureMirror3dc) {
        return NQuorum::CheckMirror3dcFailModelForSubgroup(failedDisks);
    }
    return failedDisks.GetNumSetItems() <= GetFailureTolerance(type);
}

bool TBlobStorageGroupInfo::CheckGeometryFailModelForGroup(const TGroupVDisks& failedDisks) {
    return CheckGeometryFailModelForGroupDomains(TGroupFailDomains::CreateFromGroupDiskSet(failedDisks,
        TGroupFailDomains::EDiskCondition::ANY));
}

bool TBlobStorageGroupInfo::CheckGeometryFailModelForGroupDomains(const TGroupFailDomains& failedDomains) {
    const auto& type = failedDomains.GetTopology()->GType;
    if (type.GetErasure() == TBlobStorageGroupType::ErasureMirror3dc) {
        return NQuorum::CheckMirror3dcFailModelForGroupDomains(failedDomains);
    }
    return failedDomains.GetNumSetItems() <= GetFailureTolerance(type);
}

bool TBlobStorageGroupInfo::CheckGeometryQuorumForSubgroup(const TSubgroupVDisks& disks) {
    if (disks.GetTopology()->GType.GetErasure() == TBlobStorageGroupType::ErasureMirror3dc) {
        return NQuorum::CheckMirror3dcQuorumForSubgroup(disks);
    }
    return CheckGeometryFailModelForSubgroup(~disks);
}

bool TBlobStorageGroupInfo::CheckGeometryQuorumForGroup(const TGroupVDisks& disks) {
    return CheckGeometryQuorumForGroupDomains(TGroupFailDomains::CreateFromGroupDiskSet(disks,
        TGroupFailDomains::EDiskCondition::ALL));
}

bool TBlobStorageGroupInfo::CheckGeometryQuorumForGroupDomains(const TGroupFailDomains& domains) {
    return CheckGeometryFailModelForGroupDomains(~domains);
}

bool TBlobStorageGroupInfo::IsDegraded(const TGroupVDisks& failedDisks) {
    const auto& type = failedDisks.GetTopology()->GType;
    if (type.GetErasure() == TBlobStorageGroupType::ErasureMirror3dc) {
        return NQuorum::IsMirror3dcDegraded(failedDisks);
    }
    const auto domains = TGroupFailDomains::CreateFromGroupDiskSet(failedDisks, TGroupFailDomains::EDiskCondition::ANY);
    return domains.GetNumSetItems() == GetFailureTolerance(type);
}

bool TBlobStorageGroupInfo::OneStepFromDegradedOrWorse(const TGroupVDisks& failedDisks) {
    const auto& type = failedDisks.GetTopology()->GType;
    if (type.GetErasure() == TBlobStorageGroupType::ErasureMirror3dc) {
        return failedDisks.GetNumSetItems();
    }
    const auto domains = TGroupFailDomains::CreateFromGroupDiskSet(failedDisks, TGroupFailDomains::EDiskCondition::ANY);
    return domains.GetNumSetItems() + 1 >= GetFailureTolerance(type);
}

ui32 TBlobStorageGroupInfo::GetReplTokenPriority(const TGroupVDisks& failedDisks) const {
    Y_ABORT_UNLESS(failedDisks.GetTopology() == &GetTopology());
    const auto failedDomains = TGroupFailDomains::CreateFromGroupDiskSet(failedDisks,
        TGroupFailDomains::EDiskCondition::ANY);

    if (Type.GetErasure() != TBlobStorageGroupType::ErasureMirror3dc) {
        const ui32 failureTolerance = GetFailureTolerance(Type);
        const ui32 numFailedDomains = failedDomains.GetNumSetItems();
        return numFailedDomains <= failureTolerance ? failureTolerance + 1 - numFailedDomains : 0;
    }

    // State-aware Mirror-3-dc policies are defined for exactly three realms. Wider legacy topologies use the
    // topology-only failure model.
    if (Topology->FailRealms.size() != 3) {
        ui32 numRealmsWithFailure = 0;
        ui32 numRealmsWithTwoFailures = 0;
        TVector<ui32> costsToTwoFailures;
        costsToTwoFailures.reserve(Topology->FailRealms.size());
        for (const TFailRealm& realm : Topology->FailRealms) {
            ui32 numFailedDomains = 0;
            for (const TFailDomain& domain : realm.FailDomains) {
                numFailedDomains += failedDomains[domain.FailDomainOrderNumber];
            }
            numRealmsWithFailure += numFailedDomains >= 1;
            numRealmsWithTwoFailures += numFailedDomains >= 2;
            if (numFailedDomains < 2 && realm.FailDomains.size() >= 2) {
                costsToTwoFailures.push_back(2 - numFailedDomains);
            }
        }
        if (!CheckGeometryFailModelForGroupDomains(failedDomains)) {
            return 0;
        }

        ui32 tokenPriority = 3 - numRealmsWithFailure;
        const ui32 realmsNeededWithTwoFailures = 2 - numRealmsWithTwoFailures;
        if (costsToTwoFailures.size() >= realmsNeededWithTwoFailures) {
            std::sort(costsToTwoFailures.begin(), costsToTwoFailures.end());
            ui32 failuresToTwoRealmsWithTwoFailures = 0;
            for (ui32 i = 0; i < realmsNeededWithTwoFailures; ++i) {
                failuresToTwoRealmsWithTwoFailures += costsToTwoFailures[i];
            }
            tokenPriority = Min(tokenPriority, failuresToTwoRealmsWithTwoFailures);
        }
        return tokenPriority;
    }

    // Mirror-3-dc changes its failure model together with the group generation. Check the remaining fail domains
    // against the active policy instead of applying the NORMAL rule to excluded or recovering realms.
    if (!CheckFailureModelForGroup(failedDisks)) {
        return 0;
    }

    std::array<TVector<ui32>, 3> healthyDomainRepresentatives;
    std::array<ui32, 3> maxAdditionalFailures{};
    for (ui32 realmIdx = 0; realmIdx != Topology->FailRealms.size(); ++realmIdx) {
        const TFailRealm& realm = Topology->FailRealms[realmIdx];
        ui32 numFailedDomains = 0;
        for (const TFailDomain& domain : realm.FailDomains) {
            if (failedDomains[domain.FailDomainOrderNumber]) {
                ++numFailedDomains;
            } else {
                Y_ABORT_UNLESS(!domain.VDisks.empty());
                healthyDomainRepresentatives[realmIdx].push_back(domain.VDisks.front().OrderNumber);
            }
        }
        // The active checker clamps failed-domain counts at three, so larger additions are indistinguishable and
        // never need to be enumerated. This keeps the calculation bounded even for wide group geometries.
        maxAdditionalFailures[realmIdx] = Min<ui32>(3 - Min<ui32>(3, numFailedDomains),
            healthyDomainRepresentatives[realmIdx].size());
    }

    ui32 tokenPriority = Max<ui32>();
    for (ui32 first = 0; first <= maxAdditionalFailures[0]; ++first) {
        for (ui32 second = 0; second <= maxAdditionalFailures[1]; ++second) {
            for (ui32 third = 0; third <= maxAdditionalFailures[2]; ++third) {
                const std::array additions{first, second, third};
                const ui32 numAdditionalFailures = first + second + third;
                if (!numAdditionalFailures || numAdditionalFailures >= tokenPriority) {
                    continue;
                }
                TGroupVDisks candidate = failedDisks;
                for (ui32 realmIdx = 0; realmIdx != additions.size(); ++realmIdx) {
                    for (ui32 i = 0; i != additions[realmIdx]; ++i) {
                        candidate += TGroupVDisks(Topology.get(),
                            GetVDiskId(healthyDomainRepresentatives[realmIdx][i]));
                    }
                }
                if (!CheckFailureModelForGroup(candidate)) {
                    tokenPriority = numAdditionalFailures;
                }
            }
        }
    }
    return tokenPriority;
}

TBlobStorageGroupInfo::EBlobState TBlobStorageGroupInfo::GetGeometryBlobState(const TSubgroupPartLayout& parts,
        const TSubgroupVDisks& failedDisks) {
    switch (failedDisks.GetTopology()->GType.GetErasure()) {
        case TBlobStorageGroupType::ErasureMirror3dc:
            return NQuorum::GetMirror3dcBlobState(parts, failedDisks);
        case TBlobStorageGroupType::ErasureMirror3of4:
            return NQuorum::GetMirror3of4BlobState(parts, failedDisks);
        default:
            return NQuorum::GetOrdinaryBlobState(parts, failedDisks);
    }
}

TBlobStorageGroupInfo::EBlobState TBlobStorageGroupInfo::GetGeometryBlobStateWithoutLayoutCheck(
        const TSubgroupPartLayout& parts, const TSubgroupVDisks& failedDisks) const {
    if (failedDisks.GetTopology() != Topology.get()) {
        return EBS_DISINTEGRATED;
    }
    switch (Type.GetErasure()) {
        case TBlobStorageGroupType::ErasureMirror3dc:
            return NQuorum::GetMirror3dcBlobState(parts, failedDisks);
        case TBlobStorageGroupType::ErasureMirror3of4:
            return NQuorum::GetMirror3of4BlobState(parts, failedDisks);
        default:
            return NQuorum::GetOrdinaryBlobStateWithoutLayoutCheck(parts, failedDisks);
    }
}

ui32 TBlobStorageGroupInfo::GetPartsToResurrect(ui32 blobHash, const TSubgroupPartLayout& parts, ui32 idxInSubgroup) const {
    switch (Type.GetErasure()) {
        case TBlobStorageGroupType::ErasureMirror3dc: {
            const auto quorum = TryPrepareBlobQuorum(blobHash);
            Y_ABORT_UNLESS(quorum, "Unsupported mirror-3-dc realm states");
            return quorum->GetPartsToResurrect(parts, idxInSubgroup);
        }
        case TBlobStorageGroupType::ErasureMirror3of4:
            return NQuorum::GetMirror3of4PartsToResurrect(parts, idxInSubgroup);
        default:
            return NQuorum::GetOrdinaryPartsToResurrect(*Topology, parts, idxInSubgroup);
    }
}

TBlobStorageGroupInfo::EBlobState TBlobStorageGroupInfo::BlobState(
        TBlobStorageGroupType type, ui32 effectiveReplicas, ui32 errorDomains) {
    if (errorDomains > Min(type.ParityParts(), type.Handoff())) {
        return EBS_DISINTEGRATED;
    }
    const ui32 minimalRestorable = type.MinimalRestorablePartCount();
    if (effectiveReplicas + errorDomains < minimalRestorable) {
        return EBS_UNRECOVERABLE_FRAGMENTARY;
    }
    const ui32 totalParts = type.TotalPartCount();
    if (effectiveReplicas + errorDomains < totalParts) {
        if (effectiveReplicas < minimalRestorable) {
            return EBS_UNRECOVERABLE_FRAGMENTARY;
        }
        return EBS_RECOVERABLE_FRAGMENTARY;
    }
    if (effectiveReplicas == totalParts) {
        return EBS_FULL;
    }
    if (effectiveReplicas < minimalRestorable) {
        return EBS_UNRECOVERABLE_FRAGMENTARY;
    }
    return EBS_RECOVERABLE_DOUBTED;
}

TString TBlobStorageGroupInfo::BlobStateToString(EBlobState state) {
    switch (state) {
        case EBS_DISINTEGRATED:
            return "EBS_DISINTEGRATED";
        case EBS_UNRECOVERABLE_FRAGMENTARY:
            return "EBS_UNRECOVERABLE_FRAGMENTARY";
        case EBS_RECOVERABLE_FRAGMENTARY:
            return "EBS_RECOVERABLE_FRAGMENTARY";
        case EBS_RECOVERABLE_DOUBTED:
            return "EBS_RECOVERABLE_DOUBTED";
        case EBS_FULL:
            return "EBS_FULL";
        default:
            Y_ABORT_UNLESS(false, "Unexpected state# %" PRIu64, (ui64)state);
    }
}

TBlobStorageGroupInfo::EBlobState TBlobStorageGroupInfo::BlobState(ui32 effectiveReplicas, ui32 errorDomains) const {
    return BlobState(Type, effectiveReplicas, errorDomains);
}

void TBlobStorageGroupInfo::PickSubgroup(ui32 hash, TVDiskIds *outVDisk, TServiceIds *outServiceIds) const {
    TOrderNums orderNums;
    Topology->PickSubgroup(hash, orderNums);
    for (const auto x : orderNums) {
        if (outVDisk) {
            outVDisk->push_back(GetVDiskId(x));
        }
        if (outServiceIds) {
            outServiceIds->push_back(GetActorId(x));
        }
    }
}

bool TBlobStorageGroupInfo::BelongsToSubgroup(const TVDiskID &vdisk, ui32 hash) const {
    Y_VERIFY_S(vdisk.GroupID == GroupID, "Expected GroupID# " << GroupID << ", given GroupID# " << vdisk.GroupID);
    Y_VERIFY_DEBUG_S(vdisk.GroupGeneration == GroupGeneration, "Expected GroupGeeration# " << GroupGeneration
            << ", given GroupGeneration# " << vdisk.GroupGeneration);
    return Topology->BelongsToSubgroup(TVDiskIdShort(vdisk), hash);
}

// Returns either vdisk idx in the blob subgroup, or BlobSubgroupSize if the vdisk is not in the blob subgroup
ui32 TBlobStorageGroupInfo::GetIdxInSubgroup(const TVDiskID &vdisk, ui32 hash) const {
    Y_VERIFY_S(vdisk.GroupID == GroupID, "Expected GroupID# " << GroupID << ", given GroupID# " << vdisk.GroupID);
    Y_VERIFY_DEBUG_S(vdisk.GroupGeneration == GroupGeneration, "Expected GroupGeeration# " << GroupGeneration
            << ", given GroupGeneration# " << vdisk.GroupGeneration);
    return Topology->GetIdxInSubgroup(vdisk, hash);
}

TVDiskID TBlobStorageGroupInfo::GetVDiskInSubgroup(ui32 idxInSubgroup, ui32 hash) const {
    auto shortId = Topology->GetVDiskInSubgroup(idxInSubgroup, hash);
    return TVDiskID(GroupID, GroupGeneration, shortId);
}

ui32 TBlobStorageGroupInfo::GetOrderNumber(const TVDiskID &vdisk) const {
    Y_VERIFY_S(vdisk.GroupID == GroupID, "Expected GroupID# " << GroupID << ", given GroupID# " << vdisk.GroupID);
    Y_VERIFY_DEBUG_S(vdisk.GroupGeneration == GroupGeneration, "Expected GroupGeneration# " << GroupGeneration
            << ", given GroupGeneration# " << vdisk.GroupGeneration);
    return Topology->GetOrderNumber(vdisk);
}

ui32 TBlobStorageGroupInfo::GetOrderNumber(const TVDiskIdShort &vdisk) const {
    return Topology->GetOrderNumber(vdisk);
}

bool TBlobStorageGroupInfo::IsValidId(const TVDiskID &vdisk) const {
    return Topology->IsValidId(vdisk);
}

bool TBlobStorageGroupInfo::IsValidId(const TVDiskIdShort  &vdisk) const {
    return Topology->IsValidId(vdisk);
}

ui32 TBlobStorageGroupInfo::GetFailDomainOrderNumber(const TVDiskID& vdisk) const {
    return Topology->GetFailDomainOrderNumber(vdisk);
}

ui32 TBlobStorageGroupInfo::GetFailDomainOrderNumber(const TVDiskIdShort& vdisk) const {
    return Topology->GetFailDomainOrderNumber(vdisk);
}

TVDiskID TBlobStorageGroupInfo::GetVDiskId(ui32 orderNumber) const {
    return TVDiskID(GroupID, GroupGeneration, Topology->GetVDiskId(orderNumber));
}

TVDiskID TBlobStorageGroupInfo::GetVDiskId(const TVDiskIdShort &vd) const {
    return TVDiskID(GroupID, GroupGeneration, vd);
}

TActorId TBlobStorageGroupInfo::GetActorId(ui32 orderNumber) const {
    return Dynamic.ServiceIdForOrderNumber[orderNumber];
}

TActorId TBlobStorageGroupInfo::GetActorId(const TVDiskIdShort &vd) const {
    return GetActorId(Topology->GetOrderNumber(vd));
}

ui32 TBlobStorageGroupInfo::GetTotalVDisksNum() const {
    return Topology->GetTotalVDisksNum();
}

ui32 TBlobStorageGroupInfo::GetTotalFailDomainsNum() const {
    return Topology->GetTotalFailDomainsNum();
}

ui32 TBlobStorageGroupInfo::GetNumVDisksPerFailDomain() const {
    return Topology->GetNumVDisksPerFailDomain();
}

const TBlobStorageGroupInfo::TFailDomain& TBlobStorageGroupInfo::GetFailDomain(const TVDiskID& vdisk) const {
    return Topology->GetFailDomain(vdisk);
}

const TBlobStorageGroupInfo::TFailDomain& TBlobStorageGroupInfo::GetFailDomain(ui32 failDomainOrderNumber) const {
    return Topology->GetFailDomain(failDomainOrderNumber);
}

TString TBlobStorageGroupInfo::ToString() const {
    TStringStream str;
    str << "{GroupID# " << GroupID;
    str << " GroupGeneration# " << GroupGeneration;
    str << " Type# " << Type.ToString();
    str << " SizeInUnits# " << GroupSizeInUnits;
    str << " EncryptionMode# " << PrintEncryptionMode(EncryptionMode) << Endl;
    str << " LifeCyclePhase# " << PrintLifeCyclePhase(LifeCyclePhase) << Endl;
    str << " GroupKeyNonce# " << GroupKeyNonce << Endl;
    str << " FailRealms# {";
    for (ui32 realmIdx = 0; realmIdx < Topology->FailRealms.size(); ++realmIdx) {
        const TFailRealm& realm = Topology->FailRealms[realmIdx];
        str << (realmIdx ? " " : "") << "[" << realmIdx << "]# TFailRealm{ FailDomains# {";
        for (ui32 domainIdx = 0; domainIdx < realm.FailDomains.size(); ++domainIdx) {
            const TFailDomain& domain = realm.FailDomains[domainIdx];
            str << (domainIdx ? " " : "") << "[" << domainIdx << "]# TFailDomain{";
            str << "FailDomainOrderNumber# " << domain.FailDomainOrderNumber
                << " VDisks# {";
            for (ui32 vdiskIdx = 0; vdiskIdx < domain.VDisks.size(); ++vdiskIdx) {
                const TVDiskInfo& info = domain.VDisks[vdiskIdx];
                str << (vdiskIdx ? " " : "") << "[" << vdiskIdx << "]# TVDiskInfo{"
                    << "ActorId# " << GetActorId(info.OrderNumber)
                    << " VDiskId# " << GetVDiskId(info.OrderNumber)
                    << " OrderNumber# " << info.OrderNumber
                    << " FailDomainOrderNumber# " << info.FailDomainOrderNumber
                    << "}";
            }
            str << "}";
        }
        str << "}}";
    }
    str << "}}";
    return str.Str();
}



TVDiskID VDiskIDFromVDiskID(const NKikimrBlobStorage::TVDiskID &x) {
    return TVDiskID(TGroupId::FromProto(&x, &NKikimrBlobStorage::TVDiskID::GetGroupID), x.GetGroupGeneration(), x.GetRing(), x.GetDomain(), x.GetVDisk());
}

void VDiskIDFromVDiskID(const TVDiskID &id, NKikimrBlobStorage::TVDiskID *proto) {
    proto->SetGroupID(id.GroupID.GetRawId());
    proto->SetGroupGeneration(id.GroupGeneration);
    proto->SetRing(id.FailRealm);
    proto->SetDomain(id.FailDomain);
    proto->SetVDisk(id.VDisk);
}

TVDiskID VDiskIDFromString(TString str, bool* isGenerationSet) {
    if (str[0] != '[' || str.back() != ']') {
        return TVDiskID::InvalidId;
    }
    str.pop_back();
    str.erase(str.begin());
    TVector<TString> parts = SplitString(str, ":");
    if (parts.size() != 5) {
        return TVDiskID::InvalidId;
    }

    ui32 groupGeneration = 0;

    if (!IsHexNumber(parts[0]) || !IsNumber(parts[2]) || !IsNumber(parts[3]) || !IsNumber(parts[4])
        || !(IsNumber(parts[1]) || parts[1] == "_")) {
        return TVDiskID::InvalidId;
    }

    if (parts[1] == "_") {
        if (isGenerationSet) {
            *isGenerationSet = false;
        }
    } else {
        if (isGenerationSet) {
            *isGenerationSet = true;
        }
        groupGeneration = IntFromString<ui32, 10>(parts[1]);
    }
    return TVDiskID(TGroupId::FromValue(IntFromString<ui32, 16>(parts[0])),
        groupGeneration,
        IntFromString<ui8, 10>(parts[2]),
        IntFromString<ui8, 10>(parts[3]),
        IntFromString<ui8, 10>(parts[4]));
}


TFailDomain::TLevelIds::TLevelIds() {
}

bool TFailDomain::TLevelIds::IsEmpty() const {
    return Ids.empty();
}

bool TFailDomain::TLevelIds::operator==(const TLevelIds& other) const {
    if (Ids.size() != other.Ids.size()) {
        return false;
    }
    return (memcmp(Ids.data(), other.Ids.data(), Ids.size()) == 0);
}

bool TFailDomain::TLevelIds::operator<(const TLevelIds& other) const {
    TVector<ui8>::const_iterator a = Ids.begin();
    TVector<ui8>::const_iterator b = other.Ids.begin();
    while (true) {
        if (a == Ids.end()) {
            if (b == other.Ids.end()) {
                return false;
            }
            return true;
        }
        if (b == other.Ids.end()) {
            return false;
        }
        if (*a < *b) {
            return true;
        }
        if (*a > *b) {
            return false;
        }
        ++a;
        ++b;
    }
}

TFailDomain::TFailDomain() {
}

TFailDomain::TFailDomain(const TString &data) {
    ui8 *end = (ui8*)const_cast<char*>(data.data()) + (data.size() / RecordSize) * RecordSize;
    for (ui8 *cursor = (ui8*)const_cast<char*>(data.data()); cursor < end; cursor += RecordSize) {
        Levels[*cursor] = ReadUnaligned<ui32>((ui32*)(cursor + 1));
    }
}

TString TFailDomain::SerializeFailDomain() const {
    TString data = TString::Uninitialized(RecordSize * Levels.size());
    TLevels::const_iterator a = Levels.begin();
    size_t offset = 0;
    while (a != Levels.end()) {
        *(ui8*)(data.data() + offset) = a->first;
        WriteUnaligned<ui32>((ui32*)(data.data() + offset + sizeof(ui8)), a->second);
        offset += RecordSize;
        ++a;
    }
    return data;
}

TFailDomain::TLevelIds TFailDomain::MakeIds() const {
    TLevelIds id;
    TLevels::const_iterator it = Levels.begin();
    while (it != Levels.end()) {
        id.Ids.push_back(it->first);
        ++it;
    }
    return id;
}

TFailDomain::TLevelIds TFailDomain::Intersect(const TLevelIds &id) const {
    TLevelIds result;
    TVector<ui8>::const_iterator a = id.Ids.begin();
    TLevels::const_iterator b = Levels.begin();
    while (a != id.Ids.end() && b != Levels.end()) {
        if (*a == b->first) {
            result.Ids.push_back(*a);
            ++a;
            ++b;
        } else if (*a < b->first) {
            ++a;
        } else {
            ++b;
        }
    }
    return result;
}

bool TFailDomain::IsColliding(const TFailDomain &other) const {
    TLevels::const_iterator a = Levels.begin();
    TLevels::const_iterator b = other.Levels.begin();
    while (a != Levels.end() && b != other.Levels.end()) {
        if (a->first < b->first) {
            ++a;
        } else if (b->first < a->first) {
            ++b;
        } else {
            if (a->second != b->second) {
                return false;
            }
            ++a;
            ++b;
        }
    }
    return true;
}

bool TFailDomain::IsSubdomainOf(const TFailDomain &other) const {
    TLevels::const_iterator a = Levels.begin();
    TLevels::const_iterator b = other.Levels.begin();
    while (a != Levels.end() && b != other.Levels.end()) {
        if (a->first < b->first) {
            a++;
        } else if (b->first < a->first) {
            return false;
        } else {
            if (a->second != b->second) {
                return false;
            }
            ++a;
            ++b;
        }
    }
    if (a != Levels.end() && b == other.Levels.end()) {
        return false;
    }
    return true;
}

bool TFailDomain::IsEqual(const TFailDomain &other) const {
    TLevels::const_iterator a = Levels.begin();
    TLevels::const_iterator b = other.Levels.begin();
    while (a != Levels.end() && b != other.Levels.end()) {
        if (a->first != b->first || a->second != b->second) {
            return false;
        }
        ++a;
        ++b;
    }
    return true;
}

bool TFailDomain::IsDifferentAt(const TLevelIds &id, const TFailDomain &other) const {
    TVector<ui8>::const_iterator key = id.Ids.begin();
    TLevels::const_iterator a = Levels.begin();
    TLevels::const_iterator b = other.Levels.begin();

    while (key != id.Ids.end()) {
        while (true) {
            if (a == Levels.end()) {
                Y_ABORT("Not enough a levels for FailDomain comparison");
            }
            if (a->first < *key) {
                ++a;
            } else if (a->first == *key) {

                while (true) {
                    if (b == other.Levels.end()) {
                        Y_ABORT("Not enough b levels for FailDomain comparison");
                    }
                    if (b->first < *key) {
                        ++b;
                    } else if (b->first == *key) {
                        if (a->second != b->second) {
                            return true;
                        }
                        ++key;
                        ++a;
                        ++b;
                        break;
                    } else {
                        Y_ABORT("Missing b level for FailDomain comparison");
                    }
                }
                break;
            } else {
                Y_ABORT("Missing a level for FailDomain comparison");
            }
        }
    }
    return false;
}

bool TFailDomain::operator<(const TFailDomain &other) const {
    TLevels::const_iterator a = Levels.begin();
    TLevels::const_iterator b = other.Levels.begin();
    while (a != Levels.end() && b != other.Levels.end()) {
        if (a->first < b->first) {
            return true;
        } else if (a->first > b->first) {
            return false;
        } else {
            if (a->second < b->second) {
                return true;
            } else if (a->second > b->second) {
                return false;
            }
            ++a;
            ++b;
        }
    }
    if (b != other.Levels.end()) {
        return true;
    }
    return false;
}

TString TFailDomain::ToString() const {
    TStringBuilder builder;
    builder << "[";
    for (TLevels::const_iterator a = Levels.begin(); a != Levels.end(); ++a) {
        builder << "{" << (ui32)a->first << ":" << (ui32)a->second << "}";
    }
    builder << "]";
    return builder;
}

TFailDomain TFailDomain::Slice(ui32 level) const {
    TFailDomain res;
    for (const auto& [key, value] : Levels) {
        if (key < level) {
            res.Levels.emplace_hint(res.Levels.end(), key, value);
        }
    }
    return res;
}

}
