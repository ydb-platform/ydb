#include "bootstrapper_tablet_type.h"

#include <ydb/core/protos/bootstrap.pb.h>

namespace NKikimr {

TTabletTypes::EType TryBootstrapperTypeToTabletType(ui32 type) {
    switch (type) {
    case NKikimrConfig::TBootstrap::TX_DUMMY:
        return TTabletTypes::Dummy;
    case NKikimrConfig::TBootstrap::HIVE:
    case NKikimrConfig::TBootstrap::FLAT_HIVE:
        return TTabletTypes::Hive;
    case NKikimrConfig::TBootstrap::TX_COORDINATOR:
    case NKikimrConfig::TBootstrap::FLAT_TX_COORDINATOR:
        return TTabletTypes::Coordinator;
    case NKikimrConfig::TBootstrap::TX_MEDIATOR:
        return TTabletTypes::Mediator;
    case NKikimrConfig::TBootstrap::BS_DOMAINCONTROLLER:
    case NKikimrConfig::TBootstrap::FLAT_BS_CONTROLLER:
        return TTabletTypes::BSController;
    case NKikimrConfig::TBootstrap::DATASHARD:
    case NKikimrConfig::TBootstrap::FAKE_DATASHARD:
        return TTabletTypes::DataShard;
    case NKikimrConfig::TBootstrap::SCHEMESHARD:
    case NKikimrConfig::TBootstrap::FLAT_SCHEMESHARD:
        return TTabletTypes::SchemeShard;
    case NKikimrConfig::TBootstrap::KEYVALUEFLAT:
        return TTabletTypes::KeyValue;
    case NKikimrConfig::TBootstrap::TX_PROXY:
    case NKikimrConfig::TBootstrap::FLAT_TX_PROXY:
    case NKikimrConfig::TBootstrap::TX_ALLOCATOR:
        return TTabletTypes::TxAllocator;
    case NKikimrConfig::TBootstrap::CMS:
        return TTabletTypes::Cms;
    case NKikimrConfig::TBootstrap::NODE_BROKER:
        return TTabletTypes::NodeBroker;
    case NKikimrConfig::TBootstrap::TENANT_SLOT_BROKER:
        return TTabletTypes::TenantSlotBroker;
    case NKikimrConfig::TBootstrap::CONSOLE:
        return TTabletTypes::Console;
    case NKikimrConfig::TBootstrap::DBS_CONTROLLER:
        return TTabletTypes::DbsController;
    default:
        return TTabletTypes::TypeInvalid;
    }
}

} // namespace NKikimr
