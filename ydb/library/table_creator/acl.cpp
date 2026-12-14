#include "acl.h"

namespace NKikimr::NTableCreator {

NACLib::TDiffACL MakeTableUseACL(bool interruptInheritance, const TVector<TString>& allowedSids) {
    NACLib::TDiffACL acl;
    acl.ClearAccess();
    acl.SetInterruptInheritance(interruptInheritance);

    for (const auto& sid : allowedSids) {
        acl.AddAccess(NACLib::EAccessType::Allow, NACLib::GenericUse, sid, NACLib::InheritNone);
    }

    return acl;
}

}   // namespace NKikimr::NTableCreator
