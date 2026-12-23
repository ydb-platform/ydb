#include "ignore.h"

namespace NKikimr::NReplication::NSchemeEvents {

NActors::async<TResponse> TIgnoreHandler::Handle(const NKikimrScheme::TTxEvent&, const THandleContext&) const {
    co_return TOk{};
}

}
