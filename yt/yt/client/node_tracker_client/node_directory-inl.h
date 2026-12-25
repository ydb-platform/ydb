#ifndef NODE_DIRECTORY_INL_H_
#error "Direct inclusion of this file is not allowed, include node_directory.h"
// For the sake of sane code completion.
#include "node_directory.h"
#endif

namespace NYT::NNodeTrackerClient {

////////////////////////////////////////////////////////////////////////////////

template <class TTags>
TNodeDescriptorView<TTags>::TNodeDescriptorView(
    const TAddressMap& addresses,
    std::optional<std::string_view> host,
    std::optional<std::string_view> rack,
    std::optional<std::string_view> dataCenter,
    const TTags& tags,
    std::optional<TInstant> lastSeenTime)
    : Addresses(addresses)
    , Host(host)
    , Rack(rack)
    , DataCenter(dataCenter)
    , Tags(tags)
    , LastSeenTime(lastSeenTime)
{ }

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NNodeTrackerClient
