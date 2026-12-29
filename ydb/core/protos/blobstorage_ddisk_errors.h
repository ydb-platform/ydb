#pragma once

namespace NKikimr::NDDisk {

// An ERROR with this reason means the coordinator did not send the peer write.
inline constexpr char IndirectWriteCoordinatorFailed[] = "Indirect write coordinator failed";

} // namespace NKikimr::NDDisk
