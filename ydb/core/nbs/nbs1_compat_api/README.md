# NBS1 compatibility API

This directory contains the protobuf schemas and C++ interface shared by the
NBS2 frontend and its NBS1-compatible transports. The original `cloud/...`
layout is retained; frontend and transport implementations live outside this
directory.

Copied types use `NYdb::NBS::NNbs1CompatApi` (and the corresponding protobuf
packages), so they can coexist with the original NBS1 types in one binary.
Imported macros retain their complete original name, adding only the prefix
`NBS1_COMPAT_`: for example, `BLOCKSTORE_SERVICE` becomes
`NBS1_COMPAT_SERVICE`.

The external gRPC service name remains
`NCloud.NBlockStore.NProto.TBlockStoreService`. The typed adapter
in `ydb/services/nbs/classic_grpc_service_adapter.cpp` registers its five
original RPC paths using the isolated message types. `service.proto` describes
the subset but does not generate gRPC stubs or a gateway: generating them from
the renamed package would change the RPC paths.

Keep protobuf field numbers, field encodings and enum values compatible with
NBS1. An original NBS1 client must work without knowing the internal package.

`cloud/blockstore/libs/storage/api` declares the NBS1 tablet-pipe events that
the NBS2 volume tablet answers (`TEvVolume::AddClient`, `RemoveClient`,
`WaitReady` and `TEvService::StatVolume`, `ReadBlocks`, `WriteBlocks`,
`ZeroBlocks`) with the NBS1 numeric event ids, and
`cloud/blockstore/libs/storage/protos` holds the messages they carry, copied
with the NBS1 field numbers.

The volume's client registrations are in memory and scoped to each tablet
pipe. They do not create the partition's I/O session. The frontend forwards
session commands to the partition, which owns that session.

`AddClient` and `MountVolume` validate the supported MVP access/mount modes,
flags and sequence/generation numbers, rejecting unsupported values. Full
writer generation handling and fencing are not implemented.

The volume tablet persists only its partition tablet id. After the first
successful `UpdateVolumeConfig` and on restart, it requests the applied disk
description from the partition via `StatVolume` with `NoPartition`. It retries
transient errors and caches the result in memory. The MVP assumes one
partition and an immutable disk configuration.

Until the description is available, valid `WaitReady`, `StatVolume`,
`AddClient` and `RemoveClient` requests return `E_REJECTED`. The description
does not guarantee that the partition is ready for I/O.
`StatVolume` does not report partition statistics or active partition sessions.
Tablet I/O replies with `E_NOT_IMPLEMENTED`: the partition backend is not
connected to this tablet interface.

`ReadBlocksLocal` and `WriteBlocksLocal` are process-local buffer operations,
not tablet-pipe messages. NBS1 converts them to serializable `ReadBlocks` and
`WriteBlocks` before a tablet-pipe hop. NBS2's frontend already uses its own
local storage operations; no additional local events are declared here.
