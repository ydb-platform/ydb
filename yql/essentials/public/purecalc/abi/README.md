# Purecalc internal ABI

`purecalc` and `purecalc/no_llvm` expose the public C++ interface over the
versioned entry points in `interface`. Factory options, compilation requests,
schemas and diagnostics cross this boundary as serialized data. The matching
`abi/impl` targets implement the entry points from source; `abi/fat` and
`abi/fat/no_llvm` produce internalized archives with explicit exports.

Enums encoded as protobuf integers have explicit ABI values and inclusive
`Min`/`Max` bounds. Receivers reject unsupported values with a stale-resource
diagnostic. Raw C ABI enums use explicit values without these bounds.

Factory creation also receives the host's static UDF descriptor array. It is
consumed synchronously through UDF ABI registration callbacks, without sharing
the host's C++ registry container. Descriptors and module code must outlive the
factory and its programs. Filesystem UDFs are loaded by the implementation from
`UdfsDir` and `UserData`; explicit modules use `AddUdfModule`.

`RESOURCE` and `RESOURCE_FILE` user-data entries are read from the host resource
registry before factory creation. Their bytes cross the ABI alongside the
original names and dispositions, preserving file names and library aliases.

`TWorkerV1` is a standard-layout structure. Its function pointers and borrowed
UDF ABI fields provide access to execution state without a C++ worker vtable.
Release a worker through `Release` (which may return it to its pool); `Destroy`
is reserved for the owning implementation. Borrowed fields expire on release.
Allocator handles remain valid during graph teardown, until the allocator is
destroyed. UDF values must be created and destroyed with the owning allocator
attached.

Factories are created during startup, before threads use the runtime.
Factory creation registers the host's thread-local UDF symbols exchanger with
the implementation. Acquiring a worker allocator installs that runtime's UDF
service table on the calling thread; releasing it restores the previous table.
Nested callbacks may therefore acquire another allocator and return to the
outer allocator without changing the dispatch state of other threads.

Worker operations and UDF calls can unwind through the internal ABI. Public
worker adapters catch every exception and reconstruct a host exception using
ABI classification and diagnostics. Memory-limit and allocation failures become
public `TMemoryException`; termination becomes the public `TTerminateException`;
system errors become `TSystemError` with their original status;
other runtime errors become `yexception`. Each exception is reconstructed in the
host, including in source builds. Custom specifications invoking lazy UDF values
use the worker's classification and exception-message callbacks from their catch
handler. `Fetch` and `Next` perform this translation for the standard pull modes.
Hosts can install a worker exception refiner for their own exception types.
The refiner passes borrowed diagnostic text to the receiver's consumer, which
copies it and returns an opaque handle (including its allocation-failure singleton).
The producer never owns or releases that handle. Refiners are cleared on worker release.
Factory entry points return owned result handles and never propagate exceptions.
Factories retain a host exception classifier for exceptions thrown by host
callbacks, whose concrete types may be hidden from the internalized runtime.

Arrow values use the Arrow C Data interface. Each exported array owns its
release callback; importing transfers that ownership. The fat library includes
its own UDF allocation service so exported buffers can be released after a
worker detaches. The output specification's untracking option still controls
whether retained batches can outlive their worker.

MiniKQL pointers in the worker are opaque escape hatches. A consumer that
dereferences a graph, allocator, type environment or other
implementation object must depend on `purecalc/impl` (or `impl/no_llvm`).
`purebench/lib` is one such consumer. Public specifications use UDF interfaces,
worker callbacks and Arrow C Data instead.

YDB's own `purecalc_no_pg_wrapper` includes `impl/ya.make.inc` to compose the
implementation and public adapter sources while supplying its PostgreSQL and
MiniKQL implementations.
The YQL `impl` and `impl/no_llvm` targets select their complete runtimes.

The regular and no-LLVM tests use the public interface. Both fat test targets
run the same public tests with an internalized archive supplied through
`DEPENDS` and `BUNDLE_OUTPUT`.
