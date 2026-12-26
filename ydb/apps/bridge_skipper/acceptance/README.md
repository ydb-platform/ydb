# Executable acceptance

`tests` is a MEDIUM repository PY3TEST target. Its dependencies supply the real
`bridge_skipper` executable and a `sigterm_at_startup` executable that uses the
shared service entry point. The harness starts mock gRPC and peer HTTP
listeners with the existing `LiveCluster` testkit. All skipper requests use the
real C++ SDK. No external virtualenv or YDB CLI is required.

`FORK_SUBTESTS` and `SPLIT_FACTOR(32)` give each current scenario its own
chunk and timeout, with room for new cases. Configuration uses
positive whole seconds and preserves the production validator's warmup minimum
and timing inequalities.
All mock and controller listeners use `PortManager` reservations held until
cleanup, avoiding ephemeral ports and collisions with parallel test workers.

`test_e2e.py` keeps only the cases that need the real binary, SDK and wire:

- failover: a confirmed synchronized-pile loss (with a `/metrics` scrape),
  primary loss in fallback, stage-2 loss, and an A|B partition with BSC on the
  primary side;
- no mutation: a lost SUSPENDED pile, and manual plans with their CLI commands;
- guarded sends: a lost commit reply, an accepted mutation racing an external
  update, an identical retry after UNAVAILABLE, and staggered failures replacing
  the pending update with a same-generation superset (e18);
- slow observations: delayed SelfCheck while connectivity reports remain
  binding (e17);
- shutdown: SIGTERM during a hung SelfCheck within the default stop bound;
- startup: a locked state directory reports `startup_failed` and exits;
  HTTP and Skipper logs retain their distinct component names at debug level;
  SIGTERM after the listener's shutdown check and before controller registration
  exits successfully without sending any `GetClusterState` or `SelfCheck` requests.

Every skipper mutation assertion parses the mock request log and requires the
exact overlay, empty `quorum_piles`, and `expected_generation` equal to G captured
from the decision/view **before sending**. Post-commit views cannot establish
that guard. Test output retains `requestlog.json`, the last `snapshot.json`,
`skipper.json`, `skipper.log` and the state directory for diagnosis.

Configuration, state-file, restart, HTTP-routing and endpoint-selection rules are
covered by the unit tests in `config/ut`, `runtime/ut`, `http/ut` and `domain/ut`.
Direct public-wire contracts belong to `ydbd_mock/tests/test_contracts.py`.
Qualification on recorded real YDB builds is part of the release checklist in
the [skipper README](../README.md).

Fresh environments now verify healthy Observe startup with zero mutations, then
explicitly activate Auto/Manual using the same JSON mode command as the browser.
The YAML config contains no mode override. The API helpers carry boot/revision
and reviewed-snapshot tokens, require no-store/no-CORS replies, and never repeat
an uncertain POST automatically. Added command cases cover Observe GET/HEAD,
Manual failover single-use/replay, exact lifecycle overlays, mode races and
restart token fencing.

The [browser target](browser/README.md) runs only when explicitly requested and
is excluded from test recursion. It uses test-only pinned Node, Playwright
1.64.1 and Chromium headless-shell r1248. Required browser bundle registration is
still pending repository-owner approval; an explicit run needs a prepared bundle
or fails with a specific missing-resource error. Recursive runs include the
independent offline `browser/provenance` checks. A passing recursive run does not
establish browser acceptance.
