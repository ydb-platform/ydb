# Configuration recovery with fixed voters

This proposal starts from an agreed generation zero and a fixed set of voters. At most one
generation is open. Each voter retains its highest promised ballot, the accepted ballot for
its outstanding `ProposedStorageConfig`, and its latest chosen snapshot in `CommittedStorageConfig`.
Ballots are unique across root incarnations and totally ordered. Each prepare quorum intersects
every earlier voting and checkpoint quorum.

1. **Prepare.** A new root picks a fresh ballot. A disk atomically advances its promise and
   reads its snapshot and outstanding vote. It replies once the promise is durable. A write
   queued under an older ballot must still be rejected when it reaches the disk, including
   after restart.
2. **Recover.** From matching prepare replies on a quorum, take the snapshot with the highest
   generation. A snapshot can only have been written for a chosen configuration. For the
   following generation, retain the exact proposal with the highest accepted ballot, if any.
   Re-establish a checkpoint quorum for the base before continuing.
3. **Vote.** The root proposes the recovered value, or a new configuration if prepare left the
   slot free. External validation completes before the first vote. A voter checks the parent
   generation and fingerprint, then durably records the ballot and value. It also advances
   its promise if needed. The root proposes one value per ballot and generation. A quorum
   voting for that value in the same ballot chooses it, even if the client loses its reply.
4. **Publish.** The root writes the chosen snapshot. Each disk preserves its promise and
   any vote for a later generation. Once a quorum acknowledges the checkpoint in this round,
   the root may publish, return success and open the next generation. A restarted node can
   discover peers and vote while waiting for publication from its current root session.
   Activation cannot move back to an older generation.

Progress requires a stable root, a reachable quorum and eventual delivery and disk completion.
Installing a snapshot assumes NodeWarden can recover its required side effects.

## Checks

Run `python3 model.py` from this directory. The checks use three voters and a quorum of two.

- `agreement` explores one slot across two root failures. Writes already issued by either
  root may arrive after recovery. In every terminal execution the final root chooses a value,
  preserving any earlier choice.
- `checkpoint` starts with disk records from two slots, assumes agreement in each, and
  recovers on each pair of voters. It checks publication against the history of physical
  checkpoint quorums and appends another command. The recovering root can itself crash while
  reinstalling the previous snapshot, before it finishes the outstanding slot.

Five broken variants must produce their expected counterexamples. These searches assume atomic
disk operations. Bootstrap, ownership of publication sessions, data-plane effects, upgrade,
membership changes and bridge failover need separate implementation tests.
