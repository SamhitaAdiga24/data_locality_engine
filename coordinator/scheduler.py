"""
Locality-aware placement scheduler -- the DECISION logic, kept pure.

No network calls in here on purpose: every function is a plain
data-in / data-out function, so the scheduler's judgement can be unit-tested
without booting a cluster. (This is a real engineering practice and a good
thing to be able to point at: "my placement policy is testable in isolation.")

THE PROBLEM
-----------
Two objectives that fight each other:
  * LOAD BALANCE -- don't let one node serve everything.
  * LOCALITY      -- don't move a vdisk to a node that has no copy of it,
                     because reads then go remote until re-replication catches up.

A scheduler that only balances load will happily shred locality.
A scheduler that only preserves locality will never move anything.
The job is to trade them off explicitly, with numbers.

THE COST MODEL
--------------
For each candidate node we compute a cost (lower = better):

    cost(node) = load_cost(node) + locality_cost(node, vdisk)

    load_cost     = ops_per_sec(node) * LOAD_WEIGHT
                    -> busy nodes are expensive to pile onto
    locality_cost = 0                 if node already holds a copy
                    MIGRATION_PENALTY otherwise
                    -> moving to a cold node means a remote-read window

We evaluate the CURRENT owner as a candidate too. If staying put is cheapest,
we do nothing -- which is usually the right answer.

HYSTERESIS
----------
A candidate must beat the incumbent by more than IMPROVEMENT_THRESHOLD before
we act. Without this the scheduler thrashes: it migrates a vdisk, the migration
itself shifts load, so it migrates it straight back, forever. Real schedulers
all have some version of this damping.
"""

from dataclasses import dataclass

# --- tunables ---------------------------------------------------------------
LOAD_WEIGHT = 1.0           # cost per op/sec already on a node
MIGRATION_PENALTY = 25.0    # cost of landing on a node with no local copy
IMPROVEMENT_THRESHOLD = 10.0  # must beat incumbent by this much to move
HOT_THRESHOLD = 20.0        # ops/sec above which a node is "hot" enough to act on


@dataclass
class Decision:
    action: str          # "migrate" | "hold"
    vdisk: str
    from_node: str
    to_node: str | None
    reason: str
    costs: dict          # node -> cost, for explainability


def load_cost(node: str, stats: dict) -> float:
    """How expensive is it to put more work on this node?"""
    return stats.get(node, {}).get("ops_per_sec", 0.0) * LOAD_WEIGHT


def locality_cost(node: str, meta: dict) -> float:
    """Zero if the node already holds a copy -- migration there is locality-free.
    This is the Graph A insight turned into a number."""
    return 0.0 if node in meta.get("locs", []) else MIGRATION_PENALTY


def candidate_cost(node: str, meta: dict, stats: dict) -> float:
    return load_cost(node, stats) + locality_cost(node, meta)


def choose_placement(vdisk: str, meta: dict, stats: dict,
                     all_nodes: list[str]) -> Decision:
    """The whole policy, in one pure function."""
    owner = meta["owner"]

    costs = {n: round(candidate_cost(n, meta, stats), 2) for n in all_nodes}

    # Don't act on a node that isn't actually under pressure. A quiet cluster
    # should be left alone even if some other node is marginally cheaper.
    if load_cost(owner, stats) < HOT_THRESHOLD:
        return Decision("hold", vdisk, owner, None,
                        f"owner {owner} not hot "
                        f"({stats.get(owner, {}).get('ops_per_sec', 0):.1f} ops/s "
                        f"< {HOT_THRESHOLD} threshold)", costs)

    incumbent = costs[owner]
    best = min((n for n in all_nodes if n != owner), key=lambda n: costs[n])
    gain = incumbent - costs[best]

    # Hysteresis: only move for a meaningful win.
    if gain <= IMPROVEMENT_THRESHOLD:
        return Decision("hold", vdisk, owner, None,
                        f"best alternative {best} saves only {gain:.1f} "
                        f"(< {IMPROVEMENT_THRESHOLD} threshold) -- not worth thrashing",
                        costs)

    warm = best in meta.get("locs", [])
    return Decision("migrate", vdisk, owner, best,
                    f"{owner} is hot ({incumbent:.1f}); {best} costs {costs[best]:.1f} "
                    f"({'already holds a replica -> locality-free' if warm else 'cold -> pays a remote-read window'}); "
                    f"gain {gain:.1f}",
                    costs)