"""
Unit tests for the placement policy. No Docker, no cluster, no network.

    python -m tests.test_scheduler

This is the payoff of keeping choose_placement() pure: you can interrogate the
scheduler's judgement in milliseconds.
"""
from coordinator.scheduler import choose_placement

NODES = ["node1", "node2", "node3"]


def stats(**kw):
    """Build a stats dict: stats(node1=50, node2=0) -> ops_per_sec per node."""
    return {n: {"ops_per_sec": kw.get(n, 0.0)} for n in NODES}


def test_quiet_cluster_does_nothing():
    meta = {"owner": "node1", "locs": ["node1", "node2"]}
    d = choose_placement("v", meta, stats(node1=5), NODES)
    assert d.action == "hold", d.reason
    print("PASS quiet cluster -> hold          |", d.reason)


def test_prefers_replica_holder_when_owner_is_hot():
    # node1 hot. node2 holds a replica (locality-free). node3 is cold+empty.
    meta = {"owner": "node1", "locs": ["node1", "node2"]}
    d = choose_placement("v", meta, stats(node1=60, node2=5, node3=0), NODES)
    assert d.action == "migrate"
    assert d.to_node == "node2", f"picked {d.to_node}, expected node2"
    print("PASS hot owner -> replica holder    |", d.reason)


def test_will_pay_migration_penalty_if_gain_is_big_enough():
    # node2 holds a replica but is itself slammed; node3 is empty but idle.
    # Cost: node2 = 90*1.0 + 0 = 90 ; node3 = 0 + 25 = 25 -> node3 wins.
    meta = {"owner": "node1", "locs": ["node1", "node2"]}
    d = choose_placement("v", meta, stats(node1=80, node2=90, node3=0), NODES)
    assert d.action == "migrate"
    assert d.to_node == "node3", f"picked {d.to_node}, expected node3"
    print("PASS cold node worth the penalty    |", d.reason)


def test_hysteresis_blocks_marginal_move():
    # owner hot enough to consider, but node2 barely better -> don't thrash.
    # node1 = 25 ; node2 = 20 + 0 = 20 -> gain 5 < threshold 10 -> hold.
    meta = {"owner": "node1", "locs": ["node1", "node2"]}
    d = choose_placement("v", meta, stats(node1=25, node2=20, node3=0), NODES)
    assert d.action == "hold", f"should not thrash, got {d.action} -> {d.to_node}"
    print("PASS marginal gain -> hold          |", d.reason)


def test_locality_penalty_actually_deters():
    # node3 is idle but cold: 0 + 25 = 25. node2 holds replica at 10 ops: 10.
    # node2 must win despite node3 being less loaded.
    meta = {"owner": "node1", "locs": ["node1", "node2"]}
    d = choose_placement("v", meta, stats(node1=70, node2=10, node3=0), NODES)
    assert d.to_node == "node2", f"locality ignored! picked {d.to_node}"
    print("PASS locality beats raw idleness    |", d.reason)


if __name__ == "__main__":
    test_quiet_cluster_does_nothing()
    test_prefers_replica_holder_when_owner_is_hot()
    test_will_pay_migration_penalty_if_gain_is_big_enough()
    test_hysteresis_blocks_marginal_move()
    test_locality_penalty_actually_deters()
    print("\nall scheduler policy tests passed")