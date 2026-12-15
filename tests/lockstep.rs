//! Elections when every node ticks in lockstep.
//!
//! Raft avoids endless split votes by giving each node a random election
//! timeout. If two nodes draw the same timeouts, or one draws the other's
//! timeouts a step behind, ticking them together can split the vote every
//! term. These tests tick every node on the same beat and deliver every
//! message before the next beat, which is the worst case for that, and check
//! that a leader appears within a bounded number of ticks:
//!
//! - every node given the same seed, including seed 0;
//! - seeds that differ by the SplitMix64 step, which give raw SplitMix64
//!   streams that are one another shifted by a draw;
//! - the default seed (the node id).

#![allow(clippy::unwrap_used, clippy::expect_used)]

use raft_io::{Action, Event, Message, NodeId, RaftConfig, RaftNode, Role};

/// Ticks allowed before a leader must appear: 50 election timeouts at the
/// largest timeout used here.
const BOUND: u32 = 50 * 20;

/// The SplitMix64 step.
const GAMMA: u64 = 0x9E37_79B9_7F4A_7C15;

fn cluster(size: u64, seed: impl Fn(NodeId) -> u64) -> Vec<RaftNode> {
    let ids: Vec<NodeId> = (1..=size).collect();
    ids.iter()
        .map(|&id| {
            RaftNode::new(
                RaftConfig::new(id, ids.clone())
                    .with_election_timeout(10, 20)
                    .with_heartbeat_interval(3)
                    .with_seed(seed(id)),
            )
        })
        .collect()
}

/// Runs the cluster in lockstep and returns the tick at which a leader first
/// appeared, or `None` if none did within [`BOUND`] ticks.
fn ticks_to_leader(mut nodes: Vec<RaftNode>) -> Option<u32> {
    let mut wire: Vec<(NodeId, Message)> = Vec::new();
    for tick in 1..=BOUND {
        for node in &mut nodes {
            push_sends(node.step(Event::Tick).unwrap(), &mut wire);
        }
        let mut guard = 0;
        while !wire.is_empty() {
            let (to, message) = wire.remove(0);
            let node = &mut nodes[(to - 1) as usize];
            push_sends(node.step(Event::Message(message)).unwrap(), &mut wire);
            guard += 1;
            assert!(guard < 100_000, "messages never settled");
        }
        if nodes.iter().any(|n| n.role() == Role::Leader) {
            return Some(tick);
        }
    }
    None
}

fn push_sends(actions: Vec<Action>, wire: &mut Vec<(NodeId, Message)>) {
    for action in actions {
        if let Action::Send { to, message } = action {
            wire.push((to, message));
        }
    }
}

#[test]
fn same_seed_zero_elects_a_leader() {
    for size in [2, 3, 5] {
        let tick = ticks_to_leader(cluster(size, |_| 0));
        assert!(
            tick.is_some(),
            "{size} nodes on seed 0 split the vote forever"
        );
    }
}

#[test]
fn same_seed_elects_a_leader() {
    for seed in 0..64 {
        for size in [2, 3, 5] {
            let tick = ticks_to_leader(cluster(size, |_| seed));
            assert!(
                tick.is_some(),
                "{size} nodes on seed {seed} found no leader"
            );
        }
    }
}

#[test]
fn seeds_a_step_apart_elect_a_leader() {
    for base in 0..64u64 {
        for size in [2, 3, 5] {
            let tick = ticks_to_leader(cluster(size, |id| base ^ id.wrapping_mul(GAMMA)));
            assert!(
                tick.is_some(),
                "{size} nodes a step apart from {base} found no leader"
            );
        }
    }
}

#[test]
fn default_seed_elects_a_leader() {
    for size in [2, 3, 5, 7] {
        let ids: Vec<NodeId> = (1..=size).collect();
        let nodes = ids
            .iter()
            .map(|&id| {
                RaftNode::new(
                    RaftConfig::new(id, ids.clone())
                        .with_election_timeout(10, 20)
                        .with_heartbeat_interval(3),
                )
            })
            .collect();
        assert!(
            ticks_to_leader(nodes).is_some(),
            "{size} nodes found no leader"
        );
    }
}
