//! The commit broadcast, the reorder window, the progress view and `Debug`.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use raft_io::{Action, Event, Message, NodeId, RaftConfig, RaftNode};

/// Three nodes with node 1 elected, every message delivered in order.
fn cluster(broadcast: bool, window: u32) -> Vec<RaftNode> {
    let ids = [1u64, 2, 3];
    let mut nodes: Vec<RaftNode> = ids
        .iter()
        .map(|&id| {
            let cfg = RaftConfig::new(id, ids)
                .with_election_timeout(if id == 1 { 5 } else { 50 }, if id == 1 { 6 } else { 60 })
                .with_heartbeat_interval(20)
                .with_commit_broadcast(broadcast)
                .with_reorder_window(window);
            RaftNode::new(cfg)
        })
        .collect();
    for _ in 0..10 {
        let out = nodes[0].step(Event::Tick).unwrap();
        deliver_all(&mut nodes, sends(1, out));
        if nodes[0].is_leader() {
            break;
        }
    }
    assert!(nodes[0].is_leader());
    // Let the election no-op commit everywhere.
    for _ in 0..25 {
        let out = nodes[0].step(Event::Tick).unwrap();
        deliver_all(&mut nodes, sends(1, out));
    }
    nodes
}

fn sends(from: NodeId, actions: Vec<Action>) -> Vec<(NodeId, NodeId, Message)> {
    actions
        .into_iter()
        .filter_map(|a| match a {
            Action::Send { to, message } => Some((from, to, message)),
            _ => None,
        })
        .collect()
}

fn deliver_all(nodes: &mut [RaftNode], mut queue: Vec<(NodeId, NodeId, Message)>) {
    while !queue.is_empty() {
        let (_, to, m) = queue.remove(0);
        let out = nodes[(to - 1) as usize].step(Event::Message(m)).unwrap();
        queue.extend(sends(to, out));
    }
}

#[test]
fn progress_shows_each_follower_and_debug_prints() {
    let mut nodes = cluster(false, 0);
    let out = nodes[0].step(Event::Propose(b"x".to_vec())).unwrap();
    deliver_all(&mut nodes, sends(1, out));
    let last = nodes[0].log_last_index_for_test();
    let progress: Vec<_> = nodes[0].progress().collect();
    assert_eq!(progress.len(), 2);
    for p in &progress {
        assert_eq!(p.match_index, last);
        assert_eq!(p.next_index, last + 1);
    }
    assert_eq!(nodes[1].progress().count(), 0, "followers have none");
    let text = format!("{:?}", nodes[0]);
    assert!(
        text.contains("RaftNode") && text.contains("Leader"),
        "{text}"
    );
}

/// The leader proposes; replies return; the commit reaches the followers
/// at once with the broadcast and only with the next heartbeat without.
#[test]
fn commit_broadcast_tells_followers_without_waiting_for_a_heartbeat() {
    for broadcast in [false, true] {
        let mut nodes = cluster(broadcast, 0);
        let out = nodes[0].step(Event::Propose(b"x".to_vec())).unwrap();
        let index = nodes[0].log_last_index_for_test();
        // Appends to both followers; their replies back to the leader.
        deliver_all(&mut nodes, sends(1, out));
        assert_eq!(nodes[0].commit_index(), index);
        for f in [1, 2] {
            if broadcast {
                assert_eq!(nodes[f].commit_index(), index, "follower {f} told at once");
            } else {
                assert!(nodes[f].commit_index() < index, "follower {f} waits");
            }
        }
        // A heartbeat brings both to the same point.
        for _ in 0..20 {
            let out = nodes[0].step(Event::Tick).unwrap();
            deliver_all(&mut nodes, sends(1, out));
        }
        for f in [1, 2] {
            assert_eq!(nodes[f].commit_index(), index);
        }
    }
}

/// Two pipelined appends to one follower cross in flight.
fn crossed(window: u32) -> (RaftNode, Vec<Message>, Message, Message) {
    let mut nodes = cluster(false, window);
    let a = sends(1, nodes[0].step(Event::Propose(b"a".to_vec())).unwrap());
    let b = sends(1, nodes[0].step(Event::Propose(b"b".to_vec())).unwrap());
    let first = a.into_iter().find(|m| m.1 == 2).unwrap().2;
    let second = b.into_iter().find(|m| m.1 == 2).unwrap().2;
    let mut follower = nodes.swap_remove(1);
    let replies: Vec<Message> = sends(2, follower.step(Event::Message(second.clone())).unwrap())
        .into_iter()
        .map(|m| m.2)
        .collect();
    (follower, replies, first, second)
}

#[test]
fn without_a_window_the_later_append_is_refused() {
    let (_, replies, _, _) = crossed(0);
    assert!(matches!(&replies[..], [Message::AppendEntriesReply(r)] if !r.success));
}

#[test]
fn with_a_window_the_later_append_waits_for_the_earlier() {
    let (mut follower, replies, first, _) = crossed(4);
    assert!(replies.is_empty(), "held, not refused");
    let out = sends(2, follower.step(Event::Message(first)).unwrap());
    let matched: Vec<u64> = out
        .iter()
        .filter_map(|m| match &m.2 {
            Message::AppendEntriesReply(r) if r.success => Some(r.match_index),
            _ => None,
        })
        .collect();
    let last = follower.log_last_index_for_test();
    assert_eq!(
        matched.iter().max(),
        Some(&last),
        "both appended: {matched:?}"
    );
}

#[test]
fn a_held_append_whose_gap_never_fills_is_refused_after_the_window() {
    let (mut follower, _, _, _) = crossed(4);
    let mut refused = false;
    for _ in 0..4 {
        let out = sends(2, follower.step(Event::Tick).unwrap());
        refused |= out
            .iter()
            .any(|m| matches!(&m.2, Message::AppendEntriesReply(r) if !r.success));
    }
    assert!(
        refused,
        "refused once the window passed, so the leader repairs"
    );
}

trait LastIndex {
    fn log_last_index_for_test(&self) -> u64;
}

impl LastIndex for RaftNode {
    fn log_last_index_for_test(&self) -> u64 {
        use raft_io::RaftLog;
        self.log().last_index()
    }
}
