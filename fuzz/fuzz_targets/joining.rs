//! Fuzz a node joining a running cluster as a learner: fuzzer-chosen
//! deliveries, drops, ticks, proposals, additions, promotions and crashes.
//! The joiner must never ask for votes while it is not a voter, and no two
//! nodes may apply different commands at one index.
#![no_main]

use std::collections::BTreeMap;

use libfuzzer_sys::fuzz_target;
use raft_io::{Action, Event, MemoryLog, Message, NodeId, RaftConfig, RaftNode};

const JOINER: NodeId = 3;

fn voter(id: NodeId, log: Option<MemoryLog>) -> RaftNode {
    let cfg = RaftConfig::new(id, [0, 1, 2])
        .with_election_timeout(10, 20)
        .with_heartbeat_interval(3)
        .with_seed(0xC000 + id);
    match log {
        Some(l) => RaftNode::with_log(cfg, l),
        None => RaftNode::new(cfg),
    }
}

fn joiner(log: Option<MemoryLog>, timeout: u32) -> RaftNode {
    let cfg = RaftConfig::learner(JOINER, [0, 1, 2])
        .with_election_timeout(timeout, timeout + 2)
        .with_heartbeat_interval(3)
        .with_seed(0xC0DE);
    match log {
        Some(l) => RaftNode::with_log(cfg, l),
        None => RaftNode::new(cfg),
    }
}

struct Cluster {
    nodes: BTreeMap<NodeId, Option<RaftNode>>,
    wire: Vec<(NodeId, Message)>,
    committed: BTreeMap<u64, Vec<u8>>,
    applied: BTreeMap<NodeId, u64>,
    next: u64,
}

impl Cluster {
    fn step(&mut self, id: NodeId, event: Event) {
        let Some(Some(node)) = self.nodes.get_mut(&id) else {
            return;
        };
        let Ok(actions) = node.step(event) else {
            return;
        };
        let is_voter = node.members().contains(&id);
        for action in actions {
            match action {
                Action::Send { to, message } => {
                    if id == JOINER {
                        let asks = matches!(message, Message::PreVote(_) | Message::RequestVote(_));
                        assert!(!asks || is_voter, "the joiner asked for votes as a learner");
                    }
                    if self.wire.len() < 512 {
                        self.wire.push((to, message));
                    }
                }
                Action::Apply { index, command, .. } => {
                    let through = self.applied.entry(id).or_insert(0);
                    assert!(index > *through, "node {id} applied {index} out of order");
                    *through = index;
                    let agreed = self.committed.entry(index).or_insert(command.clone());
                    assert_eq!(*agreed, command, "divergent entry at {index}");
                }
                _ => {}
            }
        }
    }

    fn leader(&self) -> Option<NodeId> {
        self.nodes
            .iter()
            .find(|(_, n)| n.as_ref().is_some_and(RaftNode::is_leader))
            .map(|(id, _)| *id)
    }

    fn crash(&mut self, id: NodeId) -> Option<MemoryLog> {
        let node = self.nodes.get_mut(&id)?.take()?;
        self.wire.retain(|(to, _)| *to != id);
        let _ = self.applied.remove(&id);
        Some(node.log().clone())
    }
}

fuzz_target!(|data: &[u8]| {
    let Some((&first, rest)) = data.split_first() else {
        return;
    };
    let timeout = 1 + u32::from(first % 8);
    let mut c = Cluster {
        nodes: (0..3).map(|id| (id, Some(voter(id, None)))).collect(),
        wire: Vec::new(),
        committed: BTreeMap::new(),
        applied: BTreeMap::new(),
        next: 1,
    };
    let mut down: BTreeMap<NodeId, MemoryLog> = BTreeMap::new();
    for ch in rest.chunks(2).take(4_000) {
        let (a, b) = (ch[0], usize::from(*ch.get(1).unwrap_or(&0)));
        match a % 12 {
            0..=4 => {
                if !c.wire.is_empty() {
                    let (to, m) = c.wire.remove(b % c.wire.len());
                    c.step(to, Event::Message(m));
                }
            }
            5 => {
                if !c.wire.is_empty() {
                    let _ = c.wire.remove(b % c.wire.len());
                }
            }
            6 | 7 => {
                let ids: Vec<NodeId> = c.nodes.keys().copied().collect();
                for id in ids {
                    c.step(id, Event::Tick);
                }
            }
            8 => {
                if let Some(l) = c.leader() {
                    let v = c.next.to_be_bytes().to_vec();
                    c.next += 1;
                    c.step(l, Event::Propose(v));
                }
            }
            9 => {
                if let Some(l) = c.leader() {
                    let event = match b % 3 {
                        0 => Event::AddLearner(JOINER),
                        1 => Event::PromoteLearner(JOINER),
                        _ => Event::RemoveServer(JOINER),
                    };
                    c.step(l, event);
                }
            }
            10 => {
                // The joiner starts, or restarts from what it stored.
                if c.nodes.get(&JOINER).is_none_or(Option::is_none) {
                    let log = down.remove(&JOINER);
                    let _ = c.nodes.insert(JOINER, Some(joiner(log, timeout)));
                }
            }
            _ => {
                let id = (b % 4) as NodeId;
                if let Some(log) = c.crash(id) {
                    // At most one voter down, so a majority stays.
                    if id == JOINER || down.keys().all(|&d| d == JOINER) {
                        let _ = down.insert(id, log);
                    } else {
                        let _ = c.nodes.insert(id, Some(voter(id, Some(log))));
                    }
                } else if id != JOINER {
                    if let Some(log) = down.remove(&id) {
                        let _ = c.nodes.insert(id, Some(voter(id, Some(log))));
                    }
                }
            }
        }
    }
});
