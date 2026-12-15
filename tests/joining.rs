//! A node joining a running cluster as a learner ([`RaftConfig::learner`]).
//!
//! A joining node made with [`RaftConfig::new`] counts itself as a voter until
//! the leader reaches it, so it runs an election timer and asks for votes. A
//! node made with [`RaftConfig::learner`] starts as a learner of the voters it
//! is given: it never campaigns until a configuration entry promotes it, and
//! it comes back a learner after a crash until then.
//!
//! Every test checks, at every step, that the joining node sends no vote
//! request while it is not a voter, and that no two nodes apply different
//! commands at one index.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::collections::BTreeMap;

use proptest::prelude::*;
use raft_io::{Action, Event, MemoryLog, Message, NodeId, RaftConfig, RaftNode};

const JOINER: NodeId = 3;

fn voter(id: NodeId) -> RaftNode {
    RaftNode::new(
        RaftConfig::new(id, [0, 1, 2])
            .with_election_timeout(10, 20)
            .with_heartbeat_interval(3)
            .with_seed(0xC000 + id),
    )
}

/// The joiner, with an election timeout far shorter than the voters', so a
/// node that could campaign would.
fn joiner_config() -> RaftConfig {
    RaftConfig::learner(JOINER, [0, 1, 2])
        .with_election_timeout(2, 4)
        .with_heartbeat_interval(3)
        .with_seed(0xC0DE)
}

fn is_vote_request(m: &Message) -> bool {
    matches!(m, Message::PreVote(_) | Message::RequestVote(_))
}

struct Cluster {
    /// `None` while crashed.
    nodes: BTreeMap<NodeId, Option<RaftNode>>,
    wire: Vec<(NodeId, Message)>,
    committed: BTreeMap<u64, Vec<u8>>,
    applied: BTreeMap<NodeId, u64>,
    next_value: u64,
    /// Vote requests the joiner sent while a voter.
    joiner_votes: usize,
}

impl Cluster {
    fn new() -> Self {
        let nodes = (0..3).map(|id| (id, Some(voter(id)))).collect();
        Self {
            nodes,
            wire: Vec::new(),
            committed: BTreeMap::new(),
            applied: BTreeMap::new(),
            next_value: 1,
            joiner_votes: 0,
        }
    }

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
                    if id == JOINER && is_vote_request(&message) {
                        assert!(is_voter, "the joiner asked for votes as a learner");
                        self.joiner_votes += 1;
                    }
                    self.wire.push((to, message));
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

    fn tick_all(&mut self) {
        let ids: Vec<NodeId> = self.nodes.keys().copied().collect();
        for id in ids {
            self.step(id, Event::Tick);
        }
    }

    fn deliver(&mut self, pick: usize) {
        if self.wire.is_empty() {
            return;
        }
        let (to, message) = self.wire.remove(pick % self.wire.len());
        self.step(to, Event::Message(message));
    }

    fn settle(&mut self, rounds: usize) {
        for _ in 0..rounds {
            self.tick_all();
            let mut guard = 0;
            while !self.wire.is_empty() && guard < 50_000 {
                self.deliver(0);
                guard += 1;
            }
        }
    }

    fn node(&self, id: NodeId) -> &RaftNode {
        self.nodes[&id].as_ref().unwrap()
    }

    fn leader(&self) -> Option<NodeId> {
        self.nodes
            .iter()
            .find(|(_, n)| n.as_ref().is_some_and(RaftNode::is_leader))
            .map(|(id, _)| *id)
    }

    fn term_of_voters(&self) -> u64 {
        (0..3)
            .filter_map(|id| self.nodes[&id].as_ref().map(RaftNode::term))
            .max()
            .unwrap()
    }

    fn propose(&mut self, n: usize) {
        for _ in 0..n {
            if let Some(l) = self.leader() {
                let value = self.next_value.to_be_bytes().to_vec();
                self.next_value += 1;
                self.step(l, Event::Propose(value));
            }
        }
    }

    fn ask_leader(&mut self, event: Event) {
        let l = self.leader().expect("a leader");
        self.step(l, event);
    }

    fn crash(&mut self, id: NodeId) -> MemoryLog {
        let node = self.nodes.get_mut(&id).unwrap().take().unwrap();
        self.wire.retain(|(to, _)| *to != id);
        // A restarted node applies its log again from the start.
        let _ = self.applied.remove(&id);
        node.log().clone()
    }

    fn applied_through(&self, id: NodeId) -> u64 {
        self.applied.get(&id).copied().unwrap_or(0)
    }

    fn highest_applied(&self) -> u64 {
        self.committed.keys().next_back().copied().unwrap_or(0)
    }
}

fn running() -> Cluster {
    let mut c = Cluster::new();
    c.settle(60);
    assert!(c.leader().is_some());
    c.propose(20);
    c.settle(10);
    c
}

#[test]
fn a_learner_config_starts_as_a_learner() {
    let node = RaftNode::new(joiner_config());
    assert_eq!(node.members(), &[0, 1, 2]);
    assert_eq!(node.learners(), &[JOINER]);
    assert!(!node.is_leader());
}

/// The joiner waits for the leader to reach it, however long that takes,
/// and never moves the cluster's term.
#[test]
fn a_joining_learner_never_campaigns() {
    let mut c = running();
    let term = c.term_of_voters();
    let _ = c.nodes.insert(JOINER, Some(RaftNode::new(joiner_config())));
    // The leader does not know it yet: it hears nothing for 500 timeouts.
    for _ in 0..1000 {
        c.step(JOINER, Event::Tick);
    }
    assert!(c.wire.iter().all(|(_, m)| !is_vote_request(m)));
    c.settle(20);
    assert_eq!(c.joiner_votes, 0);
    assert_eq!(c.term_of_voters(), term, "the joiner moved the term");
}

/// The same node made with `RaftConfig::new` campaigns: what `learner` is for.
#[test]
fn a_joiner_made_as_a_voter_campaigns() {
    let mut node = RaftNode::new(
        RaftConfig::new(JOINER, [0, 1, 2])
            .with_election_timeout(2, 4)
            .with_seed(1),
    );
    let mut asked = false;
    for _ in 0..10 {
        asked |= node
            .step(Event::Tick)
            .unwrap()
            .iter()
            .any(|a| matches!(a, Action::Send { message, .. } if is_vote_request(message)));
    }
    assert!(asked);
}

/// Added, caught up and promoted under load, it then counts toward the
/// quorum: with the old leader gone, three of four must agree, and it is one.
#[test]
fn a_learner_is_caught_up_then_promoted() {
    let mut c = running();
    let term = c.term_of_voters();
    let _ = c.nodes.insert(JOINER, Some(RaftNode::new(joiner_config())));
    c.ask_leader(Event::AddLearner(JOINER));
    for _ in 0..10 {
        c.propose(5);
        c.settle(3);
    }
    c.settle(20);
    assert_eq!(c.applied_through(JOINER), c.highest_applied());
    assert_eq!(c.node(JOINER).learners(), &[JOINER]);
    assert_eq!(c.joiner_votes, 0);
    assert_eq!(c.term_of_voters(), term);

    c.ask_leader(Event::PromoteLearner(JOINER));
    c.settle(20);
    for id in 0..=JOINER {
        assert_eq!(c.node(id).members(), &[0, 1, 2, JOINER], "node {id}");
        assert!(c.node(id).learners().is_empty());
    }

    let old = c.leader().unwrap();
    let _ = c.crash(old);
    c.settle(80);
    let new = c.leader().expect("a new leader without the old one");
    assert_ne!(new, old);
    let before = c.highest_applied();
    c.propose(5);
    c.settle(10);
    assert!(
        c.highest_applied() > before,
        "no commit with the promoted node"
    );
    assert_eq!(c.applied_through(JOINER), c.highest_applied());
}

/// A crash and restart, with the same configuration, before the leader has
/// reached it, after it is a learner in the log, and after its promotion.
#[test]
fn a_learner_restarts_as_what_its_log_says() {
    let mut c = running();
    let term = c.term_of_voters();

    // Before the leader reached it: nothing stored, still a learner.
    let _ = c.nodes.insert(JOINER, Some(RaftNode::new(joiner_config())));
    let log = c.crash(JOINER);
    let restarted = RaftNode::with_log(joiner_config(), log);
    assert_eq!(restarted.learners(), &[JOINER]);
    let _ = c.nodes.insert(JOINER, Some(restarted));
    for _ in 0..200 {
        c.step(JOINER, Event::Tick);
    }

    // A learner in its log, half caught up.
    c.ask_leader(Event::AddLearner(JOINER));
    c.propose(10);
    for _ in 0..30 {
        c.deliver(0);
    }
    let log = c.crash(JOINER);
    let _ = c
        .nodes
        .insert(JOINER, Some(RaftNode::with_log(joiner_config(), log)));
    assert_eq!(c.node(JOINER).learners(), &[JOINER]);
    for _ in 0..200 {
        c.step(JOINER, Event::Tick);
    }
    c.propose(10);
    c.settle(20);
    assert_eq!(c.applied_through(JOINER), c.highest_applied());
    assert_eq!(c.joiner_votes, 0);
    assert_eq!(c.term_of_voters(), term);

    // Promoted: it comes back a voter, with the same configuration.
    c.ask_leader(Event::PromoteLearner(JOINER));
    c.settle(20);
    let log = c.crash(JOINER);
    let node = RaftNode::with_log(joiner_config(), log);
    assert_eq!(node.members(), &[0, 1, 2, JOINER]);
    assert!(node.learners().is_empty());
}

#[derive(Clone, Debug)]
enum Op {
    Tick,
    Deliver(usize),
    Drop(usize),
    Propose,
    Join,
    AddLearner,
    Promote,
    CrashJoiner,
    CrashVoter(u8),
}

fn op() -> impl Strategy<Value = Op> {
    prop_oneof![
        6 => Just(Op::Tick),
        12 => any::<usize>().prop_map(Op::Deliver),
        1 => any::<usize>().prop_map(Op::Drop),
        2 => Just(Op::Propose),
        1 => Just(Op::Join),
        1 => Just(Op::AddLearner),
        1 => Just(Op::Promote),
        1 => Just(Op::CrashJoiner),
        1 => (0u8..3).prop_map(Op::CrashVoter),
    ]
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    /// Any schedule of joins, additions, promotions, losses and crashes: the
    /// joiner asks for votes only once its configuration makes it a voter,
    /// and no two nodes apply different commands at one index.
    #[test]
    fn a_learner_never_campaigns_under_any_schedule(ops in proptest::collection::vec(op(), 1..400)) {
        let mut c = Cluster::new();
        c.settle(40);
        let mut stored: Option<MemoryLog> = None;
        let mut down: Vec<(NodeId, MemoryLog)> = Vec::new();
        for op in ops {
            match op {
                Op::Tick => c.tick_all(),
                Op::Deliver(k) => c.deliver(k),
                Op::Drop(k) => {
                    if !c.wire.is_empty() {
                        let _ = c.wire.remove(k % c.wire.len());
                    }
                }
                Op::Propose => c.propose(1),
                Op::Join => {
                    if !c.nodes.contains_key(&JOINER) || c.nodes[&JOINER].is_none() {
                        let node = match stored.take() {
                            Some(log) => RaftNode::with_log(joiner_config(), log),
                            None => RaftNode::new(joiner_config()),
                        };
                        let _ = c.nodes.insert(JOINER, Some(node));
                    }
                }
                Op::AddLearner => {
                    if c.leader().is_some() {
                        c.ask_leader(Event::AddLearner(JOINER));
                    }
                }
                Op::Promote => {
                    if c.leader().is_some() {
                        c.ask_leader(Event::PromoteLearner(JOINER));
                    }
                }
                Op::CrashJoiner => {
                    if c.nodes.get(&JOINER).is_some_and(Option::is_some) {
                        stored = Some(c.crash(JOINER));
                    }
                }
                Op::CrashVoter(v) => {
                    let id = NodeId::from(v);
                    if c.nodes[&id].is_some() && down.is_empty() {
                        down.push((id, c.crash(id)));
                    } else if let Some((id, log)) = down.pop() {
                        let cfg = RaftConfig::new(id, [0, 1, 2])
                            .with_election_timeout(10, 20)
                            .with_heartbeat_interval(3)
                            .with_seed(0xC000 + id);
                        let _ = c.nodes.insert(id, Some(RaftNode::with_log(cfg, log)));
                    }
                }
            }
        }
    }
}
