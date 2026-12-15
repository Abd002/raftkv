//! One Raft node, with no network, no disk and no clock inside it.
//!
//! The code that owns the node (the "driver") does all the I/O:
//! - it calls [`RaftNode::tick`] once per unit of time;
//! - it calls [`RaftNode::step`] for every message that arrives from another node;
//! - it calls [`RaftNode::take_messages`] and sends what comes back;
//! - it calls [`RaftNode::take_commited`] and applies those entries to the KV store.
//!
//! Because nothing here touches the outside world, a test can run a whole cluster
//! in one thread and get the exact same result every time it uses the same seed.

use std::collections::BTreeMap;
use std::{collections::BTreeSet, mem};

use bytes::Bytes;

use crate::rng::Generator;

use crate::{Entry, Envelope, Index, Message, NodeId, RaftLog, Term};

/// What a node is doing right now. A node is always exactly one of these.
#[derive(Debug, Copy, Clone, PartialEq)]
pub enum Role {
    /// Listens to the leader and votes in elections. Every node starts here.
    Follower,
    /// Heard nothing from a leader for too long, so it is asking the others for votes.
    Candidate,
    /// Won an election. Accepts new entries and copies its log to everyone else.
    Leader,
}

/// Settings for one node. They never change while the node runs.
#[derive(Debug, Clone)]
pub struct Config {
    /// This node's own id.
    pub id: NodeId,
    /// The ids of the other nodes in the cluster, not including this one.
    pub peers: Vec<NodeId>,
    /// The shortest wait, in ticks, before a follower starts an election.
    pub election_timeout_min: u64,
    /// The longest wait, in ticks. The real wait is picked at random
    /// between min and max, so the nodes don't all start an election at once.
    pub election_timeout_max: u64,
    /// Seed for the random number generator. The same seed gives the same run.
    pub seed: u64,
    /// How often, in ticks, the leader sends a heartbeat.
    /// Must be well below `election_timeout_min`, or followers will start elections
    /// even though the leader is fine.
    pub heartbeat_interval: u64,
}

pub struct RaftNode {
    /// The settings this node was created with.
    config: Config,
    /// The current election period. It only ever goes up.
    term: Term,
    /// Who this node voted for in the current term, if anyone. One vote per term.
    voted_for: Option<NodeId>,
    /// Follower, candidate or leader.
    role: Role,
    /// This node's copy of the replicated log.
    log: RaftLog,
    /// Ticks since this node last heard from a leader (or granted a vote).
    election_elapsed: u64,
    /// How many ticks to wait before starting an election. Picked at random.
    election_timeout: u64,
    /// While a candidate: the nodes that voted for us in this term, including ourselves.
    votes: BTreeSet<NodeId>,
    /// Seeded random number generator, used only to pick election timeouts.
    rng: Generator,
    /// Messages waiting for the driver to send them. See `take_messages`.
    outbox: Vec<Envelope>,
    /// While leader: ticks since the last heartbeat was sent.
    heartbeat_elapsed: u64,
    /// The highest log index known to be stored on a majority of nodes.
    /// Entries up to here are safe forever and may be applied to the KV store.
    commit_index: Index,
    /// Who this node thinks the leader is. Used later to redirect clients.
    leader: Option<NodeId>,
    /// While leader: for each follower, the index of the next entry to send it.
    /// It is a guess; it moves down when the follower says "that doesn't match".
    next_index: BTreeMap<NodeId, Index>,
    /// While leader: for each follower, the highest index we know it has stored.
    /// Only goes up. Used to decide when an entry is on a majority.
    match_index: BTreeMap<NodeId, Index>,
    /// The highest index already handed out by `take_commited`.
    last_applied: Index,
}

impl RaftNode {
    /// Creates a node as a follower in term 0, with an empty log,
    /// and picks its first random election timeout.
    pub fn new(config: Config) -> Self {
        let mut rng = Generator::new(config.seed);
        let election_timeout = rng.range(config.election_timeout_min, config.election_timeout_max);
        Self {
            config,
            term: Term(0),
            voted_for: None,
            role: Role::Follower,
            log: RaftLog::new(),
            election_elapsed: 0,
            election_timeout,
            votes: BTreeSet::new(),
            rng,
            outbox: Vec::new(),
            heartbeat_elapsed: 0,
            commit_index: Index(0),
            leader: None,
            next_index: BTreeMap::new(),
            match_index: BTreeMap::new(),
            last_applied: Index(0),
        }
    }

    /// Moves time forward by one tick. The driver calls this on a timer.
    ///
    /// - Follower or candidate: counts towards the election timeout. If the
    ///   timeout is reached without hearing from a leader, starts an election.
    /// - Leader: counts towards the heartbeat interval. When it is reached,
    ///   sends `AppendEntries` to every follower, so they know the leader is alive
    ///   and get any entries they are missing.
    pub fn tick(&mut self) {
        if self.role != Role::Leader {
            self.election_elapsed += 1;

            if self.election_elapsed == self.election_timeout {
                self.starting_an_election();
            }
        } else {
            self.heartbeat_elapsed += 1;
            if self.heartbeat_elapsed >= self.config.heartbeat_interval {
                self.heartbeat_elapsed = 0;
                for p in self.config.peers.clone() {
                    self.send_append_entries(p);
                }
            }
        }
    }

    /// True if the votes collected so far are more than half of the cluster.
    /// The cluster is the peers plus this node.
    fn has_majority(&self) -> bool {
        let cluster_size = self.config.peers.len() + 1;
        self.votes.len() > (cluster_size / 2)
    }

    /// Starts a new election: moves to the next term, votes for itself,
    /// picks a new random timeout (in case this election fails too),
    /// and asks every peer for its vote.
    ///
    /// The `RequestVote` carries our last log index and term, so each peer can
    /// refuse if our log is behind theirs.
    fn starting_an_election(&mut self) {
        self.term.0 += 1;
        self.role = Role::Candidate;
        self.voted_for = Some(self.config.id);
        self.votes = BTreeSet::from([self.config.id]);
        self.election_elapsed = 0;
        self.election_timeout = self.rng.range(
            self.config.election_timeout_min,
            self.config.election_timeout_max,
        );
        for p in self.config.peers.iter() {
            self.outbox.push(Envelope {
                from: self.config.id,
                to: *p,
                message: Message::RequestVote {
                    term: self.term,
                    candidate: self.config.id,
                    last_log_index: self.log.last_index(),
                    last_log_term: self.log.last_term(),
                },
            });
        }
        if self.has_majority() {
            self.becomming_leader();
        }
    }

    /// Called once, right after winning an election.
    ///
    /// - Guesses that every follower's log matches ours, so `next_index` starts
    ///   just past our last entry. If the guess is wrong, followers will say so
    ///   and `next_index` moves down.
    /// - Knows nothing about what followers have stored, so `match_index` starts at 0.
    /// - Appends an empty "no-op" entry in the new term. A leader can only commit
    ///   by counting copies of entries from its own term, so without this it could
    ///   not commit anything until a client sends a write.
    /// - Sends `AppendEntries` to everyone at once, to announce itself.
    fn becomming_leader(&mut self) {
        self.role = Role::Leader;
        self.leader = Some(self.config.id);
        self.heartbeat_elapsed = 0;

        let next = Index(self.log.last_index().0 + 1);

        for p in self.config.peers.iter() {
            self.next_index.insert(*p, next);
            self.match_index.insert(*p, Index(0));
        }

        self.log.append(self.term, Bytes::new());

        for p in self.config.peers.clone() {
            self.send_append_entries(p);
        }

        self.advancing_commit_index();
    }

    /// Leader only. Sends one `AppendEntries` to peer `p`, starting at `next_index[p]`.
    ///
    /// The message says: "here are my entries from `next_index` to the end; the entry
    /// just before them is `prev_log_index` with term `prev_log_term`." The follower
    /// only accepts if its own entry at `prev_log_index` has that same term.
    /// With no new entries, the same message works as a heartbeat.
    fn send_append_entries(&mut self, p: NodeId) {
        let next_index = match self.next_index.get(&p) {
            Some(index) => *index,
            None => return,
        };

        let prev_log_index = Index(next_index.0 - 1);

        self.outbox.push(Envelope {
            from: self.config.id,
            to: p,
            message: Message::AppendEntries {
                term: self.term,
                leader: self.config.id,
                prev_log_index,
                prev_log_term: self.log.term_at(prev_log_index).unwrap(),
                entries: self.log.entries_from(next_index),
                leader_commit: self.commit_index,
            },
        });
    }

    /// Leader only. Moves `commit_index` forward if a majority now has more entries.
    ///
    /// Collects how far each node's log is known to match ours (the followers'
    /// `match_index`, plus our own last index), sorts the list, and reads the value
    /// that a majority has reached. That index is stored on a majority.
    ///
    /// It only commits if that entry is from the current term (Figure 8 in the Raft
    /// paper). Entries from older terms become committed along with it, never by
    /// counting copies on their own.
    fn advancing_commit_index(&mut self) {
        let mut vec: Vec<Index> = Vec::new();
        for p in self.config.peers.iter() {
            vec.push(*self.match_index.get(p).unwrap());
        }
        vec.push(self.log.last_index());
        vec.sort();

        let cluster_size = self.config.peers.len() + 1;
        let majority = cluster_size / 2 + 1;

        let next_commit_index = vec[vec.len() - majority];

        if next_commit_index > self.commit_index
            && self.log.term_at(next_commit_index) == Some(self.term)
        {
            self.commit_index = next_commit_index;
        }
    }

    /// Handles one message that arrived from node `from`. The driver calls this.
    /// Any replies go into the outbox.
    pub fn step(&mut self, from: NodeId, message: Message) {
        // Rule for every message: a higher term means we are out of date.
        // Catch up to that term and become a follower. We haven't voted in
        // the new term yet, so clear the vote.
        if message.term() > self.term {
            self.term = message.term();
            self.role = Role::Follower;
            self.voted_for = None;
        }

        match message {
            // A candidate asks for our vote. Say yes only if it is for this term,
            // we haven't voted for someone else in this term, and its log is at
            // least as up to date as ours. Saying yes also resets our election
            // timer, so we don't compete with the candidate we just voted for.
            Message::RequestVote {
                term,
                candidate,
                last_log_index,
                last_log_term,
            } => {
                let mut granted = false;
                if term == self.term
                    && (self.voted_for.is_none() || self.voted_for == Some(candidate))
                    && self.log.is_up_to_date(last_log_index, last_log_term)
                {
                    self.voted_for = Some(candidate);
                    self.election_elapsed = 0;
                    granted = true;
                }
                self.outbox.push(Envelope {
                    from: self.config.id,
                    to: candidate,
                    message: Message::RequestVoteResponse {
                        term: self.term,
                        granted,
                    },
                });
            }
            // A peer answered our vote request. Only counts if we are still a
            // candidate in that same term (old answers are ignored). With a
            // majority of votes, we become the leader.
            Message::RequestVoteResponse { term, granted } => {
                if self.role == Role::Candidate && term == self.term && granted {
                    self.votes.insert(from);

                    if self.has_majority() {
                        self.becomming_leader();
                    }
                }
            }
            // The leader sends entries (or an empty heartbeat).
            // - From an older term: reject it, and our reply tells that old
            //   leader the newer term so it steps down.
            // - Otherwise: this is the real leader. Become a follower, remember
            //   who leads, reset the election timer, and try to add the entries.
            //   Adding works only if our entry at `prev_log_index` has `prev_log_term`.
            // - On success, the reply says how far our log now matches the leader's,
            //   and we learn which entries the leader has committed.
            Message::AppendEntries {
                term,
                leader,
                prev_log_index,
                prev_log_term,
                entries,
                leader_commit,
            } => {
                if self.role == Role::Leader {
                    return;
                }

                let success;
                let mut match_index = Index(0);

                if term < self.term {
                    success = false;
                } else {
                    self.role = Role::Follower;
                    self.leader = Some(leader);
                    self.election_elapsed = 0;

                    let entries_len = entries.len();

                    success = self
                        .log
                        .append_entries(prev_log_index, prev_log_term, entries);

                    if success {
                        match_index = Index(prev_log_index.0 + entries_len as u64);

                        self.commit_index = std::cmp::max(
                            self.commit_index,
                            std::cmp::min(leader_commit, match_index),
                        );
                    }
                }

                let term = self.term;

                self.outbox.push(Envelope {
                    from: self.config.id,
                    to: leader,
                    message: Message::AppendEntriesResponse {
                        term,
                        success,
                        match_index,
                    },
                });
            }
            // A follower answered our AppendEntries. Only counts if we are still
            // the leader of that same term.
            // - Success: the follower's log now matches ours up to `match_index`.
            //   Record it (never moving backwards, because answers can arrive out
            //   of order) and see if something new is on a majority.
            // - Failure: its log didn't match at `prev_log_index`. Step back one
            //   entry and try again right away.
            Message::AppendEntriesResponse {
                term,
                success,
                match_index,
            } => {
                if self.role != Role::Leader || term != self.term {
                    return;
                }

                if success {
                    let old_match_index = *self.match_index.get(&from).unwrap();
                    let new_match_index = std::cmp::max(old_match_index, match_index);

                    self.match_index.insert(from, new_match_index);
                    self.next_index.insert(from, Index(new_match_index.0 + 1));

                    self.advancing_commit_index();
                } else {
                    let next = self.next_index.get(&from).unwrap().0 - 1;

                    self.next_index.insert(from, Index(std::cmp::max(1, next)));

                    self.send_append_entries(from);
                }
            }
        }
    }

    /// A client wants to write `data`. Only the leader can accept it.
    ///
    /// Returns the index the entry got in the log, or `None` if this node is not
    /// the leader. Getting an index does NOT mean the write succeeded yet: it is
    /// safe only once `commit_index` reaches that index. The entry is sent to the
    /// followers right away.
    pub fn propose(&mut self, data: Bytes) -> Option<Index> {
        if self.role != Role::Leader {
            return None;
        }

        let index = self.log.append(self.term, data);

        for p in self.config.peers.clone() {
            self.send_append_entries(p);
        }

        self.advancing_commit_index();

        Some(index)
    }

    /// Returns the entries that became committed since the last call, in order,
    /// and remembers that they were handed out. The driver applies them to the
    /// KV store. Each entry is returned exactly once.
    pub fn take_commited(&mut self) -> Vec<Entry> {
        let count = (self.commit_index.0 - self.last_applied.0) as usize;

        let entries = self
            .log
            .entries_from(Index(self.last_applied.0 + 1))
            .into_iter()
            .take(count)
            .collect();

        self.last_applied = self.commit_index;

        entries
    }

    /// Empties the outbox and returns everything in it. The driver sends these.
    pub fn take_messages(&mut self) -> Vec<Envelope> {
        mem::take(&mut self.outbox)
    }

    // Read-only getters, mostly for tests and for the driver.

    pub fn role(&self) -> Role {
        self.role
    }
    pub fn term(&self) -> Term {
        self.term
    }
    pub fn voted_for(&self) -> Option<NodeId> {
        self.voted_for
    }
    pub fn commit_index(&self) -> Index {
        self.commit_index
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::*;
    use crate::Message;
    use crate::{Entry, Index};

    fn default_config() -> Config {
        Config {
            id: NodeId(1),
            peers: vec![NodeId(2), NodeId(3)],
            election_timeout_min: 10,
            election_timeout_max: 20,
            seed: 7,
            heartbeat_interval: 3,
        }
    }

    fn make_candidate(node: &mut RaftNode) {
        for _ in 0..100 {
            if node.role() == Role::Candidate {
                break;
            }
            node.tick();
        }

        assert_eq!(node.role(), Role::Candidate);
        node.take_messages();
    }

    fn vote_response(term: u64, granted: bool) -> Message {
        Message::RequestVoteResponse {
            term: Term(term),
            granted,
        }
    }

    fn request_vote(term: u64, candidate: u64, last_log_index: u64, last_log_term: u64) -> Message {
        Message::RequestVote {
            term: Term(term),
            candidate: NodeId(candidate),
            last_log_index: Index(last_log_index),
            last_log_term: Term(last_log_term),
        }
    }

    fn append_response(term: u64, success: bool, match_index: u64) -> Message {
        Message::AppendEntriesResponse {
            term: Term(term),
            success,
            match_index: Index(match_index),
        }
    }

    /// A tiny network. Repeatedly collects every node's outgoing messages and
    /// delivers them, until nobody has anything left to send. Messages to or
    /// from `cut_off` are dropped, which simulates that node being unreachable.
    /// Node with id k must be at position k - 1 in `nodes`.
    fn deliver_all(nodes: &mut [RaftNode], cut_off: Option<NodeId>) {
        for _ in 0..1000 {
            let mut pending = Vec::new();

            for node in nodes.iter_mut() {
                pending.extend(node.take_messages());
            }

            pending.retain(|e| Some(e.from) != cut_off && Some(e.to) != cut_off);

            if pending.is_empty() {
                return;
            }

            for envelope in pending {
                let index = (envelope.to.0 - 1) as usize;
                nodes[index].step(envelope.from, envelope.message);
            }
        }

        panic!("the network never went quiet after 1000 rounds");
    }

    fn run_until_quiet(nodes: &mut [RaftNode]) {
        deliver_all(nodes, None);
    }

    fn run_until_quiet_without(nodes: &mut [RaftNode], cut_off: NodeId) {
        deliver_all(nodes, Some(cut_off));
    }

    fn append_entries(
        term: u64,
        prev_log_index: u64,
        prev_log_term: u64,
        entries: Vec<Entry>,
        commit: u64,
    ) -> Message {
        Message::AppendEntries {
            term: Term(term),
            leader: NodeId(2),
            prev_log_index: Index(prev_log_index),
            prev_log_term: Term(prev_log_term),
            entries,
            leader_commit: Index(commit),
        }
    }

    fn test_entry(index: u64, term: u64) -> Entry {
        Entry {
            index: Index(index),
            term: Term(term),
            data: Bytes::new(),
        }
    }

    fn three_nodes() -> Vec<RaftNode> {
        vec![
            RaftNode::new(Config {
                id: NodeId(1),
                peers: vec![NodeId(2), NodeId(3)],
                ..default_config()
            }),
            RaftNode::new(Config {
                id: NodeId(2),
                peers: vec![NodeId(1), NodeId(3)],
                ..default_config()
            }),
            RaftNode::new(Config {
                id: NodeId(3),
                peers: vec![NodeId(1), NodeId(2)],
                ..default_config()
            }),
        ]
    }

    /// Three nodes where node 1 wins term 1. Only node 1 ticks, so the others
    /// never compete. Ends with the no-op replicated and the network quiet.
    fn elect_node_1() -> Vec<RaftNode> {
        let mut nodes = three_nodes();

        for _ in 0..100 {
            if nodes[0].role() != Role::Follower {
                break;
            }
            nodes[0].tick();
        }

        run_until_quiet(&mut nodes);

        assert_eq!(nodes[0].role(), Role::Leader);
        assert_eq!(nodes[0].term(), Term(1));

        nodes
    }

    /// A single node (peers 2 and 3 exist only on paper) that became leader of
    /// term 1 with one fake vote from node 2. Its outbox is empty. Tests then feed
    /// it hand-made responses to check the leader logic in isolation.
    fn lone_leader() -> RaftNode {
        let mut node = RaftNode::new(default_config());

        make_candidate(&mut node);

        node.step(NodeId(2), vote_response(1, true));

        assert_eq!(node.role(), Role::Leader);
        assert_eq!(node.term(), Term(1));

        node.take_messages();

        node
    }

    #[test]
    fn starts_as_follower() {
        let mut node = RaftNode::new(default_config());

        assert_eq!(node.role(), Role::Follower);
        assert_eq!(node.term(), Term(0));
        assert!(node.take_messages().is_empty());
    }

    #[test]
    fn no_election_before_min() {
        let mut node = RaftNode::new(default_config());

        // The minimum timeout is a guarantee, so an exact count is right here.
        for _ in 0..9 {
            node.tick();
        }

        assert_eq!(node.role(), Role::Follower);
        assert!(node.take_messages().is_empty());
    }

    #[test]
    fn election_after_max() {
        let mut node = RaftNode::new(default_config());

        // The maximum timeout is a guarantee too.
        for _ in 0..20 {
            node.tick();
        }

        assert_eq!(node.role(), Role::Candidate);
        assert_eq!(node.term(), Term(1));
        assert_eq!(node.voted_for(), Some(NodeId(1)));

        let messages = node.take_messages();

        assert_eq!(messages.len(), 2);

        assert!(messages.contains(&Envelope {
            from: NodeId(1),
            to: NodeId(2),
            message: request_vote(1, 1, 0, 0),
        }));

        assert!(messages.contains(&Envelope {
            from: NodeId(1),
            to: NodeId(3),
            message: request_vote(1, 1, 0, 0),
        }));
    }

    #[test]
    fn same_seed_same_timing() {
        let config = default_config();

        let mut node1 = RaftNode::new(config.clone());
        let mut node2 = RaftNode::new(config);

        let mut ticks1 = 0;
        let mut ticks2 = 0;

        while node1.role() != Role::Candidate {
            node1.tick();
            ticks1 += 1;
        }

        while node2.role() != Role::Candidate {
            node2.tick();
            ticks2 += 1;
        }

        assert_eq!(ticks1, ticks2);
    }

    #[test]
    fn wins_with_majority() {
        let mut node = RaftNode::new(default_config());

        make_candidate(&mut node);

        node.step(NodeId(2), vote_response(1, true));

        assert_eq!(node.role(), Role::Leader);
    }

    #[test]
    fn needs_three_of_five() {
        let mut config = default_config();
        config.peers = vec![NodeId(2), NodeId(3), NodeId(4), NodeId(5)];

        let mut node = RaftNode::new(config);

        make_candidate(&mut node);

        node.step(NodeId(2), vote_response(1, true));

        assert_eq!(node.role(), Role::Candidate);

        node.step(NodeId(3), vote_response(1, true));

        assert_eq!(node.role(), Role::Leader);
    }

    #[test]
    fn duplicate_vote_counted_once() {
        let mut config = default_config();
        config.peers = vec![NodeId(2), NodeId(3), NodeId(4), NodeId(5)];

        let mut node = RaftNode::new(config);

        make_candidate(&mut node);

        node.step(NodeId(2), vote_response(1, true));
        node.step(NodeId(2), vote_response(1, true));

        assert_eq!(node.role(), Role::Candidate);
    }

    #[test]
    fn vote_once_per_term() {
        let mut node = RaftNode::new(default_config());

        node.step(NodeId(2), request_vote(1, 2, 0, 0));

        let first = node.take_messages();
        assert_eq!(first.len(), 1);

        assert_eq!(first[0].message, vote_response(1, true));

        node.step(NodeId(3), request_vote(1, 3, 0, 0));

        let second = node.take_messages();
        assert_eq!(second.len(), 1);

        assert_eq!(second[0].message, vote_response(1, false));

        node.step(NodeId(2), request_vote(1, 2, 0, 0));

        let third = node.take_messages();
        assert_eq!(third.len(), 1);

        assert_eq!(third[0].message, vote_response(1, true));

        assert_eq!(node.term(), Term(1));
    }

    #[test]
    fn rejects_stale_term() {
        let mut node = RaftNode::new(default_config());

        node.step(NodeId(2), request_vote(2, 2, 0, 0));
        node.take_messages();

        node.step(NodeId(3), request_vote(1, 3, 0, 0));

        let messages = node.take_messages();

        assert_eq!(messages.len(), 1);
        assert_eq!(messages[0].message, vote_response(2, false));

        assert_eq!(node.term(), Term(2));
    }

    #[test]
    fn rejects_outdated_log() {
        let mut node = RaftNode::new(default_config());

        node.log.append_entries(
            Index(0),
            Term(0),
            vec![
                Entry {
                    index: Index(1),
                    term: Term(1),
                    data: Bytes::new(),
                },
                Entry {
                    index: Index(2),
                    term: Term(1),
                    data: Bytes::new(),
                },
                Entry {
                    index: Index(3),
                    term: Term(2),
                    data: Bytes::new(),
                },
            ],
        );

        node.step(NodeId(2), request_vote(3, 2, 5, 1));

        let messages = node.take_messages();

        assert_eq!(messages.len(), 1);
        assert_eq!(messages[0].message, vote_response(3, false));

        assert_eq!(node.term(), Term(3));
        assert_eq!(node.voted_for(), None);
    }

    #[test]
    fn higher_term_steps_down() {
        let mut node = RaftNode::new(default_config());

        make_candidate(&mut node);

        assert_eq!(node.role(), Role::Candidate);

        node.step(NodeId(2), vote_response(5, false));

        assert_eq!(node.role(), Role::Follower);
        assert_eq!(node.term(), Term(5));
        assert_eq!(node.voted_for(), None);
    }

    #[test]
    fn old_response_ignored() {
        let mut node = RaftNode::new(default_config());

        make_candidate(&mut node);

        assert_eq!(node.term(), Term(1));

        // Keep ticking until the second election starts.
        for _ in 0..100 {
            if node.term() == Term(2) {
                break;
            }
            node.tick();
        }

        assert_eq!(node.role(), Role::Candidate);
        assert_eq!(node.term(), Term(2));

        node.step(NodeId(2), vote_response(1, true));

        assert_eq!(node.role(), Role::Candidate);
        assert_eq!(node.term(), Term(2));
    }

    #[test]
    fn single_node_cluster() {
        let mut config = default_config();
        config.peers.clear();

        let mut node = RaftNode::new(config);

        for _ in 0..20 {
            node.tick();
        }

        assert_eq!(node.role(), Role::Leader);
        assert_eq!(node.term(), Term(1));
        assert!(node.take_messages().is_empty());
    }

    #[test]
    fn leader_sends_heartbeats() {
        let mut nodes = three_nodes();

        while nodes[0].role() != Role::Candidate {
            nodes[0].tick();
        }

        run_until_quiet(&mut nodes);

        assert_eq!(nodes[0].role(), Role::Leader);

        for _ in 0..3 {
            nodes[0].tick();
        }

        let messages = nodes[0].take_messages();

        assert_eq!(messages.len(), 2);

        for envelope in &messages {
            assert!(matches!(
                &envelope.message,
                Message::AppendEntries {
                    term: Term(1),
                    leader: NodeId(1),
                    prev_log_index,
                    entries,
                    ..
                } if *prev_log_index == nodes[0].log.last_index()
                    && entries.is_empty()
            ));
        }

        assert!(messages.iter().any(|m| m.to == NodeId(2)));
        assert!(messages.iter().any(|m| m.to == NodeId(3)));
    }

    #[test]
    fn heartbeats_prevent_election() {
        let mut config = default_config();
        config.peers.clear();

        let mut node = RaftNode::new(config);

        for i in 0..100 {
            node.tick();

            if (i + 1) % 5 == 0 {
                node.step(NodeId(2), append_entries(1, 0, 0, vec![], 0));
            }
        }

        assert_ne!(node.role(), Role::Candidate);
        assert_eq!(node.term(), Term(1));
    }

    #[test]
    fn candidate_steps_down_same_term() {
        let mut node = RaftNode::new(default_config());

        make_candidate(&mut node);

        assert_eq!(node.role(), Role::Candidate);

        node.step(NodeId(2), append_entries(1, 0, 0, vec![], 0));

        assert_eq!(node.role(), Role::Follower);
        assert_eq!(node.term(), Term(1));
        assert_eq!(node.voted_for(), Some(NodeId(1)));
    }

    #[test]
    fn rejects_stale_leader() {
        let mut node = RaftNode::new(default_config());

        node.step(NodeId(3), request_vote(2, 3, 0, 0));

        assert_eq!(node.term(), Term(2));

        node.take_messages();

        node.step(NodeId(2), append_entries(1, 0, 0, vec![], 0));

        let messages = node.take_messages();

        assert_eq!(messages.len(), 1);

        assert_eq!(
            messages[0].message,
            Message::AppendEntriesResponse {
                term: Term(2),
                success: false,
                match_index: Index(0),
            }
        );

        assert_eq!(node.term(), Term(2));
    }

    #[test]
    fn rejects_gap() {
        let mut node = RaftNode::new(default_config());

        node.step(NodeId(2), append_entries(1, 3, 1, vec![], 0));

        let messages = node.take_messages();

        assert_eq!(messages.len(), 1);

        assert_eq!(
            messages[0].message,
            Message::AppendEntriesResponse {
                term: Term(1),
                success: false,
                match_index: Index(0),
            }
        );
    }

    #[test]
    fn appends_and_reports_match() {
        let mut node = RaftNode::new(default_config());

        let entries = vec![test_entry(1, 1), test_entry(2, 1)];

        node.step(NodeId(2), append_entries(1, 0, 0, entries, 0));

        let messages = node.take_messages();

        assert_eq!(messages.len(), 1);

        assert_eq!(
            messages[0].message,
            Message::AppendEntriesResponse {
                term: Term(1),
                success: true,
                match_index: Index(2),
            }
        );

        assert_eq!(node.log.last_index(), Index(2));
    }

    #[test]
    fn commit_capped_by_message() {
        let mut node = RaftNode::new(default_config());

        node.log.append_entries(
            Index(0),
            Term(0),
            vec![test_entry(1, 1), test_entry(2, 1), test_entry(3, 1)],
        );

        node.step(
            NodeId(2),
            append_entries(1, 0, 0, vec![test_entry(1, 1)], 3),
        );

        assert_eq!(node.commit_index, Index(1));
    }

    #[test]
    fn new_leader_writes_noop() {
        let nodes = elect_node_1();

        for node in &nodes {
            assert_eq!(node.log.last_index(), Index(1));
            assert_eq!(node.log.term_at(Index(1)), Some(Term(1)));
        }

        assert_eq!(nodes[0].commit_index(), Index(1));
    }

    #[test]
    fn followers_learn_commit() {
        let mut nodes = elect_node_1();

        // The commit happened after the no-op was sent, so no follower knows yet.
        assert_eq!(nodes[1].commit_index(), Index(0));
        assert_eq!(nodes[2].commit_index(), Index(0));

        for _ in 0..3 {
            nodes[0].tick();
        }

        run_until_quiet(&mut nodes);

        assert_eq!(nodes[1].commit_index(), Index(1));
        assert_eq!(nodes[2].commit_index(), Index(1));
    }

    #[test]
    fn propose_on_follower() {
        let mut nodes = elect_node_1();

        assert_eq!(nodes[1].propose(Bytes::from_static(b"x")), None);
        assert_eq!(nodes[1].log.last_index(), Index(1));
        assert!(nodes[1].take_messages().is_empty());
    }

    #[test]
    fn propose_commits() {
        let mut nodes = elect_node_1();

        let index = nodes[0].propose(Bytes::from_static(b"x"));

        assert_eq!(index, Some(Index(2)));

        run_until_quiet(&mut nodes);

        assert_eq!(nodes[0].commit_index(), Index(2));

        for node in &nodes {
            assert_eq!(node.log.last_index(), Index(2));
        }
    }

    #[test]
    fn take_committed_once() {
        let mut nodes = elect_node_1();

        nodes[0].propose(Bytes::from_static(b"x"));

        run_until_quiet(&mut nodes);

        let first = nodes[0].take_commited();

        assert_eq!(first.len(), 2);

        assert_eq!(first[0].index, Index(1));
        assert!(first[0].data.is_empty());

        assert_eq!(first[1].index, Index(2));
        assert_eq!(first[1].data, Bytes::from_static(b"x"));

        assert!(nodes[0].take_commited().is_empty());
    }

    #[test]
    fn minority_cannot_commit() {
        let mut nodes = elect_node_1();

        assert_eq!(nodes[0].propose(Bytes::from_static(b"x")), Some(Index(2)));

        // propose sends to both peers right away. Nobody ever receives them.
        assert_eq!(nodes[0].take_messages().len(), 2);

        // Three heartbeat rounds, all lost.
        for _ in 0..9 {
            nodes[0].tick();
            nodes[0].take_messages();
        }

        assert_eq!(nodes[0].log.last_index(), Index(2));
        assert_eq!(nodes[0].commit_index(), Index(1));

        // Only the no-op is committed, so only the no-op may be handed out.
        let committed = nodes[0].take_commited();

        assert_eq!(committed.len(), 1);
        assert_eq!(committed[0].index, Index(1));
    }

    #[test]
    fn follower_catches_up() {
        let mut nodes = elect_node_1();

        // Node 3 is cut off while three entries are proposed.
        assert_eq!(nodes[0].propose(Bytes::from_static(b"a")), Some(Index(2)));
        assert_eq!(nodes[0].propose(Bytes::from_static(b"b")), Some(Index(3)));
        assert_eq!(nodes[0].propose(Bytes::from_static(b"c")), Some(Index(4)));

        run_until_quiet_without(&mut nodes, NodeId(3));

        // Nodes 1 and 2 are a majority, so the entries commit without node 3.
        assert_eq!(nodes[0].commit_index(), Index(4));
        assert_eq!(nodes[1].log.last_index(), Index(4));
        assert_eq!(nodes[2].log.last_index(), Index(1));

        // Heal: the next heartbeat carries everything node 3 is missing.
        for _ in 0..3 {
            nodes[0].tick();
        }

        run_until_quiet(&mut nodes);

        assert_eq!(nodes[2].log.last_index(), Index(4));
        assert_eq!(nodes[2].commit_index(), Index(4));
        assert_eq!(nodes[1].commit_index(), Index(4));
    }

    #[test]
    fn stale_success_ignored() {
        let mut node = lone_leader();

        assert_eq!(node.propose(Bytes::from_static(b"a")), Some(Index(2)));
        assert_eq!(node.propose(Bytes::from_static(b"b")), Some(Index(3)));

        node.step(NodeId(2), append_response(1, true, 3));

        assert_eq!(node.match_index[&NodeId(2)], Index(3));

        // An old, delayed response must not move match_index backwards.
        node.step(NodeId(2), append_response(1, true, 1));

        assert_eq!(node.match_index[&NodeId(2)], Index(3));
        assert_eq!(node.next_index[&NodeId(2)], Index(4));
    }

    #[test]
    fn old_term_not_committed_by_count() {
        let mut node = RaftNode::new(default_config());

        // Two entries from term 1, left over from an earlier leader.
        node.log
            .append_entries(Index(0), Term(0), vec![test_entry(1, 1), test_entry(2, 1)]);
        node.term = Term(1);

        make_candidate(&mut node);

        assert_eq!(node.term(), Term(2));

        node.step(NodeId(2), vote_response(2, true));

        assert_eq!(node.role(), Role::Leader);
        assert_eq!(node.log.last_index(), Index(3));
        assert_eq!(node.log.term_at(Index(3)), Some(Term(2)));

        // Index 2 is now on a majority, but it is from term 1: no commit.
        node.step(NodeId(2), append_response(2, true, 2));

        assert_eq!(node.commit_index(), Index(0));

        // The no-op (term 2) reaches a majority: it commits, and the old entries with it.
        node.step(NodeId(2), append_response(2, true, 3));

        assert_eq!(node.commit_index(), Index(3));
    }

    #[test]
    fn failure_backs_off_and_retries() {
        let mut node = lone_leader();

        node.propose(Bytes::from_static(b"a"));
        node.propose(Bytes::from_static(b"b"));
        node.take_messages();

        // Pretend the leader guessed too high for node 2.
        node.next_index.insert(NodeId(2), Index(3));

        node.step(NodeId(2), append_response(1, false, 0));

        assert_eq!(node.next_index[&NodeId(2)], Index(2));

        // It retries right away, from the new position.
        let messages = node.take_messages();

        assert_eq!(messages.len(), 1);
        assert_eq!(messages[0].to, NodeId(2));

        match &messages[0].message {
            Message::AppendEntries {
                prev_log_index,
                prev_log_term,
                entries,
                ..
            } => {
                assert_eq!(*prev_log_index, Index(1));
                assert_eq!(*prev_log_term, Term(1));
                assert_eq!(entries.len(), 2);
                assert_eq!(entries[0].index, Index(2));
            }
            other => panic!("expected AppendEntries, got {other:?}"),
        }

        // next_index never goes below 1.
        node.next_index.insert(NodeId(2), Index(1));

        node.step(NodeId(2), append_response(1, false, 0));

        assert_eq!(node.next_index[&NodeId(2)], Index(1));
    }
}
