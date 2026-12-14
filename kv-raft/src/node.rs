use std::{collections::BTreeSet, mem};

use crate::rng::Generator;

use crate::{Envelope, Message, NodeId, RaftLog, Term};

#[derive(Debug, Copy, Clone, PartialEq)]
pub enum Role {
    Follower,
    Candidate,
    Leader,
}

#[derive(Debug, Clone)]
pub struct Config {
    pub id: NodeId,
    pub peers: Vec<NodeId>,
    pub election_timeout_min: u64,
    pub election_timeout_max: u64,
    pub seed: u64,
}

pub struct RaftNode {
    config: Config,
    term: Term,
    voted_for: Option<NodeId>,
    role: Role,
    log: RaftLog,
    election_elapsed: u64,
    election_timeout: u64,
    votes: BTreeSet<NodeId>,
    rng: Generator,
    outbox: Vec<Envelope>,
}

impl RaftNode {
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
        }
    }

    pub fn tick(&mut self) {
        if self.role != Role::Leader {
            self.election_elapsed += 1;

            if self.election_elapsed == self.election_timeout {
                self.starting_an_election();
            }
        }
    }

    fn has_majority(&self) -> bool {
        let cluster_size = self.config.peers.len() + 1;
        self.votes.len() > (cluster_size / 2)
    }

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
            self.role = Role::Leader;
        }
    }

    pub fn step(&mut self, from: NodeId, message: Message) {
        if message.term() > self.term {
            self.term = message.term();
            self.role = Role::Follower;
            self.voted_for = None;
        }

        match message {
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
            Message::RequestVoteResponse { term, granted } => {
                if self.role == Role::Candidate && term == self.term && granted {
                    self.votes.insert(from);

                    if self.has_majority() {
                        self.role = Role::Leader;
                    }
                }
            }
        }
    }

    pub fn take_messages(&mut self) -> Vec<Envelope> {
        mem::take(&mut self.outbox)
    }

    pub fn role(&self) -> Role {
        self.role
    }
    pub fn term(&self) -> Term {
        self.term
    }
    pub fn voted_for(&self) -> Option<NodeId> {
        self.voted_for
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
        }
    }

    fn make_candidate(node: &mut RaftNode) {
        for _ in 0..20 {
            node.tick();
        }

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

        for _ in 0..9 {
            node.tick();
        }

        assert_eq!(node.role(), Role::Follower);
        assert!(node.take_messages().is_empty());
    }

    #[test]
    fn election_after_max() {
        let mut node = RaftNode::new(default_config());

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

        for _ in 0..20 {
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
}
