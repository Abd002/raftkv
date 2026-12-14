use crate::{Index, NodeId, Term};

#[derive(Debug, Clone, PartialEq)]
pub enum Message {
    RequestVote {
        term: Term,
        candidate: NodeId,
        last_log_index: Index,
        last_log_term: Term,
    },
    RequestVoteResponse {
        term: Term,
        granted: bool,
    },
}

impl Message {
    pub fn term(&self) -> Term {
        match self {
            Self::RequestVote { term, .. } => *term,
            Self::RequestVoteResponse { term, .. } => *term,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct Envelope {
    pub from: NodeId,
    pub to: NodeId,
    pub message: Message,
}
