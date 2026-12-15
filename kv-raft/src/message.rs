use crate::{Entry, Index, NodeId, Term};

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
    AppendEntries {
        term: Term,
        leader: NodeId,
        prev_log_index: Index,
        prev_log_term: Term,
        entries: Vec<Entry>,
        leader_commit: Index,
    },
    AppendEntriesResponse {
        term: Term,
        success: bool,
        match_index: Index,
    },
}

impl Message {
    pub fn term(&self) -> Term {
        match self {
            Self::RequestVote { term, .. } => *term,
            Self::RequestVoteResponse { term, .. } => *term,
            Self::AppendEntries { term, .. } => *term,
            Self::AppendEntriesResponse { term, .. } => *term,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct Envelope {
    pub from: NodeId,
    pub to: NodeId,
    pub message: Message,
}
