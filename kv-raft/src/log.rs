use bytes::Bytes;

use crate::{Entry, Index, Term};

#[derive(Default)]
pub struct RaftLog(Vec<Entry>);

fn get_real_index(index: Index) -> usize {
    (index.0 - 1) as usize
}

impl RaftLog {
    pub fn new() -> RaftLog {
        RaftLog(Vec::new())
    }

    pub fn last_index(&self) -> Index {
        self.0.last().map_or(Index(0), |last| last.index)
    }

    pub fn last_term(&self) -> Term {
        self.0.last().map_or(Term(0), |last| last.term)
    }

    pub fn term_at(&self, index: Index) -> Option<Term> {
        if index.0 == 0 {
            return Some(Term(0));
        }

        self.0.get(get_real_index(index)).map(|entry| entry.term)
    }

    pub fn append(&mut self, term: Term, data: Bytes) -> Index {
        let index = Index(self.last_index().0 + 1);
        self.0.push(Entry { term, index, data });
        index
    }

    pub fn matches(&self, prev_index: Index, prev_term: Term) -> bool {
        self.term_at(prev_index) == Some(prev_term)
    }

    pub fn append_entries(
        &mut self,
        prev_index: Index,
        prev_term: Term,
        entries: Vec<Entry>,
    ) -> bool {
        if !self.matches(prev_index, prev_term) {
            return false;
        }

        for e in entries {
            match self.term_at(e.index) {
                Some(term) => {
                    if term != e.term {
                        self.0.truncate(get_real_index(e.index));
                        self.0.push(e);
                    }
                }
                None => {
                    self.0.push(e);
                }
            }
        }

        true
    }

    pub fn is_up_to_date(&self, cand_last_index: Index, cand_last_term: Term) -> bool {
        if self.last_term() < cand_last_term {
            return true;
        }

        if self.last_term() == cand_last_term && self.last_index() <= cand_last_index {
            return true;
        }

        false
    }

    pub fn entries_from(&self, index: Index) -> Vec<Entry> {
        if index.0 == 0 {
            return self.0.clone();
        }
        self.0.get(get_real_index(index)..).unwrap_or(&[]).to_vec()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;

    fn entry(index: u64, term: u64) -> Entry {
        Entry {
            index: Index(index),
            term: Term(term),
            data: Bytes::from_static(b"x"),
        }
    }

    fn log_with_terms(terms: &[u64]) -> RaftLog {
        let mut log = RaftLog::new();

        for &term in terms {
            log.append(Term(term), Bytes::from_static(b"x"));
        }

        log
    }

    #[test]
    fn empty_log() {
        let log = RaftLog::new();

        assert_eq!(log.last_index(), Index(0));
        assert_eq!(log.last_term(), Term(0));
        assert_eq!(log.term_at(Index(0)), Some(Term(0)));
        assert_eq!(log.term_at(Index(1)), None);
    }

    #[test]
    fn append_assigns_indexes() {
        let mut log = RaftLog::new();

        assert_eq!(log.append(Term(1), Bytes::from_static(b"a")), Index(1));
        assert_eq!(log.append(Term(1), Bytes::from_static(b"b")), Index(2));
        assert_eq!(log.append(Term(2), Bytes::from_static(b"c")), Index(3));

        assert_eq!(log.last_index(), Index(3));
        assert_eq!(log.last_term(), Term(2));
        assert_eq!(log.term_at(Index(2)), Some(Term(1)));
    }

    #[test]
    fn matches_cases() {
        let log = log_with_terms(&[1, 1, 2]);

        assert!(log.matches(Index(0), Term(0)));
        assert!(log.matches(Index(3), Term(2)));
        assert!(!log.matches(Index(3), Term(1)));
        assert!(!log.matches(Index(4), Term(2)));
    }

    #[test]
    fn rejects_gap() {
        let mut log = log_with_terms(&[1]);

        let result = log.append_entries(Index(2), Term(1), vec![entry(3, 1)]);

        assert!(!result);
        assert_eq!(log.last_index(), Index(1));
    }

    #[test]
    fn rejects_wrong_prev_term() {
        let mut log = log_with_terms(&[1, 1]);

        let result = log.append_entries(Index(2), Term(2), vec![entry(3, 2)]);

        assert!(!result);
        assert_eq!(log.last_index(), Index(2));
        assert_eq!(log.term_at(Index(2)), Some(Term(1)));
    }

    #[test]
    fn appends_new() {
        let mut log = log_with_terms(&[1]);

        let result = log.append_entries(Index(1), Term(1), vec![entry(2, 1), entry(3, 1)]);

        assert!(result);
        assert_eq!(log.last_index(), Index(3));
        assert_eq!(log.term_at(Index(2)), Some(Term(1)));
        assert_eq!(log.term_at(Index(3)), Some(Term(1)));
    }

    #[test]
    fn duplicate_does_not_truncate() {
        let mut log = log_with_terms(&[1, 1, 1]);

        let result = log.append_entries(Index(1), Term(1), vec![entry(2, 1)]);

        assert!(result);
        assert_eq!(log.last_index(), Index(3));
    }

    #[test]
    fn conflict_truncates() {
        let mut log = log_with_terms(&[1, 1, 1]);

        let result = log.append_entries(Index(1), Term(1), vec![entry(2, 2)]);

        assert!(result);
        assert_eq!(log.last_index(), Index(2));
        assert_eq!(log.term_at(Index(2)), Some(Term(2)));
        assert_eq!(log.term_at(Index(3)), None);
    }

    #[test]
    fn heartbeat_empty_entries() {
        let mut log = log_with_terms(&[1, 1]);

        let result = log.append_entries(Index(2), Term(1), vec![]);

        assert!(result);
        assert_eq!(log.last_index(), Index(2));
        assert_eq!(log.last_term(), Term(1));
    }

    #[test]
    fn up_to_date_rules() {
        let log = log_with_terms(&[1, 1, 2]);

        assert!(log.is_up_to_date(Index(3), Term(2)));
        assert!(!log.is_up_to_date(Index(5), Term(1)));
        assert!(log.is_up_to_date(Index(1), Term(3)));
        assert!(!log.is_up_to_date(Index(2), Term(2)));
    }

    #[test]
    fn entries_from() {
        let log = log_with_terms(&[1, 1, 2]);

        let entries = log.entries_from(Index(2));

        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0].index, Index(2));
        assert_eq!(entries[0].term, Term(1));
        assert_eq!(entries[1].index, Index(3));
        assert_eq!(entries[1].term, Term(2));

        let empty = log.entries_from(Index(4));

        assert!(empty.is_empty());
    }
}
