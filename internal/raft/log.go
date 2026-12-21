package raft

// Log is the in-memory replicated log. Indexes start at 1; index 0 is a
// sentinel with term 0, so "empty log" needs no special case.
type Log struct {
	entries []Entry // entries[i] holds index i+1
}

// LastIndex returns the index of the last entry, or 0.
func (l *Log) LastIndex() Index { return Index(len(l.entries)) }

// Term returns the term at index i. Index 0 has term 0; ok is false past the end.
func (l *Log) Term(i Index) (t Term, ok bool) {
	if i == 0 {
		return 0, true
	}
	if i > l.LastIndex() {
		return 0, false
	}
	return l.entries[i-1].Term, true
}

// LastTerm returns the term of the last entry, or 0.
func (l *Log) LastTerm() Term {
	t, _ := l.Term(l.LastIndex())
	return t
}

// Append adds an entry at the next index and returns it.
func (l *Log) Append(t Term, data []byte) Entry {
	e := Entry{Term: t, Index: l.LastIndex() + 1, Data: data}
	l.entries = append(l.entries, e)
	return e
}

// UpToDate reports whether a candidate whose log ends at (lastTerm, lastIndex)
// is at least as up to date as this log (paper section 5.4.1): a later last
// term wins, and on equal terms the longer log wins.
func (l *Log) UpToDate(lastTerm Term, lastIndex Index) bool {
	mine := l.LastTerm()
	if lastTerm != mine {
		return lastTerm > mine
	}
	return lastIndex >= l.LastIndex()
}
