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
	if data != nil {
		data = append([]byte{}, data...) // the caller may reuse its buffer
	}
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

// Entries returns a copy of entries from..to inclusive, at most max of them.
func (l *Log) Entries(from, to Index, max int) []Entry {
	if from < 1 {
		from = 1
	}
	if to > l.LastIndex() {
		to = l.LastIndex()
	}
	if from > to {
		return nil
	}
	if int(to-from)+1 > max {
		to = from + Index(max) - 1
	}
	return CloneEntries(l.entries[from-1 : to])
}

// Truncate drops every entry after index i.
func (l *Log) Truncate(i Index) {
	if i < l.LastIndex() {
		l.entries = l.entries[:i]
	}
}

// FirstIndexOfTerm returns the lowest index whose entry has term t, scanning
// back from index from; it is used to give a rejected leader a fast hint.
func (l *Log) FirstIndexOfTerm(t Term, from Index) Index {
	for from > 1 && l.entries[from-2].Term == t {
		from--
	}
	return from
}
