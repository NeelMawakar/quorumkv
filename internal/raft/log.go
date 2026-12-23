package raft

// Log is the in-memory replicated log. Indexes start at 1; index 0 is a
// sentinel with term 0, so "empty log" needs no special case. After a
// snapshot the entries through offset are gone, but the log still knows the
// term of the last of them, so the entry after it can be checked.
type Log struct {
	offset     Index   // entries through this index were compacted away
	offsetTerm Term    // term of the entry at offset (0 when offset is 0)
	entries    []Entry // entries[i] holds index offset+i+1
}

// Offset is the highest compacted index (0 if nothing was compacted).
func (l *Log) Offset() Index { return l.offset }

// LastIndex returns the index of the last entry, or the offset if none remain.
func (l *Log) LastIndex() Index { return l.offset + Index(len(l.entries)) }

// Term returns the term at index i. Index 0 and the offset itself are known;
// ok is false for compacted indexes and past the end.
func (l *Log) Term(i Index) (t Term, ok bool) {
	if i == l.offset {
		return l.offsetTerm, true
	}
	if i < l.offset || i > l.LastIndex() {
		return 0, false
	}
	return l.entries[i-l.offset-1].Term, true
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
// Compacted entries are not returned.
func (l *Log) Entries(from, to Index, max int) []Entry {
	if from <= l.offset {
		from = l.offset + 1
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
	src := l.entries[from-l.offset-1 : to-l.offset]
	// Also stop at MaxBatchBytes of data, but always send one entry: a batch
	// bigger than a transport's frame limit would never get through, and the
	// leader would rebuild the same batch on every heartbeat.
	size := 0
	for i, e := range src {
		size += len(e.Data) + 16*len(e.Conf)
		if i > 0 && size > MaxBatchBytes {
			src = src[:i]
			break
		}
	}
	return CloneEntries(src)
}

// MaxBatchBytes is the soft limit on entry data in one Append message.
const MaxBatchBytes = 8 << 20

// Truncate drops every entry after index i. Compacted entries are committed,
// so asking to cut below the offset is a bug in the caller.
func (l *Log) Truncate(i Index) {
	if i < l.offset {
		panic("raft: truncating below the snapshot")
	}
	if i < l.LastIndex() {
		l.entries = l.entries[:i-l.offset]
	}
}

// CompactTo drops every entry through index i, which becomes the new offset
// with term t. If the log has an entry at i with term t the later entries are
// kept; otherwise the log is empty afterwards. The remaining entries are
// copied so the dropped ones can be freed.
func (l *Log) CompactTo(i Index, t Term) {
	if i <= l.offset {
		return
	}
	var rest []Entry
	if have, ok := l.Term(i); ok && have == t {
		rest = append(rest, l.entries[i-l.offset:]...)
	}
	l.offset, l.offsetTerm, l.entries = i, t, rest
}

// FirstIndexOfTerm returns the lowest index whose entry has term t, scanning
// back from index from; it is used to give a rejected leader a fast hint.
func (l *Log) FirstIndexOfTerm(t Term, from Index) Index {
	for from-1 > l.offset && l.entries[from-l.offset-2].Term == t {
		from--
	}
	return from
}
