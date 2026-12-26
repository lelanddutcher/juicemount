package metadata

import (
	"database/sql"
	"sync"
)

// keptRows asks for one row with a statement that stays prepared.
//
// Each WRITE of a client asks the same questions about its save, and macOS sends up to
// 8,000 WRITEs for one GB. SQLite needs several times as long to read the text of such a
// question as to answer it. The answers themselves are never kept.
//
// The statements end with the database. SQLite prepares one again when the schema changed.
type keptRows struct {
	mu sync.RWMutex
	db *sql.DB
	by map[string]*sql.Stmt
}

// on is a versionQuerier for db. A test can give the store another db: then nothing is kept.
func (k *keptRows) on(db *sql.DB) keptRowsOn { return keptRowsOn{k, db} }

type keptRowsOn struct {
	k  *keptRows
	db *sql.DB
}

// QueryRow is db.QueryRow. query must be a constant: each text is kept for good.
func (o keptRowsOn) QueryRow(query string, args ...any) *sql.Row {
	o.k.mu.RLock()
	st, db := o.k.by[query], o.k.db
	o.k.mu.RUnlock()
	if st == nil || db != o.db {
		if st = o.k.keep(o.db, query); st == nil {
			return o.db.QueryRow(query, args...)
		}
	}
	return st.QueryRow(args...)
}

// keep returns nil when the text cannot be prepared; asking the plain way says why.
func (k *keptRows) keep(db *sql.DB, query string) *sql.Stmt {
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.db == nil {
		k.db, k.by = db, make(map[string]*sql.Stmt)
	}
	if k.db != db {
		return nil
	}
	if st := k.by[query]; st != nil {
		return st
	}
	st, err := db.Prepare(query)
	if err != nil {
		return nil
	}
	k.by[query] = st
	return st
}
