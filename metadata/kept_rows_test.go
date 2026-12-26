package metadata

import (
	"database/sql"
	"path/filepath"
	"sync"
	"testing"
)

// The statements are kept, never an answer: a change shows at once, also one of the
// schema, and from every goroutine.
func TestKeptRowsAskTheDatabaseEachTime(t *testing.T) {
	s, err := Open(filepath.Join(t.TempDir(), "mirror.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	run := func(query string, args ...any) {
		t.Helper()
		if _, err := s.db.Exec(query, args...); err != nil {
			t.Fatal(err)
		}
	}
	run(`CREATE TABLE kept(id INTEGER PRIMARY KEY, word TEXT)`)
	run(`INSERT INTO kept VALUES(1,'a')`)
	rows := s.kept.on(s.db)
	const query = `SELECT word FROM kept WHERE id=?`
	want := func(when string, id int, word string, wantErr error) {
		t.Helper()
		var got string
		if err := rows.QueryRow(query, id).Scan(&got); err != wantErr || got != word {
			t.Errorf("%s: %q, %v; want %q, %v", when, got, err, word, wantErr)
		}
	}
	want("first", 1, "a", nil)
	want("no such row", 2, "", sql.ErrNoRows)
	run(`UPDATE kept SET word='b'`)
	want("changed", 1, "b", nil)
	run(`ALTER TABLE kept ADD COLUMN more TEXT`)
	want("another schema", 1, "b", nil)
	run(`DROP TABLE kept`)
	run(`CREATE TABLE kept(word TEXT, id INTEGER PRIMARY KEY)`)
	run(`INSERT INTO kept VALUES('c',1)`)
	want("another table of that name", 1, "c", nil)
	var wg sync.WaitGroup
	for range 32 {
		wg.Add(1)
		go func() { defer wg.Done(); want("at once", 1, "c", nil) }()
	}
	wg.Wait()
	if n := len(s.kept.by); n != 1 {
		t.Errorf("%d statements are kept for one text", n)
	}
	var got string
	if err := rows.QueryRow(`SELECT nothing FROM nowhere`).Scan(&got); err == nil {
		t.Error("a wrong text gives no error")
	}
	other, err := sql.Open("sqlite", filepath.Join(t.TempDir(), "other.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	if err := s.kept.on(other).QueryRow(query, 1).Scan(&got); err == nil {
		t.Error("a question to another database was answered by this one")
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if err := rows.QueryRow(query, 1).Scan(&got); err == nil {
		t.Error("a closed database gives an answer")
	}
}
