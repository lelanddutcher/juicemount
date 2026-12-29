package metadata

import "testing"

func TestRedisParseURL(t *testing.T) {
	tests := []struct {
		url      string
		wantAddr string
		wantDB   int
	}{
		{"redis://127.0.0.1:6379/1", "127.0.0.1:6379", 1},
		{"redis://localhost:6379/0", "localhost:6379", 0},
		{"127.0.0.1:6379/1", "127.0.0.1:6379", 1},
		{"redis://host:1234/5", "host:1234", 5},
	}
	for _, tt := range tests {
		addr, db, err := ParseRedisURL(tt.url)
		if err != nil {
			t.Errorf("ParseRedisURL(%q): %v", tt.url, err)
			continue
		}
		if addr != tt.wantAddr {
			t.Errorf("addr = %q, want %q", addr, tt.wantAddr)
		}
		if db != tt.wantDB {
			t.Errorf("db = %d, want %d", db, tt.wantDB)
		}
	}
}
