package main

import "testing"

func TestWithEnvPassword(t *testing.T) {
	for _, c := range []struct{ name, env, url, want string }{
		{"a user only", "se/cret", "redis://mac@10.0.0.1:6379/1", "redis://mac:se%2Fcret@10.0.0.1:6379/1"},
		{"a password in the URL wins", "other", "redis://mac:own@10.0.0.1:6379/1", "redis://mac:own@10.0.0.1:6379/1"},
		{"no user", "secret", "redis://127.0.0.1:6379/1", "redis://127.0.0.1:6379/1"},
		{"no password anywhere", "", "redis://mac@10.0.0.1:6379/1", "redis://mac@10.0.0.1:6379/1"},
		{"no URL", "secret", "", ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Setenv("META_PASSWORD", c.env)
			if got := withEnvPassword(c.url); got != c.want {
				t.Errorf("got %q, want %q", got, c.want)
			}
		})
	}
}
