package manager

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestDestinationSyncURIs(t *testing.T) {
	hostKey := testHostKeyLine(t)
	s3 := func(endpoint, bucket string, more ...string) map[string]string {
		m := map[string]string{"endpoint": endpoint, "bucket": bucket, "access_key": "ak", "secret_key": "sk-value"}
		for i := 0; i+1 < len(more); i += 2 {
			m[more[i]] = more[i+1]
		}
		return m
	}
	sftp := func(path string) map[string]string {
		return map[string]string{"host": "nas.example", "port": "2222", "user": "back up@x", "password": "pw/%41", "path": path, "host_key": hostKey}
	}
	for _, c := range []struct {
		name, kind string
		cfg        map[string]string
		sub, want  string
		env        []string // must be present
	}{
		{"https is the default", "s3", s3("s3.example.com", "films"), "", "s3://films.s3.example.com/", []string{"AWS_ACCESS_KEY_ID=ak", "AWS_SECRET_ACCESS_KEY=sk-value"}},
		{"plain http and a port", "s3", s3("http://minio:9000", "films"), "a/b", "s3://films.minio:9000/a/b/", []string{"JM_SYNC_NO_HTTPS=1"}},
		{"an address keeps the bucket in the path", "s3", s3("http://10.0.0.5:9000", "my.films"), "x", "s3://10.0.0.5:9000/my.films/x/", nil},
		{"aws region", "s3", s3("https://s3.amazonaws.com", "films", "region", "eu-west-1"), "", "s3://films.s3.eu-west-1.amazonaws.com/", []string{"AWS_REGION=eu-west-1"}},
		{"b2 region from the host", "b2", s3("https://s3.eu-central-003.backblazeb2.com", "films"), "", "s3://films.s3.eu-central-003.backblazeb2.com/", []string{"AWS_REGION=eu-central-003"}},
		{"folder names are escaped", "s3", s3("https://s3.example.com", "films"), "Job #7 50%?/a:b@c", "s3://films.s3.example.com/Job%20%237%2050%25%3F/a%3Ab%40c/", nil},
		{"webdav", "webdav", map[string]string{"endpoint": "https://dav.example/remote.php/my files/", "user": "u", "password": "p@ss"}, "n", "webdav://dav.example/remote.php/my%20files/n/", []string{"JM_SYNC_USER=u", "JM_SYNC_PASSWORD=p@ss"}},
		{"sftp absolute", "sftp", sftp("/volume1/b/"), "n", "sftp://back+up%40x@nas.example:2222:/volume1/b/n/", []string{"JM_SYNC_PASSWORD=pw/%41"}},
		{"sftp default folder", "sftp", sftp(""), "", "sftp://back+up%40x@nas.example:2222:juicemount-backup/", nil},
		{"sftp home folder", "sftp", sftp("~/b"), "", "sftp://back+up%40x@nas.example:2222:b/", nil},
		{"a second volume never uses the first one's name", "jfs", map[string]string{"meta_url": "redis://:pw@nas2:6379/1", "volume": "zpool"}, "n", "jfs://jm-backup-volume/n/", []string{"jm-backup-volume=redis://:pw@nas2:6379/1"}},
	} {
		d := Destination{Name: "d", Kind: c.kind, Config: c.cfg}
		if err := validateConfig(c.kind, c.cfg); err != nil {
			t.Errorf("%s: not saved: %v", c.name, err)
		}
		uri, env, err := d.ToSyncURIWithSub(c.sub, true)
		if err != nil || uri != c.want {
			t.Errorf("%s: uri %q err %v, want %q", c.name, uri, err, c.want)
		}
		for _, e := range c.env {
			if !hasEnv(env, e) {
				t.Errorf("%s: env lacks %q: %v", c.name, e, env)
			}
		}
		for _, secret := range []string{"sk-value", "pw", "p@ss"} {
			if strings.Contains(uri, secret) {
				t.Errorf("%s: the URI holds a secret: %q", c.name, uri)
			}
		}
	}

	// Refused when saved, without repeating the text.
	for _, c := range []struct {
		kind string
		cfg  map[string]string
	}{
		{"s3", s3("https://user:topsecret@s3.example.com", "films")},
		{"s3", s3("https://s3.example.com/films", "films")},
		{"s3", s3("https://s3.example.com", "my.films")},
		{"s3", s3("https://s3.example.com", "films/topsecret")},
		{"webdav", map[string]string{"endpoint": "https://u:topsecret@dav.example/"}},
		{"webdav", map[string]string{"endpoint": "https://u:topsecret@dav example/"}},
		{"sftp", sftp("/a:b")},
	} {
		if err := validateConfig(c.kind, c.cfg); err == nil || strings.Contains(err.Error(), "topsecret") {
			t.Errorf("%s %v: err = %v", c.kind, c.cfg["endpoint"]+c.cfg["path"], err)
		}
	}
}

// Test Connection for s3 passes only when the server accepts the key.
func TestS3ProbeIsSigned(t *testing.T) {
	var auth, path string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		auth, path = r.Header.Get("Authorization"), r.URL.Path
		if !strings.HasPrefix(auth, "AWS4-HMAC-SHA256 Credential=ak/") {
			w.WriteHeader(http.StatusForbidden)
		}
	}))
	defer srv.Close()
	cfg := map[string]string{"endpoint": srv.URL, "bucket": "films", "access_key": "ak", "secret_key": "sk-value"}
	if err := testConnectionS3(context.Background(), cfg); err != nil || path != "/films" {
		t.Fatalf("err %v, path %q, auth %q", err, path, auth)
	}
}

func TestRedactSyncSecrets(t *testing.T) {
	env := []string{"JM_SYNC_USER=me", "JM_SYNC_PASSWORD=p@ss word", "AWS_SECRET_ACCESS_KEY=abc/def", "vol=redis://:r3dis-pw@h:1/1",
		"JM_SYNC_PRIVATE_KEY=-----BEGIN X-----\nc29tZS1rZXktbWF0ZXJpYWwtaGVyZQ\n-----END X-----\n"}
	in := "a p@ss word b p%40ss+word c p%40ss%20word d abc/def e abc%2Fdef f r3dis-pw g bWU6cEBzcyB3b3Jk h c29tZS1rZXktbWF0ZXJpYWwtaGVyZQ i"
	want := "a " + strings.Join(strings.Split("b c d e f g h i", " "), " ")
	got := strings.Join(strings.Fields(strings.ReplaceAll(redactSyncSecrets(in, env), hiddenSecret, " ")), " ")
	if got != want {
		t.Fatalf("got %q", got)
	}
}

// loggingJuicefs is a stand-in that records each command line and the names
// (never the values) of the login variables, and reads its private key.
func loggingJuicefs(t *testing.T, version string) (bin, log string) {
	t.Helper()
	dir := t.TempDir()
	bin, log = filepath.Join(dir, "juicefs"), filepath.Join(dir, "log")
	if os.Getenv("FAIL_ON") == "" {
		t.Setenv("FAIL_ON", "no command line holds this")
	}
	script := "#!/bin/sh\n[ \"$1\" = --version ] && { echo 'juicefs version " + version + "'; exit 0; }\n" +
		"echo \"$*\" >> " + log + "\n[ -z \"$SSH_PRIVATE_KEY_PATH\" ] || echo \"key: $(cat \"$SSH_PRIVATE_KEY_PATH\")\" >> " + log + "\n" +
		"[ -z \"$JM_SYNC_PRIVATE_KEY$JM_SYNC_NO_HTTPS$AWS_SESSION_TOKEN\" ] || echo LEAK >> " + log + "\n" +
		"case \"$*\" in *\"$FAIL_ON\"*) echo '2026/01/01 juicefs[7] <ERROR>: no' >&2; exit 1;; esac\n"
	if err := os.WriteFile(bin, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	return bin, log
}

func TestBackupRunsSizePassThenUpdatePass(t *testing.T) {
	bin, log := loggingJuicefs(t, "1.3.1+2025-12-02.e0032b2ae5e9-jm29")
	spec := RunSyncSpec{Mode: ModeStandalone, MetaURL: "redis://m@p:6379/1", VolName: "zpool"}
	run := func(opts SyncOptions, env ...string) []string {
		os.Remove(log)
		if err := RunSync(context.Background(), bin, spec, "/jfs/Job #7", "sftp://u@h:22:/b/", opts, env, make(chan ProgressEvent, 64)); err != nil {
			t.Fatal(err)
		}
		b, _ := os.ReadFile(log)
		return strings.Split(strings.TrimSpace(string(b)), "\n")
	}
	got := run(backupOptions(SyncOptions{Verify: true}), envPrivateKey+"=KEY TEXT\n", envNoHTTPS+"=1")
	if len(got) != 4 || got[1] != "key: KEY TEXT" || got[3] != "key: KEY TEXT" {
		t.Fatalf("log = %q", got)
	}
	if strings.Contains(got[0], "--update") || !strings.Contains(got[0], "--check-all") || !strings.Contains(got[0], "--no-https") {
		t.Errorf("first pass = %q", got[0])
	}
	if !strings.Contains(got[2], "--update") || strings.Contains(got[2], "--check-all") || !strings.HasSuffix(got[2], " jfs://zpool/Job%20%237/ sftp://u@h:22:/b/") {
		t.Errorf("second pass = %q", got[2])
	}
	// An import keeps what is newer in the volume: one pass, --update.
	if got := run(SyncOptions{}); len(got) != 1 || !strings.Contains(got[0], "--update") {
		t.Errorf("plain sync = %q", got)
	}

	old, _ := loggingJuicefs(t, "1.3.1+2025-12-02.e0032b2ae5e9-jm28")
	err := RunSync(context.Background(), old, spec, "/jfs/a", "sftp://u@h:22:/b/", SyncOptions{}, []string{envSyncPassword + "=pw-value"}, make(chan ProgressEvent, 64))
	if err == nil || !strings.Contains(err.Error(), "-jm29") || strings.Contains(err.Error(), "pw-value") {
		t.Errorf("an older juicefs: err = %v", err)
	}
}

// The Manager's own session token must not reach an S3 server together with
// the login of the destination: the server would refuse it.
func TestS3BackupDoesNotUseTheManagersToken(t *testing.T) {
	t.Setenv("AWS_SESSION_TOKEN", "the Manager's own")
	bin, log := loggingJuicefs(t, "1.3.1+2025-12-02.e0032b2ae5e9-jm29")
	uri, env, err := Destination{Name: "d", Kind: "s3", Config: map[string]string{
		"endpoint": "https://s3.example.com", "bucket": "films", "access_key": "ak", "secret_key": "sk-value"}}.ToSyncURIWithSub("", true)
	if err != nil {
		t.Fatal(err)
	}
	spec := RunSyncSpec{Mode: ModeStandalone, MetaURL: "redis://m@p:6379/1", VolName: "zpool"}
	if err := RunSync(context.Background(), bin, spec, "/jfs/a", uri, SyncOptions{}, env, make(chan ProgressEvent, 64)); err != nil {
		t.Fatal(err)
	}
	if b, _ := os.ReadFile(log); strings.Contains(string(b), "LEAK") {
		t.Fatalf("log = %s", b)
	}
}

// The metadata dump lists every file of the volume. It goes with a backup of
// the whole volume, and never with a dry run or a backup of one folder.
func TestMetadataDumpOnlyWithTheWholeVolume(t *testing.T) {
	// Two dumps; the content of each can be changed.
	dumpData := map[string][]byte{"dump-2026-05-01-060000.json.gz": testDump, "dump-2026-04-30-060000.json.gz": testDump}
	store := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if data, ok := dumpData[path.Base(r.URL.Path)]; ok {
			_, _ = w.Write(data)
			return
		}
		fmt.Fprint(w, `<ListBucketResult>`)
		for name, data := range dumpData {
			fmt.Fprintf(w, `<Contents><Key>zpool/meta/%s</Key><Size>%d</Size></Contents>`, name, len(data))
		}
		fmt.Fprint(w, `</ListBucketResult>`)
	}))
	defer store.Close()
	t.Setenv("JM_OBJ_BUCKET_URL", store.URL+"/zpool")
	t.Setenv("JM_VOL_NAME", "zpool")
	t.Setenv("JM_OBJ_GC_ACCESS_KEY", "gc")
	t.Setenv("JM_OBJ_GC_SECRET_KEY", "gc-secret")
	spec := RunSyncSpec{Mode: ModeStandalone, MetaURL: "redis://m@p:6379/1", VolName: "zpool"}
	run := func(source string, opts SyncOptions) (copied bool, outcome string, err error) {
		bin, log := loggingJuicefs(t, "1.3.1+2025-12-02.e0032b2ae5e9-jm29")
		progress := make(chan ProgressEvent, 64)
		err = runJob(context.Background(), bin, spec, source, "webdav://dav.example/b/", opts, nil, progress)
		close(progress)
		for ev := range progress {
			outcome += ev.MetadataDump
		}
		b, _ := os.ReadFile(log)
		if !strings.Contains(string(b), " jfs://zpool/") {
			t.Fatalf("the files were not copied: %s", b)
		}
		return strings.Contains(string(b), "/zpool/meta/ webdav://dav.example/b/.juicemount-metadata/"), outcome, err
	}
	const dump = "dump-2026-05-01-060000.json.gz"
	for _, c := range []struct {
		source string
		opts   SyncOptions
		want   bool
	}{
		{"/jfs", backupOptions(SyncOptions{}), true},
		{"/jfs/", backupOptions(SyncOptions{}), true},
		{"/jfs/data", backupOptions(SyncOptions{}), false},
		{"/jfs/data/ClientA", backupOptions(SyncOptions{}), false},
		{"/jfs", backupOptions(SyncOptions{DryRun: true}), false},
		{"/jfs", SyncOptions{}, false}, // a copy that is not a backup
	} {
		copied, outcome, err := run(c.source, c.opts)
		if err != nil || copied != c.want || (outcome == dump) != c.want {
			t.Errorf("%s %+v: copied %v, outcome %q, err %v; want %v", c.source, c.opts, copied, outcome, err, c.want)
		}
	}
	// A newest dump that cannot be used is no backup: the one before it goes.
	dumpData[dump] = testDump[:len(testDump)/2]
	if _, outcome, err := run("/jfs", backupOptions(SyncOptions{})); err != nil || !strings.HasPrefix(outcome, "dump-2026-04-30-060000.json.gz (the newest one, "+dump+", cannot be used: it is cut off") {
		t.Errorf("newest dump cut off: outcome %q, err %v", outcome, err)
	}
	dumpData["dump-2026-04-30-060000.json.gz"] = nil
	if copied, outcome, err := run("/jfs", backupOptions(SyncOptions{})); err != nil || copied || !strings.HasPrefix(outcome, "not copied: none of the newest metadata dumps can be used") {
		t.Errorf("no usable dump: copied %v, outcome %q, err %v", copied, outcome, err)
	}
	dumpData[dump] = testDump
	// The files arrive, the dump does not: the run is not "done".
	t.Setenv("FAIL_ON", "/zpool/meta/")
	if _, outcome, err := run("/jfs", backupOptions(SyncOptions{})); err == nil || !strings.Contains(err.Error(), "the metadata backup was not") || outcome != "" {
		t.Errorf("a failed dump copy: outcome %q, err %v", outcome, err)
	}
}

func TestNewestMetaDumps(t *testing.T) {
	now := time.Date(2026, 5, 2, 12, 0, 0, 0, time.UTC)
	got := newestMetaDumps([]bucketObject{{Key: "z/meta/dump-2026-05-01-060000.json.gz"}, {Key: "z/meta/dump-2026-05-02-060000.json.gz"},
		{Key: "z/meta/dump-2099-01-01-000000.json.gz"}, {Key: "z/meta/dump-x.json.gz"}}, now)
	if len(got) != 2 || got[0].name() != "dump-2026-05-02-060000.json.gz" || got[1].name() != "dump-2026-05-01-060000.json.gz" {
		t.Fatalf("got %v", got)
	}
}
