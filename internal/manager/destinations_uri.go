package manager

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"log"
	"net/http"
	"net/url"
	"os"
	"path"
	"slices"
	"regexp"
	"strings"
	"time"
)

// How a saved destination reaches `juicefs sync`: the address goes in the
// URI, the login in environment variables that this juicefs reads. The
// command line is readable by every local user, so no login is ever in it.
//
//   - s3, b2: AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY, AWS_REGION.
//   - webdav: JM_SYNC_USER, JM_SYNC_PASSWORD (third_party/juicefs patch 0043).
//   - sftp: JM_SYNC_PASSWORD (patch 0043); a private key goes through a pipe
//     (SSH_PRIVATE_KEY_PATH, see RunSync), never through a file.
//   - jfs: the metadata URL in a variable named after the volume alias.
const (
	// envSyncPassword holds an SFTP or WebDAV password.
	envSyncPassword = "JM_SYNC_PASSWORD"
	envSyncUser     = "JM_SYNC_USER"
	// loginJuicefsMin is the first build that reads the two above (-jm29).
	loginJuicefsMin = 29

	// Two entries for RunSync itself, which removes them from the
	// environment: plain http for a remote endpoint (--no-https), and the
	// text of an SSH private key.
	envNoHTTPS    = "JM_SYNC_NO_HTTPS"
	envPrivateKey = "JM_SYNC_PRIVATE_KEY"

	// destVolumeAlias names a second JuiceFS volume in the URI. It must
	// differ from every volume name: juicefs finds the metadata URL in the
	// variable of this name, and the Manager's own volume uses its real name
	// (the default, zpool, on most installs). With the same alias the copy
	// would go into the volume it comes from.
	destVolumeAlias = "jm-backup-volume"

	// sftpDefaultFolder is used when no path is set: a folder in the login
	// folder of the user.
	sftpDefaultFolder = "juicemount-backup"
)

var bucketName = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,62}$`)

// parseEndpoint reads an s3, b2 or webdav endpoint. A bare host means https.
// Its errors never repeat the text: it may hold a password.
func parseEndpoint(raw string) (*url.URL, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil, errors.New("endpoint is required")
	}
	if !strings.Contains(raw, "://") {
		raw = "https://" + raw
	}
	u, err := url.Parse(raw)
	switch {
	case err != nil || u.Hostname() == "":
		return nil, errors.New("endpoint is not a valid URL (example: https://host.example.com)")
	case u.Scheme != "http" && u.Scheme != "https":
		return nil, errors.New("endpoint must start with https:// or http://")
	case u.User != nil:
		return nil, errors.New("endpoint must not hold a user or password; use the fields for them")
	case u.RawQuery != "" || u.Fragment != "":
		return nil, errors.New("endpoint must not hold ? or #")
	case strings.Contains(u.Hostname(), ":"):
		return nil, errors.New("endpoint must be a host name or an IPv4 address")
	}
	return u, nil
}

// escapeURIPath escapes a path for a sync URI, which juicefs parses as a
// URL: unescaped, "#" or "?" in a folder name ends the path, so another
// folder would be copied. ":" and "@" are escaped because juicefs looks for
// a session token between them.
func escapeURIPath(p string) string {
	segs := strings.Split(p, "/")
	for i, s := range segs {
		segs[i] = strings.NewReplacer(":", "%3A", "@", "%40").Replace(url.PathEscape(s))
	}
	return strings.Join(segs, "/")
}

// s3Endpoint returns the endpoint, bucket and region of an s3 or b2
// destination. region is "" when neither the config nor the host names one.
func s3Endpoint(cfg map[string]string) (u *url.URL, bucket, region string, err error) {
	if u, err = parseEndpoint(cfg["endpoint"]); err != nil {
		return nil, "", "", err
	}
	if strings.Trim(u.Path, "/") != "" {
		return nil, "", "", errors.New("endpoint must not hold a path; put the bucket name in the bucket field and a folder in the schedule's sub-path")
	}
	bucket = strings.TrimSpace(cfg["bucket"])
	if !bucketName.MatchString(bucket) {
		return nil, "", "", errors.New("bucket is not a valid bucket name")
	}
	region = strings.TrimSpace(cfg["region"])
	host := strings.ToLower(u.Hostname())
	if strings.HasSuffix(host, ".backblazeb2.com") {
		// s3.<region>.backblazeb2.com: Backblaze checks the region.
		if p := strings.Split(host, "."); len(p) == 4 && p[0] == "s3" {
			region = p[1]
		}
	}
	if host == "s3.amazonaws.com" && region != "" {
		u.Host = "s3." + region + ".amazonaws.com"
	}
	return u, bucket, region, nil
}

// s3SyncURI builds s3://<bucket>.<host>/, or s3://<ip>/<bucket>/ for an IPv4
// address and localhost: the two forms juicefs tells apart by the host. It
// talks to the server with the bucket in the path in both cases.
func s3SyncURI(cfg map[string]string) (string, []string, error) {
	u, bucket, region, err := s3Endpoint(cfg)
	if err != nil {
		return "", nil, fmt.Errorf("s3/b2: %w", err)
	}
	host := u.Hostname()
	uri := "s3://" + bucket + "." + u.Host
	if host == "localhost" || strings.Trim(host, "0123456789.") == "" {
		uri = "s3://" + u.Host + "/" + bucket
	} else if strings.Contains(bucket, ".") && !strings.HasSuffix(host, ".amazonaws.com") {
		return "", nil, errors.New("s3/b2: a bucket name with a dot works only with AWS or an IP-address endpoint; use a bucket without a dot")
	}
	env := []string{
		"AWS_ACCESS_KEY_ID=" + strings.TrimSpace(cfg["access_key"]),
		"AWS_SECRET_ACCESS_KEY=" + strings.TrimSpace(cfg["secret_key"]),
		"AWS_SESSION_TOKEN=", // never the Manager's own
	}
	if region != "" {
		env = append(env, "AWS_REGION="+region)
	}
	if u.Scheme == "http" {
		env = append(env, envNoHTTPS+"=1")
	}
	return uri, env, nil
}

func webdavSyncURI(cfg map[string]string) (string, []string, error) {
	u, err := parseEndpoint(cfg["endpoint"])
	if err != nil {
		return "", nil, fmt.Errorf("webdav: %w", err)
	}
	var env []string
	if user := cfg["user"]; user != "" {
		env = append(env, envSyncUser+"="+user, envSyncPassword+"="+cfg["password"])
	}
	if u.Scheme == "http" {
		env = append(env, envNoHTTPS+"=1")
	}
	return "webdav://" + u.Host + escapeURIPath(strings.TrimRight(u.Path, "/")), env, nil
}

// sftpFolder is the destination's folder. juicefs splits an SFTP address at
// ":" and "@" with no way to escape them, so a path with one is refused: it
// would be cut short and the files written somewhere else.
func sftpFolder(p string) (string, error) {
	if strings.ContainsAny(p, ":@") {
		return "", errors.New("an sftp path must not hold : or @")
	}
	p = path.Clean(strings.TrimPrefix(strings.TrimSpace(p), "~/"))
	if p == "." || p == "~" {
		p = sftpDefaultFolder
	}
	return p, nil
}

// sftpSyncURI builds sftp://user@host:port:folder. The host key check needs
// the pinned key as a known_hosts file.
func sftpSyncURI(cfg map[string]string) (string, []string, error) {
	user, host := strings.TrimSpace(cfg["user"]), strings.TrimSpace(cfg["host"])
	if user == "" || host == "" {
		return "", nil, errors.New("sftp: user and host required")
	}
	folder, err := sftpFolder(cfg["path"])
	if err != nil {
		return "", nil, fmt.Errorf("sftp: %w", err)
	}
	knownHosts, err := sftpKnownHostsFile(cfg)
	if err != nil {
		return "", nil, err
	}
	env := []string{"SSH_KNOWN_HOSTS=" + knownHosts, "SSH_AUTH_SOCK="}
	if pw := cfg["password"]; pw != "" {
		env = append(env, envSyncPassword+"="+pw)
	}
	if key := cfg["private_key"]; key != "" {
		// A pasted key often lacks its last newline, which PEM needs.
		env = append(env, envPrivateKey+"="+strings.TrimSpace(key)+"\n")
	}
	return "sftp://" + url.QueryEscape(user) + "@" + sftpAddr(cfg) + ":" + folder, env, nil
}

// syncEnv is a destination's environment, taken apart for one juicefs run.
type syncEnv struct {
	child      []string // for the child process
	noHTTPS    bool
	privateKey string
	needsLogin bool // JM_SYNC_PASSWORD is set: the juicefs must read it
}

func splitSyncEnv(env []string) syncEnv {
	var out syncEnv
	for _, e := range env {
		k, v, _ := strings.Cut(e, "=")
		switch k {
		case envNoHTTPS:
			out.noHTTPS = true
			continue
		case envPrivateKey:
			out.privateKey = v
			continue
		case envSyncPassword:
			out.needsLogin = out.needsLogin || v != ""
		}
		out.child = append(out.child, e)
	}
	return out
}

// privateKeyPipe returns the read end of a pipe that holds the key: juicefs
// reads its private key from a path, and /dev/fd/N is one, so the key is
// never on a disk. A key fits in the pipe's buffer (64 KiB).
func privateKeyPipe(key string) (*os.File, error) {
	if len(key) > 32<<10 {
		return nil, errors.New("sftp: the private key is larger than 32 KiB")
	}
	r, w, err := os.Pipe()
	if err != nil {
		return nil, err
	}
	_, err = w.WriteString(key)
	if cerr := w.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		r.Close()
		return nil, err
	}
	return r, nil
}

const hiddenSecret = "[hidden]"

// redactSyncSecrets removes a destination's login from text that will be
// stored, logged or shown. juicefs does not print one today; this keeps a
// library's error message from doing so.
func redactSyncSecrets(text string, env []string) string {
	hide := func(v string) {
		if len(v) < 4 {
			return
		}
		for _, form := range []string{v, url.QueryEscape(v), url.PathEscape(v), strings.ReplaceAll(url.QueryEscape(v), "+", "%20")} {
			text = strings.ReplaceAll(text, form, hiddenSecret)
		}
	}
	user := ""
	for _, e := range env {
		k, v, _ := strings.Cut(e, "=")
		switch {
		case k == envSyncUser:
			user = v
		case k == envSyncPassword:
			hide(v)
			hide(base64.StdEncoding.EncodeToString([]byte(user + ":" + v)))
		case k == envPrivateKey:
			for _, line := range strings.Split(v, "\n") {
				if len(line) > 20 && !strings.HasPrefix(line, "-----") {
					hide(line)
				}
			}
		case k == "AWS_SECRET_ACCESS_KEY", k == "MINIO_SECRET_KEY", k == "META_PASSWORD":
			hide(v)
		case strings.HasPrefix(v, "redis://"), strings.HasPrefix(v, "rediss://"):
			if u, err := url.Parse(v); err == nil && u.User != nil {
				if pw, ok := u.User.Password(); ok {
					hide(pw)
				}
			} else if err != nil {
				hide(v)
			}
		}
	}
	return text
}

// metadataBackupFolder holds the metadata dumps beside the files at a
// destination.
const metadataBackupFolder = ".juicemount-metadata"

// newestMetaDumps returns the dumps of a listing, newest first. A name dated
// more than an hour ahead is not a dump the server made; it is skipped.
func newestMetaDumps(objs []bucketObject, now time.Time) []datedDump {
	var dumps []datedDump
	for _, o := range objs {
		d := datedDump{bucketObject: o}
		var ok bool
		if d.at, ok = metaDumpTime(d.name()); ok && !d.at.After(now.Add(futureDumpSlack)) {
			dumps = append(dumps, d)
		}
	}
	slices.SortFunc(dumps, func(a, b datedDump) int { return b.at.Compare(a.at) })
	return dumps
}

// runJob is the default SyncFunc: RunSync, and for a backup of the whole
// volume to a saved destination the newest metadata dump as well. The files
// are useful without it; with it the volume itself (names, folders, versions
// in the trash) can be restored when the NAS lost Redis but kept the object
// store. A dump lists every file of the volume, so a backup of one folder
// never carries it: its destination may belong to somebody who must not see
// the names of the other folders.
func runJob(ctx context.Context, juicefsBin string, spec RunSyncSpec, source, destination string, opts SyncOptions, extraEnv []string, progress chan<- ProgressEvent) error {
	if err := RunSync(ctx, juicefsBin, spec, source, destination, opts, extraEnv, progress); err != nil {
		return err
	}
	if !opts.backup || opts.DryRun || path.Clean(strings.TrimSpace(source)) != volumeUserPrefix {
		return nil
	}
	outcome, err := copyMetadataDump(ctx, juicefsBin, spec, destination, opts, extraEnv)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return fmt.Errorf("the files were copied, but the metadata backup was not: %w", err)
	}
	select {
	case progress <- ProgressEvent{MetadataDump: outcome, UpdatedAt: time.Now().UnixMilli()}:
	case <-ctx.Done():
	}
	return nil
}

// copyMetadataDump copies the newest metadata dump that can be used from the
// volume's bucket to <destination>/.juicemount-metadata/ and returns its name,
// or why there is none to copy. It reads the dump first: a damaged one would
// be found only at the restore. Older dumps at the destination stay.
func copyMetadataDump(ctx context.Context, juicefsBin string, spec RunSyncSpec, destination string, opts SyncOptions, extraEnv []string) (string, error) {
	bucket, vol, keys := objectStoreBucketURL(), strings.TrimSpace(os.Getenv("JM_VOL_NAME")), objectStoreEnv()
	if bucket == "" || vol == "" || len(keys) == 0 {
		return "not copied: this Manager has no address or key of the object store", nil
	}
	if !strings.HasPrefix(bucket, "http://") {
		return "not copied: the object store address is not http://", nil
	}
	lctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	ak, sk := strings.TrimPrefix(keys[0], "MINIO_ACCESS_KEY="), strings.TrimPrefix(keys[1], "MINIO_SECRET_KEY=")
	client := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	list, err := listBucketObjects(lctx, client, bucket, vol+"/meta/dump-", ak, sk)
	if err != nil {
		return "", fmt.Errorf("list the metadata dumps: %w", err)
	}
	dumps := newestMetaDumps(list, time.Now())
	if len(dumps) == 0 {
		return "none yet (the first one is made within the first hours after an install)", nil
	}
	name, bad := "", ""
	for _, d := range dumps[:min(len(dumps), 1+dumpFallbacks)] {
		facts, err := checkDumpObject(ctx, client, bucket, d.bucketObject, strings.Trim(vol, "/"), ak, sk)
		if err != nil {
			return "", fmt.Errorf("read %s: %w", d.name(), err)
		}
		if facts.Problem == "" {
			name = d.name()
			break
		}
		if bad == "" {
			bad = fmt.Sprintf("the newest one, %s, cannot be used: %s", d.name(), facts.Problem)
		}
	}
	if name == "" {
		return "not copied: none of the newest metadata dumps can be used (" + bad + ")", nil
	}
	source := "minio://" + strings.TrimPrefix(bucket, "http://") + "/" + escapeURIPath(vol) + "/meta/"
	target := strings.TrimSuffix(destination, "/") + "/" + metadataBackupFolder + "/"
	drop := make(chan ProgressEvent, 64)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for range drop {
		}
	}()
	err = RunSync(ctx, juicefsBin, spec, source, target, SyncOptions{Threads: 1, BWLimit: opts.BWLimit, only: name},
		append(append([]string(nil), extraEnv...), keys...), drop)
	close(drop)
	<-done
	if err != nil {
		return "", err
	}
	log.Printf("manager: backup: metadata dump %s copied beside the files", name)
	if bad != "" {
		return name + " (" + bad + ")", nil
	}
	return name, nil
}
