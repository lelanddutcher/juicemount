package manager

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
)

// Is a metadata dump usable? The name and the date of a file say nothing
// about its content, so the Data safety card reads the newest dump once, from
// its first byte to its last.
//
// What is proved, in one pass and in constant memory:
//   - the gzip stream is whole: its own checksum and length, at its end, match
//     (a cut, zero-filled or damaged file fails);
//   - the content is one JSON object, closed at its end, with the parts that
//     `juicefs load` needs (Setting, Counters, FSTree);
//   - Setting names this volume.
//
// The entries in it are not decoded: that would cost many times the memory
// and finds nothing that the checksum does not.

// dumpFacts is what one read of a dump found.
type dumpFacts struct {
	// Problem says in plain words why the dump cannot be used ("" = usable).
	// It completes the sentence "The newest metadata backup cannot be used: ...".
	Problem string
	// UUID is the volume's, from Setting.
	UUID string
}

const (
	dumpEmpty    = "it is empty"
	dumpNoGzip   = "it is not a backup file (it does not start like one)"
	dumpCut      = "it is cut off, the end is missing"
	dumpDamaged  = "its content is damaged (the checksum in the file does not match)"
	dumpTrailing = "there is foreign data after its end"
	dumpNotADump = "its content is not a metadata backup"
)

// maxDumpSetting bounds the copy of the Setting object (a few hundred bytes).
const maxDumpSetting = 1 << 20

// sourceReader remembers an error of the source (the network), so that it is
// not taken for a fault of the file.
type sourceReader struct {
	r   io.Reader
	n   int64
	err error
}

func (s *sourceReader) Read(p []byte) (int, error) {
	n, err := s.r.Read(p)
	s.n += int64(n)
	if err != nil && err != io.EOF {
		s.err = err
	}
	return n, err
}

// readDump reads a dump of size bytes to its end. An error means that the
// source could not be read; a fault of the dump is in dumpFacts.Problem.
func readDump(r io.Reader, size int64, volName string) (dumpFacts, error) {
	if size == 0 {
		return dumpFacts{Problem: dumpEmpty}, nil
	}
	src := &sourceReader{r: r}
	bad := func(problem string) (dumpFacts, error) {
		if src.err != nil {
			return dumpFacts{}, src.err
		}
		return dumpFacts{Problem: problem}, nil
	}
	br := bufio.NewReaderSize(src, 256<<10)
	zr, err := gzip.NewReader(br)
	if err != nil {
		if err == io.EOF || err == io.ErrUnexpectedEOF {
			return bad(dumpCut)
		}
		return bad(dumpNoGzip)
	}
	zr.Multistream(false)
	var doc dumpScanner
	buf := make([]byte, 256<<10)
	for {
		n, err := zr.Read(buf)
		if !doc.scan(buf[:n]) {
			return bad(dumpNotADump)
		}
		if err == io.EOF {
			break
		}
		if errors.Is(err, io.ErrUnexpectedEOF) {
			return bad(dumpCut)
		}
		if err != nil {
			return bad(dumpDamaged)
		}
	}
	// Nothing may follow the gzip stream.
	if rest, err := io.Copy(io.Discard, br); err != nil {
		return dumpFacts{}, err
	} else if rest > 0 {
		return bad(dumpTrailing)
	}
	if src.n != size {
		return dumpFacts{}, fmt.Errorf("got %d of %d bytes", src.n, size)
	}
	if !doc.complete() {
		return bad(dumpNotADump)
	}
	var setting struct{ Name, UUID string }
	if json.Unmarshal(doc.setting, &setting) != nil || setting.Name == "" {
		return bad(dumpNotADump)
	}
	if setting.Name != volName {
		return bad(fmt.Sprintf("it belongs to another volume (%q)", setting.Name))
	}
	return dumpFacts{UUID: setting.UUID}, nil
}

// dumpScanner follows the structure of a JSON text without decoding it:
// strings, nesting, the names of the top-level members, and a copy of the
// member Setting.
type dumpScanner struct {
	stack     []byte // open brackets
	inString  bool
	escaped   bool
	ended     bool
	name      []byte // the last string at the top level
	members   map[string]bool
	capturing bool
	setting   []byte
}

func (d *dumpScanner) complete() bool {
	return d.ended && d.members["Setting"] && d.members["Counters"] && d.members["FSTree"]
}

// scan takes the next piece of the text; false = this is no metadata dump.
func (d *dumpScanner) scan(p []byte) bool {
	from := 0 // start of the part of p that belongs to Setting
	for i := 0; i < len(p); i++ {
		if d.inString {
			if d.escaped {
				d.escaped = false
				continue
			}
			// Strings are most of a dump: jump to their end.
			end := bytes.IndexByte(p[i:], '"')
			if end < 0 {
				end = len(p) - i
			}
			if esc := bytes.IndexByte(p[i:i+end], '\\'); esc >= 0 {
				i += esc
				d.escaped = true
				continue
			}
			if len(d.stack) == 1 && len(d.name) < 64 {
				d.name = append(d.name, p[i:i+min(end, 64)]...)
			}
			i += end
			d.inString = i >= len(p)
			continue
		}
		c := p[i]
		switch c {
		case ' ', '\n', '\t', '\r':
			continue
		}
		if d.ended || (len(d.stack) == 0 && c != '{') {
			return false
		}
		switch c {
		case '"':
			d.inString = true
			if len(d.stack) == 1 {
				d.name = d.name[:0]
			}
		case '{', '[':
			if len(d.stack) == 1 {
				if d.members == nil {
					d.members = map[string]bool{}
				}
				if len(d.members) < 64 {
					d.members[string(d.name)] = true
				}
				if c == '{' && string(d.name) == "Setting" && d.setting == nil {
					d.capturing, from = true, i
				}
			}
			if len(d.stack) >= 1<<20 {
				return false
			}
			d.stack = append(d.stack, c)
		case '}', ']':
			if d.stack[len(d.stack)-1] != c-2 { // '{' is '}'-2, '[' is ']'-2
				return false
			}
			d.stack = d.stack[:len(d.stack)-1]
			if d.capturing && len(d.stack) == 1 {
				d.setting = append(d.setting, p[from:i+1]...)
				d.capturing = false
			}
			d.ended = len(d.stack) == 0
		}
	}
	if d.capturing {
		d.setting = append(d.setting, p[from:]...)
	}
	return len(d.setting) <= maxDumpSetting
}

// Limits for reading a dump from the object store: no answer or no data for
// dumpReadStall ends the attempt, and so does dumpReadMax in total.
const (
	dumpReadStall = 30 * time.Second
	dumpReadMax   = 2 * time.Hour
)

// checkDumpObject reads the object o from the bucket and judges it.
func checkDumpObject(ctx context.Context, client *http.Client, bucketURL string, o bucketObject, volName, ak, sk string) (dumpFacts, error) {
	if o.Size == 0 {
		return dumpFacts{Problem: dumpEmpty}, nil
	}
	ctx, cancel := context.WithTimeout(ctx, dumpReadMax)
	defer cancel()
	stall := time.AfterFunc(dumpReadStall, cancel)
	defer stall.Stop()
	h := http.Header{}
	if o.ETag != "" {
		h.Set("If-Match", o.ETag) // the object that was listed, not a newer one
	}
	resp, err := bucketRequest(ctx, client, http.MethodGet, bucketURL, o.Key, nil, h, ak, sk)
	if err != nil {
		return dumpFacts{}, err
	}
	defer resp.Body.Close()
	return readDump(&stallReader{r: resp.Body, t: stall}, o.Size, volName)
}

// stallReader restarts the stall timer with each piece of data.
type stallReader struct {
	r io.Reader
	t *time.Timer
}

func (s *stallReader) Read(p []byte) (int, error) {
	n, err := s.r.Read(p)
	if n > 0 {
		s.t.Reset(dumpReadStall)
	}
	return n, err
}

// bucketRequest makes one signed request for key ("" = the bucket itself) in
// the bucket at bucketURL (path style, http://minio:9000/zpool). It returns
// the answer when the object store accepted the request, else a *bucketError
// or a transport error.
func bucketRequest(ctx context.Context, client *http.Client, method, bucketURL, key string, q url.Values, h http.Header, ak, sk string) (*http.Response, error) {
	u := strings.TrimRight(bucketURL, "/")
	if key != "" {
		u += "/" + escapeURIPath(key)
	}
	if len(q) > 0 {
		u += "?" + q.Encode()
	}
	req, err := http.NewRequestWithContext(ctx, method, u, nil)
	if err != nil {
		return nil, err
	}
	for k, v := range h {
		req.Header[k] = v
	}
	req.Header.Set("X-Amz-Content-Sha256", emptyPayloadSHA256)
	if err := v4.NewSigner(func(o *v4.SignerOptions) { o.DisableURIPathEscaping = true }).SignHTTP(ctx,
		aws.Credentials{AccessKeyID: ak, SecretAccessKey: sk}, req, emptyPayloadSHA256, "s3", "us-east-1", time.Now()); err != nil {
		return nil, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode == http.StatusOK {
		return resp, nil
	}
	defer resp.Body.Close()
	return nil, readBucketError(resp)
}

// bucketError is an answer of the object store that is not 200.
type bucketError struct {
	Status int
	Code   string // the S3 error code, "" when the answer has none
}

func (e *bucketError) Error() string {
	if e.Code != "" {
		return fmt.Sprintf("the object store refused the request (%s)", e.Code)
	}
	return fmt.Sprintf("the object store answered HTTP %d", e.Status)
}

func readBucketError(resp *http.Response) error {
	e := &bucketError{Status: resp.StatusCode}
	var doc struct {
		Code string `xml:"Code"`
	}
	if body, err := io.ReadAll(io.LimitReader(resp.Body, 64<<10)); err == nil && xml.Unmarshal(body, &doc) == nil {
		e.Code = doc.Code
	}
	return e
}
