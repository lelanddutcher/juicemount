/*
 * JuiceMount local source (not upstream JuiceFS). Apache-2.0.
 */

package object

import (
	"io"
	"strings"
)

// jmSizedReader is an upload whose length is known.
type jmSizedReader struct {
	io.Reader
	size int64
}

// JMSized tells a WebDAV destination how long an upload is, so that it can
// stream it (patch 0043). Every other store gets the reader unchanged.
func JMSized(dst ObjectStorage, in io.Reader, size int64) io.Reader {
	if !strings.HasPrefix(dst.String(), "webdav://") {
		return in
	}
	return &jmSizedReader{in, size}
}
