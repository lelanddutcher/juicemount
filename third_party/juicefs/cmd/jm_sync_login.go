/*
 * JuiceMount local source (not upstream JuiceFS). Apache-2.0.
 */

package cmd

import (
	"net/url"
	"os"
)

// jmSyncLogin is the login of an sftp:// or webdav:// end of `juicefs sync`
// (patch 0043). Upstream takes it only from the URL, so the password is on
// the command line, where every local user can read it. When the URL holds no
// password, it comes from JM_SYNC_PASSWORD (and, for WebDAV without a user in
// the URL, the user from JM_SYNC_USER). A password in the URL wins.
//
// The SFTP backend unescapes the password it is given, so it gets an escaped
// one; the WebDAV backend uses it as it is.
func jmSyncLogin(name, user, pass string) (string, string) {
	if pass != "" {
		return user, pass
	}
	switch name {
	case "sftp":
		pass = url.QueryEscape(os.Getenv("JM_SYNC_PASSWORD"))
	case "webdav":
		if user == "" {
			user = os.Getenv("JM_SYNC_USER")
		}
		pass = os.Getenv("JM_SYNC_PASSWORD")
	}
	return user, pass
}
