"""urlopen for JuiceMount's local control port (docs/control-port.md).

It adds the user's token from the file the service wrote. An older service
writes no such file and needs none: the call goes out as it is.
"""
import os
import stat
import sys
import urllib.parse
import urllib.request

HEADER = "X-JM-Control-Token"


def token_file(port):
    """Where the service on this port keeps its token."""
    root = os.environ.get("JM_APP_ISOLATION_ROOT")
    if not root:
        base = (os.path.expanduser("~/Library/Application Support") if sys.platform == "darwin"
                else os.environ.get("XDG_CONFIG_HOME") or os.path.expanduser("~/.config"))
        root = os.path.join(base, "JuiceMount", "service")
    return os.path.join(root, "control-%d.token" % port)


def token(url):
    """The token for this URL, or None. Never print it.

    Only for 127.0.0.1: another user can hold the same port at ::1 or at another
    127.x address, and the name "localhost" can lead there.
    """
    parts = urllib.parse.urlsplit(url)
    try:
        if parts.scheme != "http" or parts.hostname != "127.0.0.1":
            return None
        fd = os.open(token_file(parts.port or 80), os.O_RDONLY | os.O_NOFOLLOW)
    except (ValueError, OSError):
        return None
    with os.fdopen(fd) as f:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode) or st.st_uid != os.geteuid() or st.st_mode & 0o077:
            return None
        name, _, value = f.read(256).strip().partition(": ")
    return value if name == HEADER and value else None


def urlopen(url, timeout):
    """urllib.request.urlopen with the token. url is a string or a Request."""
    req = url if isinstance(url, urllib.request.Request) else urllib.request.Request(url)
    value = token(req.full_url)
    if not value:
        return urllib.request.urlopen(req, timeout=timeout)
    # Not sent on to another address if the answer is a redirect, and not to a
    # proxy from the environment.
    req.add_unredirected_header(HEADER, value)
    return urllib.request.build_opener(urllib.request.ProxyHandler({})).open(req, timeout=timeout)
