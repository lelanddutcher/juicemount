/*
 * JuiceMount local source (not upstream JuiceFS). Apache-2.0.
 */

package meta

import "context"

type jmWaits struct{}

// JMWaitsForLink marks a call that does not end when the server is gone (patch 0051).
// It waits as long as it always did.
func JMWaitsForLink(ctx Context) Context { return ctx.WithValue(jmWaits{}, true) }

func jmWaitsForLink(ctx context.Context) bool { return ctx.Value(jmWaits{}) != nil }
