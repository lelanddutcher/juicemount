//go:build !darwin

package serve

// networkBuffers is not known: only macOS mounts with these options.
func networkBuffers() (pool, inUse uint64) { return 0, 0 }
