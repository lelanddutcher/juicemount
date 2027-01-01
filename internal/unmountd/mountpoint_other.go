//go:build !darwin

package unmountd

// DefaultMountpointConfig is nil off macOS: OpPrepareMountpoint refuses.
func DefaultMountpointConfig() *MountpointConfig { return nil }
