//go:build !linux

package forwardlisten

func systemTransparent(Config) TransparentBackend { return nil }

// TransparentSupported reports whether the system backend supports TCP and UDP redirection.
func TransparentSupported() bool { return false }
