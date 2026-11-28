//go:build !linux

package forwardlisten

func systemTransparent(_ Config) TransparentBackend { return nil }

// TransparentSupported reports whether the system backend supports TCP and UDP redirection.
func TransparentSupported() bool { return false }
