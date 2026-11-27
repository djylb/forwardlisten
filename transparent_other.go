//go:build !linux

package forwardlisten

func systemTransparent(Config) Transparent { return nil }

// TransparentSupported reports whether the system backend supports TCP and UDP redirection.
func TransparentSupported() bool { return false }
