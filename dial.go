package forwardlisten

import (
	"errors"
	"io"
	"reflect"
)

var errNoDialConnection = errors.New("forwardlisten: dialer returned no connection")

// normalizeDialResult takes ownership before any adapter can discard the
// resource. In particular the proxy servers cannot clean up a connection
// once an adapter has replaced it with nil while wrapping its error.
func normalizeDialResult[T io.Closer](conn T, err error) (T, error) {
	var zero T
	v := reflect.ValueOf(conn)
	if !v.IsValid() || v.Kind() == reflect.Pointer && v.IsNil() {
		if err == nil {
			err = errNoDialConnection
		}
		return zero, err
	}
	if err != nil {
		return zero, errors.Join(err, conn.Close())
	}
	return conn, nil
}
