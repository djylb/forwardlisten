package forwardlisten_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"time"

	"github.com/djylb/forwardlisten"
)

func ExampleListen() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Serve one greeting behind the forwarder.
	upstream, err := (&net.ListenConfig{}).Listen(ctx, "tcp", "localhost:0")
	if err != nil {
		panic(err)
	}
	defer func() { _ = upstream.Close() }()
	go func() {
		c, acceptErr := upstream.Accept()
		if acceptErr == nil {
			_, _ = io.WriteString(c, "hello")
			_ = c.Close()
		}
	}()

	listener, err := forwardlisten.Listen(ctx, forwardlisten.Config{Dialer: &net.Dialer{}, Target: upstream.Addr().String()})
	if err != nil {
		panic(err)
	}
	defer func() { _ = listener.Close() }()
	client, err := (&net.Dialer{}).DialContext(ctx, "tcp", listener.Address())
	if err != nil {
		panic(err)
	}
	defer func() { _ = client.Close() }()
	greeting, err := io.ReadAll(client)
	if err != nil {
		panic(err)
	}
	fmt.Println(string(greeting))
	// Output: hello
}

func ExampleListenGroup() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	listeners, err := forwardlisten.ListenGroup(ctx, []forwardlisten.Config{
		{Dialer: &net.Dialer{}, Mode: forwardlisten.TCPUDP, Target: "localhost:9000"},
		{Dialer: &net.Dialer{}, Mode: forwardlisten.Proxy},
	})
	if err != nil {
		panic(err)
	}
	for _, listener := range listeners {
		listener.Drain()
		<-listener.Done()
		fmt.Println(listener.Flows())
	}
	// Output:
	// 0
	// 0
}

func ExampleSet() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	taken, err := (&net.ListenConfig{}).Listen(ctx, "tcp", "127.0.0.1:0")
	if err != nil {
		panic(err)
	}
	defer func() { _ = taken.Close() }()

	set, err := forwardlisten.NewSet(ctx, forwardlisten.SetConfig{})
	if err != nil {
		panic(err)
	}
	defer func() { _ = set.Close() }()
	members, err := set.Add(ctx,
		forwardlisten.Config{Dialer: &net.Dialer{}, Target: "localhost:9000"},
		forwardlisten.Config{Dialer: &net.Dialer{}, Target: "localhost:9001", Address: taken.Addr().String()},
	)
	if err != nil {
		panic(err)
	}
	for _, m := range members {
		fmt.Println(errors.Is(m.Status().Err, forwardlisten.ErrAddressInUse))
	}
	// Output:
	// false
	// true
}
