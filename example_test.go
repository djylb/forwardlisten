package forwardlisten_test

import (
	"context"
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

	listener, err := forwardlisten.Listen(ctx, forwardlisten.Config{Target: upstream.Addr().String()}, &net.Dialer{})
	if err != nil {
		panic(err)
	}
	defer func() { _ = listener.Close() }()
	client, err := (&net.Dialer{}).DialContext(ctx, "tcp", listener.Addr())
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
		{Mode: forwardlisten.TCPUDP, Target: "localhost:9000"},
		{Mode: forwardlisten.Proxy},
	}, &net.Dialer{})
	if err != nil {
		panic(err)
	}
	for _, listener := range listeners {
		<-listener.Drain()
		fmt.Println(listener.Flows())
	}
	// Output:
	// 0
	// 0
}
