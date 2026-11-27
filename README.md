# forwardlisten

Serve local TCP, UDP, HTTP and SOCKS clients through an outbound transport of your choice. The listener owns its sockets and tracks each flow from admission through shutdown.

```go
ctx, cancel := context.WithCancel(context.Background())
defer cancel()

listener, err := forwardlisten.Listen(ctx, forwardlisten.Config{
    Mode:   forwardlisten.TCPUDP,
    Target: "localhost:9000",
}, &net.Dialer{})
if err != nil {
    return err
}
defer listener.Close()
fmt.Println(listener.Addr()) // TCP and UDP share this endpoint
```

## Modes and transport

| Mode | Destination | Behavior |
| --- | --- | --- |
| TCP (default) | Configured target | One outbound connection per accepted client, with TCP half-close. |
| UDP | Configured target | One connected datagram flow per source, with replies on the listening socket. |
| TCPUDP | Configured target | Both fixed-target protocols on one port, including when requesting an ephemeral port. |
| Proxy | Client request | HTTP CONNECT, HTTP forwarding, SOCKS4/4a and SOCKS5 CONNECT. SOCKS5 UDP associations share the listening port. |
| Redirect | Original destination | Redirected TCP and UDP on Linux. UDP replies use the original destination as their source. Direct traffic is dropped. |

Import `github.com/djylb/forwardlisten`. A `Dialer` implements `DialContext(ctx, network, address)`. An empty target asks a custom backend for its default destination. Supply an explicit target when using a standard network dialer for fixed forwarding. UDP connections preserve datagram boundaries and return a UDP local address. Close must unblock pending reads and writes.

Implement the additional `PacketDialer.DialPacket` method to serve SOCKS5 UDP associations. Each returned packet connection reads replies with their source and writes datagrams with their destination. Domain names can travel unresolved to the backend. A dialer with only `DialContext` supports the stream proxy commands. The listener never chooses another outbound transport.

## Admission and ownership

An empty listening address selects an ephemeral loopback port. Set an explicit host to expose another interface. `Config.Admit` filters new sources before opening an outbound flow. `Authenticate` supplies a shared password check for HTTP and SOCKS5 and disables SOCKS4. An unset check permits unauthenticated proxy access.

`Flows` includes clients completing a handshake or awaiting a dial. `UDPIdle` defaults to one minute. `UDPFlows` defaults to 1024 fixed or redirected UDP flows. A negative flow limit allows an unlimited number. `OnDialError` observes backend failures. `OnAcceptError` receives a terminal accept error after the listener has released its sockets. `Log` receives protocol and relay diagnostics. Callbacks can run concurrently.

Use `ListenGroup` to bind several endpoints together. It releases every successful bind if a later member fails. Returned listeners correspond to the configuration order and can be retired separately. A `Ready` channel can delay admission further until the application publishes its configuration. `Reserve` integrates application port ownership. Its release function runs after socket closure, including during rollback. When the actual address differs, the listener acquires it before releasing the requested address.

`Drain` stops admission and returns a completion channel. Established UDP peers can still send and receive. The channel closes after workers finish and sockets and reservations are released. `Close` cancels pending work and waits for socket and reservation release. Dialers must honor cancellation. Use the drain channel to join the workers. The context passed to `Listen` owns the listener unless an explicit `Scope` owns it.

## Bind recovery and platform support

Bind and reservation failures wrap their cause in `*BindError`. Use `errors.Is(err, forwardlisten.ErrAddressInUse)` to recognize port conflicts across platforms. A reservation callback can return that sentinel for a temporarily held port. After a conflict, `NewRetry(nil, nil)` supplies the next deadline via `First`. Its `Run` method retries the bind on conflicts until success, a permanent error or cancellation. The default delay doubles from one second to one minute. Status reporters can call the attempt's deadline function to announce the next retry. Supply a clock and delay function for deterministic scheduling or jitter.

The built-in transparent sockets require Linux transparent-proxy privileges and matching firewall routing. `TransparentSupported` reports platform support. Applications can inject `Transparent` for another redirection backend and `Network` for their own ordinary listening sockets. TCP, UDP and proxy modes use the standard network stack by default.
