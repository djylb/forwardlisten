# forwardlisten

Serve local TCP, UDP, HTTP and SOCKS clients through an outbound transport of your choice. The listener owns its sockets and tracks each flow from admission through shutdown.

```go
ctx, cancel := context.WithCancel(context.Background())
defer cancel()

listener, err := forwardlisten.Listen(ctx, forwardlisten.Config{
    Dialer: &net.Dialer{},
    Mode:   forwardlisten.TCPUDP,
    Target: "localhost:9000",
})
if err != nil {
    return err
}
defer listener.Close()
fmt.Println(listener.Address()) // TCP and UDP share this endpoint
```

## Modes and transport

| Mode | Destination | Behavior |
| --- | --- | --- |
| TCP (default) | Configured target | One outbound connection per accepted client, with TCP half-close. |
| UDP | Configured target | One connected datagram flow per source, with replies on the listening socket. |
| TCPUDP | Configured target | Both fixed-target protocols on one port, including when requesting an ephemeral port. |
| Proxy | Client request | HTTP CONNECT, HTTP forwarding, SOCKS4/4a and SOCKS5 CONNECT. SOCKS5 UDP associations share the listening port. |
| Transparent | Original destination | Redirected TCP and UDP on Linux. UDP replies use the original destination as their source. Direct traffic is dropped. |

Import `github.com/djylb/forwardlisten`. The required `Config.Dialer` implements `DialContext(ctx, network, address)`. An empty target asks a custom backend for its default destination. Supply an explicit target when using a standard network dialer for fixed forwarding. UDP connections preserve datagram boundaries and return a UDP local address. Close must unblock pending reads and writes.

Implement the additional `PacketDialer.DialPacket` method to serve SOCKS5 UDP associations. Each returned packet connection reads replies with their source and writes datagrams with their destination. Domain names can travel unresolved to the backend. A dialer with only `DialContext` supports the stream proxy commands. The listener never chooses another outbound transport.

## Admission and ownership

An empty listening address selects an ephemeral loopback port. Set an explicit host to expose another interface. `Config.Admit` filters new sources before opening an outbound flow. `Authenticate` receives the client `Credentials` for HTTP Basic and SOCKS5, and disables SOCKS4. An unset check permits unauthenticated proxy access.

`Flows` includes clients completing a handshake or awaiting a dial. `UDPIdle` defaults to one minute. `UDPFlows` defaults to 1024 fixed or redirected UDP flows. A negative flow limit allows an unlimited number. `OnDialError` observes backend failures. `Log` receives protocol and relay diagnostics. Callbacks can run concurrently.

Use `ListenGroup` to bind several endpoints together. It releases every successful bind if a later member fails. Returned listeners correspond to the configuration order and can be retired separately. A `Ready` channel can delay admission further until the application publishes its configuration. `Reserve` integrates application port ownership. Its release function runs after socket closure, including during rollback. When the actual address differs, the listener acquires it before releasing the requested address.

`Drain` stops admission and lets established flows finish. Established UDP peers can still send and receive. `Done` closes after workers finish and sockets and reservations are released, however the listener stopped. `Err` then reports the accept error that stopped an active listener, or nil after `Close`, `Drain` or cancellation. `Close` cancels pending work and waits for socket and reservation release. Dialers must honor cancellation. Use `Done` to join the workers. The context passed to `Listen` owns the listener unless an explicit `Scope` owns it.

## Bind recovery and platform support

Bind and reservation failures wrap their cause in `*BindError`, which records the address. Use `errors.Is(err, forwardlisten.ErrAddressInUse)` to recognize port conflicts across platforms, and schedule a later `Listen` for them. A reservation callback can return that sentinel for a temporarily held port. Invalid configuration matches `ErrInvalid`; an unavailable mode or capability matches `ErrUnsupported` and `errors.ErrUnsupported`.

The built-in transparent sockets require Linux transparent-proxy privileges and matching firewall routing. `TransparentSupported` reports platform support. Applications can inject a `TransparentBackend` for another redirection backend and `Network` for their own ordinary listening sockets. TCP, UDP and proxy modes use the standard network stack by default.
