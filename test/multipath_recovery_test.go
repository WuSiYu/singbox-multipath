package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	box "github.com/sagernet/sing-box"
	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/adapter/outbound"
	C "github.com/sagernet/sing-box/constant"
	"github.com/sagernet/sing-box/include"
	"github.com/sagernet/sing-box/log"
	"github.com/sagernet/sing-box/option"
	"github.com/sagernet/sing-box/protocol/direct"
	"github.com/sagernet/sing-shadowsocks/shadowaead"
	"github.com/sagernet/sing/common"
	"github.com/sagernet/sing/common/json"
	"github.com/sagernet/sing/common/json/badoption"
	M "github.com/sagernet/sing/common/metadata"
	"github.com/sagernet/sing/common/pipe"
)

// Faults stall reliable bytes without returning EOF, and drop native datagrams.
// No host routes, firewall rules or live interfaces are modified by these tests.
type recoveryFaultChild struct {
	*direct.Outbound
	down *atomic.Bool
}
type recoveryFaultConn struct {
	net.Conn
	down        *atomic.Bool
	udp         bool
	done        chan struct{}
	once        sync.Once
	read, write pipe.Deadline
}

func (c *recoveryFaultConn) Upstream() any { return c.Conn }
func (c *recoveryFaultChild) DialContext(ctx context.Context, n string, d M.Socksaddr) (net.Conn, error) {
	conn, err := c.Outbound.DialContext(ctx, n, d)
	if err != nil {
		return nil, err
	}
	return &recoveryFaultConn{Conn: conn, down: c.down, udp: strings.HasPrefix(n, "udp"), done: make(chan struct{}), read: pipe.MakeDeadline(), write: pipe.MakeDeadline()}, nil
}
func (c *recoveryFaultConn) wait(d *pipe.Deadline) error {
	for c.down.Load() {
		select {
		case <-c.done:
			return net.ErrClosed
		case <-d.Wait():
			return os.ErrDeadlineExceeded
		case <-time.After(5 * time.Millisecond):
		}
	}
	select {
	case <-c.done:
		return net.ErrClosed
	default:
		return nil
	}
}
func (c *recoveryFaultConn) Write(p []byte) (int, error) {
	if c.udp && c.down.Load() {
		return len(p), nil
	}
	if err := c.wait(&c.write); err != nil {
		return 0, err
	}
	return c.Conn.Write(p)
}
func (c *recoveryFaultConn) Read(p []byte) (int, error) {
	for {
		n, err := c.Conn.Read(p)
		if err != nil {
			return n, err
		}
		if c.udp && c.down.Load() {
			continue
		}
		if err = c.wait(&c.read); err != nil {
			return 0, err
		}
		return n, nil
	}
}
func (c *recoveryFaultConn) Close() error { c.once.Do(func() { close(c.done) }); return c.Conn.Close() }
func (c *recoveryFaultConn) SetDeadline(t time.Time) error {
	c.read.Set(t)
	c.write.Set(t)
	return c.Conn.SetDeadline(t)
}
func (c *recoveryFaultConn) SetReadDeadline(t time.Time) error {
	c.read.Set(t)
	return c.Conn.SetReadDeadline(t)
}
func (c *recoveryFaultConn) SetWriteDeadline(t time.Time) error {
	c.write.Set(t)
	return c.Conn.SetWriteDeadline(t)
}

type recoveryCountingChild struct {
	adapter.Outbound
	calls *atomic.Int32
}

func (c *recoveryCountingChild) DialContext(ctx context.Context, network string, destination M.Socksaddr) (net.Conn, error) {
	c.calls.Add(1)
	return c.Outbound.DialContext(ctx, network, destination)
}

// The server listens on UDP for the relay: failover is always on.
func TestMultipathRecoveryServerListensOnUDP(t *testing.T) {
	opts := multipathTFOTestOptions(false, multipathTestLeg{tag: "leg0", kind: multipathTestLegDirect}, multipathTestLeg{tag: "leg1", kind: multipathTestLegDirect}, shadowaead.List[0], mkBase64(t, 16))
	opts.Log = &option.LogOptions{Level: "error"}
	startInstance(t, opts)
	udp, err := net.ListenPacket("udp", fmt.Sprintf("127.0.0.1:%d", serverPort))
	if err == nil {
		udp.Close()
		t.Fatal("server must listen on UDP")
	}
}

func recoveryTestInstance(t *testing.T, fast, secondaryUDP, startDown bool, useHY2 ...bool) (*box.Box, *atomic.Bool, string) {
	t.Helper()
	return recoveryTestInstanceWithDelay(t, fast, secondaryUDP, startDown, 2*time.Second, useHY2...)
}

func recoveryTestInstanceWithDelay(t *testing.T, fast, secondaryUDP, startDown bool, failbackDelay time.Duration, useHY2 ...bool) (*box.Box, *atomic.Bool, string) {
	t.Helper()
	return recoveryTestInstanceWith(t, fast, secondaryUDP, startDown, failbackDelay, nil, useHY2...)
}

func recoveryTestInstanceWith(t *testing.T, fast, secondaryUDP, startDown bool, failbackDelay time.Duration, configure func(*option.MultipathOutboundOptions), useHY2 ...bool) (*box.Box, *atomic.Bool, string) {
	t.Helper()
	down := new(atomic.Bool)
	down.Store(startDown)
	registry := include.OutboundRegistry()
	outbound.Register[option.DirectOutboundOptions](registry, "recovery-fault", func(ctx context.Context, router adapter.Router, logger log.ContextLogger, tag string, opts option.DirectOutboundOptions) (adapter.Outbound, error) {
		o, err := direct.NewOutbound(ctx, router, logger, tag, opts)
		if err != nil {
			return nil, err
		}
		return &recoveryFaultChild{o.(*direct.Outbound), down}, nil
	})
	ctx, cancel := context.WithCancel(box.Context(context.Background(), include.InboundRegistry(), registry, include.EndpointRegistry(), include.DNSTransportRegistry(), include.ServiceRegistry(), include.CertificateProviderRegistry()))
	leg0 := multipathTestLeg{tag: "leg0", kind: multipathTestLegDirect, tfo: fast}
	leg1 := multipathTestLeg{tag: "leg1", kind: multipathTestLegDirect, tfo: fast}
	opts := multipathTFOTestOptions(fast, leg0, leg1, shadowaead.List[0], mkBase64(t, 16))
	if len(useHY2) > 0 && useHY2[0] {
		_, cert, key := createSelfSignedCertificate(t, "example.org")
		opts.Inbounds = append(opts.Inbounds, option.Inbound{
			Type: C.TypeHysteria2, Tag: "recovery-hy2-in",
			Options: &option.Hysteria2InboundOptions{
				ListenOptions: option.ListenOptions{Listen: common.Ptr(badoption.Addr(netip.IPv4Unspecified())), ListenPort: otherClientPort},
				UpMbps:        100, DownMbps: 100,
				Users:                      []option.Hysteria2User{{Password: "recovery-test"}},
				InboundTLSOptionsContainer: option.InboundTLSOptionsContainer{TLS: &option.InboundTLSOptions{Enabled: true, ServerName: "example.org", CertificatePath: cert, KeyPath: key}},
			},
		})
		for j := range opts.Outbounds {
			if opts.Outbounds[j].Tag == "leg1" {
				opts.Outbounds[j].Type = C.TypeHysteria2
				opts.Outbounds[j].Options = &option.Hysteria2OutboundOptions{
					ServerOptions: option.ServerOptions{Server: "127.0.0.1", ServerPort: otherClientPort},
					UpMbps:        100, DownMbps: 100, Password: "recovery-test",
					OutboundTLSOptionsContainer: option.OutboundTLSOptionsContainer{TLS: &option.OutboundTLSOptions{Enabled: true, ServerName: "example.org", CertificatePath: cert}},
				}
			}
		}
	}
	opts.Log = &option.LogOptions{Level: "error"}
	for j := range opts.Outbounds {
		if opts.Outbounds[j].Tag == "leg0" {
			opts.Outbounds[j].Type = "recovery-fault"
		}
	}
	out := opts.Outbounds[len(opts.Outbounds)-1].Options.(*option.MultipathOutboundOptions)
	out.FailoverTimeout = badoption.Duration(time.Second)
	out.FailbackDelay = badoption.Duration(failbackDelay)
	switch {
	case len(useHY2) > 1 && useHY2[1]:
		// leg0 carries small flows only: small flows go on both legs,
		// bulk ones on leg1.
		out.Legs[0].Upload, out.Legs[0].Download = "small", "small"
		out.SmallFlowMbps = common.Ptr(uint32(1))
	case secondaryUDP:
		// Bulk downloads and the server's UDP use leg1.
		out.Legs[0].Download, out.Legs[1].Upload = "small", "small"
	default:
		// leg1 carries no flow while leg0 works: every flow is bulk.
		out.Legs[1].Upload, out.Legs[1].Download = "small", "small"
	}
	out.StatusFile = filepath.Join(t.TempDir(), "recovery.json")
	if configure != nil {
		configure(out)
		if out.PSK != "" {
			for j := range opts.Inbounds {
				if mpIn, ok := opts.Inbounds[j].Options.(*option.MultipathInboundOptions); ok {
					mpIn.PSK = out.PSK
				}
			}
		}
	}
	instance, err := box.New(box.Options{Context: ctx, Options: opts})
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	if err = instance.Start(); err != nil {
		instance.Close()
		cancel()
		t.Fatal(err)
	}
	t.Cleanup(func() { instance.Close(); cancel() })
	return instance, down, out.StatusFile
}

// recoveryWaitStatus waits until the legs usable for TCP and for UDP are
// mask; without leg0, new sessions and bulk UDP must use leg1.
func recoveryWaitStatus(t *testing.T, file string, mask int) {
	t.Helper()
	deadline := time.Now().Add(8 * time.Second)
	for {
		var doc struct {
			Node struct {
				Recovery struct {
					TCPMask   int `json:"tcp_mask"`
					UDPMask   int `json:"udp_mask"`
					CreateLeg int `json:"create_leg"`
					UDPUp     int `json:"udp_up"`
					UDPDown   int `json:"udp_down"`
				} `json:"recovery"`
			} `json:"node"`
		}
		p, err := os.ReadFile(file)
		if err == nil && json.Unmarshal(p, &doc) == nil {
			r := doc.Node.Recovery
			if r.TCPMask == mask && r.UDPMask == mask && (mask&1 != 0 || r.CreateLeg == 1 && r.UDPUp == 1 && r.UDPDown == 1) {
				return
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("recovery policy never reached mask %b: %s", mask, p)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func TestMultipathRecoveryBlackhole(t *testing.T) {
	testMultipathRecoveryBlackhole(t, false)
}

func TestMultipathRecoveryHy2Blackhole(t *testing.T) {
	testMultipathRecoveryBlackhole(t, true)
}

func TestMultipathTrafficSavingRecoveryBlackhole(t *testing.T) {
	testMultipathRecoveryBlackhole(t, false, true)
}

func TestMultipathTrafficSavingRecoveryHy2Blackhole(t *testing.T) {
	testMultipathRecoveryBlackhole(t, true, true)
}

func testMultipathRecoveryBlackhole(t *testing.T, hy2 bool, saving ...bool) {
	for _, fast := range []bool{false, true} {
		for _, secondaryUDP := range []bool{false, true} {
			t.Run(fmt.Sprintf("tfo=%t/udp_leg1=%t", fast, secondaryUDP), func(t *testing.T) {
				ln, err := net.Listen("tcp", "127.0.0.1:0")
				if err != nil {
					t.Fatal(err)
				}
				defer ln.Close()
				var accepts atomic.Int32
				var targets sync.WaitGroup
				go func() {
					for {
						c, e := ln.Accept()
						if e != nil {
							return
						}
						accepts.Add(1)
						targets.Add(1)
						go func() {
							defer targets.Done()
							defer c.Close()
							c.SetDeadline(time.Now().Add(25 * time.Second))
							io.Copy(c, c)
						}()
					}
				}()
				udp, err := net.ListenPacket("udp", "127.0.0.1:0")
				if err != nil {
					t.Fatal(err)
				}
				defer udp.Close()
				go func() {
					p := make([]byte, 65535)
					for {
						n, addr, e := udp.ReadFrom(p)
						if e != nil {
							return
						}
						udp.WriteTo(append([]byte(addr.String()+"|"), p[:n]...), addr)
					}
				}()
				instance, down, status := recoveryTestInstance(t, fast, secondaryUDP, false, hy2, len(saving) > 0 && saving[0])
				recoveryWaitStatus(t, status, 3)
				d, _ := instance.Outbound().Outbound("mp-out")
				c, err := d.DialContext(context.Background(), "tcp", M.SocksaddrFromNet(ln.Addr()))
				if err != nil {
					t.Fatal(err)
				}
				defer c.Close()
				pc, err := d.ListenPacket(context.Background(), M.SocksaddrFromNet(udp.LocalAddr()))
				if err != nil {
					t.Fatal(err)
				}
				defer pc.Close()
				exchange := func(label string) {
					t.Helper()
					c.SetDeadline(time.Now().Add(8 * time.Second))
					p := bytes.Repeat([]byte(label), 1024)
					if _, e := c.Write(p); e != nil {
						t.Fatal(e)
					}
					got := make([]byte, len(p))
					if _, e := io.ReadFull(c, got); e != nil || !bytes.Equal(p, got) {
						t.Fatalf("TCP %s %v", label, e)
					}
				}
				udpExchange := func() string {
					t.Helper()
					end := time.Now().Add(4 * time.Second)
					for {
						pc.SetDeadline(time.Now().Add(250 * time.Millisecond))
						pc.WriteTo([]byte("same-game"), udp.LocalAddr())
						p := make([]byte, 4096)
						n, _, e := pc.ReadFrom(p)
						if e == nil && strings.HasSuffix(string(p[:n]), "|same-game") {
							return strings.Split(string(p[:n]), "|")[0]
						}
						if time.Now().After(end) {
							t.Fatalf("UDP exchange failed: %v", e)
						}
					}
				}
				exchange("before")
				source := udpExchange()
				down.Store(true)
				// Write while the transport still looks connected. It must resume via
				// leg1 without application reconnect, then preserve TCP half-close.
				exchange("during-blackhole")
				recoveryWaitStatus(t, status, 2)
				if other := udpExchange(); other != source {
					t.Fatalf("UDP source changed %s -> %s", source, other)
				}
				if accepts.Load() != 1 {
					t.Fatal("target TCP connection was recreated")
				}
				fresh, e := d.DialContext(context.Background(), "tcp", M.SocksaddrFromNet(ln.Addr()))
				if e != nil {
					t.Fatal("new session during outage", e)
				}
				fresh.SetDeadline(time.Now().Add(5 * time.Second))
				fresh.Write([]byte("new"))
				p := make([]byte, 3)
				if _, e = io.ReadFull(fresh, p); e != nil {
					t.Fatal(e)
				}
				fresh.Close()
				down.Store(false)
				recoveryWaitStatus(t, status, 3)
				exchange("after-return")
				if other := udpExchange(); other != source {
					t.Fatalf("UDP source changed on return %s -> %s", source, other)
				}
				if e := c.(interface{ CloseWrite() error }).CloseWrite(); e != nil {
					t.Fatal(e)
				}
				if _, e := io.ReadAll(c); e != nil {
					t.Fatal("half close", e)
				}
				c.Close()
				pc.Close()
				ln.Close()
				targets.Wait()
			})
		}
	}
}

func TestMultipathRecoveryFirstHealthyReturn(t *testing.T) {
	for _, hy2 := range []bool{false, true} {
		for _, fast := range []bool{false, true} {
			for _, secondaryUDP := range []bool{false, true} {
				t.Run(fmt.Sprintf("hy2=%t/tfo=%t/udp_leg1=%t", hy2, fast, secondaryUDP), func(t *testing.T) {
					_, down, status := recoveryTestInstanceWithDelay(t, fast, secondaryUDP, true, 30*time.Second, hy2)
					recoveryWaitStatus(t, status, 2)
					down.Store(false)
					// The helper allows 8s for actual probing/reconnect and status
					// publication, well below the configured 30s recovery hold.
					recoveryWaitStatus(t, status, 3)
				})
			}
		}
	}
}

func TestMultipathRecoveryStartsOnLeg1(t *testing.T) {
	instance, _, status := recoveryTestInstance(t, false, false, true)
	recoveryWaitStatus(t, status, 2)
	d, _ := instance.Outbound().Outbound("mp-out")
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() {
		c, e := ln.Accept()
		if e == nil {
			defer c.Close()
			c.Write([]byte("hello"))
		}
	}()
	c, err := d.DialContext(context.Background(), "tcp", M.SocksaddrFromNet(ln.Addr()))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	c.SetDeadline(time.Now().Add(5 * time.Second))
	p := make([]byte, 5)
	if _, err = io.ReadFull(c, p); err != nil || string(p) != "hello" {
		t.Fatalf("server-first fallback %q %v", p, err)
	}
}

func TestMultipathRecoveryTFOCombinations(t *testing.T) {
	testMultipathRecoveryTFOCombinations(t, false)
}

func TestMultipathTrafficSavingRecoveryTFOCombinations(t *testing.T) {
	testMultipathRecoveryTFOCombinations(t, true)
}

func testMultipathRecoveryTFOCombinations(t *testing.T, saving bool) {
	for _, kind0 := range []string{multipathTestLegDirect, multipathTestLegProxy} {
		for _, kind1 := range []string{multipathTestLegDirect, multipathTestLegProxy} {
			for _, fast := range []bool{false, true} {
				for _, tfo0 := range []bool{false, true} {
					for _, tfo1 := range []bool{false, true} {
						t.Run(fmt.Sprintf("%s-%t/%s-%t/mp-%t", kind0, tfo0, kind1, tfo1, fast), func(t *testing.T) {
							opts := multipathTFOTestOptions(fast, multipathTestLeg{tag: "leg0", kind: kind0, tfo: tfo0, proxyPort: otherPort}, multipathTestLeg{tag: "leg1", kind: kind1, tfo: tfo1, proxyPort: otherClientPort}, shadowaead.List[0], mkBase64(t, 16))
							mp := opts.Outbounds[len(opts.Outbounds)-1].Options.(*option.MultipathOutboundOptions)
							if saving {
								mp.Legs[0].Upload, mp.Legs[0].Download = "small", "small"
								mp.SmallFlowMbps = common.Ptr(uint32(1))
							}
							mp.StatusFile = filepath.Join(t.TempDir(), "status.json")
							startInstance(t, opts)
							multipathTestTCP(t, mp.StatusFile)
						})
					}
				}
			}
		}
	}
}

func TestMultipathRecoveryReceiveOnlyUDP(t *testing.T) {
	instance, down, status := recoveryTestInstance(t, false, false, false)
	recoveryWaitStatus(t, status, 3)
	peer, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	d, _ := instance.Outbound().Outbound("mp-out")
	c, err := d.ListenPacket(context.Background(), M.SocksaddrFromNet(peer.LocalAddr()))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	peer.SetReadDeadline(time.Now().Add(5 * time.Second))
	c.WriteTo([]byte("register"), peer.LocalAddr())
	p := make([]byte, 65535)
	_, source, err := peer.ReadFrom(p)
	if err != nil {
		t.Fatal(err)
	}
	for _, failed := range []bool{true, false} {
		down.Store(failed)
		path, mask := 0, 3
		if failed {
			path, mask = 1, 2
		}
		recoveryWaitStatus(t, status, mask)
		// No more application uplink packets. The shared control channel must
		// move server-initiated datagrams, including a fragmented 8 KiB packet.
		payload := bytes.Repeat([]byte{byte(17 + path)}, 8192)
		peer.WriteTo(payload, source)
		c.SetReadDeadline(time.Now().Add(5 * time.Second))
		n, _, e := c.ReadFrom(p)
		if e != nil || !bytes.Equal(p[:n], payload) {
			t.Fatalf("one-way UDP leg%d n=%d: %v", path, n, e)
		}
	}
}

func TestMultipathRecoveryNewSessionAtFailure(t *testing.T) {
	for _, fast := range []bool{false, true} {
		t.Run(fmt.Sprint(fast), func(t *testing.T) {
			instance, down, status := recoveryTestInstance(t, fast, false, false)
			recoveryWaitStatus(t, status, 3)
			ln, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			defer ln.Close()
			go func() {
				c, e := ln.Accept()
				if e == nil {
					defer c.Close()
					c.SetDeadline(time.Now().Add(8 * time.Second))
					io.Copy(c, c)
				}
			}()
			d, _ := instance.Outbound().Outbound("mp-out")
			down.Store(true) // Before the shared timeout, not after it.
			ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
			defer cancel()
			c, err := d.DialContext(ctx, "tcp", M.SocksaddrFromNet(ln.Addr()))
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close()
			c.SetDeadline(time.Now().Add(6 * time.Second))
			if _, err = c.Write([]byte("first")); err != nil {
				t.Fatal(err)
			}
			p := make([]byte, 5)
			if _, err = io.ReadFull(c, p); err != nil || string(p) != "first" {
				t.Fatalf("first write fallback %q: %v", p, err)
			}
		})
	}
}

// small_flow_datagrams: TCP data travel both ways as datagrams over the
// recovery UDP channel, without and with small_flow_fec, and arrive
// byte-exact.
func TestMultipathSmallFlowDatagrams(t *testing.T) {
	t.Run("pure", func(t *testing.T) { testMultipathSmallFlowDatagrams(t, common.Ptr(false), "") })
	t.Run("fec", func(t *testing.T) { testMultipathSmallFlowDatagrams(t, nil, "") })
	t.Run("fec-psk", func(t *testing.T) { testMultipathSmallFlowDatagrams(t, common.Ptr(true), "v17-udp-challenge-psk") })
}

func testMultipathSmallFlowDatagrams(t *testing.T, fec *bool, psk string) {
	wantFEC := fec == nil || *fec
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() {
		for {
			c, e := ln.Accept()
			if e != nil {
				return
			}
			go func() {
				defer c.Close()
				c.SetDeadline(time.Now().Add(20 * time.Second))
				io.Copy(c, c)
			}()
		}
	}()
	instance, _, status := recoveryTestInstanceWith(t, false, false, false, 2*time.Second, func(out *option.MultipathOutboundOptions) {
		out.SmallFlowDatagrams, out.SmallFlowFEC = true, fec
		out.SmallFlowMbps = common.Ptr(uint32(24))
		out.PSK = psk
	})
	recoveryWaitStatus(t, status, 3)
	d, _ := instance.Outbound().Outbound("mp-out")
	c, err := d.DialContext(context.Background(), "tcp", M.SocksaddrFromNet(ln.Addr()))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	for i, size := range []int{300, 1000, 4096, 16384, 40000, 1000} {
		c.SetDeadline(time.Now().Add(8 * time.Second))
		p := bytes.Repeat([]byte{byte('a' + i)}, size)
		if _, e := c.Write(p); e != nil {
			t.Fatal(e)
		}
		got := make([]byte, size)
		if _, e := io.ReadFull(c, got); e != nil || !bytes.Equal(p, got) {
			t.Fatalf("exchange %d (%d bytes): %v", i, size, e)
		}
	}
	deadline := time.Now().Add(8 * time.Second)
	for {
		var doc struct {
			Node struct {
				Logical struct {
					Datagrams *struct {
						TXBytes       uint64 `json:"tx_bytes"`
						RXBytes       uint64 `json:"rx_bytes"`
						ParityBytes   uint64 `json:"parity_bytes"`
						ParityRXBytes uint64 `json:"parity_rx_bytes"`
					} `json:"datagrams"`
				} `json:"logical"`
				Legs []struct {
					Cumulative struct {
						TXBytes uint64 `json:"tx_bytes"`
						RXBytes uint64 `json:"rx_bytes"`
					} `json:"cumulative"`
				} `json:"legs"`
			} `json:"node"`
		}
		p, err := os.ReadFile(status)
		if err == nil && json.Unmarshal(p, &doc) == nil {
			// Without loss FEC sends a batch's worth of parity on the
			// second leg. The legs' data count the datagrams and their
			// parity, as the copies they stand in for would be.
			var tx, rx uint64
			for _, leg := range doc.Node.Legs {
				tx, rx = tx+leg.Cumulative.TXBytes, rx+leg.Cumulative.RXBytes
			}
			if dg := doc.Node.Logical.Datagrams; dg != nil && dg.TXBytes > 0 && dg.RXBytes > 0 && (dg.ParityBytes > 0) == wantFEC &&
				tx >= dg.TXBytes+dg.ParityBytes && rx >= dg.RXBytes+dg.ParityRXBytes {
				return
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("no datagrams both ways, parity without FEC, or legs' data without them: %s", p)
		}
		time.Sleep(50 * time.Millisecond)
	}
}
