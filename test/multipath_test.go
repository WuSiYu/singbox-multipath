package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"net/netip"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime/pprof"
	"strconv"
	"strings"
	"testing"
	"time"

	C "github.com/sagernet/sing-box/constant"
	"github.com/sagernet/sing-box/option"
	"github.com/sagernet/sing-shadowsocks/shadowaead"
	"github.com/sagernet/sing/common"
	"github.com/sagernet/sing/common/byteformats"
	"github.com/sagernet/sing/common/json"
	"github.com/sagernet/sing/common/json/badoption"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
	"github.com/sagernet/sing/protocol/socks"
)

const (
	multipathTestLegDirect = "direct"
	multipathTestLegProxy  = "shadowsocks"
)

func multipathMemoryBytes(value string) *byteformats.MemoryBytes {
	var result byteformats.MemoryBytes
	if err := json.Unmarshal([]byte(value), &result); err != nil {
		panic(err)
	}
	return &result
}

type multipathTestLeg struct {
	tag       string
	kind      string
	tfo       bool
	proxyPort uint16
}

func TestMultipathTFOCombinations(t *testing.T) {
	testMultipathTFOCombinations(t, false)
}

func TestMultipathTrafficSavingTFOCombinations(t *testing.T) {
	testMultipathTFOCombinations(t, true)
}

func testMultipathTFOCombinations(t *testing.T, saving bool) {
	method := shadowaead.List[0]
	password := mkBase64(t, 16)
	legKinds := []string{multipathTestLegDirect, multipathTestLegProxy}

	for _, leg0Kind := range legKinds {
		for _, leg1Kind := range legKinds {
			for _, multipathTFO := range []bool{false, true} {
				for _, leg0TFO := range []bool{false, true} {
					for _, leg1TFO := range []bool{false, true} {
						leg0 := multipathTestLeg{
							tag:       "leg0",
							kind:      leg0Kind,
							tfo:       leg0TFO,
							proxyPort: otherPort,
						}
						leg1 := multipathTestLeg{
							tag:       "leg1",
							kind:      leg1Kind,
							tfo:       leg1TFO,
							proxyPort: otherClientPort,
						}
						name := fmt.Sprintf(
							"leg0_%s_tfo_%t/leg1_%s_tfo_%t/multipath_tfo_%t",
							leg0.kind,
							leg0.tfo,
							leg1.kind,
							leg1.tfo,
							multipathTFO,
						)
						t.Run(name, func(t *testing.T) {
							opts := multipathTFOTestOptions(multipathTFO, leg0, leg1, method, password)
							mp := opts.Outbounds[len(opts.Outbounds)-1].Options.(*option.MultipathOutboundOptions)
							if saving {
								// leg0 carries small flows only; bulk data use leg1.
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

// multipathTestTCP runs testTCP's exchanges through the client's socks
// inbound. If a transfer is still running after 5 seconds (it normally takes
// well under one), it logs the client's status, every goroutine's stack and
// the loopback TCP sockets while the stalled connection is still open.
//
// One stall is the kernel's, not multipath's: on loopback (MTU 64 KiB) the
// receive window of a test relay's socket can fall below the sender's
// segment size, as the window clamp follows the received buffers' len/truesize
// ratio; the sender's silly window avoidance then sends one window per 200 ms
// persist probe, and the connection crawls from then on (reported upstream
// as "tcp: do not shrink window clamp when SO_RCVBUF is locked"). Real
// paths have segments far smaller than any window. When the dump shows such
// a socket, the exchange is retried once on new connections.
func multipathTestTCP(t *testing.T, statusFile string) {
	dialer := socks.NewClient(N.SystemDialer, M.ParseSocksaddrHostPort("127.0.0.1", clientPort), socks.Version5, "", "")
	dialTCP := func() (net.Conn, error) {
		return dialer.DialContext(context.Background(), "tcp", M.ParseSocksaddrHostPort("127.0.0.1", testPort))
	}
	for attempt := 1; ; attempt++ {
		var kernelStall bool
		done, logged := make(chan struct{}), make(chan struct{})
		go func() {
			defer close(logged)
			select {
			case <-done:
			case <-time.After(5 * time.Second):
				status, err := os.ReadFile(statusFile)
				var stacks bytes.Buffer
				_ = pprof.Lookup("goroutine").WriteTo(&stacks, 2)
				sockets, _ := exec.Command("ss", "-tinmeo", "state", "established", "dst", "127.0.0.1").CombinedOutput()
				kernelStall = loopbackPersistStall(string(sockets))
				t.Logf("stalled (loopback persist stall: %t); multipath status (%v):\n%s\ngoroutines:\n%s\nsockets:\n%s", kernelStall, err, status, stacks.Bytes(), sockets)
			}
		}()
		err := testPingPongWithConn(t, testPort, dialTCP)
		if err == nil {
			err = testLargeDataWithConn(t, testPort, dialTCP)
		}
		close(done)
		<-logged
		if err == nil {
			return
		}
		if !kernelStall || attempt > 1 {
			t.Fatal(err)
		}
		t.Logf("retrying on new connections after a loopback persist stall: %v", err)
	}
}

// loopbackPersistStall reports whether ss -tinmeo output shows a socket with
// unsent data in persist mode because the peer's window is below its
// segment size.
func loopbackPersistStall(sockets string) bool {
	var entries []string
	for _, line := range strings.Split(sockets, "\n") {
		if strings.HasPrefix(line, "\t") || strings.HasPrefix(line, " ") {
			if len(entries) > 0 {
				entries[len(entries)-1] += line
			}
			continue
		}
		entries = append(entries, line)
	}
	field := func(entry, name string) int {
		match := regexp.MustCompile(`\b` + name + `:(\d+)`).FindStringSubmatch(entry)
		if match == nil {
			return 0
		}
		value, _ := strconv.Atoi(match[1])
		return value
	}
	for _, entry := range entries {
		window, segment := field(entry, "snd_wnd"), field(entry, "mss")
		if strings.Contains(entry, "timer:(persist") && field(entry, "notsent") > 0 && window > 0 && window < segment {
			return true
		}
	}
	return false
}

func TestLoopbackPersistStall(t *testing.T) {
	// Abridged from a stalled run: the relay's socket toward the client leg
	// holds 3 MiB unsent behind a 32 KiB window, below its 35 KiB segment.
	stalled := "0      3096576          127.0.0.1:10004          127.0.0.1:46362 timer:(persist,104ms,0) uid:1000\n" +
		"\t skmem:(r0,rb277991,t0,tb4194304,f3456,w3179136,o0,bl0,d0) ts sack cubic wscale:10,10 rto:201 mss:35840 cwnd:10 rwnd_limited:4675ms(99.9%) notsent:3096576 minrtt:0.005 snd_wnd:32768 rcv_wnd:239616\n"
	healthy := "0      0                127.0.0.1:10000          127.0.0.1:35020 timer:(keepalive,4min55sec,0) uid:1000\n" +
		"\t skmem:(r0,rb1119740,t0,tb4194304,f0,w0,o0,bl0,d0) ts sack cubic wscale:10,10 rto:214 mss:65483 cwnd:22 minrtt:0.008 snd_wnd:171008 rcv_wnd:356352\n"
	if !loopbackPersistStall(healthy + stalled) {
		t.Fatal("stalled socket not recognized")
	}
	if loopbackPersistStall(healthy) {
		t.Fatal("healthy socket taken for a stall")
	}
}

func TestMultipathDirectionalLegModes(t *testing.T) {
	for _, clientEnabled := range []bool{false, true} {
		for _, serverEnabled := range []bool{false, true} {
			for _, fastOpen := range []bool{false, true} {
				t.Run(fmt.Sprintf("client=%t/server=%t/tfo=%t", clientEnabled, serverEnabled, fastOpen), func(t *testing.T) {
					listener, err := net.Listen("tcp", "127.0.0.1:0")
					if err != nil {
						t.Fatal(err)
					}
					defer listener.Close()
					payload := bytes.Repeat([]byte("directional-aggregation"), 65536)
					serverDone := make(chan error, 1)
					go func() {
						conn, acceptErr := listener.Accept()
						if acceptErr != nil {
							serverDone <- acceptErr
							return
						}
						defer conn.Close()
						_ = conn.SetDeadline(time.Now().Add(15 * time.Second))
						warmup := make([]byte, 1)
						if _, acceptErr = io.ReadFull(conn, warmup); acceptErr == nil {
							_, acceptErr = conn.Write(warmup)
						}
						received := make([]byte, len(payload))
						if acceptErr == nil {
							_, acceptErr = io.ReadFull(conn, received)
						}
						if acceptErr == nil && !bytes.Equal(payload, received) {
							acceptErr = fmt.Errorf("upload payload mismatch")
						}
						if acceptErr == nil {
							_, acceptErr = conn.Write(payload)
						}
						serverDone <- acceptErr
					}()
					leg0 := multipathTestLeg{tag: "leg0", kind: multipathTestLegDirect, tfo: fastOpen}
					leg1 := multipathTestLeg{tag: "leg1", kind: multipathTestLegProxy, tfo: fastOpen, proxyPort: otherClientPort}
					options := multipathTFOTestOptions(fastOpen, leg0, leg1, shadowaead.List[0], mkBase64(t, 16))
					outbound := options.Outbounds[len(options.Outbounds)-1].Options.(*option.MultipathOutboundOptions)
					mode := func(enabled bool) string {
						if enabled {
							return "all"
						}
						return "backup"
					}
					// leg1 carries a direction only when it is not a backup
					// there; a backup in both directions does not attach.
					outbound.Legs[1].Upload, outbound.Legs[1].Download = mode(clientEnabled), mode(serverEnabled)
					attached := 0
					if clientEnabled || serverEnabled {
						attached = 1
					}
					outbound.StatusFile = filepath.Join(t.TempDir(), "multipath.json")
					startInstance(t, options)
					// Directional modes hold once both legs are healthy. Before
					// leg0's first health reply a new connection rightly starts
					// on whichever leg answered, a backup included.
					multipathWaitTCPMask(t, outbound.StatusFile, 3)
					dialer := socks.NewClient(N.SystemDialer, M.ParseSocksaddrHostPort("127.0.0.1", clientPort), socks.Version5, "", "")
					conn, err := dialer.DialContext(context.Background(), "tcp", M.ParseSocksaddr(listener.Addr().String()))
					if err != nil {
						t.Fatal(err)
					}
					defer conn.Close()
					_ = conn.SetDeadline(time.Now().Add(15 * time.Second))
					if _, err = conn.Write([]byte{1}); err != nil {
						t.Fatal(err)
					}
					if _, err = io.ReadFull(conn, make([]byte, 1)); err != nil {
						t.Fatal(err)
					}
					var document struct {
						Node struct {
							Legs []struct {
								Connections int `json:"connections"`
								Cumulative  struct {
									TX uint64 `json:"tx_bytes"`
									RX uint64 `json:"rx_bytes"`
								} `json:"cumulative"`
								WireCumulative struct {
									TX uint64 `json:"tx_bytes"`
									RX uint64 `json:"rx_bytes"`
								} `json:"wire_cumulative"`
							} `json:"legs"`
						} `json:"node"`
					}
					readStatus := func() bool {
						data, readErr := os.ReadFile(outbound.StatusFile)
						return readErr == nil && json.Unmarshal(data, &document) == nil && len(document.Node.Legs) == 2
					}
					// The warmup reply may go out before the second leg joins
					// the server's session, on the only leg it has, a backup
					// included; count traffic from once both are attached.
					type counts struct{ tx, rx [2]uint64 }
					read := func() (c counts) {
						for i, leg := range document.Node.Legs {
							c.tx[i], c.rx[i] = leg.Cumulative.TX, leg.Cumulative.RX
						}
						return
					}
					deadline := time.Now().Add(5 * time.Second)
					for !readStatus() || document.Node.Legs[1].Connections != attached || read().tx[0]+read().tx[1] == 0 || read().rx[0]+read().rx[1] == 0 {
						if time.Now().After(deadline) {
							t.Fatal("leg1 attachment does not match its modes")
						}
						time.Sleep(20 * time.Millisecond)
					}
					base := read()
					if _, err = conn.Write(payload); err != nil {
						t.Fatal(err)
					}
					received := make([]byte, len(payload))
					if _, err = io.ReadFull(conn, received); err != nil {
						t.Fatal(err)
					}
					if !bytes.Equal(payload, received) {
						t.Fatal("download payload mismatch")
					}
					if err = <-serverDone; err != nil {
						t.Fatal(err)
					}
					deadline = time.Now().Add(5 * time.Second)
					for {
						if readStatus() {
							now := read()
							tx0, tx1 := now.tx[0]-base.tx[0], now.tx[1]-base.tx[1]
							rx0, rx1 := now.rx[0]-base.rx[0], now.rx[1]-base.rx[1]
							if tx0+tx1 >= uint64(len(payload)) && rx0+rx1 >= uint64(len(payload)) {
								if (tx1 > 0) != clientEnabled || (rx1 > 0) != serverEnabled {
									t.Fatalf("leg1 traffic does not match directional switches: TX=%d RX=%d", tx1, rx1)
								}
								// Every byte on a leg's child connections counts
								// as wire traffic: the data and their headers,
								// hellos and control frames.
								for i, leg := range document.Node.Legs {
									data, wire := leg.Cumulative, leg.WireCumulative
									t.Logf("leg%d data %+v wire %+v", i, data, wire)
									if wire.TX < data.TX || wire.RX < data.RX || data.TX+data.RX > 0 && wire.TX+wire.RX <= data.TX+data.RX {
										t.Fatalf("leg%d wire traffic %+v below its data %+v", i, wire, data)
									}
								}
								break
							}
						}
						if time.Now().After(deadline) {
							t.Fatal("final directional traffic was not recorded")
						}
						time.Sleep(20 * time.Millisecond)
					}
				})
			}
		}
	}
}

func multipathTFOTestOptions(
	multipathTFO bool,
	leg0 multipathTestLeg,
	leg1 multipathTestLeg,
	proxyMethod string,
	proxyPassword string,
) option.Options {
	listenAddress := common.Ptr(badoption.Addr(netip.IPv4Unspecified()))
	aggregationTFO := leg0.kind == multipathTestLegDirect && leg0.tfo ||
		leg1.kind == multipathTestLegDirect && leg1.tfo
	sharedMultipathOptions := struct {
		frameSize        uint32
		queueFrames      uint32
		handshakeTimeout badoption.Duration
	}{
		frameSize:        16 * 1024,
		queueFrames:      64,
		handshakeTimeout: badoption.Duration(5 * time.Second),
	}

	inbounds := []option.Inbound{
		{
			Type: C.TypeMixed,
			Tag:  "mixed-in",
			Options: &option.HTTPMixedInboundOptions{
				ListenOptions: option.ListenOptions{
					Listen:     listenAddress,
					ListenPort: clientPort,
				},
			},
		},
		{
			Type: C.TypeMultipath,
			Tag:  "multipath-in",
			Options: &option.MultipathInboundOptions{
				ListenOptions: option.ListenOptions{
					Listen:      listenAddress,
					ListenPort:  serverPort,
					TCPFastOpen: aggregationTFO,
				},
				HandshakeTimeout: sharedMultipathOptions.handshakeTimeout,
			},
		},
	}
	outbounds := []option.Outbound{
		{
			Type:    C.TypeDirect,
			Tag:     "direct-out",
			Options: &option.DirectOutboundOptions{},
		},
	}
	for _, leg := range []multipathTestLeg{leg0, leg1} {
		dialerOptions := option.DialerOptions{
			AbstractDialerOptions: option.AbstractDialerOptions{
				TCPFastOpen: leg.tfo,
			},
		}
		if leg.kind == multipathTestLegDirect {
			outbounds = append(outbounds, option.Outbound{
				Type: C.TypeDirect,
				Tag:  leg.tag,
				Options: &option.DirectOutboundOptions{
					DialerOptions: dialerOptions,
				},
			})
			continue
		}
		inbounds = append(inbounds, option.Inbound{
			Type: C.TypeShadowsocks,
			Tag:  leg.tag + "-proxy-in",
			Options: &option.ShadowsocksInboundOptions{
				ListenOptions: option.ListenOptions{
					Listen:      listenAddress,
					ListenPort:  leg.proxyPort,
					TCPFastOpen: leg.tfo,
				},
				Method:   proxyMethod,
				Password: proxyPassword,
			},
		})
		outbounds = append(outbounds, option.Outbound{
			Type: C.TypeShadowsocks,
			Tag:  leg.tag,
			Options: &option.ShadowsocksOutboundOptions{
				ServerOptions: option.ServerOptions{
					Server:     "127.0.0.1",
					ServerPort: leg.proxyPort,
				},
				DialerOptions: dialerOptions,
				Method:        proxyMethod,
				Password:      proxyPassword,
			},
		})
	}
	outbounds = append(outbounds, option.Outbound{
		Type: C.TypeMultipath,
		Tag:  "mp-out",
		Options: &option.MultipathOutboundOptions{
			Legs:             []option.MultipathLegOptions{{Outbound: leg0.tag}, {Outbound: leg1.tag}},
			Server:           "127.0.0.1",
			ServerPort:       serverPort,
			TCPFastOpen:      common.Ptr(multipathTFO),
			FrameSize:        multipathMemoryBytes(fmt.Sprint(sharedMultipathOptions.frameSize)),
			SmallFlowMbps:    common.Ptr(uint32(0)),
			QueueFrames:      sharedMultipathOptions.queueFrames,
			HandshakeTimeout: sharedMultipathOptions.handshakeTimeout,
		},
	})

	return option.Options{
		Inbounds:  inbounds,
		Outbounds: outbounds,
		Route: &option.RouteOptions{
			Rules: []option.Rule{
				{
					Type: C.RuleTypeDefault,
					DefaultOptions: option.DefaultRule{
						RawDefaultRule: option.RawDefaultRule{
							Inbound: []string{"mixed-in"},
						},
						RuleAction: option.RuleAction{
							Action: C.RuleActionTypeRoute,
							RouteOptions: option.RouteActionOptions{
								Outbound: "mp-out",
							},
						},
					},
				},
			},
			Final: "direct-out",
		},
	}
}

// multipathWaitTCPMask waits until the legs usable for TCP are mask.
func multipathWaitTCPMask(t *testing.T, file string, mask int) {
	t.Helper()
	deadline := time.Now().Add(8 * time.Second)
	for {
		var doc struct {
			Node struct {
				Recovery struct {
					TCPMask int `json:"tcp_mask"`
				} `json:"recovery"`
			} `json:"node"`
		}
		p, err := os.ReadFile(file)
		if err == nil && json.Unmarshal(p, &doc) == nil && doc.Node.Recovery.TCPMask == mask {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("TCP legs never reached mask %b: %s", mask, p)
		}
		time.Sleep(20 * time.Millisecond)
	}
}
