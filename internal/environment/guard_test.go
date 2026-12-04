package environment

import (
	"context"
	"errors"
	"net"
	"strings"
	"testing"
)

func TestClassify(t *testing.T) {
	cases := map[string]Class{
		"8.8.8.8": Public, "1.1.1.1": Public, "93.184.216.34": Public, "2606:4700:4700::1111": Public,
		"172.15.255.255": Public, "172.32.0.1": Public, "100.63.255.255": Public, "100.128.0.1": Public,

		"127.0.0.1": Internal, "127.255.255.254": Internal, "::1": Internal,
		"10.0.0.1": Internal, "10.255.255.255": Internal,
		"172.16.0.1": Internal, "172.31.255.255": Internal,
		"192.168.0.1": Internal, "192.168.255.255": Internal,
		"100.64.0.1": Internal, "100.127.255.255": Internal,
		"fc00::1": Internal, "fd12:3456:789a::1": Internal,
		"::ffff:127.0.0.1": Internal, "::ffff:10.1.2.3": Internal,

		"169.254.169.254": Blocked, "169.254.0.1": Blocked,
		"100.100.100.200": Blocked, "fd00:ec2::254": Blocked,
		"0.0.0.0": Blocked, "0.1.2.3": Blocked, "::": Blocked,
		"224.0.0.1": Blocked, "239.255.255.255": Blocked, "ff02::1": Blocked,
		"240.0.0.1": Blocked, "255.255.255.255": Blocked,
		"fe80::1": Blocked, "febf::1": Blocked,
		"192.0.0.192": Blocked, "192.0.2.5": Blocked, "198.51.100.7": Blocked, "203.0.113.9": Blocked,
		"198.18.0.1": Blocked, "198.19.255.255": Blocked, "2001:db8::1": Blocked, "100::1": Blocked,
		"::ffff:169.254.169.254": Blocked,

		"64:ff9b::808:808":   Public,
		"64:ff9b::a00:1":     Internal,
		"64:ff9b::a9fe:a9fe": Blocked,
		"2002:808:808::1":    Public,
		"2002:7f00:1::1":     Internal,
		"2002:a9fe:a9fe::1":  Blocked,
		"::10.0.0.1":         Internal,
		"::169.254.169.254":  Blocked,
		"::8.8.8.8":          Public,
	}
	for in, want := range cases {
		ip := net.ParseIP(in)
		if ip == nil {
			t.Fatalf("bad test address %q", in)
		}
		if got := Classify(ip); got != want {
			t.Errorf("Classify(%s) = %s, want %s", in, got, want)
		}
	}
}

func TestClassifyRejectsMalformedIPs(t *testing.T) {
	for _, ip := range []net.IP{nil, {}, {1, 2, 3}, make(net.IP, 5)} {
		if Classify(ip) != Blocked {
			t.Errorf("%v must be blocked", ip)
		}
	}
}

func TestCheckIPHonoursAllowInternal(t *testing.T) {
	strict, local := Guard{}, Guard{AllowInternal: true}

	for _, ip := range []string{"127.0.0.1", "::1", "10.0.0.5", "192.168.1.1", "172.20.0.2", "fd00::1"} {
		if err := strict.CheckIP(net.ParseIP(ip)); !errors.Is(err, ErrBlockedDestination) {
			t.Errorf("strict guard must block %s, got %v", ip, err)
		}
		if err := local.CheckIP(net.ParseIP(ip)); err != nil {
			t.Errorf("local guard must allow %s, got %v", ip, err)
		}
	}
	for _, ip := range []string{"169.254.169.254", "100.100.100.200", "fd00:ec2::254", "0.0.0.0", "224.0.0.1", "fe80::1"} {
		for name, g := range map[string]Guard{"strict": strict, "local": local} {
			if err := g.CheckIP(net.ParseIP(ip)); !errors.Is(err, ErrBlockedDestination) {
				t.Errorf("%s guard must ALWAYS block %s, got %v", name, ip, err)
			}
		}
	}
	if err := strict.CheckIP(net.ParseIP("8.8.8.8")); err != nil {
		t.Errorf("public addresses are fine: %v", err)
	}
}

type fakeResolver struct {
	answers map[string][]string
	err     error
	calls   int
}

func (f *fakeResolver) LookupIPAddr(_ context.Context, host string) ([]net.IPAddr, error) {
	f.calls++
	if f.err != nil {
		return nil, f.err
	}
	var out []net.IPAddr
	for _, a := range f.answers[host] {
		out = append(out, net.IPAddr{IP: net.ParseIP(a)})
	}
	return out, nil
}

type dialRecorder struct{ addrs []string }

func (d *dialRecorder) dial(_ context.Context, _, addr string) (net.Conn, error) {
	d.addrs = append(d.addrs, addr)
	c, _ := net.Pipe()
	return c, nil
}

func TestDialConnectsToTheCheckedAddressNotTheName(t *testing.T) {
	res := &fakeResolver{answers: map[string][]string{"api.example.com": {"93.184.216.34"}}}
	rec := &dialRecorder{}
	g := Guard{Resolver: res, Dial: rec.dial}

	conn, err := g.DialContext(context.Background(), "tcp", "api.example.com:443")
	if err != nil {
		t.Fatal(err)
	}
	conn.Close()

	if len(rec.addrs) != 1 || rec.addrs[0] != "93.184.216.34:443" {
		t.Fatalf("dialled %v: it must connect to the IP that was checked, so DNS cannot change between check and use", rec.addrs)
	}
	if res.calls != 1 {
		t.Fatalf("resolved %d times, want exactly once", res.calls)
	}
}

func TestDialRefusesNamesThatResolveToBlockedAddresses(t *testing.T) {
	res := &fakeResolver{answers: map[string][]string{
		"internal.example.com": {"10.0.0.5"},
		"metadata.example.com": {"169.254.169.254"},
		"loopback.example.com": {"127.0.0.1"},
		"rebind.example.com":   {"93.184.216.34", "10.0.0.5"},
		"rebind2.example.com":  {"10.0.0.5", "93.184.216.34"},
		"v6.example.com":       {"fd00::1"},
	}}
	for host := range res.answers {
		rec := &dialRecorder{}
		_, err := Guard{Resolver: res, Dial: rec.dial}.DialContext(context.Background(), "tcp", host+":80")
		if !errors.Is(err, ErrBlockedDestination) {
			t.Errorf("%s: err = %v, want ErrBlockedDestination", host, err)
		}
		if len(rec.addrs) != 0 {
			t.Errorf("%s: a connection was attempted to %v", host, rec.addrs)
		}
	}
}

func TestDialRefusesLiteralAddresses(t *testing.T) {
	for _, addr := range []string{"127.0.0.1:80", "[::1]:80", "10.1.1.1:80", "169.254.169.254:80", "[fe80::1]:80", "0.0.0.0:80"} {
		rec := &dialRecorder{}
		if _, err := (Guard{Dial: rec.dial}).DialContext(context.Background(), "tcp", addr); !errors.Is(err, ErrBlockedDestination) {
			t.Errorf("%s: %v", addr, err)
		}
	}
}

func TestDialAllowsInternalWhenEnabledButNeverMetadata(t *testing.T) {
	rec := &dialRecorder{}
	g := Guard{AllowInternal: true, Dial: rec.dial, Resolver: &fakeResolver{answers: map[string][]string{"svc": {"172.20.0.7"}, "meta": {"169.254.169.254"}}}}

	if conn, err := g.DialContext(context.Background(), "tcp", "svc:9001"); err != nil {
		t.Fatal(err)
	} else {
		conn.Close()
	}
	if _, err := g.DialContext(context.Background(), "tcp", "meta:80"); !errors.Is(err, ErrBlockedDestination) {
		t.Fatalf("metadata must stay blocked: %v", err)
	}
	if _, err := g.DialContext(context.Background(), "tcp", "169.254.169.254:80"); !errors.Is(err, ErrBlockedDestination) {
		t.Fatalf("metadata literal must stay blocked: %v", err)
	}
}

func TestDialErrorsDoNotRevealResolvedAddresses(t *testing.T) {
	res := &fakeResolver{answers: map[string][]string{"sneaky.example.com": {"10.9.8.7"}}}
	_, err := Guard{Resolver: res}.DialContext(context.Background(), "tcp", "sneaky.example.com:80")
	if err == nil || strings.Contains(err.Error(), "10.9.8.7") {
		t.Fatalf("the error must not echo internal addresses: %v", err)
	}
}

func TestDialResolverFailures(t *testing.T) {
	_, err := Guard{Resolver: &fakeResolver{err: errors.New("no such host")}}.DialContext(context.Background(), "tcp", "nope.example.com:80")
	if err == nil || errors.Is(err, ErrBlockedDestination) {
		t.Fatalf("a DNS failure is an error, not a policy block: %v", err)
	}
	_, err = Guard{Resolver: &fakeResolver{answers: map[string][]string{}}}.DialContext(context.Background(), "tcp", "empty.example.com:80")
	if err == nil {
		t.Fatal("zero answers must be an error")
	}
	if _, err := (Guard{}).DialContext(context.Background(), "tcp", "no-port"); err == nil {
		t.Fatal("a malformed address must be an error")
	}
}

func TestDialFallsBackToTheNextAllowedAddress(t *testing.T) {
	attempts := 0
	g := Guard{
		Resolver: &fakeResolver{answers: map[string][]string{"multi.example.com": {"93.184.216.34", "93.184.216.35"}}},
		Dial: func(_ context.Context, _, addr string) (net.Conn, error) {
			attempts++
			if attempts == 1 {
				return nil, errors.New("connection refused")
			}
			c, _ := net.Pipe()
			return c, nil
		},
	}
	conn, err := g.DialContext(context.Background(), "tcp", "multi.example.com:443")
	if err != nil {
		t.Fatal(err)
	}
	conn.Close()
	if attempts != 2 {
		t.Fatalf("attempts = %d", attempts)
	}
}
