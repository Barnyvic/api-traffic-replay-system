package environment

import (
	"context"
	"errors"
	"fmt"
	"net"
	"time"
)

var ErrBlockedDestination = errors.New("destination is not allowed")

type Class int

const (
	Public Class = iota
	Internal
	Blocked
)

func (c Class) String() string {
	switch c {
	case Public:
		return "public"
	case Internal:
		return "internal"
	default:
		return "blocked"
	}
}

var (
	blockedNets = mustCIDRs(
		"0.0.0.0/8",
		"169.254.0.0/16",
		"192.0.0.0/24",
		"192.0.2.0/24",
		"198.18.0.0/15",
		"198.51.100.0/24",
		"203.0.113.0/24",
		"224.0.0.0/4",
		"240.0.0.0/4",
		"100.100.100.200/32",
		"100::/64",
		"2001:db8::/32",
		"fe80::/10",
		"ff00::/8",
		"fd00:ec2::/32",
	)
	internalNets = mustCIDRs(
		"127.0.0.0/8",
		"10.0.0.0/8",
		"172.16.0.0/12",
		"192.168.0.0/16",
		"100.64.0.0/10",
		"::1/128",
		"fc00::/7",
	)
	nat64Net  = mustCIDRs("64:ff9b::/96")[0]
	sixToFour = mustCIDRs("2002::/16")[0]
)

func allZero(b []byte) bool {
	for _, x := range b {
		if x != 0 {
			return false
		}
	}
	return true
}

func mustCIDRs(cidrs ...string) []*net.IPNet {
	out := make([]*net.IPNet, len(cidrs))
	for i, c := range cidrs {
		_, n, err := net.ParseCIDR(c)
		if err != nil {
			panic(err)
		}
		out[i] = n
	}
	return out
}

func Classify(ip net.IP) Class {
	if v4 := ip.To4(); v4 != nil {
		ip = v4
	} else if len(ip) == net.IPv6len {
		if nat64Net.Contains(ip) {
			return Classify(net.IP(ip[12:16]))
		}
		if sixToFour.Contains(ip) {
			return Classify(net.IP(ip[2:6]))
		}
		if allZero(ip[:12]) {
			if ip.Equal(net.IPv6loopback) {
				return Internal
			}
			return Classify(net.IP(ip[12:16]))
		}
	}
	if len(ip) != net.IPv4len && len(ip) != net.IPv6len {
		return Blocked
	}
	for _, n := range blockedNets {
		if n.Contains(ip) {
			return Blocked
		}
	}
	for _, n := range internalNets {
		if n.Contains(ip) {
			return Internal
		}
	}
	return Public
}

type Resolver interface {
	LookupIPAddr(ctx context.Context, host string) ([]net.IPAddr, error)
}

type Guard struct {
	AllowInternal bool
	Resolver      Resolver
	Dial          func(ctx context.Context, network, addr string) (net.Conn, error)
}

func (g Guard) CheckIP(ip net.IP) error {
	switch Classify(ip) {
	case Public:
		return nil
	case Internal:
		if g.AllowInternal {
			return nil
		}
		return fmt.Errorf("%w (internal address; enable allowInternal for a controlled local setup)", ErrBlockedDestination)
	default:
		return fmt.Errorf("%w (reserved, link-local or metadata address)", ErrBlockedDestination)
	}
}

func (g Guard) DialContext(ctx context.Context, network, addr string) (net.Conn, error) {
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return nil, err
	}

	var ips []net.IP
	if ip := net.ParseIP(host); ip != nil {
		ips = []net.IP{ip}
	} else {
		resolver := g.Resolver
		if resolver == nil {
			resolver = net.DefaultResolver
		}
		addrs, err := resolver.LookupIPAddr(ctx, host)
		if err != nil {
			return nil, fmt.Errorf("could not resolve host: %w", err)
		}
		for _, a := range addrs {
			ips = append(ips, a.IP)
		}
	}
	if len(ips) == 0 {
		return nil, errors.New("host did not resolve to any address")
	}

	// Refuse if ANY answer is unacceptable: a mixed public/private answer is the classic rebinding trick.
	for _, ip := range ips {
		if err := g.CheckIP(ip); err != nil {
			return nil, err
		}
	}

	dial := g.Dial
	if dial == nil {
		d := &net.Dialer{Timeout: 5 * time.Second}
		dial = d.DialContext
	}
	var lastErr error
	for _, ip := range ips {
		conn, err := dial(ctx, network, net.JoinHostPort(ip.String(), port))
		if err == nil {
			return conn, nil
		}
		lastErr = err
	}
	return nil, lastErr
}
