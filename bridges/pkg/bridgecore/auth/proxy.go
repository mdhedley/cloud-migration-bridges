package auth

import (
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"strings"
)

// EnvTrustedProxyCIDRs configures the comma-separated list of reverse proxy IP
// addresses or CIDR blocks whose X-Forwarded-For and X-Forwarded-Proto headers
// are trusted when enforcing Azure SAS sip= and spr= restrictions.
const EnvTrustedProxyCIDRs = "BRIDGE_TRUSTED_PROXY_CIDRS"

// ParseTrustedProxyCIDRs parses a comma-separated list of IP addresses or CIDRs
// into netip.Prefix entries. Single IP addresses are normalized to /32 or /128.
func ParseTrustedProxyCIDRs(raw string) ([]netip.Prefix, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil, nil
	}
	parts := strings.Split(trimmed, ",")
	out := make([]netip.Prefix, 0, len(parts))
	for _, part := range parts {
		item := strings.TrimSpace(part)
		if item == "" {
			continue
		}
		if strings.Contains(item, "/") {
			pfx, err := netip.ParsePrefix(item)
			if err != nil {
				return nil, fmt.Errorf("auth: invalid CIDR %q in %s: %w", item, EnvTrustedProxyCIDRs, err)
			}
			out = append(out, pfx.Masked())
			continue
		}
		addr, err := netip.ParseAddr(item)
		if err != nil {
			return nil, fmt.Errorf("auth: invalid IP %q in %s: %w", item, EnvTrustedProxyCIDRs, err)
		}
		addr = addr.Unmap()
		out = append(out, netip.PrefixFrom(addr, addr.BitLen()))
	}
	return out, nil
}

func parseRemotePeerAddr(remoteAddr string) (netip.Addr, bool) {
	addrStr := strings.TrimSpace(remoteAddr)
	if addrStr == "" {
		return netip.Addr{}, false
	}
	if host, _, err := net.SplitHostPort(addrStr); err == nil {
		addrStr = host
	} else {
		addrStr = strings.Trim(addrStr, "[]")
	}
	addr, err := netip.ParseAddr(addrStr)
	if err != nil {
		return netip.Addr{}, false
	}
	return addr.Unmap(), true
}

func addrInPrefixes(addr netip.Addr, prefixes []netip.Prefix) bool {
	unmapped := addr.Unmap()
	for _, pfx := range prefixes {
		if pfx.Contains(unmapped) {
			return true
		}
	}
	return false
}

// ExtractClientIP resolves the client IP for r, honoring X-Forwarded-For right-to-left
// ONLY when the immediate peer IP belongs to trustedProxies.
func ExtractClientIP(r *http.Request, trustedProxies []netip.Prefix) net.IP {
	if r == nil {
		return nil
	}
	peer, ok := parseRemotePeerAddr(r.RemoteAddr)
	if !ok {
		return nil
	}
	if len(trustedProxies) == 0 || !addrInPrefixes(peer, trustedProxies) {
		return net.IP(peer.AsSlice())
	}

	xffVals := r.Header.Values("X-Forwarded-For")
	if len(xffVals) == 0 {
		return net.IP(peer.AsSlice())
	}
	// Collect hops in order across all X-Forwarded-For headers and walk right-to-left.
	var hops []string
	for _, hv := range xffVals {
		for _, tok := range strings.Split(hv, ",") {
			t := strings.TrimSpace(tok)
			if t != "" {
				hops = append(hops, t)
			}
		}
	}
	if len(hops) == 0 {
		return net.IP(peer.AsSlice())
	}
	for i := len(hops) - 1; i >= 0; i-- {
		hopAddr, err := netip.ParseAddr(hops[i])
		if err != nil {
			return nil
		}
		hopAddr = hopAddr.Unmap()
		if addrInPrefixes(hopAddr, trustedProxies) {
			continue
		}
		return net.IP(hopAddr.AsSlice())
	}
	// Every hop was inside trustedProxies; return the leftmost valid hop.
	leftmost, err := netip.ParseAddr(hops[0])
	if err != nil {
		return nil
	}
	leftmost = leftmost.Unmap()
	return net.IP(leftmost.AsSlice())
}

// IsHTTPSRequest reports whether r arrived over TLS, honoring X-Forwarded-Proto
// ONLY when the immediate peer IP belongs to trustedProxies.
func IsHTTPSRequest(r *http.Request, trustedProxies []netip.Prefix) bool {
	if r == nil {
		return false
	}
	if r.TLS != nil {
		return true
	}
	if len(trustedProxies) == 0 {
		return false
	}
	peer, ok := parseRemotePeerAddr(r.RemoteAddr)
	if !ok || !addrInPrefixes(peer, trustedProxies) {
		return false
	}
	protoVals := r.Header.Values("X-Forwarded-Proto")
	if len(protoVals) != 1 {
		return false
	}
	proto, _, _ := strings.Cut(protoVals[0], ",")
	return strings.EqualFold(strings.TrimSpace(proto), "https")
}
