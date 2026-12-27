package predicate

import (
	"cmp"
	"encoding/binary"
	"fmt"
	"math"
	"net/netip"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/louis-co/open-vlogs/internal/ql"
)

// Preserve exact integers and timestamps above 2^53 while allowing numeric
// comparisons between values expressed with different units.
type number struct {
	value    float64
	integer  uint64
	exact    bool
	negative bool
}

func integer(v int64) number {
	return number{value: float64(v), integer: uint64(v), exact: true, negative: v < 0}
}

func (n number) compare(m number) int {
	if n.exact && m.exact {
		if n.negative != m.negative {
			if n.negative {
				return -1
			}
			return 1
		}
		return cmp.Compare(n.integer, m.integer)
	}
	return cmp.Compare(n.value, m.value)
}

func numeric(s string) (number, bool) {
	if s == "" || strings.TrimSpace(s) != s {
		return number{}, false
	}
	if n, err := strconv.ParseInt(s, 10, 64); err == nil {
		return integer(n), true
	}
	if len(s) >= 19 {
		if n, err := strconv.ParseUint(s, 10, 64); err == nil {
			return number{value: float64(n), integer: n, exact: true}, true
		}
	}
	if len(s) > 2 && (s[0] == '0' || s[0] == '-' || s[0] == '+') && strings.ContainsAny(s, "bBxX") {
		if n, err := strconv.ParseInt(s, 0, 64); err == nil {
			return integer(n), true
		}
	}
	if len(s) > 10 && s[4] == '-' {
		if t, err := time.Parse(time.RFC3339Nano, s); err == nil && time.Unix(0, t.UnixNano()).Equal(t) {
			return integer(t.UnixNano()), true
		}
	}
	if len(s) >= 7 && strings.Count(s, ".") == 3 {
		if ip, err := netip.ParseAddr(s); err == nil && ip.Is4() {
			octets := ip.As4()
			return integer(int64(binary.BigEndian.Uint32(octets[:]))), true
		}
	}
	if strings.EqualFold(strings.TrimLeft(s, "+-"), "infinity") {
		return number{}, false
	}
	v, ok := ql.Number(s)
	if !ok || math.IsNaN(v) {
		return number{}, false
	}
	return number{value: v}, true
}

func comparison(op string, order int) bool {
	switch op {
	case "<":
		return order < 0
	case "<=":
		return order <= 0
	case ">":
		return order > 0
	default:
		return order >= 0
	}
}

func compareLiteral(scope selector, op, lit string) (ql.Filter, error) {
	bound, isNumber := numeric(lit)
	return scope.test(func(v string) bool {
		if !isNumber {
			return comparison(op, strings.Compare(v, lit))
		}
		actual, ok := numeric(v)
		return ok && comparison(op, actual.compare(bound))
	}), nil
}

func compareField(scope selector, op, field string) ql.Filter {
	match := func(a, b string) bool {
		if op == "eq_field" {
			return a == b
		}
		order := strings.Compare(a, b)
		if x, ok := numeric(a); ok {
			if y, ok := numeric(b); ok {
				order = x.compare(y)
			}
		}
		return order < 0 || op == "le_field" && order == 0
	}
	if !scope.prefix {
		return ql.Filter{Fields: []string{scope.name, field}, Match: func(r ql.Row) bool {
			return match(r.Fields[scope.name], r.Fields[field])
		}}
	}
	return ql.Filter{Match: func(r ql.Row) bool {
		for k, a := range r.Fields {
			if strings.HasPrefix(k, scope.name) && match(a, r.Fields[field]) {
				return true
			}
		}
		return false
	}}
}

func interval(scope selector, name, lo, hi string, left, right bool) (ql.Filter, error) {
	if name == "string_range" {
		return scope.test(func(v string) bool { return lo <= v && v < hi }), nil
	}
	min, minOK := numeric(lo)
	max, maxOK := numeric(hi)
	if !minOK || !maxOK {
		return ql.Filter{}, fmt.Errorf("invalid numeric bounds for %s", name)
	}
	if name == "len_range" {
		if min.value < 0 || max.value < 0 || math.Trunc(min.value) != min.value || math.Trunc(max.value) != max.value {
			return ql.Filter{}, fmt.Errorf("length bounds must be unsigned integers")
		}
		return scope.test(func(v string) bool {
			n := float64(utf8.RuneCountInString(v))
			return min.value <= n && n <= max.value
		}), nil
	}
	return scope.test(func(v string) bool {
		x, ok := numeric(v)
		if !ok {
			return false
		}
		a, b := x.compare(min), x.compare(max)
		return (a > 0 || left && a == 0) && (b < 0 || right && b == 0)
	}), nil
}

func parseAddress(v string, v6 bool) (netip.Addr, bool) {
	ip, err := netip.ParseAddr(v)
	if err != nil {
		return netip.Addr{}, false
	}
	// Link-local interface scopes do not participate in address ranges.
	if ip.Zone() != "" {
		ip = ip.WithZone("")
	}
	if v6 && ip.Is4() {
		ip = netip.AddrFrom16(ip.As16())
	}
	return ip, v6 == ip.Is6()
}

func addressRange(scope selector, args []string, v6 bool) (ql.Filter, error) {
	if len(args) < 1 || len(args) > 2 {
		return ql.Filter{}, fmt.Errorf("expected an address, CIDR, or two endpoints")
	}
	if len(args) == 1 && strings.Contains(args[0], "/") {
		prefix, err := netip.ParsePrefix(args[0])
		if err != nil {
			return ql.Filter{}, fmt.Errorf("invalid address prefix %q", args[0])
		}
		if v6 && prefix.Addr().Is4() {
			prefix = netip.PrefixFrom(netip.AddrFrom16(prefix.Addr().As16()), prefix.Bits()+96)
		}
		if v6 != prefix.Addr().Is6() {
			return ql.Filter{}, fmt.Errorf("unexpected IP address family")
		}
		return scope.test(func(v string) bool {
			ip, ok := parseAddress(v, v6)
			return ok && prefix.Contains(ip)
		}), nil
	}
	lo, loOK := parseAddress(args[0], v6)
	hi, hiOK := parseAddress(args[len(args)-1], v6)
	if !loOK || !hiOK {
		return ql.Filter{}, fmt.Errorf("invalid address range")
	}
	return scope.test(func(v string) bool {
		ip, ok := parseAddress(v, v6)
		return ok && ip.Compare(lo) >= 0 && ip.Compare(hi) <= 0
	}), nil
}

// This store exposes logical per-value types. Its disk compression choices
// aren't VictoriaLogs' per-block physical data types.
func valueType(v string) string {
	if v == "" {
		return ""
	}
	if n, err := strconv.ParseUint(v, 10, 64); err == nil {
		switch {
		case n <= math.MaxUint8:
			return "uint8"
		case n <= math.MaxUint16:
			return "uint16"
		case n <= math.MaxUint32:
			return "uint32"
		default:
			return "uint64"
		}
	}
	if _, err := strconv.ParseInt(v, 10, 64); err == nil {
		return "int64"
	}
	if _, err := strconv.ParseFloat(v, 64); err == nil {
		return "float64"
	}
	if ip, err := netip.ParseAddr(v); err == nil && ip.Is4() {
		return "ipv4"
	}
	if _, err := time.Parse(time.RFC3339Nano, v); err == nil {
		return "iso8601"
	}
	return "string"
}
