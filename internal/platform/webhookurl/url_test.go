package webhookurl

import (
	"errors"
	"net/netip"
	"testing"
)

func TestURLPolicy(t *testing.T) {
	p := New("chaos-receiver")
	for _, u := range []string{
		"https://example.com/webhook", "http://chaos-receiver:8080/ok",
		"https://8.8.8.8/", "https://[2606:4700:4700::1111]/",
	} {
		if err := p.Validate(u); err != nil {
			t.Errorf("valid URL %s rejected: %v", u, err)
		}
	}
	for _, u := range []string{
		"http://127.0.0.1/", "http://10.0.0.1/", "http://169.254.169.254/",
		"http://[::ffff:127.0.0.1]/", "http://[fd00::1]/", "http://[64:ff9b::7f00:1]/",
		"file:///etc/hosts", "http://example.com@127.0.0.1/", "https://user:pass@example.com",
		"http://localhost./", "http://foo.localhost/", "http://chaos-receiver.example.local/",
		"http://[fe80::1%25eth0]/", "http://example.com#fragment",
	} {
		if err := p.Validate(u); !errors.Is(err, ErrBlocked) {
			t.Errorf("blocked URL %s accepted: %v", u, err)
		}
	}
	for _, value := range []string{"100.100.100.200", "168.63.129.16", "224.0.0.2", "2002:a00:1::", "192.0.2.1"} {
		if public(netip.MustParseAddr(value)) {
			t.Errorf("special address %s is treated as public", value)
		}
	}
}
