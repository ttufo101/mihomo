package common

import (
	"testing"

	C "github.com/metacubex/mihomo/constant"
)

func TestNewInSNI(t *testing.T) {
	r, err := NewInSNI("Example.COM / swscan.apple.com", "hy2-node")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if r.RuleType() != C.InSNI {
		t.Fatalf("unexpected rule type: %v", r.RuleType())
	}
	if r.Adapter() != "hy2-node" {
		t.Fatalf("unexpected adapter: %s", r.Adapter())
	}
	if r.Payload() != "Example.COM / swscan.apple.com" {
		t.Fatalf("unexpected payload: %s", r.Payload())
	}
	cases := []struct {
		sni  string
		want bool
	}{
		{"example.com", true},
		{"EXAMPLE.com", true},
		{"swscan.apple.com", true},
		{"other.example.com", false},
		{"", false},
	}
	for _, tc := range cases {
		ok, adapter := r.Match(&C.Metadata{InSNI: tc.sni}, C.RuleMatchHelper{})
		if ok != tc.want {
			t.Fatalf("sni %q: got %v want %v", tc.sni, ok, tc.want)
		}
		if ok && adapter != "hy2-node" {
			t.Fatalf("sni %q: unexpected adapter %q", tc.sni, adapter)
		}
	}
}

func TestNewInSNIRejectsEmpty(t *testing.T) {
	for _, payload := range []string{"", "a.com/", "/a.com", "a.com//b.com"} {
		if _, err := NewInSNI(payload, "p"); err == nil {
			t.Fatalf("payload %q: expected error", payload)
		}
	}
}
