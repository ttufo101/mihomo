package rules

import (
	"testing"

	C "github.com/metacubex/mihomo/constant"
)

func TestParseAndInSNIRule(t *testing.T) {
	rule, err := ParseRule("AND", "((IN-PORT,443),(IN-SNI,sni.example.com))", "hy2-node", nil, nil)
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if rule.Adapter() != "hy2-node" {
		t.Fatalf("adapter = %q", rule.Adapter())
	}
	cases := []struct {
		port uint16
		sni  string
		want bool
	}{
		{443, "sni.example.com", true},
		{443, "SNI.EXAMPLE.COM", true},
		{26020, "sni.example.com", false},
		{443, "other.example.com", false},
		{443, "", false},
	}
	for _, c := range cases {
		ok, adapter := rule.Match(&C.Metadata{InPort: c.port, InSNI: c.sni}, C.RuleMatchHelper{})
		if ok != c.want {
			t.Fatalf("port=%d sni=%q got %v want %v", c.port, c.sni, ok, c.want)
		}
		if ok && adapter != "hy2-node" {
			t.Fatalf("adapter = %q", adapter)
		}
	}
}
