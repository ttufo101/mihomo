package common

import (
	"fmt"
	"strings"

	C "github.com/metacubex/mihomo/constant"
)

type InSNI struct {
	Base
	snis    []string
	adapter string
	payload string
}

func (u *InSNI) Match(metadata *C.Metadata, helper C.RuleMatchHelper) (bool, string) {
	if metadata.InSNI == "" {
		return false, ""
	}
	sni := strings.ToLower(metadata.InSNI)
	for _, s := range u.snis {
		if sni == s {
			return true, u.adapter
		}
	}
	return false, ""
}

func (u *InSNI) RuleType() C.RuleType {
	return C.InSNI
}

func (u *InSNI) Adapter() string {
	return u.adapter
}

func (u *InSNI) Payload() string {
	return u.payload
}

func NewInSNI(iSNIs, adapter string) (*InSNI, error) {
	snis := strings.Split(iSNIs, "/")
	for i, s := range snis {
		s = strings.ToLower(strings.TrimSpace(s))
		if len(s) == 0 {
			return nil, fmt.Errorf("in sni couldn't be empty")
		}
		snis[i] = s
	}

	return &InSNI{
		Base:    Base{},
		snis:    snis,
		adapter: adapter,
		payload: iSNIs,
	}, nil
}

var _ C.Rule = (*InSNI)(nil)
