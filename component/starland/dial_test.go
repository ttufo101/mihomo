package starland

import (
	"context"
	"errors"
	"net"
	"net/http"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
)

// IP 字面量必须完全不触碰解析器：这是旧配置（127.0.0.1）能长期存活的原因，
// 也是回滚路径的保证。
func TestDialGatewayIPLiteralSkipsResolver(t *testing.T) {
	var lookups atomic.Int32
	old := gatewayLookupIP
	gatewayLookupIP = func(context.Context, string) ([]net.IPAddr, error) {
		lookups.Add(1)
		return nil, errors.New("resolver must not be called")
	}
	defer func() { gatewayLookupIP = old }()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer ln.Close()
	go func() {
		if c, err := ln.Accept(); err == nil {
			_ = c.Close()
		}
	}()

	conn, err := dialGateway(context.Background(), "tcp", ln.Addr().String())
	require.NoError(t, err)
	require.NoError(t, conn.Close())
	require.Zero(t, lookups.Load())
}

// 域名场景：优先 A 记录，且 TTL 内不重复解析。
func TestResolveGatewayHostPrefersIPv4AndCaches(t *testing.T) {
	var calls atomic.Int32
	old := gatewayLookupIP
	gatewayLookupIP = func(context.Context, string) ([]net.IPAddr, error) {
		calls.Add(1)
		return []net.IPAddr{
			{IP: net.ParseIP("::1")},
			{IP: net.ParseIP("192.0.2.7")},
		}, nil
	}
	defer func() { gatewayLookupIP = old; resetGatewayDNSCache() }()
	resetGatewayDNSCache()

	ip, err := resolveGatewayHost(context.Background(), "gw.example.test")
	require.NoError(t, err)
	require.Equal(t, "192.0.2.7", ip)

	ip, err = resolveGatewayHost(context.Background(), "gw.example.test")
	require.NoError(t, err)
	require.Equal(t, "192.0.2.7", ip)
	require.EqualValues(t, 1, calls.Load(), "TTL 内应命中缓存")
}

// 解析失败时沿用上一次成功结果，避免 DNS 抖动直接打掉节点心跳。
func TestResolveGatewayHostFallsBackToStaleOnError(t *testing.T) {
	old := gatewayLookupIP
	fail := false
	gatewayLookupIP = func(context.Context, string) ([]net.IPAddr, error) {
		if fail {
			return nil, errors.New("dns down")
		}
		return []net.IPAddr{{IP: net.ParseIP("192.0.2.9")}}, nil
	}
	defer func() { gatewayLookupIP = old; resetGatewayDNSCache() }()
	resetGatewayDNSCache()

	ip, err := resolveGatewayHost(context.Background(), "gw.example.test")
	require.NoError(t, err)
	require.Equal(t, "192.0.2.9", ip)

	resetGatewayDNSCache()
	require.NoError(t, err)

	fail = true
	gatewayDNSMu.Lock()
	gatewayDNSHost, gatewayDNSIP = "gw.example.test", "192.0.2.9"
	gatewayDNSMu.Unlock()

	ip, err = resolveGatewayHost(context.Background(), "gw.example.test")
	require.NoError(t, err)
	require.Equal(t, "192.0.2.9", ip, "应回落到 stale 值")
}

// Transport 必须保留 DefaultTransport 的关键行为，且不继承环境代理。
func TestGatewayTransportKeepsDefaultsWithoutProxy(t *testing.T) {
	tr := gatewayTransport()
	require.Nil(t, tr.Proxy)
	require.NotNil(t, tr.DialContext)
	require.True(t, tr.ForceAttemptHTTP2)
	require.NotZero(t, tr.TLSHandshakeTimeout)
	require.NotZero(t, tr.IdleConnTimeout)

	var _ http.RoundTripper = tr
}
