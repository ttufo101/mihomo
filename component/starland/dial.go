package starland

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/metacubex/mihomo/log"
)

// 控制面出站拨号。
//
// 背景：main.go 把 net.DefaultResolver.Dial 换成自毁桩（"panic: should never be
// called" + os.Exit(2)），用来保证任何"偷偷走系统 resolver"的代码立刻暴露。
// 但 component/starland 用的是默认 http.Client，gateway-url 一旦写成域名就会
// 撞上这个桩，整个数据面进程直接退出。
//
// 这里不拆守卫，而是让本组件显式表态：用独立的 net.Resolver 实例解析（完全不碰
// net.DefaultResolver），且只作用于这一个控制面主机。用户流量的 DNS 归属不受影响，
// 守卫对其它任何越界调用依然有效。
//
// 另：控制面流量不参与分流——不走 mihomo 的 dialer、不匹配规则、不走环境代理。

const (
	gatewayDialTimeout = 5 * time.Second
	gatewayDNSTTL      = 60 * time.Second
)

var (
	gatewayDialer = &net.Dialer{Timeout: gatewayDialTimeout, KeepAlive: 30 * time.Second}

	// 独立实例：r.Dial 为 nil，DNS 报文发往 nameserver 的 IP 字面量，
	// 桩只挂在 net.DefaultResolver 上，因此不会被触发。
	gatewayResolver = &net.Resolver{PreferGo: true}

	// 仅测试可替换。
	gatewayLookupIP = gatewayResolver.LookupIPAddr

	gatewayDNSMu   sync.Mutex
	gatewayDNSHost string
	gatewayDNSIP   string
	gatewayDNSExp  time.Time
)

// gatewayTransport 返回控制面专用 Transport。
// 以 DefaultTransport 为模板 Clone，保留 HTTP/2、连接池与各项超时默认值；
// 只替换拨号与环境代理两项，避免手写空 Transport 带来的行为漂移。
func gatewayTransport() *http.Transport {
	t, _ := http.DefaultTransport.(*http.Transport)
	if t == nil {
		t = &http.Transport{}
	} else {
		t = t.Clone()
	}
	t.Proxy = nil // 控制面绝不经环境代理，避免混进用户链路
	t.DialContext = dialGateway
	return t
}

// dialGateway 解析域名后按 IP 拨号；IP 字面量直接放行，不做任何解析。
func dialGateway(ctx context.Context, network, addr string) (net.Conn, error) {
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return nil, err
	}
	if net.ParseIP(host) != nil {
		return gatewayDialer.DialContext(ctx, network, addr)
	}
	ip, err := resolveGatewayHost(ctx, host)
	if err != nil {
		// 节点通常 log-level=error，Warn 会被过滤；解析失败若不在这里打 Error，
		// 现场就只剩"心跳莫名失败"。日志只含主机名，不含任何凭据。
		log.Errorln("[Starland] gateway host resolve failed: %s: %v", host, err)
		return nil, err
	}
	return gatewayDialer.DialContext(ctx, network, net.JoinHostPort(ip, port))
}

// resolveGatewayHost 带 TTL 缓存，并在解析失败时回落到上一次成功的结果：
// 控制面可用性不该被一次 DNS 抖动打断。
func resolveGatewayHost(ctx context.Context, host string) (string, error) {
	now := time.Now()
	gatewayDNSMu.Lock()
	if gatewayDNSHost == host && gatewayDNSIP != "" && now.Before(gatewayDNSExp) {
		ip := gatewayDNSIP
		gatewayDNSMu.Unlock()
		return ip, nil
	}
	stale := ""
	if gatewayDNSHost == host {
		stale = gatewayDNSIP
	}
	gatewayDNSMu.Unlock()

	addrs, err := gatewayLookupIP(ctx, host)
	best := pickIPv4(addrs)
	if best == "" {
		if stale != "" {
			return stale, nil
		}
		if err == nil {
			err = fmt.Errorf("no address")
		}
		return "", err
	}
	gatewayDNSMu.Lock()
	gatewayDNSHost, gatewayDNSIP, gatewayDNSExp = host, best, now.Add(gatewayDNSTTL)
	gatewayDNSMu.Unlock()
	return best, nil
}

// pickIPv4 优先取 A 记录：节点若没有 IPv6 出口，拿到 AAAA 会直接拨不通。
func pickIPv4(addrs []net.IPAddr) string {
	for _, a := range addrs {
		if a.IP.To4() != nil {
			return a.IP.String()
		}
	}
	if len(addrs) > 0 && addrs[0].IP != nil {
		return addrs[0].IP.String()
	}
	return ""
}

// resetGatewayDNSCache 供测试使用。
func resetGatewayDNSCache() {
	gatewayDNSMu.Lock()
	gatewayDNSHost, gatewayDNSIP, gatewayDNSExp = "", "", time.Time{}
	gatewayDNSMu.Unlock()
}
