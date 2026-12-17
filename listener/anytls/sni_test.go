package anytls

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"math/big"
	"net"
	"testing"
	"time"

	"github.com/metacubex/tls"
)

func testTLSConfig(t *testing.T) *tls.Config {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "example.com"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		DNSNames:     []string{"example.com"},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	return &tls.Config{
		Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}},
	}
}

func TestSNIFromConn(t *testing.T) {
	serverCfg := testTLSConfig(t)
	clientCfg := &tls.Config{InsecureSkipVerify: true, ServerName: "Download.AMD.COM"}

	serverRaw, clientRaw := net.Pipe()
	serverConn := tls.Server(serverRaw, serverCfg)
	clientConn := tls.Client(clientRaw, clientCfg)
	defer serverConn.Close()
	defer clientConn.Close()

	errCh := make(chan error, 1)
	go func() {
		_, err := clientConn.Write([]byte("x"))
		errCh <- err
	}()

	buf := make([]byte, 1)
	if _, err := serverConn.Read(buf); err != nil {
		t.Fatalf("server read: %v", err)
	}
	if err := <-errCh; err != nil {
		t.Fatalf("client write: %v", err)
	}

	if got := sniFromConn(serverConn); got != "Download.AMD.COM" {
		t.Fatalf("sni = %q", got)
	}
	if got := sniFromConn(serverRaw); got != "" {
		t.Fatalf("non-tls conn sni = %q", got)
	}
}
