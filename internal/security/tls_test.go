package security

import (
	"crypto/tls"
	"testing"
	"time"
)

func TestServerRejectsUntrustedClient(t *testing.T) {
	mat, err := WriteLabMaterial(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	serverCfg, err := ServerTLS(mat.ServerCert, mat.ServerKey, mat.CACert)
	if err != nil {
		t.Fatal(err)
	}
	ln, err := tls.Listen("tcp", "127.0.0.1:0", serverCfg)
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	serverErr := make(chan error, 1)
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			serverErr <- err
			return
		}
		defer conn.Close()
		_ = conn.SetDeadline(time.Now().Add(2 * time.Second))
		_, err = conn.Read(make([]byte, 4))
		serverErr <- err
	}()
	clientCfg, err := ClientTLS(mat.OtherClientCert, mat.OtherClientKey, mat.CACert, "127.0.0.1")
	if err != nil {
		t.Fatal(err)
	}
	other, err := tls.LoadX509KeyPair(mat.OtherClientCert, mat.OtherClientKey)
	if err != nil {
		t.Fatal(err)
	}
	clientCfg.GetClientCertificate = func(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
		return &other, nil
	}
	conn, err := tls.Dial("tcp", ln.Addr().String(), clientCfg)
	if err != nil {
		return
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(2 * time.Second))
	_, _ = conn.Write([]byte("xxxx"))
	if err := <-serverErr; err == nil {
		t.Fatal("server accepted an untrusted client certificate")
	}
}
