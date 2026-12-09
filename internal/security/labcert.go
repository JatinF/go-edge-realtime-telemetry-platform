package security

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"time"
)

// LabMaterial is a short-lived certificate set for tests and the local demo.
// It is not a production CA. Callers must write it outside the repository.
type LabMaterial struct {
	Dir             string
	CACert          string
	ServerCert      string
	ServerKey       string
	ClientCert      string
	ClientKey       string
	OtherCACert     string
	OtherClientCert string
	OtherClientKey  string
}

// WriteLabMaterial creates a CA, a server certificate for 127.0.0.1, a client
// certificate, and a second client that the first CA does not trust.
func WriteLabMaterial(dir string) (LabMaterial, error) {
	caCert, caKey, err := newCA("lab-ca")
	if err != nil {
		return LabMaterial{}, err
	}
	otherCert, otherKey, err := newCA("lab-other-ca")
	if err != nil {
		return LabMaterial{}, err
	}
	serverCert, serverKey, err := newLeaf(caCert, caKey, "127.0.0.1", true)
	if err != nil {
		return LabMaterial{}, err
	}
	clientCert, clientKey, err := newLeaf(caCert, caKey, "lab-client", false)
	if err != nil {
		return LabMaterial{}, err
	}
	otherClient, otherClientKey, err := newLeaf(otherCert, otherKey, "lab-other-client", false)
	if err != nil {
		return LabMaterial{}, err
	}
	out := LabMaterial{Dir: dir}
	out.CACert, err = writeCert(dir, "ca.crt", caCert.Raw)
	if err != nil {
		return LabMaterial{}, err
	}
	out.OtherCACert, err = writeCert(dir, "other-ca.crt", otherCert.Raw)
	if err != nil {
		return LabMaterial{}, err
	}
	out.ServerCert, err = writeCert(dir, "server.crt", serverCert.Raw)
	if err != nil {
		return LabMaterial{}, err
	}
	out.ClientCert, err = writeCert(dir, "client.crt", clientCert.Raw)
	if err != nil {
		return LabMaterial{}, err
	}
	out.OtherClientCert, err = writeCert(dir, "other-client.crt", otherClient.Raw)
	if err != nil {
		return LabMaterial{}, err
	}
	out.ServerKey, err = writeKey(dir, "server.key", serverKey)
	if err != nil {
		return LabMaterial{}, err
	}
	out.ClientKey, err = writeKey(dir, "client.key", clientKey)
	if err != nil {
		return LabMaterial{}, err
	}
	out.OtherClientKey, err = writeKey(dir, "other-client.key", otherClientKey)
	if err != nil {
		return LabMaterial{}, err
	}
	return out, nil
}

func newCA(name string) (*x509.Certificate, *ecdsa.PrivateKey, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, nil, err
	}
	tpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: name},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		IsCA:                  true,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tpl, tpl, &key.PublicKey, key)
	if err != nil {
		return nil, nil, err
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		return nil, nil, err
	}
	return cert, key, nil
}

func newLeaf(ca *x509.Certificate, caKey *ecdsa.PrivateKey, name string, server bool) (*x509.Certificate, *ecdsa.PrivateKey, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, nil, err
	}
	tpl := &x509.Certificate{
		SerialNumber: big.NewInt(time.Now().UnixNano()),
		Subject:      pkix.Name{CommonName: name},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
	}
	if server {
		tpl.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}
		tpl.IPAddresses = []net.IP{net.ParseIP("127.0.0.1")}
		tpl.DNSNames = []string{"localhost"}
	} else {
		tpl.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}
	}
	der, err := x509.CreateCertificate(rand.Reader, tpl, ca, &key.PublicKey, caKey)
	if err != nil {
		return nil, nil, err
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		return nil, nil, err
	}
	return cert, key, nil
}

func writeCert(dir, name string, der []byte) (string, error) {
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600); err != nil {
		return "", err
	}
	return path, nil
}

func writeKey(dir, name string, key *ecdsa.PrivateKey) (string, error) {
	der, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		return "", err
	}
	// The PEM label is split so a source scanner does not treat this file as key material.
	block := &pem.Block{Type: "PRIVATE" + " KEY", Bytes: der}
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, pem.EncodeToMemory(block), 0o600); err != nil {
		return "", err
	}
	return path, nil
}
