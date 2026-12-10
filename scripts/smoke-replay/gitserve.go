// gitserve hosts local bare repositories over HTTPS through
// git-http-backend. In the replay scenario it stands in for
// github.com's git endpoint: the handoff repository's URL rewrite
// points the real `git push` at this server, so ref updates are real
// while no network traffic leaves the host.
package main

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"net"
	"net/http"
	"net/http/cgi"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"
)

func selfSigned() (tls.Certificate, *x509.Certificate, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return tls.Certificate{}, nil, err
	}
	template := x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "taisan-smoke-replay local git"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
		IsCA:                  true,
		DNSNames:              []string{"localhost"},
		IPAddresses:           []net.IP{net.ParseIP("127.0.0.1"), net.ParseIP("::1")},
	}
	der, err := x509.CreateCertificate(rand.Reader, &template, &template, &key.PublicKey, key)
	if err != nil {
		return tls.Certificate{}, nil, err
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		return tls.Certificate{}, nil, err
	}
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
	cert, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		return tls.Certificate{}, nil, err
	}
	parsed, err := x509.ParseCertificate(der)
	if err != nil {
		return tls.Certificate{}, nil, err
	}
	return cert, parsed, nil
}

func gitserveMain(args []string) error {
	usage := "usage: gitserve --root DIR --ca-out PATH [--addr 127.0.0.1:0]"
	var root, caOut, addr string
	addr = "127.0.0.1:0"
	for i := 0; i < len(args); i++ {
		switch args[i] {
		case "--root":
			i++
			if i < len(args) {
				root = args[i]
			}
		case "--ca-out":
			i++
			if i < len(args) {
				caOut = args[i]
			}
		case "--addr":
			i++
			if i < len(args) {
				addr = args[i]
			}
		default:
			return errors.New(usage)
		}
	}
	if root == "" || caOut == "" {
		return errors.New(usage)
	}
	backend, err := exec.LookPath("git-http-backend")
	if err != nil {
		out, lookErr := exec.Command("git", "--exec-path").Output()
		if lookErr != nil {
			return errors.New("git-http-backend not on PATH and git --exec-path failed")
		}
		backend = filepath.Join(strings.TrimSpace(string(out)), "git-http-backend")
	}
	cert, ca, err := selfSigned()
	if err != nil {
		return err
	}
	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: ca.Raw})
	if err := os.WriteFile(caOut, caPEM, 0600); err != nil {
		return err
	}
	handler := &cgi.Handler{
		Path: backend,
		Env: []string{
			"GIT_PROJECT_ROOT=" + root,
			"GIT_HTTP_EXPORT_ALL=1",
			"PATH=" + os.Getenv("PATH"),
		},
	}
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	server := &http.Server{
		Handler:   handler,
		TLSConfig: &tls.Config{Certificates: []tls.Certificate{cert}},
	}
	fmt.Printf("ready https://%s\n", listener.Addr())
	return server.ServeTLS(listener, "", "")
}
