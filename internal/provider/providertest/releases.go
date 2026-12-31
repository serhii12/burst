package providertest

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

const (
	releaseHost = "github.com"
	assetHost   = "release-assets.githubusercontent.com"
	releasePage = "/serhii12/burst/releases"
	assetPath   = "/github-production-release-asset/"
	AssetURL    = "https://" + assetHost + assetPath
)

// The server is on loopback, but its certificate names the real hosts, so a client can use the real
// URLs.
type Releases struct {
	Latest string
	Files  map[string][]byte
	Hook   func(w http.ResponseWriter, r *http.Request) bool

	Addr      string
	CertFile  string
	Transport *http.Transport

	mu  sync.Mutex
	log []string
}

func NewReleases(t *testing.T) *Releases {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	cert := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "burst test"}, NotBefore: now.Add(-time.Hour), NotAfter: now.Add(24 * time.Hour),
		KeyUsage: x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true, IsCA: true, DNSNames: []string{releaseHost, assetHost}, IPAddresses: []net.IP{net.IPv4(127, 0, 0, 1)},
	}
	der, err := x509.CreateCertificate(rand.Reader, cert, cert, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	if cert, err = x509.ParseCertificate(der); err != nil {
		t.Fatal(err)
	}
	s := &Releases{Files: map[string][]byte{}, CertFile: filepath.Join(t.TempDir(), "ca.pem")}
	if err := os.WriteFile(s.CertFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewUnstartedServer(http.HandlerFunc(s.serve))
	srv.TLS = &tls.Config{Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}}}
	srv.StartTLS()
	t.Cleanup(srv.Close)
	s.Addr = srv.Listener.Addr().String()
	roots := x509.NewCertPool()
	roots.AddCert(cert)
	s.Transport = &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots}, DialContext: func(ctx context.Context, network, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, network, s.Addr)
	}}
	t.Cleanup(s.Transport.CloseIdleConnections)
	return s
}

func (s *Releases) serve(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	s.log = append(s.log, r.Host+r.URL.Path)
	s.mu.Unlock()
	if s.Hook != nil && s.Hook(w, r) {
		return
	}
	name := path.Base(r.URL.Path)
	switch {
	case r.Host == releaseHost && r.URL.Path == releasePage+"/latest" && s.Latest == "":
		w.Header().Set("Location", "https://"+releaseHost+releasePage)
		w.WriteHeader(http.StatusFound)
	case r.Host == releaseHost && r.URL.Path == releasePage+"/latest":
		w.Header().Set("Location", "https://"+releaseHost+releasePage+"/tag/"+s.Latest)
		w.WriteHeader(http.StatusFound)
	case r.Host == releaseHost && strings.HasPrefix(r.URL.Path, releasePage+"/download/") && s.Files[name] != nil:
		w.Header().Set("Location", AssetURL+"1/"+name+"?sig=secret&se=1")
		w.WriteHeader(http.StatusFound)
	case r.Host == assetHost && strings.HasPrefix(r.URL.Path, assetPath) && s.Files[name] != nil:
		w.Write(s.Files[name])
	default:
		http.NotFound(w, r)
	}
}

func (s *Releases) Requests() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string{}, s.log...)
}

func Targets() []string {
	return []string{"darwin_amd64", "darwin_arm64", "linux_amd64", "linux_arm64"}
}

func AssetName(tag, target string) string { return "burst_" + tag + "_" + target + ".tar.gz" }

func (s *Releases) Publish(tag string, binary func(target string) []byte) {
	for _, target := range Targets() {
		s.Files[AssetName(tag, target)] = Gzip(Tar(ReleaseMembers(binary(target))...))
	}
	s.Latest = tag
	s.Sum(tag)
}

func (s *Releases) Sum(tag string) {
	var rows bytes.Buffer
	for _, target := range Targets() {
		name := AssetName(tag, target)
		fmt.Fprintf(&rows, "%x  %s\n", sha256.Sum256(s.Files[name]), name)
	}
	s.Files["SHA256SUMS"] = rows.Bytes()
}

type Member struct {
	tar.Header
	Body string
}

func ReleaseMembers(binary []byte) []Member {
	file := func(name, body string, mode int64) Member {
		return Member{tar.Header{Name: name, Typeflag: tar.TypeReg, Mode: mode, Size: int64(len(body)), ModTime: time.Unix(0, 0), Format: tar.FormatUSTAR}, body}
	}
	return []Member{file("burst", string(binary), 0o755), file("LICENSE", "license\n", 0o644), file("README.md", "readme\n", 0o644)}
}

func Tar(members ...Member) []byte {
	var out bytes.Buffer
	w := tar.NewWriter(&out)
	for _, m := range members {
		if err := w.WriteHeader(&m.Header); err != nil {
			panic(err)
		}
		w.Write([]byte(m.Body))
	}
	w.Close()
	return out.Bytes()
}

func Gzip(raw []byte) []byte {
	var out bytes.Buffer
	w := gzip.NewWriter(&out)
	w.Write(raw)
	w.Close()
	return out.Bytes()
}
