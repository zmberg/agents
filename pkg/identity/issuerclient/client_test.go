/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package issuerclient

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"errors"
	"io"
	"log"
	"math/big"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/openkruise/agents/pkg/identity/identityapi"
)

var testBinding = identityapi.IssueAgentTokenRequest{Namespace: "tenant", SandboxName: "sandbox", SandboxUID: "uid"}

func TestIssuerSecret(t *testing.T) {
	var redirected atomic.Int32
	sink := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { redirected.Add(1) }))
	defer sink.Close()
	for _, tc := range []struct {
		name        string
		missingKey  string
		badCA       bool
		wrongCA     bool
		badCert     bool
		badKey      bool
		mismatch    bool
		expired     bool
		future      bool
		missing     bool
		cancelled   bool
		retryCancel bool
		status      int
		retries     int32
		invalidBody bool
		wantCalls   int32
		wantErr     bool
	}{
		{name: "mTLS success", wantCalls: 1},
		{name: "missing Secret", missing: true, wantErr: true},
		{name: "missing CA", missingKey: "server-ca.crt", wantErr: true},
		{name: "missing certificate", missingKey: "tls.crt", wantErr: true},
		{name: "missing key", missingKey: "tls.key", wantErr: true},
		{name: "invalid CA", badCA: true, wantErr: true},
		{name: "untrusted server", wrongCA: true, wantErr: true},
		{name: "invalid certificate", badCert: true, wantErr: true},
		{name: "invalid key", badKey: true, wantErr: true},
		{name: "mismatched key", mismatch: true, wantErr: true},
		{name: "expired certificate", expired: true, wantErr: true},
		{name: "future certificate", future: true, wantErr: true},
		{name: "cancelled", cancelled: true, wantErr: true},
		{name: "cancelled during retry", retryCancel: true, wantCalls: 1, wantErr: true},
		{name: "reject redirect", status: http.StatusTemporaryRedirect, wantCalls: 1, wantErr: true},
		{name: "do not retry forbidden", status: http.StatusForbidden, wantCalls: 1, wantErr: true},
		{name: "bounded unavailable retry", status: http.StatusServiceUnavailable, wantCalls: 4, wantErr: true},
		{name: "temporary informer lag", retries: 2, wantCalls: 3},
		{name: "invalid response", invalidBody: true, wantCalls: 1, wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			var calls atomic.Int32
			srv, secret, ca, caKey := issuerFixture(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				n := calls.Add(1)
				var binding identityapi.IssueAgentTokenRequest
				if r.Method != http.MethodPost || r.URL.Path != identityapi.IssueAgentTokenPath ||
					r.Header.Get("Content-Type") != "application/json" || json.NewDecoder(r.Body).Decode(&binding) != nil || binding != testBinding {
					t.Error("签发请求不符合协议")
				}
				if tc.retryCancel {
					cancel()
					w.WriteHeader(http.StatusServiceUnavailable)
					return
				}
				if n <= tc.retries {
					w.WriteHeader(http.StatusServiceUnavailable)
					return
				}
				if tc.status != 0 {
					w.Header().Set("Location", sink.URL)
					w.WriteHeader(tc.status)
					return
				}
				response := identityapi.IssueAgentTokenResponse{AgentToken: "test-token", ExpiresAt: time.Now().Add(time.Hour)}
				if tc.invalidBody {
					response.AgentToken = ""
				}
				if err := json.NewEncoder(w).Encode(response); err != nil {
					t.Error(err)
				}
			}))
			if tc.missingKey != "" {
				delete(secret.Data, tc.missingKey)
			}
			if tc.badCA {
				secret.Data["server-ca.crt"] = []byte("invalid-ca")
			}
			if tc.wrongCA {
				secret.Data["server-ca.crt"] = pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: ca.Raw})
			}
			if tc.badCert {
				secret.Data["tls.crt"] = []byte("invalid-cert")
			}
			if tc.badKey {
				secret.Data["tls.key"] = []byte("invalid-key")
			}
			if tc.mismatch || tc.expired || tc.future {
				before, after := time.Now().Add(-time.Minute), time.Now().Add(time.Hour)
				if tc.expired {
					before, after = time.Now().Add(-2*time.Hour), time.Now().Add(-time.Hour)
				}
				if tc.future {
					before, after = time.Now().Add(time.Hour), time.Now().Add(2*time.Hour)
				}
				cert, key := issuerClientCertificate(t, ca, caKey, before, after)
				if !tc.mismatch {
					secret.Data["tls.crt"] = cert
				}
				secret.Data["tls.key"] = key
			}
			reader := fake.NewClientBuilder().WithScheme(issuerScheme(t)).WithObjects(secret).Build()
			if tc.missing {
				if err := reader.Delete(ctx, secret); err != nil {
					t.Fatal(err)
				}
			}
			c, err := NewFromSecret(Config{URL: srv.URL}, reader, types.NamespacedName{Namespace: secret.Namespace, Name: secret.Name})
			if err != nil {
				t.Fatal(err)
			}
			if tc.cancelled {
				cancel()
			}
			result, err := c.Issue(ctx, testBinding)
			if (err != nil) != tc.wantErr || (!tc.wantErr && result.AgentToken != "test-token") {
				t.Fatalf("签发结果错误：%v", err)
			}
			if err != nil && (strings.Contains(err.Error(), "invalid-key") || strings.Contains(err.Error(), "test-token")) {
				t.Fatal("错误信息包含敏感材料")
			}
			if (tc.cancelled || tc.retryCancel) && !errors.Is(err, context.Canceled) {
				t.Fatalf("取消原因丢失：%v", err)
			}
			if calls.Load() != tc.wantCalls {
				t.Fatalf("请求次数 %d，预期 %d", calls.Load(), tc.wantCalls)
			}
		})
	}
	if redirected.Load() != 0 {
		t.Fatal("签发客户端跟随了重定向")
	}
}

func TestIssuerSecretReload(t *testing.T) {
	var serial atomic.Pointer[big.Int]
	srv, secret, ca, caKey := issuerFixture(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		serial.Store(r.TLS.PeerCertificates[0].SerialNumber)
		if err := json.NewEncoder(w).Encode(identityapi.IssueAgentTokenResponse{AgentToken: "test-token", ExpiresAt: time.Now().Add(time.Hour)}); err != nil {
			t.Error(err)
		}
	}))
	ctx := context.Background()
	reader := fake.NewClientBuilder().WithScheme(issuerScheme(t)).WithObjects(secret).Build()
	ref := types.NamespacedName{Namespace: secret.Namespace, Name: secret.Name}
	c, err := NewFromSecret(Config{URL: srv.URL}, reader, ref)
	if err != nil {
		t.Fatal(err)
	}
	for _, step := range []string{"initial", "rotated", "invalid", "restored", "deleted"} {
		t.Run(step, func(t *testing.T) {
			if step == "rotated" || step == "restored" {
				secret.Data["tls.crt"], secret.Data["tls.key"] = issuerClientCertificate(t, ca, caKey, time.Now().Add(-time.Minute), time.Now().Add(time.Hour))
			}
			if step == "invalid" {
				secret.Data["tls.key"] = []byte("invalid-key")
			}
			if step == "deleted" {
				if err := reader.Delete(ctx, secret); err != nil {
					t.Fatal(err)
				}
			} else if err := reader.Update(ctx, secret); err != nil {
				t.Fatal(err)
			}
			_, err := c.Issue(ctx, testBinding)
			if step == "invalid" || step == "deleted" {
				if err == nil {
					t.Fatal("错误 Secret 更新后仍继续签发")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			cert, err := tls.X509KeyPair(secret.Data["tls.crt"], secret.Data["tls.key"])
			if err != nil {
				t.Fatal(err)
			}
			if serial.Load().Cmp(cert.Leaf.SerialNumber) != 0 {
				t.Fatal("签发仍使用旧证书")
			}
			var wg sync.WaitGroup
			for range 8 {
				wg.Go(func() {
					if _, err := c.Issue(ctx, testBinding); err != nil {
						t.Error(err)
					}
				})
			}
			wg.Wait()
		})
	}
}

func TestIssuerConfiguration(t *testing.T) {
	srv, secret, _, _ := issuerFixture(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if err := json.NewEncoder(w).Encode(identityapi.IssueAgentTokenResponse{AgentToken: "test-token", ExpiresAt: time.Now().Add(time.Hour)}); err != nil {
			t.Error(err)
		}
	}))
	reader := fake.NewClientBuilder().WithScheme(issuerScheme(t)).Build()
	ref := types.NamespacedName{Namespace: secret.Namespace, Name: secret.Name}
	for _, origin := range []string{"", "http://issuer", srv.URL + "/path", srv.URL + "?query", srv.URL + "#fragment", "https://user:password@issuer"} {
		t.Run("invalid origin "+origin, func(t *testing.T) {
			if _, err := NewFromSecret(Config{URL: origin}, reader, ref); err == nil {
				t.Fatal("接受了无效签发 origin")
			}
		})
	}
	for _, cfg := range []Config{{URL: srv.URL, CAFile: "ca"}, {URL: srv.URL, CertFile: "cert"}, {URL: srv.URL, KeyFile: "key"}} {
		if _, err := NewFromSecret(cfg, reader, ref); err == nil {
			t.Fatal("接受了混合 Secret 和文件配置")
		}
	}
	for _, missing := range []types.NamespacedName{{}, {Name: "secret"}, {Namespace: "namespace"}} {
		if _, err := NewFromSecret(Config{URL: srv.URL}, reader, missing); err == nil {
			t.Fatal("接受了不完整 Secret 引用")
		}
	}
	if _, err := NewFromSecret(Config{URL: srv.URL}, nil, ref); err == nil {
		t.Fatal("接受了空 Secret reader")
	}
	if c, err := New(Config{}); err != nil || c != nil {
		t.Fatal("空配置没有禁用客户端")
	}
	dir := t.TempDir()
	for name, data := range secret.Data {
		if err := os.WriteFile(filepath.Join(dir, name), data, 0600); err != nil {
			t.Fatal(err)
		}
	}
	c, err := New(Config{URL: srv.URL, CAFile: filepath.Join(dir, "server-ca.crt"), CertFile: filepath.Join(dir, "tls.crt"), KeyFile: filepath.Join(dir, "tls.key")})
	if err != nil {
		t.Fatal(err)
	}
	defer c.http.CloseIdleConnections()
	if _, err := c.Issue(context.Background(), testBinding); err != nil {
		t.Fatalf("原文件模式失效：%v", err)
	}
	if _, err := c.Issue(context.Background(), identityapi.IssueAgentTokenRequest{}); err == nil {
		t.Fatal("接受了空 Sandbox 绑定")
	}
}

func issuerScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	return scheme
}

func issuerFixture(t *testing.T, handler http.Handler) (*httptest.Server, *corev1.Secret, *x509.Certificate, ed25519.PrivateKey) {
	t.Helper()
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	ca := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "issuer-client-ca"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(24 * time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign}
	der, err := x509.CreateCertificate(rand.Reader, ca, ca, pub, key)
	if err != nil {
		t.Fatal(err)
	}
	ca, err = x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(ca)
	srv := httptest.NewUnstartedServer(handler)
	srv.Config.ErrorLog = log.New(io.Discard, "", 0)
	srv.TLS = &tls.Config{MinVersion: tls.VersionTLS12, ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: pool}
	srv.StartTLS()
	t.Cleanup(srv.Close)
	cert, clientKey := issuerClientCertificate(t, ca, key, time.Now().Add(-time.Minute), time.Now().Add(time.Hour))
	secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: "sandbox-system", Name: "agent-token-issuer-client"},
		Data: map[string][]byte{"server-ca.crt": pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw}),
			"tls.crt": cert, "tls.key": clientKey}}
	return srv, secret, ca, key
}

func issuerClientCertificate(t *testing.T, ca *x509.Certificate, caKey ed25519.PrivateKey, before, after time.Time) ([]byte, []byte) {
	t.Helper()
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 120))
	if err != nil {
		t.Fatal(err)
	}
	uri, err := url.Parse("spiffe://agents.kruise.io/control-plane/agent-sandbox-controller")
	if err != nil {
		t.Fatal(err)
	}
	cert := &x509.Certificate{SerialNumber: serial, NotBefore: before, NotAfter: after,
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}, URIs: []*url.URL{uri}}
	der, err := x509.CreateCertificate(rand.Reader, cert, ca, pub, caKey)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER})
}
