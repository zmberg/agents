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

package identity

import (
	"context"
	"crypto/tls"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"path"
	"sync/atomic"
	"testing"

	"connectrpc.com/connect"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/util/cert"

	agentsv1alpha1 "github.com/openkruise/agents/api/v1alpha1"
	"github.com/openkruise/agents/pkg/identity/issuerclient"
	"github.com/openkruise/agents/pkg/identity/tokenapi"
	agentsruntime "github.com/openkruise/agents/pkg/utils/runtime"
	"github.com/openkruise/agents/proto/envd/process"
	"github.com/openkruise/agents/proto/envd/process/processconnect"
)

func TestRegisterSecurityTokenPropagator(t *testing.T) {
	// Save and restore the global slice.
	saved := securityTokenPropagators
	defer func() { securityTokenPropagators = saved }()
	securityTokenPropagators = nil

	assert.Equal(t, 0, SecurityTokenPropagatorCount())

	// Register first propagator.
	RegisterSecurityTokenPropagator(func(_ context.Context, _ *agentsv1alpha1.Sandbox, _ *TokenResponse,
		_ ...agentsruntime.Option) error {
		return nil
	})
	assert.Equal(t, 1, SecurityTokenPropagatorCount())

	// Register second propagator.
	RegisterSecurityTokenPropagator(func(_ context.Context, _ *agentsv1alpha1.Sandbox, _ *TokenResponse,
		_ ...agentsruntime.Option) error {
		return fmt.Errorf("err")
	})
	assert.Equal(t, 2, SecurityTokenPropagatorCount())
}

func TestSecurityTokenPropagatorCount_Empty(t *testing.T) {
	saved := securityTokenPropagators
	defer func() { securityTokenPropagators = saved }()
	securityTokenPropagators = nil

	assert.Equal(t, 0, SecurityTokenPropagatorCount())
}

func TestAgentTokenDeliveryTransport(t *testing.T) {
	saved := provider
	t.Cleanup(func() { RegisterProvider(saved) })
	caPEM, keyPEM, err := cert.GenerateSelfSignedCertKey(agentsruntime.RuntimeServerSNI, nil, nil)
	require.NoError(t, err)
	serverCert, err := tls.X509KeyPair(caPEM, keyPEM)
	require.NoError(t, err)

	tests := []struct {
		name            string
		tls             bool
		missingBundle   bool
		invalidCA       bool
		redirect        bool
		redirectProcess bool
		emptyToken      bool
		wantErr         bool
		wantProcesses   int32
		wantUploads     int32
	}{
		{name: "legacy HTTP envd", wantProcesses: 2, wantUploads: 1},
		{name: "TLS without caller options", tls: true, wantProcesses: 2, wantUploads: 1},
		{name: "declared TLS without a bundle", tls: true, missingBundle: true, wantErr: true},
		{name: "invalid CA does not downgrade", tls: true, invalidCA: true, wantErr: true},
		{name: "HTTP upload does not follow redirects", redirect: true, wantErr: true, wantProcesses: 2, wantUploads: 1},
		{name: "TLS upload does not follow redirects", tls: true, redirect: true, wantErr: true, wantProcesses: 2, wantUploads: 1},
		{name: "process request does not follow redirects", redirectProcess: true, wantErr: true},
		{name: "empty token is not delivered", emptyToken: true, wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var processes, uploads, redirected atomic.Int32
			target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				redirected.Add(1)
				w.WriteHeader(http.StatusOK)
			}))
			t.Cleanup(target.Close)

			mux := http.NewServeMux()
			mux.HandleFunc("/redirected", func(w http.ResponseWriter, _ *http.Request) {
				redirected.Add(1)
				w.WriteHeader(http.StatusOK)
			})
			mux.Handle(processconnect.ProcessStartProcedure, connect.NewServerStreamHandler(
				processconnect.ProcessStartProcedure,
				func(_ context.Context, req *connect.Request[process.StartRequest], stream *connect.ServerStream[process.StartResponse]) error {
					processes.Add(1)
					assert.Equal(t, "Basic cm9vdDo=", req.Header().Get("Authorization"))
					assert.Equal(t, "/bin/sh", req.Msg.Process.Cmd)
					if assert.Len(t, req.Msg.Process.Args, 6) {
						assert.Equal(t, tokenapi.AgentTokenFile, req.Msg.Process.Args[5])
						assert.Equal(t, path.Dir(tokenapi.AgentTokenFile), path.Dir(req.Msg.Process.Args[4]))
					}
					return stream.Send(&process.StartResponse{Event: &process.ProcessEvent{
						Event: &process.ProcessEvent_End{End: &process.ProcessEvent_EndEvent{Exited: true}},
					}})
				},
			))
			mux.HandleFunc("/files", func(w http.ResponseWriter, r *http.Request) {
				uploads.Add(1)
				assert.Equal(t, "Basic cm9vdDo=", r.Header.Get("Authorization"))
				assert.Equal(t, "root", r.URL.Query().Get("username"))
				assert.Equal(t, path.Dir(tokenapi.AgentTokenFile), path.Dir(r.URL.Query().Get("path")))
				reader, err := r.MultipartReader()
				if err != nil {
					t.Error(err)
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				part, err := reader.NextPart()
				if err != nil {
					t.Error(err)
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				content, err := io.ReadAll(part)
				assert.NoError(t, err)
				assert.Equal(t, "test-agent-token", string(content))
				if tt.redirect {
					destination := target.URL
					if tt.tls {
						destination = "/redirected"
					}
					http.Redirect(w, r, destination, http.StatusTemporaryRedirect)
					return
				}
				w.WriteHeader(http.StatusOK)
			})
			server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				assert.Equal(t, tt.tls, r.TLS != nil)
				assert.Equal(t, "test-runtime-token", r.Header.Get("X-Access-Token"))
				if r.TLS != nil {
					assert.Equal(t, agentsruntime.RuntimeServerSNI, r.TLS.ServerName)
				}
				if tt.redirectProcess && r.URL.Path == processconnect.ProcessStartProcedure {
					http.Redirect(w, r, target.URL, http.StatusFound)
					return
				}
				mux.ServeHTTP(w, r)
			}))
			if tt.tls {
				server.TLS = &tls.Config{Certificates: []tls.Certificate{serverCert}, MinVersion: tls.VersionTLS12}
				server.EnableHTTP2 = true
				server.StartTLS()
			} else {
				server.Start()
			}
			t.Cleanup(server.Close)

			sbx := &agentsv1alpha1.Sandbox{ObjectMeta: metav1.ObjectMeta{
				Name: "delivery", Namespace: "default", Annotations: map[string]string{
					AnnotationAgentName:                         "web-agent",
					agentsv1alpha1.AnnotationRuntimeURL:         server.URL,
					agentsv1alpha1.AnnotationRuntimeAccessToken: "test-runtime-token",
				},
			}}
			var bundle *agentsruntime.TLSBundle
			if tt.tls {
				host, port, err := net.SplitHostPort(server.Listener.Addr().String())
				require.NoError(t, err)
				sbx.Status.PodInfo.PodIP = host
				sbx.Annotations[agentsv1alpha1.AnnotationRuntimeTLSPort] = port
				sbx.Annotations[agentsv1alpha1.AnnotationRuntimeURL] = target.URL
				bundle = &agentsruntime.TLSBundle{CABundle: caPEM}
				if tt.invalidCA {
					bundle.CABundle = []byte("invalid CA")
				}
				if tt.missingBundle {
					bundle = nil
				}
			}
			RegisterProvider(saved)
			RegisterAgentTokenIssuer(&issuerclient.Client{}, bundle)
			resp := &TokenResponse{AccessToken: "test-agent-token"}
			if tt.emptyToken {
				resp.AccessToken = ""
			}
			err := PropagateSandboxToken(t.Context(), sbx, resp)
			if tt.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			assert.Equal(t, tt.wantProcesses, processes.Load())
			assert.Equal(t, tt.wantUploads, uploads.Load())
			assert.Zero(t, redirected.Load())
		})
	}
}
