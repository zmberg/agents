/*
Copyright 2025.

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
	"bytes"
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"mime/multipart"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"path"
	"strconv"
	"strings"
	"time"

	"connectrpc.com/connect"
	"github.com/google/uuid"

	agentsv1alpha1 "github.com/openkruise/agents/api/v1alpha1"
	"github.com/openkruise/agents/pkg/identity/issuerclient"
	"github.com/openkruise/agents/pkg/identity/tokenapi"
	"github.com/openkruise/agents/pkg/sandboxid"
	"github.com/openkruise/agents/pkg/sandboxobservation"
	agentsruntime "github.com/openkruise/agents/pkg/utils/runtime"
	"github.com/openkruise/agents/proto/envd/process"
	"github.com/openkruise/agents/proto/envd/process/processconnect"
)

// defaultAccessTokenLifetime is the lifetime the community default provider
// stamps on a TokenKindAccessToken placeholder token. It is intentionally very
// long (~100 years) so the random token behaves as effectively non-expiring:
// the default provider has no signing backend that could rotate it, and
// enterprise deployments override the provider entirely.
const defaultAccessTokenLifetime = 100 * 365 * 24 * time.Hour

// defaultTokenProvider is the default community implementation that generates
// random tokens without contacting any external identity provider service.
// It implements IdentityProvider with no-op propagation.
type defaultTokenProvider struct{}

// NewDefaultIdentityProvider creates an IdentityProvider with default token issuance
// and no-op security token propagation. This is the community default.
func NewDefaultIdentityProvider() IdentityProvider {
	return &defaultTokenProvider{}
}

// IssueToken mints a random placeholder token. For TokenKindAccessToken the
// token is stamped with a very long validity so it behaves as effectively
// non-expiring; every other kind uses the short default lifetime. The community
// default has no signing backend, so the value carries no real credential
// semantics: enterprise deployments register a gateway-backed provider instead.
func (u *defaultTokenProvider) IssueToken(_ context.Context, sbx *agentsv1alpha1.Sandbox, opts TokenOptions) (*TokenResponse, error) {
	if opts.Kind == TokenKindIDToken && IsIDTokenRequested(sbx) {
		return nil, errors.New("sandbox requests an agent token but the issuer is not configured")
	}
	expiry := time.Minute
	if opts.Kind == TokenKindAccessToken {
		expiry = defaultAccessTokenLifetime
		if opts.RequestedValidity > 0 {
			expiry = opts.RequestedValidity
		}
	}
	return &TokenResponse{
		RequestID:             uuid.NewString(),
		AccessToken:           uuid.NewString(),
		SandboxClientID:       uuid.NewString(),
		AccessTokenExpiration: time.Now().Add(expiry).Format(time.RFC3339),
	}, nil
}

// PropagateSecurityToken is a no-op for the default provider.
// Community mode has no propagators registered, so it never reaches the sandbox
// runtime and the resolved transport in rtOpts is irrelevant here.
func (u *defaultTokenProvider) PropagateSecurityToken(_ context.Context, _ *agentsv1alpha1.Sandbox, _ *TokenResponse,
	_ ...agentsruntime.Option) error {
	return nil
}

// RegisterAgentTokenIssuer configures opted-in Sandbox identity at startup.
// Gateway tokens and non-opted-in calls still use the existing provider.
func RegisterAgentTokenIssuer(issuer *issuerclient.Client, runtimeTLSBundle *agentsruntime.TLSBundle) {
	if issuer != nil {
		RegisterProvider(&agentTokenProvider{issuer: issuer, runtimeTLSBundle: runtimeTLSBundle, fallback: provider})
	}
}

type agentTokenProvider struct {
	issuer           *issuerclient.Client
	runtimeTLSBundle *agentsruntime.TLSBundle
	fallback         IdentityProvider
}

func (p *agentTokenProvider) IssueToken(ctx context.Context, sbx *agentsv1alpha1.Sandbox, opts TokenOptions) (*TokenResponse, error) {
	if opts.Kind != TokenKindIDToken || !IsIDTokenRequested(sbx) {
		return p.fallback.IssueToken(ctx, sbx, opts)
	}
	resp, err := p.issuer.Issue(ctx, tokenapi.IssueAgentTokenRequest{
		TokenType: tokenapi.AgentTokenType,
		Agent: tokenapi.AgentReference{
			Namespace: sbx.Namespace, AgentName: sbx.Annotations[AnnotationAgentName],
		},
		Sandbox: tokenapi.SandboxReference{
			PodNamespace: sbx.Namespace, PodName: agentsv1alpha1.PodNameFor(sbx),
			SandboxID: sandboxid.Resolve(sbx), SandboxName: sbx.Name, SandboxUID: string(sbx.UID),
		},
	})
	if err != nil {
		return nil, err
	}
	return &TokenResponse{
		RequestID: resp.RequestID, AccessToken: string(resp.AccessToken),
		AccessTokenExpiration: resp.AccessTokenExpiration.UTC().Format(time.RFC3339),
	}, nil
}

const trustedTokenParent = `
for d in / /var /var/opt; do
    [ ! -L "$d" ] && [ -d "$d" ] || exit 1
    [ "$(stat -c %u -- "$d")" = 0 ] || exit 1
    mode=$(stat -c %a -- "$d")
    [ "$((0$mode & 022))" = 0 ] || exit 1
done
parent=${1%/*}
[ ! -L "$parent" ] || exit 1
`

const stageAgentToken = trustedTokenParent + `
if [ ! -d "$parent" ]; then
    mkdir -m 700 -- "$parent" || [ -d "$parent" ]
fi
[ ! -L "$parent" ] && [ "$(stat -c '%u:%a' -- "$parent")" = 0:700 ] || exit 1
umask 077
set -C
: > "$1"
`

const publishAgentToken = trustedTokenParent + `
[ -d "$parent" ] && [ "$(stat -c '%u:%a' -- "$parent")" = 0:700 ] || exit 1
[ ! -L "$1" ] && [ -f "$1" ] && [ "$(stat -c '%u:%h' -- "$1")" = 0:1 ] || exit 1
chmod 600 -- "$1"
mv -fT -- "$1" "$2"
`

const removeStagedAgentToken = trustedTokenParent + `
[ -d "$parent" ] && [ "$(stat -c '%u:%a' -- "$parent")" = 0:700 ] || exit 1
rm -f -- "$1"
`

func (p *agentTokenProvider) PropagateSecurityToken(ctx context.Context, sbx *agentsv1alpha1.Sandbox, resp *TokenResponse, opts ...agentsruntime.Option) error {
	if !IsIDTokenRequested(sbx) {
		return p.fallback.PropagateSecurityToken(ctx, sbx, resp, opts...)
	}
	if resp == nil || resp.AccessToken == "" {
		return fmt.Errorf("cannot deliver an empty agent token")
	}
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	endpoint, httpClient, err := p.agentTokenDeliveryClient(sbx)
	if err != nil {
		return fmt.Errorf("configure agent token delivery: %w", err)
	}
	defer httpClient.CloseIdleConnections()
	procClient := processconnect.NewProcessClient(httpClient, strings.TrimRight(endpoint.String(), "/"), connect.WithGRPC())
	accessToken := sandboxobservation.AccessToken(sbx)
	target := tokenapi.AgentTokenFile
	staged := path.Join(path.Dir(target), ".agent-token-"+rand.Text())
	run := func(ctx context.Context, script string) error {
		callCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		req := connect.NewRequest(&process.StartRequest{Process: &process.ProcessConfig{
			Cmd: "/bin/sh", Args: []string{"-eu", "-c", script, "agent-token", staged, target},
		}})
		setAgentTokenDeliveryHeaders(req.Header(), accessToken)
		req.Header().Set("Connect-Timeout-Ms", "5000")
		stream, err := procClient.Start(callCtx, req)
		if err == nil {
			var end *process.ProcessEvent_EndEvent
			for stream.Receive() {
				if event := stream.Msg().GetEvent().GetEnd(); event != nil {
					end = event
				}
			}
			closeErr := stream.Close()
			if stream.Err() == nil && closeErr == nil && end != nil && end.GetExited() && end.GetExitCode() == 0 && end.Error == nil {
				return nil
			}
		}
		if err := callCtx.Err(); err != nil {
			return err
		}
		return errors.New("runtime credential file operation failed")
	}
	if err := run(ctx, stageAgentToken); err != nil {
		return fmt.Errorf("prepare agent token file: %w", err)
	}
	if err = uploadAgentToken(ctx, httpClient, endpoint, staged, accessToken, resp.AccessToken); err != nil {
		err = fmt.Errorf("upload agent token file: %w", err)
	} else if err = run(ctx, publishAgentToken); err != nil {
		err = fmt.Errorf("publish agent token file: %w", err)
	} else {
		return nil
	}
	cleanupCtx, cleanupCancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cleanupCancel()
	if cleanupErr := run(cleanupCtx, removeStagedAgentToken); cleanupErr != nil {
		return fmt.Errorf("%w; protected staging file cleanup failed: %w", err, cleanupErr)
	}
	return err
}

// The shared Runtime client cannot disable redirects for an individual delivery.
// Use a private client for both the process RPCs and the credential upload.
func (p *agentTokenProvider) agentTokenDeliveryClient(sbx *agentsv1alpha1.Sandbox) (*url.URL, *http.Client, error) {
	dialer := &net.Dialer{Timeout: 5 * time.Second}
	transport := &http.Transport{
		DialContext:         dialer.DialContext,
		TLSHandshakeTimeout: 5 * time.Second,
		ForceAttemptHTTP2:   true,
	}
	client := &http.Client{
		Transport:     transport,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	if rawPort := sbx.GetAnnotations()[agentsv1alpha1.AnnotationRuntimeTLSPort]; rawPort != "" {
		port, err := strconv.Atoi(rawPort)
		if err != nil || port <= 0 || port > 65535 {
			return nil, nil, errors.New("invalid runtime TLS port")
		}
		if p.runtimeTLSBundle == nil {
			return nil, nil, errors.New("runtime declares TLS but no client TLS bundle is configured")
		}
		ip, err := netip.ParseAddr(sbx.Status.PodInfo.PodIP)
		if err != nil {
			return nil, nil, errors.New("runtime TLS requires a valid Pod IP")
		}
		roots, cert, err := p.runtimeTLSBundle.Parsed()
		if err != nil {
			return nil, nil, fmt.Errorf("load runtime TLS material: %w", err)
		}
		transport.TLSClientConfig = &tls.Config{
			RootCAs: roots, ServerName: agentsruntime.RuntimeServerSNI, MinVersion: tls.VersionTLS12,
		}
		if cert != nil {
			transport.TLSClientConfig.Certificates = []tls.Certificate{*cert}
		}
		portText := strconv.Itoa(port)
		target := net.JoinHostPort(ip.String(), portText)
		transport.DialContext = func(ctx context.Context, network, _ string) (net.Conn, error) {
			return dialer.DialContext(ctx, network, target)
		}
		return &url.URL{Scheme: "https", Host: net.JoinHostPort(agentsruntime.RuntimeServerSNI, portText)}, client, nil
	}
	endpoint, err := url.Parse(agentsruntime.GetRuntimeURL(sbx))
	if err != nil || (endpoint.Scheme != "http" && endpoint.Scheme != "https") || endpoint.Hostname() == "" ||
		endpoint.User != nil || endpoint.RawQuery != "" || endpoint.ForceQuery || endpoint.Fragment != "" {
		return nil, nil, errors.New("invalid sandbox runtime URL")
	}
	return endpoint, client, nil
}

func setAgentTokenDeliveryHeaders(header http.Header, accessToken string) {
	header.Set("Authorization", "Basic "+base64.StdEncoding.EncodeToString([]byte("root:")))
	if accessToken != "" {
		header.Set("X-Access-Token", accessToken)
	}
}

func uploadAgentToken(ctx context.Context, client *http.Client, endpoint *url.URL, filePath, accessToken, agentToken string) error {
	var body bytes.Buffer
	writer := multipart.NewWriter(&body)
	part, err := writer.CreateFormFile("file", path.Base(filePath))
	if err != nil {
		return fmt.Errorf("create runtime file upload: %w", err)
	}
	if _, err := io.WriteString(part, agentToken); err != nil {
		return fmt.Errorf("encode runtime file upload: %w", err)
	}
	if err := writer.Close(); err != nil {
		return fmt.Errorf("finish runtime file upload: %w", err)
	}
	uploadURL := endpoint.JoinPath("files")
	uploadURL.RawQuery = url.Values{"path": {filePath}, "username": {"root"}}.Encode()
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, uploadURL.String(), &body)
	if err != nil {
		return errors.New("build runtime file upload request")
	}
	req.Header.Set("Content-Type", writer.FormDataContentType())
	setAgentTokenDeliveryHeaders(req.Header, accessToken)
	response, err := client.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return errors.New("runtime file upload request failed")
	}
	// Do not expose server diagnostics, which can echo the uploaded token.
	closeErr := response.Body.Close()
	if response.StatusCode < http.StatusOK || response.StatusCode >= http.StatusMultipleChoices {
		return fmt.Errorf("runtime file upload returned HTTP %d", response.StatusCode)
	}
	if closeErr != nil {
		return errors.New("close runtime file upload response")
	}
	return nil
}
