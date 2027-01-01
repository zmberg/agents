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
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"net/http"
	"path"
	"time"

	"github.com/google/uuid"

	agentsv1alpha1 "github.com/openkruise/agents/api/v1alpha1"
	"github.com/openkruise/agents/pkg/identity/issuerclient"
	"github.com/openkruise/agents/pkg/identity/tokenapi"
	"github.com/openkruise/agents/pkg/sandboxid"
	agentsruntime "github.com/openkruise/agents/pkg/utils/runtime"
	"github.com/openkruise/agents/proto/envd/process"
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
func RegisterAgentTokenIssuer(issuer *issuerclient.Client) {
	if issuer != nil {
		RegisterProvider(&agentTokenProvider{issuer: issuer, fallback: provider})
	}
}

type agentTokenProvider struct {
	issuer   *issuerclient.Client
	fallback IdentityProvider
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
	deliveryOption := agentsruntime.WithNoRedirects()
	if sbx.GetAnnotations()[agentsv1alpha1.AnnotationRuntimeTLSPort] != "" {
		deliveryOption = agentsruntime.WithRequiredTLS()
	}
	opts = append(append([]agentsruntime.Option(nil), opts...), deliveryOption)
	runtime := agentsruntime.NewRuntime(sbx, opts...)
	target := tokenapi.AgentTokenFile
	staged := path.Join(path.Dir(target), ".agent-token-"+rand.Text())
	run := func(ctx context.Context, script string) error {
		result, err := runtime.Process().Run(ctx, agentsruntime.RunCommandRequest{
			ProcessConfig: &process.ProcessConfig{Cmd: "/bin/sh", Args: []string{"-eu", "-c", script, "agent-token", staged, target}},
			AuthUser:      "root", Timeout: 5 * time.Second, ProcessTimeout: 5 * time.Second,
			OutputOptions: agentsruntime.ProcessOutputOptions{MaxBytes: 128, SuppressResultLog: true},
		})
		if err != nil || !result.Exited || result.ExitCode != 0 {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return fmt.Errorf("runtime credential file operation failed")
		}
		return nil
	}
	if err := run(ctx, stageAgentToken); err != nil {
		return fmt.Errorf("prepare agent token file: %w", err)
	}
	result, err := runtime.Filesystem().Write(ctx, agentsruntime.WriteFileRequest{
		FilePath: staged, Content: []byte(resp.AccessToken), AuthUser: "root", Timeout: 5 * time.Second,
	})
	if err == nil && result.StatusCode >= http.StatusOK && result.StatusCode < http.StatusMultipleChoices {
		if err = run(ctx, publishAgentToken); err == nil {
			return nil
		}
		err = fmt.Errorf("publish agent token file: %w", err)
	} else {
		// Server-provided diagnostics may contain the uploaded token.
		err = fmt.Errorf("upload agent token file failed (HTTP status %d)", result.StatusCode)
		if ctx.Err() != nil {
			err = fmt.Errorf("upload agent token file: %w", ctx.Err())
		}
	}
	cleanupCtx, cleanupCancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cleanupCancel()
	if cleanupErr := run(cleanupCtx, removeStagedAgentToken); cleanupErr != nil {
		return fmt.Errorf("%w; protected staging file cleanup failed: %w", err, cleanupErr)
	}
	return err
}
