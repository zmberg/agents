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

package main

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"crypto/tls"
	"encoding/json"
	"errors"
	"flag"
	"html/template"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/go-jose/go-jose/v4/jwt"
	"golang.org/x/oauth2"
	"k8s.io/klog/v2"

	"github.com/openkruise/agents/pkg/identity/identityapi"
	"github.com/openkruise/agents/pkg/identity/oidc"
	"github.com/openkruise/agents/pkg/identity/sdk"
)

type config struct {
	Origin             string   `json:"origin"`
	Issuer             string   `json:"issuer"`
	ClientID           string   `json:"clientId"`
	ClientSecretFile   string   `json:"clientSecretFile"`
	IdentityEndpoint   string   `json:"identityEndpoint"`
	AgentTokenFile     string   `json:"agentTokenFile"`
	CredentialProvider string   `json:"credentialProvider"`
	Scopes             []string `json:"scopes"`
}

type login struct {
	nonce, verifier string
	expires         time.Time
}
type session struct {
	user                                     sdk.UserSession
	csrf, subject, message, authorizationURL string
	expires                                  time.Time
	ctx                                      context.Context
	cancel                                   context.CancelFunc
	busy                                     bool
}
type app struct {
	cfg      config
	http     *http.Client
	oauth    *oauth2.Config
	jwks     string
	sdk      *sdk.Client
	ctx      context.Context
	mu       sync.Mutex
	logins   map[string]login
	sessions map[string]*session
}

func httpsURL(raw string, origin bool) (*url.URL, error) {
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.Opaque != "" || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
		return nil, errors.New("必须配置 HTTPS URL")
	}
	if origin && u.Path != "" {
		return nil, errors.New("origin 不能带路径或尾部斜杠")
	}
	return u, nil
}

func (a *app) fetch(ctx context.Context, raw string, out any) error {
	r, err := http.NewRequestWithContext(ctx, http.MethodGet, raw, nil)
	if err != nil {
		return err
	}
	return a.fetchRequest(r, out)
}
func (a *app) fetchRequest(r *http.Request, out any) error {
	resp, err := a.http.Do(r)
	if err != nil {
		return errors.New("上游连接失败")
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return errors.New("上游请求失败")
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, (1<<20)+1))
	if err != nil || len(data) > 1<<20 {
		return errors.New("上游响应无效")
	}
	return json.Unmarshal(data, out)
}

func newApp(ctx context.Context, cfg config) (*app, error) {
	if _, err := httpsURL(cfg.Origin, true); err != nil {
		return nil, err
	}
	issuer, err := httpsURL(cfg.Issuer, false)
	if err != nil {
		return nil, err
	}
	if cfg.ClientID == "" || cfg.ClientSecretFile == "" || cfg.CredentialProvider == "" {
		return nil, errors.New("缺少客户端或 CredentialProvider 配置")
	}
	secret, err := os.ReadFile(cfg.ClientSecretFile)
	if err != nil || len(secret) == 0 {
		return nil, errors.New("客户端密钥文件不可用")
	}
	a := &app{cfg: cfg, ctx: ctx, logins: make(map[string]login), sessions: make(map[string]*session), http: &http.Client{
		Timeout:       15 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		Transport:     &http.Transport{TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS12}, ForceAttemptHTTP2: true, TLSHandshakeTimeout: 5 * time.Second, IdleConnTimeout: 30 * time.Second},
	}}
	var doc struct {
		Issuer        string `json:"issuer"`
		Authorization string `json:"authorization_endpoint"`
		Token         string `json:"token_endpoint"`
		JWKS          string `json:"jwks_uri"`
	}
	if err := a.fetch(ctx, cfg.Issuer+"/.well-known/openid-configuration", &doc); err != nil {
		return nil, err
	}
	if doc.Issuer != cfg.Issuer {
		return nil, errors.New("OIDC issuer 不匹配")
	}
	for _, endpoint := range []string{doc.Authorization, doc.Token, doc.JWKS} {
		u, err := httpsURL(endpoint, false)
		if err != nil || u.Host != issuer.Host {
			return nil, errors.New("OIDC 端点必须使用 issuer 的 HTTPS host 和 port")
		}
	}
	a.jwks = doc.JWKS
	a.oauth = &oauth2.Config{ClientID: cfg.ClientID, ClientSecret: string(secret), RedirectURL: cfg.Origin + "/oidc/callback", Scopes: []string{"openid", "profile"}, Endpoint: oauth2.Endpoint{AuthURL: doc.Authorization, TokenURL: doc.Token}}
	a.sdk, err = sdk.NewClient(sdk.WithEndpoint(cfg.IdentityEndpoint), sdk.WithHTTPClient(a.http), sdk.WithAgentTokenSource(sdk.FileAgentTokenSource(cfg.AgentTokenFile)))
	return a, err
}

func cookie(w http.ResponseWriter, name, value string, expires time.Time) {
	maxAge := int(time.Until(expires).Seconds())
	if value == "" {
		maxAge = -1
	}
	http.SetCookie(w, &http.Cookie{Name: name, Value: value, Path: "/", Secure: true, HttpOnly: true, SameSite: http.SameSiteLaxMode, MaxAge: maxAge, Expires: expires})
}
func equal(a, b string) bool { return a != "" && subtle.ConstantTimeCompare([]byte(a), []byte(b)) == 1 }

func (a *app) pruneLocked() {
	now := time.Now()
	for key, l := range a.logins {
		if !l.expires.After(now) {
			delete(a.logins, key)
		}
	}
	for id, s := range a.sessions {
		if !s.expires.After(now) {
			s.cancel()
			delete(a.sessions, id)
			a.sdk.ClearUserSession(id)
		}
	}
}
func (a *app) getSession(r *http.Request) *session {
	c, err := r.Cookie("__Host-web-agent-session")
	if err != nil {
		return nil
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	a.pruneLocked()
	return a.sessions[c.Value]
}
func (a *app) startLogin(w http.ResponseWriter, r *http.Request) {
	state, nonce, verifier := rand.Text(), rand.Text(), oauth2.GenerateVerifier()
	expires := time.Now().Add(5 * time.Minute)
	a.mu.Lock()
	a.pruneLocked()
	if len(a.logins) >= 1024 {
		a.mu.Unlock()
		http.Error(w, "登录请求过多", 503)
		return
	}
	a.logins[state] = login{nonce: nonce, verifier: verifier, expires: expires}
	a.mu.Unlock()
	cookie(w, "__Host-web-agent-login", state, expires)
	http.Redirect(w, r, a.oauth.AuthCodeURL(state, oauth2.S256ChallengeOption(verifier), oauth2.SetAuthURLParam("nonce", nonce)), http.StatusFound)
}

func (a *app) verifyIDToken(ctx context.Context, raw, nonce string) (string, time.Time, error) {
	if raw == "" || len(raw) > 16<<10 {
		return "", time.Time{}, errors.New("ID Token 无效")
	}
	token, err := jwt.ParseSigned(raw, oidc.SignatureAlgorithms)
	if err != nil || len(token.Headers) != 1 {
		return "", time.Time{}, errors.New("ID Token 签名无效")
	}
	keys, err := oidc.LoadKeySet(ctx, a.http, a.jwks, 1<<20)
	if err != nil {
		return "", time.Time{}, err
	}
	key, err := oidc.KeyFor(keys, token.Headers[0])
	if err != nil {
		return "", time.Time{}, err
	}
	var claims struct {
		jwt.Claims
		Nonce string `json:"nonce"`
		AZP   string `json:"azp"`
	}
	if err := token.Claims(key.Key, &claims); err != nil {
		return "", time.Time{}, errors.New("ID Token 验签失败")
	}
	now := time.Now()
	if claims.Subject == "" || claims.Expiry == nil || claims.IssuedAt == nil || !slices.Contains(claims.Audience, a.cfg.ClientID) || !equal(claims.Nonce, nonce) || !claims.Expiry.Time().After(now) || (claims.AZP != "" && claims.AZP != a.cfg.ClientID) || (len(claims.Audience) > 1 && claims.AZP != a.cfg.ClientID) {
		return "", time.Time{}, errors.New("ID Token claims 无效")
	}
	if err := claims.ValidateWithLeeway(jwt.Expected{Issuer: a.cfg.Issuer, Time: now}, 30*time.Second); err != nil {
		return "", time.Time{}, errors.New("ID Token claims 验证失败")
	}
	return claims.Subject, claims.Expiry.Time(), nil
}

func (a *app) callback(w http.ResponseWriter, r *http.Request) {
	state := r.URL.Query().Get("state")
	c, err := r.Cookie("__Host-web-agent-login")
	if err != nil || !equal(c.Value, state) {
		http.Error(w, "登录状态不匹配", 400)
		return
	}
	a.mu.Lock()
	l, ok := a.logins[state]
	delete(a.logins, state)
	a.mu.Unlock()
	cookie(w, "__Host-web-agent-login", "", time.Unix(1, 0))
	if !ok || !l.expires.After(time.Now()) || r.URL.Query().Get("error") != "" || r.URL.Query().Get("code") == "" {
		http.Error(w, "登录失效或被拒绝", 400)
		return
	}
	ctx := context.WithValue(r.Context(), oauth2.HTTPClient, a.http)
	token, err := a.oauth.Exchange(ctx, r.URL.Query().Get("code"), oauth2.VerifierOption(l.verifier))
	if err != nil {
		http.Error(w, "登录交换失败", 502)
		return
	}
	raw, _ := token.Extra("id_token").(string)
	subject, expiry, err := a.verifyIDToken(ctx, raw, l.nonce)
	if err != nil {
		http.Error(w, "用户身份验证失败", 401)
		return
	}
	id := rand.Text()
	sctx, cancel := context.WithDeadline(a.ctx, expiry)
	s := &session{user: sdk.UserSession{ID: id, IDToken: identityapi.Sensitive(raw)}, csrf: rand.Text(), subject: subject, expires: expiry, ctx: sctx, cancel: cancel}
	a.mu.Lock()
	a.pruneLocked()
	if len(a.sessions) >= 1024 {
		a.mu.Unlock()
		cancel()
		http.Error(w, "会话过多", 503)
		return
	}
	if old, err := r.Cookie("__Host-web-agent-session"); err == nil {
		if prior := a.sessions[old.Value]; prior != nil {
			prior.cancel()
			delete(a.sessions, old.Value)
			a.sdk.ClearUserSession(old.Value)
		}
	}
	a.sessions[id] = s
	a.mu.Unlock()
	cookie(w, "__Host-web-agent-session", id, expiry)
	http.Redirect(w, r, "/", http.StatusSeeOther)
}

func (a *app) validPost(w http.ResponseWriter, r *http.Request) *session {
	r.Body = http.MaxBytesReader(w, r.Body, 4096)
	s := a.getSession(r)
	if s == nil || r.Header.Get("Origin") != a.cfg.Origin || r.ParseForm() != nil || !equal(r.Form.Get("csrf"), s.csrf) {
		http.Error(w, "请求被拒绝", 403)
		return nil
	}
	return s
}
func (a *app) tool(w http.ResponseWriter, r *http.Request) {
	s := a.validPost(w, r)
	if s == nil {
		return
	}
	a.mu.Lock()
	if a.sessions[s.user.ID] != s || s.busy || s.ctx.Err() != nil {
		a.mu.Unlock()
		http.Redirect(w, r, "/", 303)
		return
	}
	s.busy, s.message, s.authorizationURL = true, "正在获取用户委托凭据", ""
	a.mu.Unlock()
	go a.runTool(s)
	http.Redirect(w, r, "/", http.StatusSeeOther)
}
func (a *app) publish(s *session, message, link string, done bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.sessions[s.user.ID] == s && s.ctx.Err() == nil {
		s.message, s.authorizationURL, s.busy = message, link, !done
	}
}
func (a *app) runTool(s *session) {
	ctx, cancel := context.WithTimeout(s.ctx, 15*time.Minute)
	defer cancel()
	ctx = sdk.WithUserSession(ctx, s.user)
	result, err := a.sdk.GetResourceOAuth2Token(ctx, a.cfg.CredentialProvider, a.cfg.Scopes...)
	if err == nil && result.Kind == sdk.AuthorizationRequired {
		a.publish(s, "请在新窗口完成授权；完成后将自动继续原工具调用", string(result.AuthorizationURL), false)
		result, err = a.sdk.WaitForResourceOAuth2Token(ctx, a.cfg.CredentialProvider, result, a.cfg.Scopes...)
	}
	if err != nil {
		a.publish(s, "委托获取失败或等待结束，请检查身份服务状态后重试", "", true)
		return
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://api.github.com/user", nil)
	if err != nil {
		a.publish(s, "GitHub 请求创建失败", "", true)
		return
	}
	req.Header.Set("Authorization", "Bearer "+string(result.AccessToken))
	req.Header.Set("Accept", "application/vnd.github+json")
	req.Header.Set("X-GitHub-Api-Version", "2022-11-28")
	req.Header.Set("User-Agent", "openkruise-web-agent")
	var profile struct {
		Login string `json:"login"`
	}
	if a.fetchRequest(req, &profile) != nil || profile.Login == "" {
		a.publish(s, "GitHub 工具调用失败", "", true)
		return
	}
	a.publish(s, "工具调用成功：GitHub 用户 "+profile.Login, "", true)
}
func (a *app) logout(w http.ResponseWriter, r *http.Request) {
	s := a.validPost(w, r)
	if s == nil {
		return
	}
	a.mu.Lock()
	delete(a.sessions, s.user.ID)
	s.cancel()
	a.mu.Unlock()
	a.sdk.ClearUserSession(s.user.ID)
	cookie(w, "__Host-web-agent-session", "", time.Unix(1, 0))
	http.Redirect(w, r, "/", 303)
}

var page = template.Must(template.New("page").Parse(`<!doctype html><html lang="zh-CN"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">{{if .Busy}}<meta http-equiv="refresh" content="2">{{end}}<title>Web Agent 身份委托</title><body><h1>Web Agent 身份委托</h1><p>最小工具 Agent：使用用户委托的凭据调用 GitHub /user，不需要 LLM。</p>{{if .Subject}}<p>Keycloak 用户：{{.Subject}}</p><form method="post" action="/github"><input type="hidden" name="csrf" value="{{.CSRF}}"><button {{if .Busy}}disabled{{end}}>调用 GitHub 工具</button></form><p>{{.Message}}</p>{{if .URL}}<p><a href="{{.URL}}" target="_blank" rel="noopener noreferrer">完成用户授权</a></p>{{end}}<form method="post" action="/logout"><input type="hidden" name="csrf" value="{{.CSRF}}"><button>退出当前应用会话</button></form>{{else}}<a href="/login">使用 Keycloak 登录</a>{{end}}</body></html>`))

func (a *app) home(w http.ResponseWriter, r *http.Request) {
	view := struct {
		Subject, CSRF, Message, URL string
		Busy                        bool
	}{}
	if s := a.getSession(r); s != nil {
		a.mu.Lock()
		view.Subject, view.CSRF, view.Message, view.URL, view.Busy = s.subject, s.csrf, s.message, s.authorizationURL, s.busy
		a.mu.Unlock()
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	if err := page.Execute(w, view); err != nil {
		klog.InfoS("页面写入结束")
	}
}
func (a *app) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", a.home)
	mux.HandleFunc("GET /login", a.startLogin)
	mux.HandleFunc("GET /oidc/callback", a.callback)
	mux.HandleFunc("POST /github", a.tool)
	mux.HandleFunc("POST /logout", a.logout)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(200) })
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("Referrer-Policy", "no-referrer")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("Content-Security-Policy", "default-src 'none'; form-action 'self'; frame-ancestors 'none'; base-uri 'none'")
		mux.ServeHTTP(w, r)
	})
}
func main() {
	file := flag.String("config", "/etc/web-agent/config.json", "配置文件")
	addr := flag.String("listen", ":8080", "集群内监听地址，浏览器入口必须终止 HTTPS")
	flag.Parse()
	data, err := os.ReadFile(*file)
	if err != nil {
		klog.ErrorS(errors.New("配置文件不可读"), "启动失败")
		os.Exit(1)
	}
	var cfg config
	decoder := json.NewDecoder(strings.NewReader(string(data)))
	decoder.DisallowUnknownFields()
	if decoder.Decode(&cfg) != nil || decoder.Decode(&struct{}{}) != io.EOF {
		klog.ErrorS(errors.New("配置文件无效"), "启动失败")
		os.Exit(1)
	}
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer cancel()
	a, err := newApp(ctx, cfg)
	if err != nil {
		klog.ErrorS(errors.New("配置或 OIDC 端点不可用"), "启动失败")
		os.Exit(1)
	}
	defer a.http.CloseIdleConnections()
	server := &http.Server{Addr: *addr, Handler: a.handler(), ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second, WriteTimeout: 30 * time.Second, IdleTimeout: 30 * time.Second, MaxHeaderBytes: 32 << 10}
	go func() {
		ticker := time.NewTicker(time.Minute)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				a.mu.Lock()
				a.pruneLocked()
				a.mu.Unlock()
			case <-ctx.Done():
				shutdown, c := context.WithTimeout(context.Background(), 10*time.Second)
				defer c()
				if server.Shutdown(shutdown) != nil {
					klog.InfoS("服务关闭超时")
				}
				return
			}
		}
	}()
	klog.InfoS("Web Agent 启动")
	if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		klog.ErrorS(errors.New("HTTP 服务失败"), "运行结束")
		os.Exit(1)
	}
}
