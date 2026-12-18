/*
Copyright 2026 The KubeEdge Authors.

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

package metaserver

import (
	"context"
	"errors"
	"net/http"
	"testing"

	"k8s.io/apiserver/pkg/authentication/authenticator"
	"k8s.io/apiserver/pkg/authentication/user"
	"k8s.io/apiserver/pkg/authorization/authorizer"
)

type fakeToken struct{}

func (fakeToken) AuthenticateToken(_ context.Context, token string) (*authenticator.Response, bool, error) {
	if token == "good" {
		return &authenticator.Response{User: &user.DefaultInfo{Name: "system:serviceaccount:ns:sa"}}, true, nil
	}
	return nil, false, errors.New("invalid bearer token")
}

// denyAll stands in for RBAC with no rule for the user.
type denyAll struct{}

func (denyAll) Authorize(context.Context, authorizer.Attributes) (authorizer.Decision, string, error) {
	return authorizer.DecisionNoOpinion, "", nil
}

func authenticate(t *testing.T, a *metaServerAuth, header string) (user.Info, bool) {
	t.Helper()
	req, _ := http.NewRequest(http.MethodGet, "https://169.254.30.10:10550/api", nil)
	if header != "" {
		req.Header.Set("Authorization", header)
	}
	resp, ok, err := a.Authenticator.AuthenticateRequest(req)
	if err != nil {
		t.Fatalf("AuthenticateRequest returned an error: %v", err)
	}
	if !ok {
		return nil, false
	}
	return resp.User, true
}

func decide(t *testing.T, a *metaServerAuth, u user.Info, attrs authorizer.AttributesRecord) authorizer.Decision {
	t.Helper()
	attrs.User = u
	d, _, err := a.Authorizer.Authorize(context.Background(), attrs)
	if err != nil {
		t.Fatalf("Authorize returned an error: %v", err)
	}
	return d
}

func TestMetaServerAuthDiscovery(t *testing.T) {
	a := newMetaServerAuth(fakeToken{}, denyAll{})
	discovery := authorizer.AttributesRecord{Verb: "get", Path: "/api"}
	pods := authorizer.AttributesRecord{Verb: "list", Resource: "pods", Namespace: "ns", ResourceRequest: true}

	sa, ok := authenticate(t, a, "Bearer good")
	if !ok || sa.GetName() != "system:serviceaccount:ns:sa" {
		t.Fatalf("a valid token: got %v, %v", sa, ok)
	}
	if d := decide(t, a, sa, discovery); d != authorizer.DecisionAllow {
		t.Errorf("a service account without RBAC rules, GET /api: got %v, want allow", d)
	}
	if d := decide(t, a, sa, authorizer.AttributesRecord{Verb: "create", Path: "/api"}); d == authorizer.DecisionAllow {
		t.Errorf("a service account without RBAC rules, POST /api: allowed")
	}
	if d := decide(t, a, sa, pods); d == authorizer.DecisionAllow {
		t.Errorf("a service account without RBAC rules, list pods: allowed")
	}

	// Neither a missing nor a refused token may get in (401), not even for discovery.
	if u, ok := authenticate(t, a, ""); ok {
		t.Errorf("no token: authenticated as %v, want 401", u)
	}
	if u, ok := authenticate(t, a, "Bearer expired"); ok {
		t.Errorf("a refused token: authenticated as %v, want 401", u)
	}
}
