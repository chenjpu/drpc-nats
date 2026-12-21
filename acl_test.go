// Copyright 2026 chenjpu
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package drpcnats_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/chenjpu/drpc-nats"
	"github.com/chenjpu/drpc-nats/internal/natstest"
	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
)

// These tests are the executable copy of the subject permission table in
// docs/deployment.md. The credentials are dummy values for the in-process test
// server.
const (
	aclTestPassword   = "test-only-password"
	aclNamespace      = "drpc.svc"
	aclListenerUser   = "drpc_listener"
	aclClientUser     = "drpc_client"
	aclOutsiderUser   = "drpc_outsider"
	aclViolationQueue = 64
)

// listenerPermissions returns the least-privilege permissions a listener needs
// for the namespace "<prefix>.<service>".
func listenerPermissions(ns string) *server.Permissions {
	return &server.Permissions{
		Publish:   &server.SubjectPermission{Allow: []string{ns + ".s2c.>", ns + ".ctrl.s2c.>"}},
		Subscribe: &server.SubjectPermission{Allow: []string{ns, ns + ".c2s.>", ns + ".ctrl.c2s.>"}},
	}
}

// clientPermissions returns the least-privilege permissions a client needs for
// the namespace "<prefix>.<service>".
func clientPermissions(ns string) *server.Permissions {
	return &server.Permissions{
		Publish:   &server.SubjectPermission{Allow: []string{ns, ns + ".c2s.>", ns + ".ctrl.c2s.>"}},
		Subscribe: &server.SubjectPermission{Allow: []string{ns + ".s2c.>", ns + ".ctrl.s2c.>"}},
	}
}

// aclUsers returns the users for the standard namespace plus an outsider that
// may only use unrelated subjects.
func aclUsers() []*server.User {
	return []*server.User{
		{Username: aclListenerUser, Password: aclTestPassword, Permissions: listenerPermissions(aclNamespace)},
		{Username: aclClientUser, Password: aclTestPassword, Permissions: clientPermissions(aclNamespace)},
		{
			Username: aclOutsiderUser,
			Password: aclTestPassword,
			Permissions: &server.Permissions{
				Publish:   &server.SubjectPermission{Allow: []string{"other.>"}},
				Subscribe: &server.SubjectPermission{Allow: []string{"other.>"}},
			},
		},
	}
}

// authEnv is a NATS server that requires a username and password.
type authEnv struct {
	t   *testing.T
	url string
}

// startAuthServer starts a NATS server with the given users and no helper
// connection of its own.
func startAuthServer(t *testing.T, users ...*server.User) *authEnv {
	t.Helper()
	srv := natstest.RunServerOnly(t, func(o *server.Options) {
		o.Users = users
	})
	return &authEnv{t: t, url: srv.ClientURL()}
}

// connect opens an authenticated NATS connection and closes it at cleanup.
func (a *authEnv) connect(user string, opts ...nats.Option) *nats.Conn {
	a.t.Helper()
	base := []nats.Option{nats.UserInfo(user, aclTestPassword), nats.NoReconnect()}
	nc, err := nats.Connect(a.url, append(base, opts...)...)
	if err != nil {
		a.t.Fatalf("connect as %s: %v", user, err)
	}
	a.t.Cleanup(nc.Close)
	return nc
}

// violationHandler reports asynchronous NATS errors without blocking the
// connection's error dispatcher.
func violationHandler(ch chan<- error) nats.ErrHandler {
	return func(_ *nats.Conn, _ *nats.Subscription, err error) {
		select {
		case ch <- err:
		default:
		}
	}
}

// waitPermissionViolation drains errs until it sees a NATS permission
// violation or the test timeout expires.
func waitPermissionViolation(t *testing.T, errs <-chan error) {
	t.Helper()
	timer := time.NewTimer(testTimeout)
	defer timer.Stop()
	for {
		select {
		case err := <-errs:
			if errors.Is(err, nats.ErrPermissionViolation) {
				return
			}
		case <-timer.C:
			t.Fatal("no NATS permission violation was reported")
		}
	}
}

// TestACLMinimalPermissions checks that a listener and a client holding only
// the documented permissions can establish a session and exchange data, credit
// and handshake frames in both directions.
func TestACLMinimalPermissions(t *testing.T) {
	a := startAuthServer(t, aclUsers()...)
	listenerNC := a.connect(aclListenerUser)
	clientNC := a.connect(aclClientUser)

	opts := []drpcnats.Option{
		drpcnats.WithChunkSize(8 << 10),
		drpcnats.WithWindow(64 << 10),
	}
	lis, err := drpcnats.Listen(listenerNC, defaultService, opts...)
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	t.Cleanup(func() { _ = lis.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
	client, err := drpcnats.Dial(ctx, clientNC, defaultService, opts...)
	cancel()
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })
	server := acceptTracked(t, lis)

	// More than one window in each direction forces CREDIT frames on both
	// control subjects in addition to DATA and handshake frames.
	payload := patternBytes(256 << 10)
	roundTrip(t, client, server, payload)
	roundTrip(t, server, client, payload)
}

// TestACLEnforcesPermissions proves the ACLs used above are really enforced:
// a listener cannot subscribe to the reply side and a client cannot publish to
// it.
func TestACLEnforcesPermissions(t *testing.T) {
	a := startAuthServer(t, aclUsers()...)

	listenerViolations := make(chan error, aclViolationQueue)
	listenerNC := a.connect(aclListenerUser,
		nats.ErrorHandler(violationHandler(listenerViolations)),
		nats.PermissionErrOnSubscribe(true))
	sub, err := listenerNC.SubscribeSync(aclNamespace + ".s2c.>")
	if err != nil {
		t.Fatalf("SubscribeSync: %v", err)
	}
	if _, err := sub.NextMsg(testTimeout); !errors.Is(err, nats.ErrPermissionViolation) {
		t.Fatalf("NextMsg on a denied subject = %v, want nats.ErrPermissionViolation", err)
	}

	// nats.go reports publish violations asynchronously; Publish itself returns
	// nil because the server has not seen the message yet.
	clientViolations := make(chan error, aclViolationQueue)
	clientNC := a.connect(aclClientUser, nats.ErrorHandler(violationHandler(clientViolations)))
	if err := clientNC.Publish(aclNamespace+".s2c.0123456789abcdef0123456789abcdef", []byte("inject")); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	if err := clientNC.FlushTimeout(testTimeout); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	waitPermissionViolation(t, clientViolations)
}

// TestACLMisconfiguredListenerReportsAsyncError pins how a denied open
// subscription surfaces: about the only signal is the NATS connection's error
// handler, not the return value of Listen. docs/deployment.md tells operators
// to wire that handler for exactly this reason.
func TestACLMisconfiguredListenerReportsAsyncError(t *testing.T) {
	a := startAuthServer(t, aclUsers()...)
	violations := make(chan error, aclViolationQueue)
	nc := a.connect(aclClientUser, nats.ErrorHandler(violationHandler(violations)))

	lis, err := drpcnats.Listen(nc, "other")
	if err != nil {
		t.Fatalf("Listen returned %v; this test pins the asynchronous error path", err)
	}
	t.Cleanup(func() { _ = lis.Close() })
	waitPermissionViolation(t, violations)
}

// TestACLDeniedDialTimesOut checks that a user with no permissions on the
// service cannot open a session: the NATS server drops its subscriptions and
// publishes, and Dial reports a handshake timeout while the NATS error handler
// receives the permission violations.
func TestACLDeniedDialTimesOut(t *testing.T) {
	a := startAuthServer(t, aclUsers()...)
	listenerNC := a.connect(aclListenerUser)
	lis, err := drpcnats.Listen(listenerNC, defaultService)
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	t.Cleanup(func() { _ = lis.Close() })

	violations := make(chan error, aclViolationQueue)
	outsiderNC := a.connect(aclOutsiderUser, nats.ErrorHandler(violationHandler(violations)))
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_, err = drpcnats.Dial(ctx, outsiderNC, defaultService, drpcnats.WithHandshakeTimeout(150*time.Millisecond))
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Dial as outsider = %v, want a handshake timeout wrapping context.DeadlineExceeded", err)
	}
	waitPermissionViolation(t, violations)
}

// TestPrefixIsolationWithNATSPermissions shows the recommended tenant
// isolation: two services share one NATS account, each pair of users is
// limited to its own prefix, and a client cannot reach the other tenant's
// service.
func TestPrefixIsolationWithNATSPermissions(t *testing.T) {
	const (
		listenerA = "tenantA-listener"
		clientA   = "tenantA-client"
		listenerB = "tenantB-listener"
		clientB   = "tenantB-client"
	)
	prefixA := "tenantA.drpc"
	prefixB := "tenantB.drpc"
	users := []*server.User{
		{Username: listenerA, Password: aclTestPassword, Permissions: listenerPermissions(prefixA + "." + defaultService)},
		{Username: clientA, Password: aclTestPassword, Permissions: clientPermissions(prefixA + "." + defaultService)},
		{Username: listenerB, Password: aclTestPassword, Permissions: listenerPermissions(prefixB + "." + defaultService)},
		{Username: clientB, Password: aclTestPassword, Permissions: clientPermissions(prefixB + "." + defaultService)},
	}
	a := startAuthServer(t, users...)

	lisA, err := drpcnats.Listen(a.connect(listenerA), defaultService, drpcnats.WithPrefix(prefixA))
	if err != nil {
		t.Fatalf("Listen tenant A: %v", err)
	}
	t.Cleanup(func() { _ = lisA.Close() })
	lisB, err := drpcnats.Listen(a.connect(listenerB), defaultService, drpcnats.WithPrefix(prefixB))
	if err != nil {
		t.Fatalf("Listen tenant B: %v", err)
	}
	t.Cleanup(func() { _ = lisB.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
	client, err := drpcnats.Dial(ctx, a.connect(clientA), defaultService, drpcnats.WithPrefix(prefixA))
	cancel()
	if err != nil {
		t.Fatalf("Dial tenant A: %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })
	server := acceptTracked(t, lisA)
	roundTrip(t, client, server, []byte("tenant A"))

	violations := make(chan error, aclViolationQueue)
	wrongTenantNC := a.connect(clientA, nats.ErrorHandler(violationHandler(violations)))
	ctx, cancel = context.WithTimeout(context.Background(), 2*time.Second)
	_, err = drpcnats.Dial(ctx, wrongTenantNC, defaultService,
		drpcnats.WithPrefix(prefixB), drpcnats.WithHandshakeTimeout(150*time.Millisecond))
	cancel()
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("tenant A dialing prefix B = %v, want a handshake timeout", err)
	}
	waitPermissionViolation(t, violations)
}
