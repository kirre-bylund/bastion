package server

import (
	"os"
	"path/filepath"
	"sync"
	"testing"
)

// TestTokenReloadPicksUpAnotherProcess: the serving process holds the store in
// memory, so a token minted or revoked by another invocation must be picked up
// without a restart. Otherwise a revoked token still opens connections and a
// new one is refused.
func TestTokenReloadPicksUpAnotherProcess(t *testing.T) {
	path := filepath.Join(t.TempDir(), "tokens.json")

	// The serving process loads an empty store.
	serving := NewTokenStore()
	if err := serving.Load(path); err != nil {
		t.Fatalf("load: %v", err)
	}
	if _, ok := serving.Node("anything"); ok {
		t.Fatal("an empty store accepted a token")
	}

	// Another process mints a token.
	var minted string
	err := Provision(path, func(s *TokenStore) error {
		var err error
		minted, err = s.Mint("laptop")
		return err
	})
	if err != nil {
		t.Fatalf("provision: %v", err)
	}

	// The serving store picks it up on reload.
	if err := serving.Reload(path); err != nil {
		t.Fatalf("reload: %v", err)
	}
	if nodeID, ok := serving.Node(minted); !ok || nodeID != "laptop" {
		t.Fatalf("the minted token was not picked up: %q %v", nodeID, ok)
	}

	// Another process revokes it.
	if err := Provision(path, func(s *TokenStore) error {
		s.Revoke("laptop")
		return nil
	}); err != nil {
		t.Fatalf("provision: %v", err)
	}
	if err := serving.Reload(path); err != nil {
		t.Fatalf("reload: %v", err)
	}
	if _, ok := serving.Node(minted); ok {
		t.Fatal("a revoked token still authenticates")
	}
}

// TestReloadIsCheapWhenUnchanged: reload is a stat when nothing changed, so it
// can run on every connection.
func TestReloadIsCheapWhenUnchanged(t *testing.T) {
	path := filepath.Join(t.TempDir(), "tokens.json")
	if err := Provision(path, func(s *TokenStore) error {
		_, err := s.Mint("laptop")
		return err
	}); err != nil {
		t.Fatalf("provision: %v", err)
	}

	store := NewTokenStore()
	if err := store.Load(path); err != nil {
		t.Fatalf("load: %v", err)
	}
	before := store.loadedAt
	if err := store.Reload(path); err != nil {
		t.Fatalf("reload: %v", err)
	}
	if !store.loadedAt.Equal(before) {
		t.Fatal("an unchanged file was re-read")
	}
}

// TestProvisionSerializesConcurrentMints: provisioning is a read-modify-write
// across processes. Without the lock two concurrent mints lose one another's
// additions.
func TestProvisionSerializesConcurrentMints(t *testing.T) {
	path := filepath.Join(t.TempDir(), "tokens.json")

	const n = 8
	var wg sync.WaitGroup
	errs := make([]error, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			errs[i] = Provision(path, func(s *TokenStore) error {
				_, err := s.Mint(nodeName(i))
				return err
			})
		}(i)
	}
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			t.Fatalf("provision %d: %v", i, err)
		}
	}

	store := NewTokenStore()
	if err := store.Load(path); err != nil {
		t.Fatalf("load: %v", err)
	}
	got := store.Nodes()
	if len(got) != n {
		t.Fatalf("nodes = %v, want %d: a mint was lost", got, n)
	}
}

// TestProvisionRevokeIsNotUndoneByMint: a mint racing a revoke must not restore
// the revoked credential.
func TestProvisionRevokeIsNotUndoneByMint(t *testing.T) {
	path := filepath.Join(t.TempDir(), "tokens.json")
	if err := Provision(path, func(s *TokenStore) error {
		_, err := s.Mint("laptop")
		return err
	}); err != nil {
		t.Fatalf("provision: %v", err)
	}

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		_ = Provision(path, func(s *TokenStore) error {
			s.Revoke("laptop")
			return nil
		})
	}()
	go func() {
		defer wg.Done()
		_ = Provision(path, func(s *TokenStore) error {
			_, err := s.Mint("phone")
			return err
		})
	}()
	wg.Wait()

	store := NewTokenStore()
	if err := store.Load(path); err != nil {
		t.Fatalf("load: %v", err)
	}
	nodes := store.Nodes()
	if len(nodes) != 1 || nodes[0] != "phone" {
		t.Fatalf("nodes = %v, want only phone", nodes)
	}
}

// TestTokenFileIsPrivate: the file holds credentials, so it must not be
// world-readable.
func TestTokenFileIsPrivate(t *testing.T) {
	path := filepath.Join(t.TempDir(), "tokens.json")
	if err := Provision(path, func(s *TokenStore) error {
		_, err := s.Mint("laptop")
		return err
	}); err != nil {
		t.Fatalf("provision: %v", err)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if perm := info.Mode().Perm(); perm != 0o600 {
		t.Fatalf("permissions = %o, want 600", perm)
	}
}

// nodeName is a distinct node id per goroutine.
func nodeName(i int) string {
	return "node-" + string(rune('a'+i))
}
