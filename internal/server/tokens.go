package server

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"sync"
)

// TokenStore maps a bearer token to the node it was minted for. The token
// identifies the node, not the user: one connector instance on one machine.
type TokenStore struct {
	mu      sync.RWMutex
	byToken map[string]string
	byNode  map[string]string
}

// NewTokenStore returns an empty store.
func NewTokenStore() *TokenStore {
	return &TokenStore{byToken: map[string]string{}, byNode: map[string]string{}}
}

// Mint returns a fresh token for nodeID, invalidating any token that node
// already had. A node has one token at a time.
func (t *TokenStore) Mint(nodeID string) (string, error) {
	if nodeID == "" {
		return "", fmt.Errorf("server: cannot mint a token for an empty node id")
	}
	buf := make([]byte, 32)
	if _, err := rand.Read(buf); err != nil {
		return "", fmt.Errorf("server: mint token: %w", err)
	}
	token := hex.EncodeToString(buf)

	t.mu.Lock()
	defer t.mu.Unlock()
	if old, ok := t.byNode[nodeID]; ok {
		delete(t.byToken, old)
	}
	t.byToken[token] = nodeID
	t.byNode[nodeID] = token
	return token, nil
}

// Node returns the node a token was minted for.
func (t *TokenStore) Node(token string) (string, bool) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	nodeID, ok := t.byToken[token]
	return nodeID, ok
}

// Revoke invalidates the node's token.
func (t *TokenStore) Revoke(nodeID string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if token, ok := t.byNode[nodeID]; ok {
		delete(t.byToken, token)
		delete(t.byNode, nodeID)
	}
}

// Nodes returns every node that holds a token, sorted.
func (t *TokenStore) Nodes() []string {
	t.mu.RLock()
	defer t.mu.RUnlock()
	out := make([]string, 0, len(t.byNode))
	for nodeID := range t.byNode {
		out = append(out, nodeID)
	}
	sort.Strings(out)
	return out
}

// tokenFile is the on-disk form. It is a plain map so it can be read, diffed
// and versioned, which is the "everything is a file" premise: a token that only
// exists in a process's memory is a token that vanishes on restart and forces
// every connector to be re-provisioned.
type tokenFile struct {
	Nodes map[string]string `json:"nodes"`
}

// Load reads tokens from path. A missing file is an empty store, not an error:
// the first run has no tokens yet.
func (t *TokenStore) Load(path string) error {
	raw, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("server: read tokens: %w", err)
	}
	var f tokenFile
	if err := json.Unmarshal(raw, &f); err != nil {
		return fmt.Errorf("server: parse tokens: %w", err)
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.byToken = make(map[string]string, len(f.Nodes))
	t.byNode = make(map[string]string, len(f.Nodes))
	for nodeID, token := range f.Nodes {
		if nodeID == "" || token == "" {
			continue
		}
		t.byToken[token] = nodeID
		t.byNode[nodeID] = token
	}
	return nil
}

// Save writes the tokens to path, replacing it atomically so a crash mid-write
// cannot leave a half-written file that fails to parse on the next start.
func (t *TokenStore) Save(path string) error {
	t.mu.RLock()
	f := tokenFile{Nodes: make(map[string]string, len(t.byNode))}
	for nodeID, token := range t.byNode {
		f.Nodes[nodeID] = token
	}
	t.mu.RUnlock()

	raw, err := json.MarshalIndent(f, "", "  ")
	if err != nil {
		return fmt.Errorf("server: encode tokens: %w", err)
	}
	raw = append(raw, '\n')

	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("server: token dir: %w", err)
	}
	tmp, err := os.CreateTemp(dir, ".tokens-*")
	if err != nil {
		return fmt.Errorf("server: token temp file: %w", err)
	}
	defer func() { _ = os.Remove(tmp.Name()) }()
	if _, err := tmp.Write(raw); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("server: write tokens: %w", err)
	}
	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("server: token permissions: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("server: close tokens: %w", err)
	}
	if err := os.Rename(tmp.Name(), path); err != nil {
		return fmt.Errorf("server: replace tokens: %w", err)
	}
	return nil
}
