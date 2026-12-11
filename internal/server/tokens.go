package server

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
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
